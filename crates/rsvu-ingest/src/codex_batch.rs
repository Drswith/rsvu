//! Event-slice flushing and recursive halving retry under `SQLITE_NOMEM`.

use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, Ordering};

use rsvu_core::{ByteOffset, RsvuError, SourceId};
use rsvu_sqlite_ffi::release_reclaimable_memory;
use rsvu_storage::{
    IngestCommitReport, PersistedIngestState, SourceBatch, SourceCursor, StoragePool,
    commit_source_batch, purge_source_rows_except,
};

use crate::codex_parser::ParsedCodexEvent;
use crate::codex_stage::EventDelta;
use crate::codex_state::ActiveStreamState;

pub(crate) const CODEX_HOST: &str = "codex";
pub(crate) const CODEX_PARSER_VERSION: u32 = 10;
pub(crate) const RECONCILING_FINGERPRINT: &str = "__reconciling__";

pub(crate) type JsonlLineParser = fn(&[u8], u64, i64) -> Result<Vec<ParsedCodexEvent>, RsvuError>;

#[derive(Clone, Copy)]
pub(crate) struct JsonlDialect {
    pub host: &'static str,
    pub parser_version: u32,
    pub parse_line: JsonlLineParser,
}

/// Transactional commit callback allowing upper crates (`rsvu-experience`) to extend each
/// ingestion/purge transaction atomically with derived candidate/decision updates.
pub trait IngestCommitHook {
    /// Commits one staged `SourceBatch` (atomically with any caller-side derived tables).
    fn commit_batch(
        &mut self,
        pool: &StoragePool,
        host: &str,
        source_id: &SourceId,
        batch: &SourceBatch<'_>,
    ) -> Result<IngestCommitReport, RsvuError>;

    /// Purges stale rows absent from the keep-sets and commits `final_cursor` atomically.
    #[allow(clippy::too_many_arguments)]
    fn purge_except(
        &mut self,
        pool: &StoragePool,
        host: &str,
        source_id: &SourceId,
        keep_sessions: &HashSet<String>,
        keep_messages: &HashSet<(String, String)>,
        keep_actions: &HashSet<(String, String)>,
        final_cursor: &SourceCursor,
        now_unix: i64,
    ) -> Result<(usize, usize), RsvuError>;
}

pub(crate) struct DefaultCommitHook;

impl IngestCommitHook for DefaultCommitHook {
    fn commit_batch(
        &mut self,
        pool: &StoragePool,
        host: &str,
        source_id: &SourceId,
        batch: &SourceBatch<'_>,
    ) -> Result<IngestCommitReport, RsvuError> {
        pool.with_writer(|w| commit_source_batch(w, host, source_id, batch))
    }

    fn purge_except(
        &mut self,
        pool: &StoragePool,
        host: &str,
        source_id: &SourceId,
        keep_sessions: &HashSet<String>,
        keep_messages: &HashSet<(String, String)>,
        keep_actions: &HashSet<(String, String)>,
        final_cursor: &SourceCursor,
        now_unix: i64,
    ) -> Result<(usize, usize), RsvuError> {
        pool.with_writer(|w| {
            purge_source_rows_except(
                w,
                host,
                source_id,
                keep_sessions,
                keep_messages,
                keep_actions,
                final_cursor,
                now_unix,
            )
        })
    }
}

pub(crate) struct ReconcileTracker {
    pub sessions: HashSet<String>,
    pub messages: HashSet<(String, String)>,
    pub actions: HashSet<(String, String)>,
}

impl ReconcileTracker {
    pub fn new() -> Self {
        Self {
            sessions: HashSet::new(),
            messages: HashSet::new(),
            actions: HashSet::new(),
        }
    }

    pub fn record_slice(&mut self, events: &[EventDelta]) {
        for ev in events {
            for s in &ev.sessions {
                self.sessions.insert(s.session_id.as_str().to_owned());
            }
            for m in &ev.messages {
                self.sessions.insert(m.session_id.as_str().to_owned());
                self.messages.insert((
                    m.session_id.as_str().to_owned(),
                    m.message_id.as_str().to_owned(),
                ));
            }
            for a in &ev.actions {
                self.sessions.insert(a.session_id.as_str().to_owned());
                self.actions
                    .insert((a.session_id.as_str().to_owned(), a.action_id.clone()));
            }
        }
    }
}

pub(crate) struct FlushOutcome {
    pub report: IngestCommitReport,
    pub needs_final_purge: bool,
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn flush_events_with_nomem_shrink(
    pool: &StoragePool,
    dialect: JsonlDialect,
    source_id: &SourceId,
    file_identity: &str,
    events: &[EventDelta],
    committed_state: &mut ActiveStreamState,
    now_unix: i64,
    reconcile_full_source: bool,
    intermediate_reconciling_cursor: bool,
    eof_override: Option<(u64, &str)>,
    inject_oom_once: Option<&AtomicBool>,
    hook: &mut dyn IngestCommitHook,
) -> Result<FlushOutcome, RsvuError> {
    let Some(last) = events.last() else {
        return Ok(FlushOutcome {
            report: IngestCommitReport::default(),
            needs_final_purge: intermediate_reconciling_cursor,
        });
    };

    let attempt = try_commit_event_slice(
        pool,
        dialect,
        source_id,
        file_identity,
        events,
        last,
        committed_state,
        now_unix,
        reconcile_full_source,
        intermediate_reconciling_cursor,
        eof_override,
        inject_oom_once,
        hook,
    );

    match attempt {
        Ok((report, next_state)) => {
            *committed_state = next_state;
            Ok(FlushOutcome {
                report,
                needs_final_purge: intermediate_reconciling_cursor,
            })
        }
        Err(RsvuError::SqliteNoMem { .. }) => {
            // `try_commit_event_slice` has already returned and dropped all failed-attempt allocations.
            let _ = release_reclaimable_memory(4 * 1024 * 1024);
            if events.len() > 1 {
                let mid = events.len() / 2;
                let sub_intermediate = intermediate_reconciling_cursor || reconcile_full_source;
                let left = flush_events_with_nomem_shrink(
                    pool,
                    dialect,
                    source_id,
                    file_identity,
                    &events[..mid],
                    committed_state,
                    now_unix,
                    false,
                    sub_intermediate,
                    None,
                    None,
                    hook,
                )?;
                let right = flush_events_with_nomem_shrink(
                    pool,
                    dialect,
                    source_id,
                    file_identity,
                    &events[mid..],
                    committed_state,
                    now_unix,
                    false,
                    sub_intermediate,
                    eof_override,
                    None,
                    hook,
                )?;
                let mut combined = left.report;
                merge_report(&mut combined, right.report);
                return Ok(FlushOutcome {
                    report: combined,
                    needs_final_purge: sub_intermediate,
                });
            }

            let (report, next_state) = try_commit_event_slice(
                pool,
                dialect,
                source_id,
                file_identity,
                events,
                last,
                committed_state,
                now_unix,
                reconcile_full_source,
                intermediate_reconciling_cursor,
                eof_override,
                None,
                hook,
            )?;
            *committed_state = next_state;
            Ok(FlushOutcome {
                report,
                needs_final_purge: intermediate_reconciling_cursor,
            })
        }
        Err(err) => Err(err),
    }
}

#[allow(clippy::too_many_arguments)]
fn try_commit_event_slice(
    pool: &StoragePool,
    dialect: JsonlDialect,
    source_id: &SourceId,
    file_identity: &str,
    events: &[EventDelta],
    last: &EventDelta,
    committed_state: &ActiveStreamState,
    now_unix: i64,
    reconcile_full_source: bool,
    intermediate_reconciling_cursor: bool,
    eof_override: Option<(u64, &str)>,
    inject_oom_once: Option<&AtomicBool>,
    hook: &mut dyn IngestCommitHook,
) -> Result<(IngestCommitReport, ActiveStreamState), RsvuError> {
    let mut sessions = Vec::new();
    let mut messages = Vec::new();
    let mut actions = Vec::new();
    let mut action_exits = Vec::new();

    let mut candidate_state = committed_state.clone();
    for ev in events {
        sessions.extend(ev.sessions.iter().cloned());
        messages.extend(ev.messages.iter().cloned());
        actions.extend(ev.actions.iter().cloned());
        for upd in &ev.action_exits {
            if let Some(existing_act) = actions
                .iter_mut()
                .find(|a| a.session_id == upd.session_id && a.action_id == upd.action_id)
            {
                existing_act.exit_code = Some(upd.exit_code);
            } else {
                action_exits.push(upd.clone());
            }
        }
        for sd in &ev.state_deltas {
            candidate_state.apply_state_delta(sd);
        }
    }

    let snap = candidate_state.snapshot(intermediate_reconciling_cursor);
    let pv = dialect.parser_version;
    let cursor = if intermediate_reconciling_cursor {
        build_cursor(
            file_identity,
            0,
            RECONCILING_FINGERPRINT.to_owned(),
            pv,
            &snap,
        )?
    } else if let Some((eof_off, eof_hash)) = eof_override {
        build_cursor(file_identity, eof_off, eof_hash.to_owned(), pv, &snap)?
    } else {
        build_cursor(
            file_identity,
            last.end_offset,
            last.end_hash_hex.clone(),
            pv,
            &snap,
        )?
    };
    drop(snap);

    let simulated_oom =
        inject_oom_once.is_some_and(|flag| events.len() > 1 && flag.swap(false, Ordering::SeqCst));
    if simulated_oom {
        return Err(RsvuError::SqliteNoMem {
            committed_items: 0,
            remaining_items: messages.len(),
            retries: 0,
        });
    }

    let report = hook.commit_batch(
        pool,
        dialect.host,
        source_id,
        &SourceBatch {
            sessions: &sessions,
            messages: &messages,
            actions: &actions,
            action_exit_updates: &action_exits,
            new_cursor: &cursor,
            now_unix,
            reconcile_full_source,
        },
    )?;
    Ok((report, candidate_state))
}

pub(crate) fn build_cursor(
    file_identity: &str,
    offset: u64,
    fingerprint: String,
    parser_version: u32,
    state: &PersistedIngestState,
) -> Result<SourceCursor, RsvuError> {
    let encoded_state = serde_json::to_string(state).map_err(|e| RsvuError::Storage {
        category: "cursor_encode",
        detail: e.to_string(),
    })?;
    Ok(SourceCursor {
        file_identity: file_identity.to_owned(),
        byte_offset: ByteOffset::new(offset),
        fingerprint,
        parser_version,
        db_cursor: Some(encoded_state),
    })
}

pub(crate) fn merge_report(total: &mut IngestCommitReport, add: IngestCommitReport) {
    total.messages_upserted += add.messages_upserted;
    total.messages_unchanged += add.messages_unchanged;
    total.messages_deleted += add.messages_deleted;
    total.actions_upserted += add.actions_upserted;
    total.scopes_version_bumped += add.scopes_version_bumped;
}

pub(crate) fn hash_prefix(
    file: &mut std::fs::File,
    len: u64,
) -> Result<(String, sha2::Sha256), RsvuError> {
    use sha2::Digest;
    use std::io::{Read, Seek, SeekFrom};
    file.seek(SeekFrom::Start(0))
        .map_err(|e| RsvuError::Storage {
            category: "jsonl_seek",
            detail: e.kind().to_string(),
        })?;
    let mut hasher = sha2::Sha256::new();
    let mut remaining = len;
    let mut buf = [0_u8; 32 * 1024];
    while remaining > 0 {
        let to_read = usize::try_from(remaining.min(buf.len() as u64)).unwrap_or(buf.len());
        let n = file
            .read(&mut buf[..to_read])
            .map_err(|e| RsvuError::Storage {
                category: "jsonl_prefix_read",
                detail: e.kind().to_string(),
            })?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
        remaining = remaining.saturating_sub(n as u64);
    }
    let hex = crate::codex_parser::hex_digest(hasher.clone());
    Ok((hex, hasher))
}

pub(crate) fn compute_file_identity(path: &std::path::Path, meta: &std::fs::Metadata) -> String {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let _ = path;
        format!("unix:{}:{}", meta.dev(), meta.ino())
    }
    #[cfg(not(unix))]
    {
        use sha2::Digest;
        let _ = meta;
        let mut h = sha2::Sha256::new();
        h.update(path.as_os_str().to_string_lossy().as_bytes());
        format!("path:{}", crate::codex_parser::hex_digest(h))
    }
}

pub(crate) fn trim_ascii_line(bytes: &[u8]) -> &[u8] {
    let mut end = bytes.len();
    while end > 0 && matches!(bytes[end - 1], b'\n' | b'\r' | b' ' | b'\t') {
        end -= 1;
    }
    let mut start = 0;
    while start < end && matches!(bytes[start], b' ' | b'\t') {
        start += 1;
    }
    &bytes[start..end]
}
