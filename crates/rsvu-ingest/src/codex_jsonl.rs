//! Streaming `ByteOffset` incremental reader and crash-safe reconciler for Codex JSONL files.

use sha2::{Digest, Sha256};
use std::collections::HashSet;
use std::fs::{self, File};
use std::io::{BufRead, BufReader, Seek, SeekFrom};
use std::path::{Path, PathBuf};

use rsvu_core::{ByteOffset, RepoId, ResolvedScope, RsvuError, SessionId, SourceId, WorktreeId};
use rsvu_storage::{
    IngestCommitReport, PersistedIngestState, SourceBatch, StoragePool, commit_source_batch,
    load_source_cursor, load_source_resume_state, purge_source_rows_except,
};

use crate::codex_batch::{
    CODEX_HOST, CODEX_PARSER_VERSION as BATCH_PARSER_VERSION, RECONCILING_FINGERPRINT,
    build_cursor, compute_file_identity, flush_events_with_nomem_shrink, hash_prefix, merge_report,
    trim_ascii_line,
};
use crate::codex_parser::{hex_digest, parse_codex_line};
use crate::codex_stage::{ActiveStreamState, EventDelta, StageContext, apply_parsed_event};
use crate::{ExclusionDecision, ExclusionPolicy, Redactor};

/// Current Codex JSONL parser schema version; bumping triggers automatic source reconciliation.
pub const CODEX_PARSER_VERSION: u32 = BATCH_PARSER_VERSION;

/// Fault-injection hook used by integration tests to simulate crashes during multi-batch reconciliation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum IngestFaultHook {
    /// Normal uninterrupted execution.
    #[default]
    None,
    /// Abort immediately after flushing the first intermediate batch of a full reconciliation.
    AbortAfterFirstReconcileBatch,
    /// Abort immediately after all reconciliation batches are staged, before `purge_source_rows_except`.
    AbortBeforeReconcilePurge,
}

/// Runtime tuning options for [`ingest_codex_jsonl_file_with_options`].
#[derive(Debug, Clone)]
pub struct IngestOptions {
    /// Maximum complete messages staged before flushing an atomic transaction batch.
    pub batch_size: usize,
    /// Optional `(logical_prefix, physical_prefix)` remap applied to record `cwd` before scope resolution.
    pub path_prefix_remap: Option<(PathBuf, PathBuf)>,
    /// Crash-simulation hook (defaults to [`IngestFaultHook::None`]).
    pub fault_hook: IngestFaultHook,
}

impl Default for IngestOptions {
    fn default() -> Self {
        Self {
            batch_size: 256,
            path_prefix_remap: None,
            fault_hook: IngestFaultHook::None,
        }
    }
}

/// Summary of a single Codex JSONL file ingestion pass.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileIngestOutcome {
    /// True if skipped by `ExclusionPolicy` before persistence.
    pub excluded: bool,
    /// True if file truncation, replacement, edit, or parser upgrade triggered full reconciliation.
    pub reconciled: bool,
    /// Final durably committed complete-line byte offset.
    pub committed_offset: ByteOffset,
    /// Trailing incomplete bytes left for the next append pass.
    pub pending_incomplete_bytes: usize,
    /// Row mutation and version-bump statistics.
    pub commit: IngestCommitReport,
}

struct ReconcileTracker {
    sessions: HashSet<String>,
    messages: HashSet<(String, String)>,
    actions: HashSet<(String, String)>,
}

impl ReconcileTracker {
    fn new() -> Self {
        Self {
            sessions: HashSet::new(),
            messages: HashSet::new(),
            actions: HashSet::new(),
        }
    }

    fn record_slice(&mut self, events: &[EventDelta]) {
        for ev in events {
            if let Some(s) = &ev.session {
                self.sessions.insert(s.session_id.as_str().to_owned());
            }
            if let Some(m) = &ev.message {
                self.sessions.insert(m.session_id.as_str().to_owned());
                self.messages.insert((
                    m.session_id.as_str().to_owned(),
                    m.message_id.as_str().to_owned(),
                ));
            }
            if let Some(a) = &ev.action {
                self.sessions.insert(a.session_id.as_str().to_owned());
                self.actions
                    .insert((a.session_id.as_str().to_owned(), a.action_id.clone()));
            }
        }
    }
}

/// Incrementally ingests or reconciles a Codex JSONL file into `pool` with default options.
pub fn ingest_codex_jsonl_file(
    pool: &StoragePool,
    jsonl_path: &Path,
    source_id: &SourceId,
    default_scope: &ResolvedScope,
    exclusion: &ExclusionPolicy,
    redactor: &Redactor,
    now_unix: i64,
) -> Result<FileIngestOutcome, RsvuError> {
    ingest_codex_jsonl_file_with_options(
        pool,
        jsonl_path,
        source_id,
        default_scope,
        exclusion,
        redactor,
        now_unix,
        &IngestOptions::default(),
    )
}

/// Incrementally ingests or reconciles a Codex JSONL file with custom batch, remap, and test options.
#[allow(clippy::too_many_arguments)]
pub fn ingest_codex_jsonl_file_with_options(
    pool: &StoragePool,
    jsonl_path: &Path,
    source_id: &SourceId,
    default_scope: &ResolvedScope,
    exclusion: &ExclusionPolicy,
    redactor: &Redactor,
    now_unix: i64,
    opts: &IngestOptions,
) -> Result<FileIngestOutcome, RsvuError> {
    if matches!(
        exclusion.evaluate(jsonl_path, None),
        ExclusionDecision::Excluded { .. }
    ) {
        return Ok(FileIngestOutcome {
            excluded: true,
            reconciled: false,
            committed_offset: ByteOffset::new(0),
            pending_incomplete_bytes: 0,
            commit: IngestCommitReport::default(),
        });
    }

    let meta = fs::metadata(jsonl_path).map_err(|e| RsvuError::Storage {
        category: "jsonl_stat",
        detail: e.kind().to_string(),
    })?;
    let file_len = meta.len();
    let file_identity = compute_file_identity(jsonl_path, &meta);

    let (prev_cursor, fallback_resume) = pool.with_reader(|r| {
        let cur = load_source_cursor(r, CODEX_HOST, source_id)?;
        let res = load_source_resume_state(r, CODEX_HOST, source_id)?;
        Ok((cur, res))
    })?;

    let mut file = File::open(jsonl_path).map_err(|e| RsvuError::Storage {
        category: "jsonl_open",
        detail: e.kind().to_string(),
    })?;

    let stage_ctx = StageContext {
        default_scope,
        exclusion,
        redactor,
        now_unix,
        path_prefix_remap: opts.path_prefix_remap.as_ref(),
    };

    if let Some(prev) = &prev_cursor {
        let persisted_state: Option<PersistedIngestState> = prev
            .db_cursor
            .as_deref()
            .and_then(|raw| serde_json::from_str(raw).ok());
        let was_reconciling = persisted_state.as_ref().is_some_and(|s| s.reconciling)
            || prev.fingerprint == RECONCILING_FINGERPRINT;

        let prev_pos = prev.byte_offset.as_u64();
        if !was_reconciling
            && prev.file_identity == file_identity
            && prev.parser_version == CODEX_PARSER_VERSION
            && file_len >= prev_pos
        {
            let (prefix_hash, hasher_at_cursor) = hash_prefix(&mut file, prev_pos)?;
            if prefix_hash == prev.fingerprint {
                if file_len == prev_pos {
                    return Ok(FileIngestOutcome {
                        excluded: false,
                        reconciled: false,
                        committed_offset: prev.byte_offset,
                        pending_incomplete_bytes: 0,
                        commit: IngestCommitReport::default(),
                    });
                }
                let active_state =
                    restore_active_state(persisted_state, fallback_resume, default_scope)?;
                return ingest_from_offset(
                    pool,
                    &mut file,
                    source_id,
                    &file_identity,
                    prev_pos,
                    hasher_at_cursor,
                    active_state,
                    &stage_ctx,
                    opts,
                    false,
                );
            }
        }
    }

    let fresh_state = ActiveStreamState {
        session_id: SessionId::parse("codex-default")?,
        scope: default_scope.clone(),
        turn_seq: 0,
        excluded: false,
    };
    ingest_from_offset(
        pool,
        &mut file,
        source_id,
        &file_identity,
        0,
        Sha256::new(),
        fresh_state,
        &stage_ctx,
        opts,
        prev_cursor.is_some(),
    )
}

fn restore_active_state(
    persisted: Option<PersistedIngestState>,
    fallback: Option<rsvu_storage::SourceResumeState>,
    default_scope: &ResolvedScope,
) -> Result<ActiveStreamState, RsvuError> {
    if let Some(p) = persisted {
        return Ok(ActiveStreamState {
            session_id: SessionId::parse(&p.active_session_id)?,
            scope: ResolvedScope {
                repo_id: RepoId::parse(&p.active_repo_id)?,
                worktree_id: WorktreeId::parse(&p.active_worktree_id)?,
                subpath: p.active_subpath,
                is_git: p.active_is_git,
            },
            turn_seq: p.active_turn_seq,
            excluded: p.active_excluded,
        });
    }
    if let Some(res) = fallback {
        return Ok(ActiveStreamState {
            session_id: res.session_id,
            scope: ResolvedScope {
                repo_id: res.repo_id,
                worktree_id: res.worktree_id,
                subpath: res.subpath,
                is_git: true,
            },
            turn_seq: res.last_turn_seq,
            excluded: false,
        });
    }
    Ok(ActiveStreamState {
        session_id: SessionId::parse("codex-default")?,
        scope: default_scope.clone(),
        turn_seq: 0,
        excluded: false,
    })
}

#[allow(clippy::too_many_arguments)]
fn ingest_from_offset(
    pool: &StoragePool,
    file: &mut File,
    source_id: &SourceId,
    file_identity: &str,
    start_offset: u64,
    mut running_hasher: Sha256,
    mut state: ActiveStreamState,
    ctx: &StageContext<'_>,
    opts: &IngestOptions,
    reconcile_full_source: bool,
) -> Result<FileIngestOutcome, RsvuError> {
    file.seek(SeekFrom::Start(start_offset))
        .map_err(|e| RsvuError::Storage {
            category: "jsonl_seek",
            detail: e.kind().to_string(),
        })?;

    let mut reader = BufReader::with_capacity(64 * 1024, file);
    let mut raw_line = Vec::with_capacity(4096);
    let mut cursor_pos = start_offset;
    let mut pending_incomplete_bytes = 0_usize;

    let batch_limit = opts.batch_size.max(1);
    let mut pending_events: Vec<EventDelta> = Vec::with_capacity(batch_limit.min(256));
    let mut tracker = reconcile_full_source.then(ReconcileTracker::new);
    let mut total_commit = IngestCommitReport::default();
    let mut needs_final_purge = false;

    loop {
        raw_line.clear();
        let n = reader
            .read_until(b'\n', &mut raw_line)
            .map_err(|e| RsvuError::Storage {
                category: "jsonl_read",
                detail: e.kind().to_string(),
            })?;
        if n == 0 {
            break;
        }
        if raw_line.last().copied() != Some(b'\n') {
            pending_incomplete_bytes = n;
            break;
        }

        let line_offset = cursor_pos;
        let line_len = n as u64;
        running_hasher.update(&raw_line);
        cursor_pos += line_len;

        let trimmed = trim_ascii_line(&raw_line);
        if trimmed.is_empty() {
            continue;
        }

        let ev = parse_codex_line(trimmed, line_offset, ctx.now_unix)?;
        let delta = apply_parsed_event(
            ev,
            line_offset,
            line_len,
            cursor_pos,
            hex_digest(running_hasher.clone()),
            ctx,
            &mut state,
        )?;
        pending_events.push(delta);

        let staged_msgs = pending_events
            .iter()
            .filter(|e| e.message.is_some())
            .count();
        if staged_msgs >= batch_limit {
            if let Some(tr) = tracker.as_mut() {
                tr.record_slice(&pending_events);
            }
            let out = flush_events_with_nomem_shrink(
                pool,
                source_id,
                file_identity,
                &pending_events,
                ctx.now_unix,
                false,
                reconcile_full_source,
            )?;
            merge_report(&mut total_commit, out.report);
            needs_final_purge |= reconcile_full_source;
            pending_events.clear();

            if reconcile_full_source
                && opts.fault_hook == IngestFaultHook::AbortAfterFirstReconcileBatch
            {
                return Err(RsvuError::Cancelled);
            }
        }
    }

    let final_hash_hex = hex_digest(running_hasher);
    let final_snapshot = state.snapshot(false);
    let single_shot_reconcile = reconcile_full_source && !needs_final_purge;

    if let Some(tr) = tracker.as_mut() {
        tr.record_slice(&pending_events);
    }

    if !pending_events.is_empty() {
        let out = flush_events_with_nomem_shrink(
            pool,
            source_id,
            file_identity,
            &pending_events,
            ctx.now_unix,
            single_shot_reconcile,
            reconcile_full_source && !single_shot_reconcile,
        )?;
        merge_report(&mut total_commit, out.report);
        needs_final_purge |= out.needs_final_purge;
    } else if !reconcile_full_source || single_shot_reconcile {
        let cur = build_cursor(
            file_identity,
            cursor_pos,
            final_hash_hex.clone(),
            &final_snapshot,
        )?;
        let r = pool.with_writer(|w| {
            commit_source_batch(
                w,
                CODEX_HOST,
                source_id,
                &SourceBatch {
                    sessions: &[],
                    messages: &[],
                    actions: &[],
                    action_exit_updates: &[],
                    new_cursor: &cur,
                    now_unix: ctx.now_unix,
                    reconcile_full_source: single_shot_reconcile,
                },
            )
        })?;
        merge_report(&mut total_commit, r);
    }

    if needs_final_purge && let Some(tr) = tracker {
        if opts.fault_hook == IngestFaultHook::AbortBeforeReconcilePurge {
            return Err(RsvuError::Cancelled);
        }
        let final_cursor =
            build_cursor(file_identity, cursor_pos, final_hash_hex, &final_snapshot)?;
        let (deleted, bumped) = pool.with_writer(|w| {
            purge_source_rows_except(
                w,
                CODEX_HOST,
                source_id,
                &tr.sessions,
                &tr.messages,
                &tr.actions,
                &final_cursor,
                ctx.now_unix,
            )
        })?;
        total_commit.messages_deleted += deleted;
        total_commit.scopes_version_bumped += bumped;
    }

    Ok(FileIngestOutcome {
        excluded: false,
        reconciled: reconcile_full_source,
        committed_offset: ByteOffset::new(cursor_pos),
        pending_incomplete_bytes,
        commit: total_commit,
    })
}
