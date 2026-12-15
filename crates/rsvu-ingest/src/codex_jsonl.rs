//! Streaming `ByteOffset` incremental reader and crash-safe reconciler for Codex JSONL files.

use sha2::{Digest, Sha256};
use std::collections::HashSet;
use std::fs::{self, File};
use std::io::{BufRead, BufReader, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicBool;

use rsvu_core::{ByteOffset, ResolvedScope, RsvuError, SourceId, resolve_scope};
use rsvu_storage::{
    IngestCommitReport, SourceBatch, StoragePool, commit_source_batch, load_source_cursor,
    purge_source_rows_except,
};

use crate::codex_batch::{
    CODEX_HOST, CODEX_PARSER_VERSION as BATCH_PARSER_VERSION, RECONCILING_FINGERPRINT,
    build_cursor, compute_file_identity, flush_events_with_nomem_shrink, hash_prefix, merge_report,
    trim_ascii_line,
};
use crate::codex_parser::{hex_digest, parse_codex_line};
use crate::codex_stage::{EventDelta, StageContext, apply_parsed_event};
use crate::codex_state::{ActiveStreamState, parse_validated_snapshot, restore_active_state};
use crate::{ExclusionDecision, ExclusionPolicy, Redactor};

/// Current Codex JSONL parser schema version; bumping triggers automatic full reconciliation.
pub const CODEX_PARSER_VERSION: u32 = BATCH_PARSER_VERSION;

/// Fault-injection hook used by integration tests to simulate crashes or transient OOMs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum IngestFaultHook {
    /// Normal uninterrupted execution.
    #[default]
    None,
    /// Abort immediately after flushing the first intermediate batch of a full reconciliation.
    AbortAfterFirstReconcileBatch,
    /// Abort immediately after all reconciliation batches are staged, before `purge_source_rows_except`.
    AbortBeforeReconcilePurge,
    /// Simulate a single `SQLITE_NOMEM` on the first multi-event flush to exercise recursive halving.
    InjectSingleBatchNoMemOnce,
}

/// Runtime tuning options for [`ingest_codex_jsonl_file_with_options`].
#[derive(Debug, Clone)]
pub struct IngestOptions {
    /// Maximum complete messages staged before flushing an atomic transaction batch.
    pub batch_size: usize,
    /// Optional explicit workspace directory associated with `default_scope` for cwd-less sessions.
    pub default_workdir: Option<PathBuf>,
    /// Optional `(logical_prefix, physical_prefix)` remap applied to record `cwd` before scope resolution.
    pub path_prefix_remap: Option<(PathBuf, PathBuf)>,
    /// Crash/OOM simulation hook (defaults to [`IngestFaultHook::None`]).
    pub fault_hook: IngestFaultHook,
}

impl Default for IngestOptions {
    fn default() -> Self {
        Self {
            batch_size: 256,
            default_workdir: None,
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
        let prev_cursor = pool.with_reader(|r| load_source_cursor(r, CODEX_HOST, source_id))?;
        if prev_cursor.is_some() {
            let excluded_state =
                ActiveStreamState::excluded_source(default_scope, exclusion.policy_fingerprint())?;
            let cleared_cursor = build_cursor(
                "excluded-source",
                0,
                "__excluded__".to_owned(),
                &excluded_state.snapshot(false),
            )?;
            let empty_sessions = HashSet::new();
            let empty_pairs = HashSet::new();
            let (deleted, bumped) = pool.with_writer(|w| {
                purge_source_rows_except(
                    w,
                    CODEX_HOST,
                    source_id,
                    &empty_sessions,
                    &empty_pairs,
                    &empty_pairs,
                    &cleared_cursor,
                    now_unix,
                )
            })?;
            return Ok(FileIngestOutcome {
                excluded: true,
                reconciled: true,
                committed_offset: ByteOffset::new(0),
                pending_incomplete_bytes: 0,
                commit: IngestCommitReport {
                    messages_deleted: deleted,
                    scopes_version_bumped: bumped,
                    ..IngestCommitReport::default()
                },
            });
        }
        return Ok(FileIngestOutcome {
            excluded: true,
            reconciled: false,
            committed_offset: ByteOffset::new(0),
            pending_incomplete_bytes: 0,
            commit: IngestCommitReport::default(),
        });
    }

    let (default_workdir_opt, default_excluded) = match opts.default_workdir.as_deref() {
        Some(wd) => {
            if !wd.is_absolute()
                || matches!(
                    exclusion.evaluate(Path::new(""), Some(wd)),
                    ExclusionDecision::Excluded { .. }
                )
            {
                (None, true)
            } else {
                match resolve_scope(wd) {
                    Ok(resolved) if resolved == *default_scope => (Some(wd.to_path_buf()), false),
                    _ => (None, true),
                }
            }
        }
        None => (None, false),
    };

    let meta = fs::metadata(jsonl_path).map_err(|e| RsvuError::Storage {
        category: "jsonl_stat",
        detail: e.kind().to_string(),
    })?;
    let file_len = meta.len();
    let file_identity = compute_file_identity(jsonl_path, &meta);

    let prev_cursor = pool.with_reader(|r| load_source_cursor(r, CODEX_HOST, source_id))?;

    let mut file = File::open(jsonl_path).map_err(|e| RsvuError::Storage {
        category: "jsonl_open",
        detail: e.kind().to_string(),
    })?;

    let stage_ctx = StageContext {
        default_scope,
        default_workdir: default_workdir_opt.as_deref(),
        default_excluded,
        exclusion,
        redactor,
        now_unix,
        path_prefix_remap: opts.path_prefix_remap.as_ref(),
    };

    if let Some(prev) = &prev_cursor {
        let persisted_opt = prev.db_cursor.as_deref().and_then(parse_validated_snapshot);
        // Validate snapshot structure AND domain Newtypes before accepting EOF fast-return or incremental continuation.
        if let Some(persisted) = persisted_opt
            && !persisted.reconciling
            && prev.fingerprint != RECONCILING_FINGERPRINT
            && prev.file_identity == file_identity
            && prev.parser_version == CODEX_PARSER_VERSION
            && file_len >= prev.byte_offset.as_u64()
            && let Ok(active_state) = restore_active_state(
                persisted,
                default_scope,
                default_workdir_opt.as_deref(),
                default_excluded,
                exclusion,
            )
        {
            let prev_pos = prev.byte_offset.as_u64();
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

    let fresh_state = ActiveStreamState::fresh(
        default_scope,
        default_workdir_opt.as_deref(),
        default_excluded,
        exclusion.policy_fingerprint(),
    )?;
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
    let max_events_per_batch = batch_limit.saturating_mul(4);
    let mut pending_events: Vec<EventDelta> = Vec::with_capacity(batch_limit.min(256));
    let mut staged_msgs = 0_usize;
    let mut committed_state = state.clone();
    let mut tracker = reconcile_full_source.then(ReconcileTracker::new);
    let mut total_commit = IngestCommitReport::default();
    let mut needs_final_purge = false;
    let oom_flag = AtomicBool::new(opts.fault_hook == IngestFaultHook::InjectSingleBatchNoMemOnce);
    let oom_hook =
        (opts.fault_hook == IngestFaultHook::InjectSingleBatchNoMemOnce).then_some(&oom_flag);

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
        if delta.message.is_some() {
            staged_msgs += 1;
        }
        pending_events.push(delta);

        if staged_msgs >= batch_limit || pending_events.len() >= max_events_per_batch {
            if let Some(tr) = tracker.as_mut() {
                tr.record_slice(&pending_events);
            }
            let out = flush_events_with_nomem_shrink(
                pool,
                source_id,
                file_identity,
                &pending_events,
                &mut committed_state,
                ctx.now_unix,
                false,
                reconcile_full_source,
                None,
                oom_hook,
            )?;
            merge_report(&mut total_commit, out.report);
            needs_final_purge |= reconcile_full_source;
            pending_events.clear();
            staged_msgs = 0;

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
            &mut committed_state,
            ctx.now_unix,
            single_shot_reconcile,
            reconcile_full_source && !single_shot_reconcile,
            Some((cursor_pos, &final_hash_hex)),
            oom_hook,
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
