//! Host-agnostic `ByteOffset` streaming JSONL reader, half-line protector, and prefix reconciler.

use sha2::{Digest, Sha256};
use std::collections::HashSet;
use std::fs::{self, File};
use std::io::{BufRead, BufReader, Seek, SeekFrom};
use std::path::Path;
use std::sync::atomic::AtomicBool;

use rsvu_core::{ByteOffset, ResolvedScope, RsvuError, SourceId, resolve_scope};
use rsvu_storage::{IngestCommitReport, SourceBatch, StoragePool, load_source_cursor};

use crate::codex_batch::{
    IngestCommitHook, JsonlDialect, RECONCILING_FINGERPRINT, ReconcileTracker, build_cursor,
    compute_file_identity, flush_events_with_nomem_shrink, hash_prefix, merge_report,
    trim_ascii_line,
};
use crate::codex_jsonl::{FileIngestOutcome, IngestFaultHook, IngestOptions};
use crate::codex_parser::hex_digest;
use crate::codex_stage::{EventDelta, StageContext, apply_parsed_line_events};
use crate::codex_state::{ActiveStreamState, parse_validated_snapshot, restore_active_state};
use crate::{ExclusionDecision, ExclusionPolicy, Redactor};

#[allow(clippy::too_many_arguments)]
pub(crate) fn ingest_jsonl_file_with_dialect(
    pool: &StoragePool,
    dialect: JsonlDialect,
    jsonl_path: &Path,
    source_id: &SourceId,
    default_scope: &ResolvedScope,
    exclusion: &ExclusionPolicy,
    redactor: &Redactor,
    now_unix: i64,
    opts: &IngestOptions,
    hook: &mut dyn IngestCommitHook,
) -> Result<FileIngestOutcome, RsvuError> {
    if exclusion
        .evaluate_source_identity(dialect.host, None)
        .is_some()
        || matches!(
            exclusion.evaluate(jsonl_path, None),
            ExclusionDecision::Excluded { .. }
        )
    {
        let prev_cursor = pool.with_reader(|r| load_source_cursor(r, dialect.host, source_id))?;
        if prev_cursor.is_some() {
            let excluded_state =
                ActiveStreamState::excluded_source(default_scope, exclusion.policy_fingerprint())?;
            let cleared_cursor = build_cursor(
                "excluded-source",
                0,
                "__excluded__".to_owned(),
                dialect.parser_version,
                &excluded_state.snapshot(false),
            )?;
            let empty_sessions = HashSet::new();
            let empty_pairs = HashSet::new();
            let (deleted, bumped) = hook.purge_except(
                pool,
                dialect.host,
                source_id,
                &empty_sessions,
                &empty_pairs,
                &empty_pairs,
                &cleared_cursor,
                now_unix,
            )?;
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

    let prev_cursor = pool.with_reader(|r| load_source_cursor(r, dialect.host, source_id))?;

    let mut file = File::open(jsonl_path).map_err(|e| RsvuError::Storage {
        category: "jsonl_open",
        detail: e.kind().to_string(),
    })?;

    let stage_ctx = StageContext {
        host: dialect.host,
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
        if let Some(persisted) = persisted_opt
            && !persisted.reconciling
            && prev.fingerprint != RECONCILING_FINGERPRINT
            && prev.file_identity == file_identity
            && prev.parser_version == dialect.parser_version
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
                    dialect,
                    &mut file,
                    source_id,
                    &file_identity,
                    prev_pos,
                    hasher_at_cursor,
                    active_state,
                    &stage_ctx,
                    opts,
                    false,
                    hook,
                );
            }
        }
    }

    let fresh_state = ActiveStreamState::fresh(
        default_scope,
        default_workdir_opt.as_deref(),
        default_excluded,
        exclusion.policy_fingerprint(),
        opts.default_session_id.as_ref(),
    )?;
    ingest_from_offset(
        pool,
        dialect,
        &mut file,
        source_id,
        &file_identity,
        0,
        Sha256::new(),
        fresh_state,
        &stage_ctx,
        opts,
        prev_cursor.is_some(),
        hook,
    )
}

#[allow(clippy::too_many_arguments)]
fn ingest_from_offset(
    pool: &StoragePool,
    dialect: JsonlDialect,
    file: &mut File,
    source_id: &SourceId,
    file_identity: &str,
    start_offset: u64,
    mut running_hasher: Sha256,
    mut state: ActiveStreamState,
    ctx: &StageContext<'_>,
    opts: &IngestOptions,
    reconcile_full_source: bool,
    hook: &mut dyn IngestCommitHook,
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
    let max_batch_bytes = opts.max_batch_bytes.max(1);
    let max_events_per_batch = batch_limit.saturating_mul(4);
    let mut pending_events: Vec<EventDelta> = Vec::with_capacity(batch_limit.min(256));
    let mut staged_msgs = 0_usize;
    let mut staged_bytes = 0_usize;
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

        let evs = (dialect.parse_line)(trimmed, line_offset, ctx.now_unix)?;
        let delta = apply_parsed_line_events(
            evs,
            line_offset,
            line_len,
            cursor_pos,
            hex_digest(running_hasher.clone()),
            ctx,
            &mut state,
        )?;
        staged_msgs += delta.messages.len();
        staged_bytes = staged_bytes.saturating_add(n);
        pending_events.push(delta);

        if staged_msgs >= batch_limit
            || staged_bytes >= max_batch_bytes
            || pending_events.len() >= max_events_per_batch
        {
            if let Some(tr) = tracker.as_mut() {
                tr.record_slice(&pending_events);
            }
            let out = flush_events_with_nomem_shrink(
                pool,
                dialect,
                source_id,
                file_identity,
                &pending_events,
                &mut committed_state,
                ctx.now_unix,
                false,
                reconcile_full_source,
                None,
                oom_hook,
                hook,
            )?;
            merge_report(&mut total_commit, out.report);
            needs_final_purge |= reconcile_full_source;
            pending_events.clear();
            staged_msgs = 0;
            staged_bytes = 0;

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
            dialect,
            source_id,
            file_identity,
            &pending_events,
            &mut committed_state,
            ctx.now_unix,
            single_shot_reconcile,
            reconcile_full_source && !single_shot_reconcile,
            Some((cursor_pos, &final_hash_hex)),
            oom_hook,
            hook,
        )?;
        merge_report(&mut total_commit, out.report);
        needs_final_purge |= out.needs_final_purge;
    } else if !reconcile_full_source || single_shot_reconcile {
        let cur = build_cursor(
            file_identity,
            cursor_pos,
            final_hash_hex.clone(),
            dialect.parser_version,
            &final_snapshot,
        )?;
        let r = hook.commit_batch(
            pool,
            dialect.host,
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
        )?;
        merge_report(&mut total_commit, r);
    }

    if needs_final_purge && let Some(tr) = tracker {
        if opts.fault_hook == IngestFaultHook::AbortBeforeReconcilePurge {
            return Err(RsvuError::Cancelled);
        }
        let final_cursor = build_cursor(
            file_identity,
            cursor_pos,
            final_hash_hex,
            dialect.parser_version,
            &final_snapshot,
        )?;
        let (deleted, bumped) = hook.purge_except(
            pool,
            dialect.host,
            source_id,
            &tr.sessions,
            &tr.messages,
            &tr.actions,
            &final_cursor,
            ctx.now_unix,
        )?;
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
