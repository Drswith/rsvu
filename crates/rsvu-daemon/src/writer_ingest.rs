//! Multi-host incremental ingestion execution inside the single writer thread (`DRS-215`).

use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use rsvu_core::{RsvuError, SessionId, SourceId, resolve_scope};
use rsvu_experience::{
    WindowBudget, ingest_claude_code_file_and_extract, ingest_codex_file_and_extract,
    ingest_cursor_jsonl_file_and_extract, ingest_cursor_sqlite_and_extract,
    ingest_opencode_jsonl_file_and_extract, ingest_opencode_sqlite_and_extract,
    purge_host_source_prefix_sessions,
};
use rsvu_ingest::{
    CURSOR_HOST, CursorIngestOptions, ExclusionPolicy, IngestOptions, OpencodeIngestOptions,
    Redactor,
};
use rsvu_storage::{ExternalSyncOutcome, StoragePool};

use crate::config::{SanitizedLogRecord, SanitizedLogSink};
use crate::daemon_scope::{
    load_covered_cursor_sqlite_sessions, migrate_legacy_dir_source_id_if_needed,
    probe_and_resolve_daemon_jsonl_scope,
};
use crate::external_poll::{CompletedDbStamps, CompletedJsonlStamps};
use crate::writer_queue::IngestJob;

#[allow(clippy::too_many_arguments)]
pub(crate) fn execute_ingest_job(
    pool: &StoragePool,
    job: &IngestJob,
    exclusion: &ExclusionPolicy,
    redactor: &Redactor,
    max_batch_bytes: usize,
    completed_db_stamps: &CompletedDbStamps,
    completed_jsonl_stamps: &CompletedJsonlStamps,
    logs: &SanitizedLogSink,
) -> Result<(usize, u64), RsvuError> {
    if !matches!(
        job.host.as_str(),
        "codex" | "cursor" | "claude-code" | "opencode"
    ) {
        return Err(RsvuError::InvalidDomainValue {
            field: "host",
            reason:
                "daemon ingest supports host='codex', 'cursor', 'claude-code', or 'opencode' only"
                    .to_owned(),
        });
    }
    if !job.path.is_file() {
        return Ok((0, 0));
    }
    if std::fs::symlink_metadata(&job.path).is_ok_and(|m| m.file_type().is_symlink()) {
        return Ok((0, 0));
    }

    let source_id = SourceId::parse(&job.source_id)?;
    let now_unix = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_secs()).unwrap_or(i64::MAX));

    if job.host == "cursor" && is_sqlite_file(&job.path) {
        return execute_cursor_sqlite_job(
            pool,
            job,
            &source_id,
            exclusion,
            redactor,
            now_unix,
            max_batch_bytes,
            completed_db_stamps,
            logs,
        );
    }
    if job.host == "opencode" && is_sqlite_file(&job.path) {
        return execute_opencode_sqlite_job(
            pool,
            job,
            &source_id,
            exclusion,
            redactor,
            now_unix,
            max_batch_bytes,
            completed_db_stamps,
            logs,
        );
    }

    let Some((default_scope, workdir, probed_sid)) = probe_and_resolve_daemon_jsonl_scope(
        &job.path,
        job.watch_root.as_deref(),
        &job.host,
        job.path_prefix_remap.as_ref(),
        job.default_workdir.as_deref(),
    ) else {
        return Ok((0, 0));
    };

    if job.host == CURSOR_HOST
        && let Some(ref sid) = probed_sid
    {
        let covered = load_covered_cursor_sqlite_sessions(pool)?;
        if covered.contains(sid) {
            record_jsonl_stamp(completed_jsonl_stamps, job);
            return Ok((0, 0));
        }
    }

    let default_session_id = if job.host == CURSOR_HOST {
        probed_sid.or_else(|| {
            job.path
                .file_stem()
                .and_then(|s| s.to_str())
                .and_then(|s| SessionId::parse(s).ok())
        })
    } else {
        None
    };

    let opts = IngestOptions {
        batch_size: 256,
        max_batch_bytes,
        default_workdir: Some(workdir),
        path_prefix_remap: job.path_prefix_remap.clone(),
        default_session_id,
        ..IngestOptions::default()
    };

    migrate_legacy_dir_source_id_if_needed(
        pool,
        &job.host,
        &job.path,
        job.watch_root.as_deref(),
        &source_id,
    )?;

    // Keep explicit IngestHint default_workdir compatibility when record has no inline cwd.
    let _ = resolve_scope;

    let out = match job.host.as_str() {
        "claude-code" => ingest_claude_code_file_and_extract(
            pool,
            &job.path,
            &source_id,
            &default_scope,
            exclusion,
            redactor,
            now_unix,
            &opts,
            job.extract_mode,
            WindowBudget::default(),
        )?,
        "cursor" => ingest_cursor_jsonl_file_and_extract(
            pool,
            &job.path,
            &source_id,
            &default_scope,
            exclusion,
            redactor,
            now_unix,
            &opts,
            job.extract_mode,
            WindowBudget::default(),
        )?,
        "opencode" => ingest_opencode_jsonl_file_and_extract(
            pool,
            &job.path,
            &source_id,
            &default_scope,
            exclusion,
            redactor,
            now_unix,
            &opts,
            job.extract_mode,
            WindowBudget::default(),
        )?,
        _ => ingest_codex_file_and_extract(
            pool,
            &job.path,
            &source_id,
            &default_scope,
            exclusion,
            redactor,
            now_unix,
            &opts,
            job.extract_mode,
            WindowBudget::default(),
        )?,
    };
    record_jsonl_stamp(completed_jsonl_stamps, job);
    Ok((out.messages_upserted, out.committed_offset.as_u64()))
}

#[allow(clippy::too_many_arguments)]
fn execute_cursor_sqlite_job(
    pool: &StoragePool,
    job: &IngestJob,
    source_id: &SourceId,
    exclusion: &ExclusionPolicy,
    redactor: &Redactor,
    now_unix: i64,
    max_batch_bytes: usize,
    completed_db_stamps: &CompletedDbStamps,
    logs: &SanitizedLogSink,
) -> Result<(usize, u64), RsvuError> {
    if is_completed_db_stamp_current(completed_db_stamps, job) {
        return Ok((0, 0));
    }
    let mut cursor_opts = CursorIngestOptions {
        default_workdir: job.default_workdir.clone(),
        path_prefix_remap: job.path_prefix_remap.clone(),
        ..CursorIngestOptions::default()
    };
    cursor_opts.open_config.max_batch_bytes = max_batch_bytes;
    let rep = ingest_cursor_sqlite_and_extract(
        pool,
        &job.path,
        source_id,
        exclusion,
        redactor,
        now_unix,
        &cursor_opts,
        job.extract_mode,
        WindowBudget::default(),
    )?;
    if matches!(rep.outcome, ExternalSyncOutcome::Deferred(_)) {
        logs.record(SanitizedLogRecord {
            event: "external_sync_deferred",
            count: 1,
            elapsed_us: 0,
            error_code: Some("cursor_sqlite_deferred"),
        });
        return Ok((0, 0));
    }
    record_completed_db_stamp(completed_db_stamps, job);
    let covered = load_covered_cursor_sqlite_sessions(pool)?;
    let purged = if covered.is_empty() {
        0
    } else {
        purge_host_source_prefix_sessions(pool, CURSOR_HOST, "cursor-dir-", &covered)?
    };
    let touched = rep
        .messages_upserted
        .saturating_add(rep.messages_updated)
        .saturating_add(purged);
    Ok((touched, rep.telemetry.batches_committed))
}

#[allow(clippy::too_many_arguments)]
fn execute_opencode_sqlite_job(
    pool: &StoragePool,
    job: &IngestJob,
    source_id: &SourceId,
    exclusion: &ExclusionPolicy,
    redactor: &Redactor,
    now_unix: i64,
    max_batch_bytes: usize,
    completed_db_stamps: &CompletedDbStamps,
    logs: &SanitizedLogSink,
) -> Result<(usize, u64), RsvuError> {
    if is_completed_db_stamp_current(completed_db_stamps, job) {
        return Ok((0, 0));
    }
    let mut oc_opts = OpencodeIngestOptions {
        default_workdir: job.default_workdir.clone(),
        path_prefix_remap: job.path_prefix_remap.clone(),
        ..OpencodeIngestOptions::default()
    };
    oc_opts.open_config.max_batch_bytes = max_batch_bytes;
    let rep = ingest_opencode_sqlite_and_extract(
        pool,
        &job.path,
        source_id,
        exclusion,
        redactor,
        now_unix,
        &oc_opts,
        job.extract_mode,
        WindowBudget::default(),
    )?;
    if matches!(rep.outcome, ExternalSyncOutcome::Deferred(_)) {
        logs.record(SanitizedLogRecord {
            event: "external_sync_deferred",
            count: 1,
            elapsed_us: 0,
            error_code: Some("opencode_sqlite_deferred"),
        });
        return Ok((0, 0));
    }
    record_completed_db_stamp(completed_db_stamps, job);
    Ok((
        rep.messages_upserted.saturating_add(rep.messages_updated),
        rep.telemetry.batches_committed,
    ))
}

fn record_completed_db_stamp(completed_db_stamps: &CompletedDbStamps, job: &IngestJob) {
    let Some(before) = job.sqlite_stamp else {
        return;
    };
    let final_stamp = match crate::external_poll::stat_sqlite_pair(&job.path) {
        Some(after)
            if after.db_len == before.db_len
                && after.db_mtime_ns == before.db_mtime_ns
                && before.wal_len == 0
                && after.wal_len == 0 =>
        {
            after
        }
        _ => before,
    };
    if let Ok(mut guard) = completed_db_stamps.lock() {
        guard.insert(job.path.clone(), final_stamp);
    }
}

fn record_jsonl_stamp(completed_jsonl_stamps: &CompletedJsonlStamps, job: &IngestJob) {
    if let Some(stamp) = job.jsonl_stamp
        && let Ok(mut guard) = completed_jsonl_stamps.lock()
    {
        guard.insert(job.path.clone(), stamp);
    }
}

fn is_completed_db_stamp_current(completed_db_stamps: &CompletedDbStamps, job: &IngestJob) -> bool {
    let Some(cur_stamp) = crate::external_poll::stat_sqlite_pair(&job.path).or(job.sqlite_stamp)
    else {
        return false;
    };
    let Ok(guard) = completed_db_stamps.lock() else {
        return false;
    };
    guard.get(&job.path).is_some_and(|prev| *prev == cur_stamp)
}

fn is_sqlite_file(path: &Path) -> bool {
    use std::io::Read;
    if path
        .extension()
        .and_then(|s| s.to_str())
        .is_some_and(|e| matches!(e, "db" | "sqlite" | "sqlite3" | "vscdb"))
    {
        return true;
    }
    let mut buf = [0_u8; 16];
    std::fs::File::open(path)
        .and_then(|mut f| f.read_exact(&mut buf))
        .is_ok()
        && &buf == b"SQLite format 3\0"
}
