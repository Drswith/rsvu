//! Watcher job construction, symlink-safe directory scan, and queue dispatch helpers (`DRS-215`).

use std::path::{Component, Path, PathBuf};
use std::time::Instant;

use rsvu_experience::IngestExtractMode;
use rsvu_ingest::{
    CURSOR_HOST, MAX_DISCOVERY_DIR_DEPTH, collect_cursor_transcript_files_safe,
    collect_jsonl_files_safe,
};

use crate::coalescer::normalize_watch_path;
use crate::config::{DaemonMetrics, SanitizedLogRecord, SanitizedLogSink, WatchSourceConfig};
use crate::daemon_scope::{derive_dir_source_id, has_symlink_between};
use crate::external_poll::{CompletedJsonlStamps, ExternalSqliteTracker, stat_jsonl_file};
use crate::writer_queue::{IngestJob, WriterQueueHandle};

#[derive(Clone)]
pub(crate) struct NormalizedWatchRoot {
    pub(crate) canonical_root: PathBuf,
    pub(crate) cfg: WatchSourceConfig,
}

pub(crate) fn flush_ready_paths(
    ready: &[PathBuf],
    sources: &[NormalizedWatchRoot],
    trackers: &[ExternalSqliteTracker],
    writer: &WriterQueueHandle,
    metrics: &DaemonMetrics,
    logs: &SanitizedLogSink,
) -> Vec<PathBuf> {
    if ready.is_empty() {
        return Vec::new();
    }
    metrics
        .batches_flushed
        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let started = Instant::now();
    let mut dispatched = 0_u64;
    let mut rejected = Vec::new();
    for path in ready {
        if let Some(tr) = trackers.iter().find(|t| &t.canonical_db == path) {
            match writer.enqueue_ingest_async(
                tr.build_job(IngestExtractMode::OfflineCatchup { segment_turns: 32 }),
            ) {
                Ok(()) => dispatched = dispatched.saturating_add(1),
                Err(_) => rejected.push(path.clone()),
            }
            continue;
        }
        if let Some(job) = build_job_for_path(path, sources) {
            match writer.enqueue_ingest_async(job) {
                Ok(()) => dispatched = dispatched.saturating_add(1),
                Err(_) => rejected.push(path.clone()),
            }
        }
    }
    logs.record(SanitizedLogRecord {
        event: "fsevents_flush",
        count: dispatched,
        elapsed_us: u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX),
        error_code: (!rejected.is_empty()).then_some("writer_queue_full"),
    });
    rejected
}

fn build_job_for_path(path: &Path, sources: &[NormalizedWatchRoot]) -> Option<IngestJob> {
    let norm = normalize_watch_path(path);
    for nr in sources {
        if let Ok(rel) = norm.strip_prefix(&nr.canonical_root) {
            if rel.as_os_str().is_empty() || has_symlink_between(&nr.canonical_root, &norm) {
                continue;
            }
            if nr.cfg.host == CURSOR_HOST
                && nr.canonical_root.file_name().and_then(|n| n.to_str()) == Some("projects")
                && !rel
                    .components()
                    .any(|c| matches!(c, Component::Normal(s) if s == "agent-transcripts"))
            {
                continue;
            }
            let Ok(source_id) = derive_dir_source_id(&nr.cfg.host, &nr.canonical_root, &norm)
            else {
                continue;
            };
            return Some(IngestJob {
                path: norm.clone(),
                host: nr.cfg.host.clone(),
                source_id: source_id.as_str().to_owned(),
                default_workdir: nr.cfg.default_workdir.clone(),
                path_prefix_remap: nr.cfg.path_prefix_remap.clone(),
                watch_root: Some(nr.canonical_root.clone()),
                sqlite_stamp: None,
                jsonl_stamp: stat_jsonl_file(&norm),
                extract_mode: IngestExtractMode::OnlineAppend,
                reply: None,
            });
        }
    }
    None
}

pub(crate) fn enqueue_initial_external_dbs(
    trackers: &[ExternalSqliteTracker],
    writer: &WriterQueueHandle,
    logs: &SanitizedLogSink,
) -> Vec<PathBuf> {
    let started = Instant::now();
    let mut count = 0_u64;
    let mut rejected = Vec::new();
    for tr in trackers {
        let job = tr.build_job(IngestExtractMode::OfflineCatchup { segment_turns: 32 });
        match writer.enqueue_ingest_async(job) {
            Ok(()) => count = count.saturating_add(1),
            Err(_) => rejected.push(tr.canonical_db.clone()),
        }
    }
    if count > 0 || !rejected.is_empty() {
        logs.record(SanitizedLogRecord {
            event: "external_sqlite_startup",
            count,
            elapsed_us: u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX),
            error_code: (!rejected.is_empty()).then_some("writer_queue_full"),
        });
    }
    rejected
}

pub(crate) fn reconcile_all_sources(
    sources: &[NormalizedWatchRoot],
    completed_jsonl: &CompletedJsonlStamps,
    writer: &WriterQueueHandle,
    logs: &SanitizedLogSink,
) -> Vec<PathBuf> {
    let started = Instant::now();
    let mut count = 0_u64;
    let mut rejected = Vec::new();
    for nr in sources {
        let found = if nr.cfg.host == CURSOR_HOST {
            collect_cursor_transcript_files_safe(&nr.canonical_root, MAX_DISCOVERY_DIR_DEPTH)
        } else {
            collect_jsonl_files_safe(&nr.canonical_root, MAX_DISCOVERY_DIR_DEPTH)
        };
        let Ok(files) = found else {
            continue;
        };
        for full_path in files {
            let cur_stamp = stat_jsonl_file(&full_path);
            if let Some(stamp) = cur_stamp
                && let Ok(guard) = completed_jsonl.lock()
                && guard.get(&full_path).is_some_and(|prev| *prev == stamp)
            {
                continue;
            }
            let Ok(source_id) = derive_dir_source_id(&nr.cfg.host, &nr.canonical_root, &full_path)
            else {
                continue;
            };
            match writer.enqueue_ingest_async(IngestJob {
                path: full_path.clone(),
                host: nr.cfg.host.clone(),
                source_id: source_id.as_str().to_owned(),
                default_workdir: nr.cfg.default_workdir.clone(),
                path_prefix_remap: nr.cfg.path_prefix_remap.clone(),
                watch_root: Some(nr.canonical_root.clone()),
                sqlite_stamp: None,
                jsonl_stamp: cur_stamp,
                extract_mode: IngestExtractMode::OfflineCatchup { segment_turns: 32 },
                reply: None,
            }) {
                Ok(()) => count = count.saturating_add(1),
                Err(_) => rejected.push(full_path),
            }
        }
    }
    logs.record(SanitizedLogRecord {
        event: "reconcile_scan",
        count,
        elapsed_us: u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX),
        error_code: (!rejected.is_empty()).then_some("writer_queue_full"),
    });
    rejected
}

pub(crate) fn push_unique(dst: &mut Vec<PathBuf>, src: Vec<PathBuf>) {
    for p in src {
        if !dst.contains(&p) {
            dst.push(p);
        }
    }
}
