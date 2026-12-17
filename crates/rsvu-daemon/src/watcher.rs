//! macOS FSEvents multi-host filesystem watcher + external WAL poll driver (`DRS-200`, `DRS-215`).

use notify::{EventKind, RecommendedWatcher, RecursiveMode, Watcher};
use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use rsvu_core::RsvuError;
use rsvu_ingest::HostDiscoveryRoots;

use crate::coalescer::{EventCoalescer, normalize_watch_path};
use crate::config::{
    DaemonMetrics, ExternalSqliteWatchConfig, SanitizedLogSink, WatchSourceConfig,
};
use crate::external_poll::{
    CompletedDbStamps, CompletedJsonlStamps, ExternalSqliteTracker, discover_additional_sources,
    is_db_stamp_unchanged, poll_changed_external_dbs, record_if_external_sqlite_event,
};
use crate::watcher_dispatch::{
    NormalizedWatchRoot, enqueue_initial_external_dbs, flush_ready_paths, push_unique,
    reconcile_all_sources,
};
use crate::writer_queue::WriterQueueHandle;

/// Handle managing the background macOS FSEvents watcher, external WAL poller, and reconciliation.
pub(crate) struct WatcherHandle {
    stop: Arc<AtomicBool>,
    join: Option<JoinHandle<()>>,
}

struct WatcherStartParams {
    debounce: Duration,
    max_coalesce_delay: Duration,
    reconcile_interval: Option<Duration>,
    external_poll_interval: Option<Duration>,
    completed_db_stamps: CompletedDbStamps,
    completed_jsonl_stamps: CompletedJsonlStamps,
    auto_discover_roots: Option<HostDiscoveryRoots>,
}

impl WatcherHandle {
    #[allow(clippy::too_many_arguments)]
    pub fn start(
        sources: Vec<WatchSourceConfig>,
        external_sqlite_sources: Vec<ExternalSqliteWatchConfig>,
        writer: WriterQueueHandle,
        debounce: Duration,
        max_coalesce_delay: Duration,
        reconcile_interval: Option<Duration>,
        external_poll_interval: Option<Duration>,
        completed_db_stamps: CompletedDbStamps,
        completed_jsonl_stamps: CompletedJsonlStamps,
        auto_discover_roots: Option<HostDiscoveryRoots>,
        metrics: Arc<DaemonMetrics>,
        logs: SanitizedLogSink,
    ) -> Result<Self, RsvuError> {
        let stop = Arc::new(AtomicBool::new(false));
        if sources.is_empty() && external_sqlite_sources.is_empty() && auto_discover_roots.is_none()
        {
            return Ok(Self { stop, join: None });
        }

        let mut normalized = Vec::with_capacity(sources.len());
        let mut known_roots = BTreeSet::new();
        for src in sources {
            if let Some(nr) = prepare_watch_root(src, true)?
                && known_roots.insert(nr.canonical_root.clone())
            {
                normalized.push(nr);
            }
        }

        let mut trackers = Vec::new();
        let mut pending_external_dbs = Vec::new();
        let mut known_dbs = BTreeSet::new();
        for ext in external_sqlite_sources {
            if let Some(tr) = ExternalSqliteTracker::from_config(ext.clone()) {
                if known_dbs.insert(tr.canonical_db.clone()) {
                    trackers.push(tr);
                }
            } else if !pending_external_dbs
                .iter()
                .any(|p: &ExternalSqliteWatchConfig| p.db_path == ext.db_path && p.host == ext.host)
            {
                pending_external_dbs.push(ext);
            }
        }

        let (ev_tx, ev_rx) = mpsc::channel::<PathBuf>();
        let mut watcher = notify::recommended_watcher(move |res: notify::Result<notify::Event>| {
            if let Ok(event) = res
                && matches!(
                    event.kind,
                    EventKind::Create(_) | EventKind::Modify(_) | EventKind::Any
                )
            {
                for p in event.paths {
                    let _ = ev_tx.send(p);
                }
            }
        })
        .map_err(|e| RsvuError::Storage {
            category: "watcher_init",
            detail: e.to_string(),
        })?;

        let mut watched_parents = BTreeSet::new();
        for nr in &normalized {
            watcher
                .watch(&nr.canonical_root, RecursiveMode::Recursive)
                .map_err(|e| RsvuError::Storage {
                    category: "watcher_watch",
                    detail: e.to_string(),
                })?;
        }
        for tr in &trackers {
            watch_db_parent(&mut watcher, &tr.canonical_db, &mut watched_parents)?;
        }

        // Enqueue external SQLite DBs BEFORE JSONL dirs so Cursor SQLite takes precedence over transcripts.
        let mut pending_retry = enqueue_initial_external_dbs(&trackers, &writer, &logs);
        let dir_retry = reconcile_all_sources(&normalized, &completed_jsonl_stamps, &writer, &logs);
        push_unique(&mut pending_retry, dir_retry);

        let params = WatcherStartParams {
            debounce,
            max_coalesce_delay,
            reconcile_interval,
            external_poll_interval,
            completed_db_stamps,
            completed_jsonl_stamps,
            auto_discover_roots,
        };
        let stop_bg = Arc::clone(&stop);
        let join = thread::Builder::new()
            .name("rsvu-fsevents".to_owned())
            .spawn(move || {
                run_watcher_loop(
                    &stop_bg,
                    watcher,
                    &ev_rx,
                    normalized,
                    trackers,
                    pending_external_dbs,
                    known_roots,
                    known_dbs,
                    watched_parents,
                    &writer,
                    params,
                    pending_retry,
                    &metrics,
                    &logs,
                );
            })
            .map_err(|e| RsvuError::Storage {
                category: "watcher_spawn",
                detail: e.kind().to_string(),
            })?;

        Ok(Self {
            stop,
            join: Some(join),
        })
    }

    pub fn shutdown_and_join(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(j) = self.join.take() {
            let _ = j.join();
        }
    }
}

fn prepare_watch_root(
    src: WatchSourceConfig,
    create_if_missing: bool,
) -> Result<Option<NormalizedWatchRoot>, RsvuError> {
    if let Ok(meta) = fs::symlink_metadata(&src.root_dir) {
        if meta.file_type().is_symlink() || !meta.is_dir() {
            return Ok(None);
        }
    } else if create_if_missing {
        fs::create_dir_all(&src.root_dir).map_err(|e| RsvuError::Storage {
            category: "watch_mkdir",
            detail: e.kind().to_string(),
        })?;
    } else {
        return Ok(None);
    }
    let canonical_root = normalize_watch_path(&src.root_dir);
    Ok(Some(NormalizedWatchRoot {
        canonical_root,
        cfg: src,
    }))
}

fn watch_db_parent(
    watcher: &mut RecommendedWatcher,
    canon_db: &Path,
    watched_parents: &mut BTreeSet<PathBuf>,
) -> Result<(), RsvuError> {
    if let Some(parent) = canon_db.parent()
        && watched_parents.insert(parent.to_path_buf())
    {
        watcher
            .watch(parent, RecursiveMode::NonRecursive)
            .map_err(|e| RsvuError::Storage {
                category: "watcher_watch_parent",
                detail: e.to_string(),
            })?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn run_watcher_loop(
    stop: &AtomicBool,
    mut watcher: RecommendedWatcher,
    ev_rx: &mpsc::Receiver<PathBuf>,
    mut sources: Vec<NormalizedWatchRoot>,
    mut trackers: Vec<ExternalSqliteTracker>,
    mut pending_external_dbs: Vec<ExternalSqliteWatchConfig>,
    mut known_roots: BTreeSet<PathBuf>,
    mut known_dbs: BTreeSet<PathBuf>,
    mut watched_parents: BTreeSet<PathBuf>,
    writer: &WriterQueueHandle,
    params: WatcherStartParams,
    mut pending_retry: Vec<PathBuf>,
    metrics: &DaemonMetrics,
    logs: &SanitizedLogSink,
) {
    let mut coalescer = EventCoalescer::new(params.debounce, params.max_coalesce_delay);
    let mut last_reconcile = Instant::now();
    let mut last_ext_poll = Instant::now();

    while !stop.load(Ordering::Acquire) {
        if !pending_retry.is_empty() {
            pending_retry =
                flush_ready_paths(&pending_retry, &sources, &trackers, writer, metrics, logs);
        }

        let wait = if coalescer.has_pending() || !pending_retry.is_empty() {
            Duration::from_millis(10)
        } else if let Some(ext_iv) = params.external_poll_interval {
            Duration::from_millis(100).min(ext_iv.max(Duration::from_millis(20)))
        } else {
            Duration::from_millis(100)
        };
        match ev_rx.recv_timeout(wait) {
            Ok(first_path) => {
                let now = Instant::now();
                dispatch_fs_event(
                    &first_path,
                    &trackers,
                    &params.completed_db_stamps,
                    &mut coalescer,
                    now,
                    metrics,
                );
                while let Ok(more) = ev_rx.try_recv() {
                    dispatch_fs_event(
                        &more,
                        &trackers,
                        &params.completed_db_stamps,
                        &mut coalescer,
                        Instant::now(),
                        metrics,
                    );
                }
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {}
            Err(mpsc::RecvTimeoutError::Disconnected) => break,
        }

        if let Some(ext_iv) = params.external_poll_interval
            && last_ext_poll.elapsed() >= ext_iv
        {
            if let Some(ref roots) = params.auto_discover_roots {
                let (new_dirs, new_dbs) =
                    discover_additional_sources(roots, &known_roots, &known_dbs);
                for src in new_dirs {
                    if let Ok(Some(nr)) = prepare_watch_root(src, false)
                        && known_roots.insert(nr.canonical_root.clone())
                        && watcher
                            .watch(&nr.canonical_root, RecursiveMode::Recursive)
                            .is_ok()
                    {
                        let retry = reconcile_all_sources(
                            std::slice::from_ref(&nr),
                            &params.completed_jsonl_stamps,
                            writer,
                            logs,
                        );
                        push_unique(&mut pending_retry, retry);
                        sources.push(nr);
                    }
                }
                for ext in new_dbs {
                    if let Some(tr) = ExternalSqliteTracker::from_config(ext)
                        && known_dbs.insert(tr.canonical_db.clone())
                        && watch_db_parent(&mut watcher, &tr.canonical_db, &mut watched_parents)
                            .is_ok()
                    {
                        coalescer.record(&tr.canonical_db, Instant::now());
                        trackers.push(tr);
                    }
                }
            }
            promote_pending_external_dbs(
                &mut pending_external_dbs,
                &mut trackers,
                &mut known_dbs,
                &mut watcher,
                &mut watched_parents,
                &mut coalescer,
            );
            poll_changed_external_dbs(
                &trackers,
                &params.completed_db_stamps,
                &mut coalescer,
                Instant::now(),
            );
            last_ext_poll = Instant::now();
        }

        let ready = coalescer.poll_ready(Instant::now());
        let rejected = flush_ready_paths(&ready, &sources, &trackers, writer, metrics, logs);
        push_unique(&mut pending_retry, rejected);

        if let Some(interval) = params.reconcile_interval
            && last_reconcile.elapsed() >= interval
        {
            let retry =
                reconcile_all_sources(&sources, &params.completed_jsonl_stamps, writer, logs);
            push_unique(&mut pending_retry, retry);
            promote_pending_external_dbs(
                &mut pending_external_dbs,
                &mut trackers,
                &mut known_dbs,
                &mut watcher,
                &mut watched_parents,
                &mut coalescer,
            );
            for tr in &trackers {
                if is_db_stamp_unchanged(&params.completed_db_stamps, &tr.canonical_db).is_some() {
                    coalescer.record(&tr.canonical_db, Instant::now());
                }
            }
            last_reconcile = Instant::now();
        }
    }

    let remaining = coalescer.drain_all();
    let _ = flush_ready_paths(&pending_retry, &sources, &trackers, writer, metrics, logs);
    let _ = flush_ready_paths(&remaining, &sources, &trackers, writer, metrics, logs);
}

fn promote_pending_external_dbs(
    pending: &mut Vec<ExternalSqliteWatchConfig>,
    trackers: &mut Vec<ExternalSqliteTracker>,
    known_dbs: &mut BTreeSet<PathBuf>,
    watcher: &mut RecommendedWatcher,
    watched_parents: &mut BTreeSet<PathBuf>,
    coalescer: &mut EventCoalescer,
) {
    pending.retain(|cfg| {
        let Some(tr) = ExternalSqliteTracker::from_config(cfg.clone()) else {
            return true;
        };
        if known_dbs.insert(tr.canonical_db.clone())
            && watch_db_parent(watcher, &tr.canonical_db, watched_parents).is_ok()
        {
            coalescer.record(&tr.canonical_db, Instant::now());
            trackers.push(tr);
        }
        false
    });
}

fn dispatch_fs_event(
    path: &Path,
    trackers: &[ExternalSqliteTracker],
    completed_db_stamps: &CompletedDbStamps,
    coalescer: &mut EventCoalescer,
    now: Instant,
    metrics: &DaemonMetrics,
) {
    if record_if_external_sqlite_event(path, trackers, completed_db_stamps, coalescer, now, metrics)
    {
        return;
    }
    if path.extension().and_then(|e| e.to_str()) == Some("jsonl") {
        coalescer.record(path, now);
        metrics.events_received.fetch_add(1, Ordering::Relaxed);
    }
}
