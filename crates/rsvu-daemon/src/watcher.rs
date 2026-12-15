//! macOS FSEvents filesystem watcher + startup/idle reconciliation driver.

use notify::{EventKind, RecommendedWatcher, RecursiveMode, Watcher};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use rsvu_core::RsvuError;
use rsvu_experience::IngestExtractMode;

use crate::coalescer::{EventCoalescer, normalize_watch_path};
use crate::config::{DaemonMetrics, SanitizedLogRecord, SanitizedLogSink, WatchSourceConfig};
use crate::writer_queue::{IngestJob, WriterQueueHandle};

#[derive(Clone)]
struct NormalizedWatchRoot {
    canonical_root: PathBuf,
    cfg: WatchSourceConfig,
}

/// Handle managing the background macOS FSEvents watcher + reconciliation thread.
pub(crate) struct WatcherHandle {
    stop: Arc<AtomicBool>,
    join: Option<JoinHandle<()>>,
    _watcher: Option<RecommendedWatcher>,
}

impl WatcherHandle {
    pub fn start(
        sources: Vec<WatchSourceConfig>,
        writer: WriterQueueHandle,
        debounce: Duration,
        max_coalesce_delay: Duration,
        reconcile_interval: Option<Duration>,
        metrics: Arc<DaemonMetrics>,
        logs: SanitizedLogSink,
    ) -> Result<Self, RsvuError> {
        let stop = Arc::new(AtomicBool::new(false));
        if sources.is_empty() {
            return Ok(Self {
                stop,
                join: None,
                _watcher: None,
            });
        }

        let mut normalized = Vec::with_capacity(sources.len());
        for src in sources {
            if !src.root_dir.exists() {
                fs::create_dir_all(&src.root_dir).map_err(|e| RsvuError::Storage {
                    category: "watch_mkdir",
                    detail: e.kind().to_string(),
                })?;
            }
            let canonical_root = normalize_watch_path(&src.root_dir);
            normalized.push(NormalizedWatchRoot {
                canonical_root,
                cfg: src,
            });
        }

        let (ev_tx, ev_rx) = mpsc::channel::<PathBuf>();
        let mut watcher = notify::recommended_watcher(move |res: notify::Result<notify::Event>| {
            if let Ok(event) = res {
                let interesting = matches!(
                    event.kind,
                    EventKind::Create(_) | EventKind::Modify(_) | EventKind::Any
                );
                if interesting {
                    for p in event.paths {
                        let _ = ev_tx.send(p);
                    }
                }
            }
        })
        .map_err(|e| RsvuError::Storage {
            category: "watcher_init",
            detail: e.to_string(),
        })?;

        for nr in &normalized {
            watcher
                .watch(&nr.canonical_root, RecursiveMode::Recursive)
                .map_err(|e| RsvuError::Storage {
                    category: "watcher_watch",
                    detail: e.to_string(),
                })?;
        }

        // Initial startup reconciliation across existing source files.
        let initial_retry = reconcile_all_sources(&normalized, &writer, &logs);

        let stop_bg = Arc::clone(&stop);
        let join = thread::Builder::new()
            .name("rsvu-fsevents".to_owned())
            .spawn(move || {
                run_watcher_loop(
                    &stop_bg,
                    &ev_rx,
                    &normalized,
                    &writer,
                    debounce,
                    max_coalesce_delay,
                    reconcile_interval,
                    initial_retry,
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
            _watcher: Some(watcher),
        })
    }

    pub fn shutdown_and_join(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(j) = self.join.take() {
            let _ = j.join();
        }
        self._watcher.take();
    }
}

#[allow(clippy::too_many_arguments)]
fn run_watcher_loop(
    stop: &AtomicBool,
    ev_rx: &mpsc::Receiver<PathBuf>,
    sources: &[NormalizedWatchRoot],
    writer: &WriterQueueHandle,
    debounce: Duration,
    max_coalesce_delay: Duration,
    reconcile_interval: Option<Duration>,
    mut pending_retry: Vec<PathBuf>,
    metrics: &DaemonMetrics,
    logs: &SanitizedLogSink,
) {
    let mut coalescer = EventCoalescer::new(debounce, max_coalesce_delay);
    let mut last_reconcile = Instant::now();

    while !stop.load(Ordering::Acquire) {
        if !pending_retry.is_empty() {
            pending_retry = flush_ready_paths(&pending_retry, sources, writer, metrics, logs);
        }

        let wait = if coalescer.has_pending() || !pending_retry.is_empty() {
            Duration::from_millis(10)
        } else {
            Duration::from_millis(100)
        };
        match ev_rx.recv_timeout(wait) {
            Ok(first_path) => {
                let now = Instant::now();
                record_if_jsonl(&mut coalescer, &first_path, now, metrics);
                while let Ok(more) = ev_rx.try_recv() {
                    record_if_jsonl(&mut coalescer, &more, Instant::now(), metrics);
                }
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {}
            Err(mpsc::RecvTimeoutError::Disconnected) => break,
        }

        let ready = coalescer.poll_ready(Instant::now());
        let rejected = flush_ready_paths(&ready, sources, writer, metrics, logs);
        for p in rejected {
            if !pending_retry.contains(&p) {
                pending_retry.push(p);
            }
        }

        if let Some(interval) = reconcile_interval
            && last_reconcile.elapsed() >= interval
        {
            for p in reconcile_all_sources(sources, writer, logs) {
                if !pending_retry.contains(&p) {
                    pending_retry.push(p);
                }
            }
            last_reconcile = Instant::now();
        }
    }

    let remaining = coalescer.drain_all();
    let _ = flush_ready_paths(&pending_retry, sources, writer, metrics, logs);
    let _ = flush_ready_paths(&remaining, sources, writer, metrics, logs);
}

fn record_if_jsonl(
    coalescer: &mut EventCoalescer,
    path: &Path,
    now: Instant,
    metrics: &DaemonMetrics,
) {
    if path.extension().and_then(|e| e.to_str()) == Some("jsonl") {
        coalescer.record(path, now);
        metrics.events_received.fetch_add(1, Ordering::Relaxed);
    }
}

fn flush_ready_paths(
    ready: &[PathBuf],
    sources: &[NormalizedWatchRoot],
    writer: &WriterQueueHandle,
    metrics: &DaemonMetrics,
    logs: &SanitizedLogSink,
) -> Vec<PathBuf> {
    if ready.is_empty() {
        return Vec::new();
    }
    metrics.batches_flushed.fetch_add(1, Ordering::Relaxed);
    let started = Instant::now();
    let mut dispatched = 0_u64;
    let mut rejected = Vec::new();
    for path in ready {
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
            let sid = rel.to_string_lossy().replace('\\', "/");
            if sid.is_empty() {
                continue;
            }
            return Some(IngestJob {
                path: norm,
                host: nr.cfg.host.clone(),
                source_id: sid,
                default_workdir: nr.cfg.default_workdir.clone(),
                path_prefix_remap: nr.cfg.path_prefix_remap.clone(),
                extract_mode: IngestExtractMode::OnlineAppend,
                reply: None,
            });
        }
    }
    None
}

fn reconcile_all_sources(
    sources: &[NormalizedWatchRoot],
    writer: &WriterQueueHandle,
    logs: &SanitizedLogSink,
) -> Vec<PathBuf> {
    let started = Instant::now();
    let mut count = 0_u64;
    let mut rejected = Vec::new();
    for nr in sources {
        let mut found = BTreeMap::new();
        collect_jsonl_recursive(&nr.canonical_root, &nr.canonical_root, &mut found);
        for (sid, full_path) in found {
            match writer.enqueue_ingest_async(IngestJob {
                path: full_path.clone(),
                host: nr.cfg.host.clone(),
                source_id: sid,
                default_workdir: nr.cfg.default_workdir.clone(),
                path_prefix_remap: nr.cfg.path_prefix_remap.clone(),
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

fn collect_jsonl_recursive(root: &Path, dir: &Path, out: &mut BTreeMap<String, PathBuf>) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            collect_jsonl_recursive(root, &path, out);
        } else if path.extension().and_then(|e| e.to_str()) == Some("jsonl")
            && let Ok(rel) = path.strip_prefix(root)
        {
            out.insert(rel.to_string_lossy().replace('\\', "/"), path);
        }
    }
}
