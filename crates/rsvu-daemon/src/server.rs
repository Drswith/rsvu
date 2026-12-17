//! Single-instance Unix socket server (`0600` socket inside `0700` dir) with `poll(2)` disconnect cancel.

use rustix::event::{PollFd, PollFlags, Timespec, poll};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io;
use std::os::unix::fs::{FileTypeExt, PermissionsExt};
use std::os::unix::net::UnixListener;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use rsvu_core::RsvuError;
use rsvu_experience::ProjectExperienceEngine;
use rsvu_ingest::{HostDiscoveryRoots, fts5_code_zh_callback, load_effective_exclusion_policy};
use rsvu_ipc::{AdvisoryLock, write_private_file_nofollow};
use rsvu_storage::{CustomTokenizer, MemoryBudget, StoragePool, TokenizerKind};

use crate::coalescer::normalize_watch_path;
use crate::config::{DaemonConfig, DaemonMetrics, SanitizedLogSink};
use crate::conn::spawn_connection_monitor;
use crate::external_poll::{CompletedDbStamps, CompletedJsonlStamps, discover_additional_sources};
use crate::handler::HandlerState;
use crate::inflight::InFlightRegistry;
use crate::watcher::WatcherHandle;
use crate::worker_pool::WorkerPool;
use crate::writer_queue::WriterQueueWorker;

/// Returned when starting [`DaemonServer`] fails cleanly.
#[derive(Debug, PartialEq, Eq)]
pub enum DaemonStartError {
    /// Another single-instance daemon already holds `daemon.lock`.
    AlreadyRunning,
    /// Unexpected initialization failure.
    Failed(String),
}

impl std::fmt::Display for DaemonStartError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::AlreadyRunning => write!(f, "another rsvu daemon already holds daemon.lock"),
            Self::Failed(msg) => write!(f, "daemon start failed: {msg}"),
        }
    }
}

impl std::error::Error for DaemonStartError {}

/// Single-instance background daemon holding `daemon.lock`, `UnixListener`, `StoragePool`,
/// macOS FSEvents watcher, and single-writer queue.
pub struct DaemonServer {
    config: Arc<DaemonConfig>,
    metrics: Arc<DaemonMetrics>,
    logs: SanitizedLogSink,
    accepting: Arc<AtomicBool>,
    stop: Arc<AtomicBool>,
    _lock: AdvisoryLock,
    pool: Arc<StoragePool>,
    listener: Option<UnixListener>,
    writer_worker: WriterQueueWorker,
    watcher: WatcherHandle,
    worker_pool: WorkerPool,
}

impl DaemonServer {
    /// Acquires `daemon.lock` (`flock`), initializes `0700` dir & `0600` socket, WAL pool,
    /// single-writer queue, and macOS FSEvents watcher.
    pub fn bind_and_start(config: DaemonConfig) -> Result<Self, DaemonStartError> {
        for ws in &config.watch_sources {
            if !matches!(
                ws.host.as_str(),
                "codex" | "cursor" | "claude-code" | "opencode"
            ) {
                return Err(DaemonStartError::Failed(format!(
                    "unsupported watch host '{}': daemon ingest supports host='codex', 'cursor', 'claude-code', or 'opencode'",
                    ws.host
                )));
            }
        }
        for ext in &config.external_sqlite_sources {
            if !matches!(ext.host.as_str(), "cursor" | "opencode") {
                return Err(DaemonStartError::Failed(format!(
                    "unsupported external sqlite host '{}': expected 'cursor' or 'opencode'",
                    ext.host
                )));
            }
        }
        if let Some(ref home) = config.auto_discover_home
            && !home.is_absolute()
        {
            return Err(DaemonStartError::Failed(
                "auto_discover_home must be an absolute path".to_owned(),
            ));
        }

        config
            .runtime_paths
            .ensure_private_dir()
            .map_err(|e| DaemonStartError::Failed(e.to_string()))?;

        let lock = AdvisoryLock::try_acquire_exclusive(&config.runtime_paths.daemon_lock_path)
            .map_err(|e| DaemonStartError::Failed(e.to_string()))?
            .ok_or(DaemonStartError::AlreadyRunning)?;

        check_and_remove_socket(&config.runtime_paths.socket_path)?;

        let listener = UnixListener::bind(&config.runtime_paths.socket_path)
            .map_err(|e| DaemonStartError::Failed(format!("socket bind failed: {e}")))?;
        fs::set_permissions(
            &config.runtime_paths.socket_path,
            fs::Permissions::from_mode(0o600),
        )
        .map_err(|e| DaemonStartError::Failed(format!("socket chmod 0600 failed: {e}")))?;
        listener
            .set_nonblocking(true)
            .map_err(|e| DaemonStartError::Failed(format!("socket nonblocking failed: {e}")))?;

        write_private_file_nofollow(
            &config.runtime_paths.pid_path,
            format!("{}\n", std::process::id()).as_bytes(),
        )
        .map_err(|e| DaemonStartError::Failed(format!("pid write failed: {e}")))?;

        let budget = MemoryBudget {
            reader_count: config.max_concurrent_reads.max(1),
            ..config.memory_budget
        };
        budget
            .validate()
            .map_err(|e| DaemonStartError::Failed(e.to_string()))?;
        let pool = Arc::new(
            StoragePool::open_with_tokenizer(
                &config.db_path,
                budget,
                TokenizerKind::RsvuCodeZhV1,
                Some(CustomTokenizer {
                    name: "rsvu_code_zh",
                    callback: fts5_code_zh_callback,
                }),
            )
            .map_err(|e| DaemonStartError::Failed(e.to_string()))?,
        );

        let metrics = Arc::new(DaemonMetrics::default());
        let logs = SanitizedLogSink::new(config.log_to_stderr);
        if config.require_migrated_policy {
            load_effective_exclusion_policy(&pool, true)
                .map_err(|e| DaemonStartError::Failed(e.to_string()))?;
        }
        let config_arc = Arc::new(config);
        let completed_db_stamps: CompletedDbStamps = Arc::new(Mutex::new(BTreeMap::new()));
        let completed_jsonl_stamps: CompletedJsonlStamps = Arc::new(Mutex::new(BTreeMap::new()));
        let writer_worker = WriterQueueWorker::spawn(
            Arc::clone(&pool),
            config_arc.max_write_batch_bytes,
            config_arc.max_pending_write_jobs,
            config_arc.require_migrated_policy,
            Arc::clone(&completed_db_stamps),
            Arc::clone(&completed_jsonl_stamps),
            Arc::clone(&metrics),
            logs.clone(),
        )
        .map_err(|e| DaemonStartError::Failed(e.to_string()))?;

        let mut watch_sources = config_arc.watch_sources.clone();
        let mut external_sources = config_arc.external_sqlite_sources.clone();
        let auto_roots = if config_arc.auto_discover_sources {
            let mut roots = match config_arc.auto_discover_home.as_ref() {
                Some(home) => HostDiscoveryRoots::from_home(home.clone()),
                None => HostDiscoveryRoots::from_env(),
            };
            for src in &watch_sources {
                match src.host.as_str() {
                    "codex" => roots.codex_dir = None,
                    "claude-code" => roots.claude_dir = None,
                    "cursor" => roots.cursor_transcript_dirs.clear(),
                    _ => {}
                }
            }
            for src in &external_sources {
                match src.host.as_str() {
                    "cursor" => roots.cursor_db = None,
                    "opencode" => roots.opencode_db = None,
                    _ => {}
                }
            }
            let known_roots: BTreeSet<_> = watch_sources
                .iter()
                .map(|w| normalize_watch_path(&w.root_dir))
                .collect();
            let known_dbs: BTreeSet<_> = external_sources
                .iter()
                .map(|e| normalize_watch_path(&e.db_path))
                .collect();
            let (auto_dirs, auto_dbs) =
                discover_additional_sources(&roots, &known_roots, &known_dbs);
            watch_sources.extend(auto_dirs);
            external_sources.extend(auto_dbs);
            Some(roots)
        } else {
            None
        };

        let reconcile_interval = (config_arc.reconcile_interval_secs > 0)
            .then(|| Duration::from_secs(config_arc.reconcile_interval_secs));
        let external_poll_interval = (config_arc.external_poll_interval_ms > 0)
            .then(|| Duration::from_millis(config_arc.external_poll_interval_ms));
        let watcher = WatcherHandle::start(
            watch_sources,
            external_sources,
            writer_worker.handle.clone(),
            Duration::from_millis(config_arc.debounce_ms),
            Duration::from_millis(config_arc.max_coalesce_delay_ms),
            reconcile_interval,
            external_poll_interval,
            completed_db_stamps,
            completed_jsonl_stamps,
            auto_roots,
            Arc::clone(&metrics),
            logs.clone(),
        )
        .map_err(|e| DaemonStartError::Failed(e.to_string()))?;

        let read_threads = config_arc.max_concurrent_reads.max(2);
        let worker_pool = WorkerPool::spawn(read_threads);

        Ok(Self {
            config: config_arc,
            metrics,
            logs,
            accepting: Arc::new(AtomicBool::new(true)),
            stop: Arc::new(AtomicBool::new(false)),
            _lock: lock,
            pool,
            listener: Some(listener),
            writer_worker,
            watcher,
            worker_pool,
        })
    }

    /// Returns a handle allowing external threads/tests to trigger graceful stop or inspect logs.
    #[must_use]
    pub fn controller(&self) -> DaemonController {
        DaemonController {
            stop: Arc::clone(&self.stop),
            accepting: Arc::clone(&self.accepting),
            metrics: Arc::clone(&self.metrics),
            logs: self.logs.clone(),
            pool: Arc::clone(&self.pool),
        }
    }

    /// Runs the non-blocking accept loop until `DrainAndStop` or external stop signal.
    pub fn run(&mut self) -> Result<(), RsvuError> {
        let Some(listener) = self.listener.take() else {
            return Ok(());
        };
        let handler = HandlerState {
            config: Arc::clone(&self.config),
            pool: Arc::clone(&self.pool),
            engine: Arc::new(ProjectExperienceEngine::new()),
            writer: self.writer_worker.handle.clone(),
            metrics: Arc::clone(&self.metrics),
            logs: self.logs.clone(),
        };
        let inflight = InFlightRegistry::default();
        let next_conn_id = AtomicU64::new(1);
        let mut conn_joins: Vec<JoinHandle<()>> = Vec::new();
        let drain_deadline: Arc<Mutex<Option<Instant>>> = Arc::new(Mutex::new(None));

        while !self.stop.load(Ordering::Acquire) {
            if let Ok(d) = drain_deadline.lock()
                && let Some(deadline) = *d
                && (inflight.len() == 0 || Instant::now() >= deadline)
            {
                self.stop.store(true, Ordering::Release);
                break;
            }

            let mut pfd = [PollFd::new(&listener, PollFlags::IN)];
            let poll_25ms = Timespec {
                tv_sec: 0,
                tv_nsec: 25_000_000,
            };
            match poll(&mut pfd, Some(&poll_25ms)) {
                Ok(0) => continue,
                Ok(_) => {}
                Err(rustix::io::Errno::INTR) => continue,
                Err(e) => {
                    return Err(RsvuError::Storage {
                        category: "daemon_poll",
                        detail: e.to_string(),
                    });
                }
            }

            loop {
                match listener.accept() {
                    Ok((stream, _)) => {
                        if self.stop.load(Ordering::Acquire) {
                            drop(stream);
                            continue;
                        }
                        let conn_id = next_conn_id.fetch_add(1, Ordering::Relaxed);
                        if let Ok(jh) = spawn_connection_monitor(
                            conn_id,
                            stream,
                            handler.clone(),
                            inflight.clone(),
                            self.worker_pool.clone(),
                            Arc::clone(&self.accepting),
                            Arc::clone(&self.stop),
                            Arc::clone(&drain_deadline),
                        ) {
                            conn_joins.push(jh);
                        }
                    }
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                    Err(_) => break,
                }
            }
            conn_joins.retain(|j| !j.is_finished());
        }

        self.watcher.shutdown_and_join();
        self.worker_pool.shutdown_and_join();
        self.writer_worker.shutdown_and_join();
        for j in conn_joins {
            let _ = j.join();
        }
        if let Some(block_ms) = self.config.test_block_drain_ms {
            std::thread::sleep(Duration::from_millis(block_ms));
        }
        let _ = check_and_remove_socket(&self.config.runtime_paths.socket_path);
        let _ = fs::remove_file(&self.config.runtime_paths.pid_path);
        Ok(())
    }
}

fn check_and_remove_socket(path: &Path) -> Result<(), DaemonStartError> {
    match fs::symlink_metadata(path) {
        Ok(meta) => {
            if !meta.file_type().is_socket() {
                return Err(DaemonStartError::Failed(format!(
                    "refusing to unlink non-socket path at {}",
                    path.display()
                )));
            }
            fs::remove_file(path).map_err(|e| {
                DaemonStartError::Failed(format!("failed to unlink stale socket: {e}"))
            })
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(DaemonStartError::Failed(format!("socket stat failed: {e}"))),
    }
}

/// Control & inspection handle obtained before calling [`DaemonServer::run`].
#[derive(Clone)]
pub struct DaemonController {
    stop: Arc<AtomicBool>,
    accepting: Arc<AtomicBool>,
    metrics: Arc<DaemonMetrics>,
    logs: SanitizedLogSink,
    pool: Arc<StoragePool>,
}

impl DaemonController {
    /// Requests graceful drain & shutdown.
    pub fn request_stop(&self) {
        self.accepting.store(false, Ordering::Release);
        self.stop.store(true, Ordering::Release);
    }

    /// Snapshot of sanitized daemon log records.
    #[must_use]
    pub fn log_snapshot(&self) -> Vec<crate::config::SanitizedLogRecord> {
        self.logs.snapshot()
    }

    /// Snapshot of `(events_received, batches_flushed, writes_completed, reads_cancelled)`.
    #[must_use]
    pub fn counts(&self) -> (u64, u64, u64, u64) {
        (
            self.metrics.events_received.load(Ordering::Relaxed),
            self.metrics.batches_flushed.load(Ordering::Relaxed),
            self.metrics.writes_completed.load(Ordering::Relaxed),
            self.metrics.reads_cancelled.load(Ordering::Relaxed),
        )
    }

    /// Shared WAL pool handle (used in tests for direct DB row assertions).
    #[must_use]
    pub fn pool(&self) -> &Arc<StoragePool> {
        &self.pool
    }
}
