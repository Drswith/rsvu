//! Single-writer serial queue executing deduplicated incremental ingest and forget jobs.

use rusqlite::params;
use std::collections::{HashSet, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::mpsc::{self, SyncSender};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use rsvu_core::{RepoId, RsvuError, SessionId, SourceId, WorktreeId, resolve_scope};
use rsvu_experience::{
    IngestExtractMode, WindowBudget, ingest_claude_code_file_and_extract,
    ingest_codex_file_and_extract, ingest_cursor_sqlite_and_extract,
    ingest_opencode_jsonl_file_and_extract, ingest_opencode_sqlite_and_extract,
    tighten_privacy_forget_session,
};
use rsvu_ingest::{
    CursorIngestOptions, ExclusionPolicy, IngestOptions, OpencodeIngestOptions, Redactor,
    load_effective_exclusion_policy,
};
use rsvu_storage::StoragePool;

use crate::config::{DaemonMetrics, SanitizedLogRecord, SanitizedLogSink};

#[derive(Debug)]
pub(crate) struct IngestJob {
    pub path: PathBuf,
    pub host: String,
    pub source_id: String,
    pub default_workdir: Option<PathBuf>,
    pub path_prefix_remap: Option<(PathBuf, PathBuf)>,
    pub extract_mode: IngestExtractMode,
    pub reply: Option<SyncSender<Result<(usize, u64), RsvuError>>>,
}

#[derive(Debug)]
pub(crate) enum ForgetOutcome {
    Purged(usize),
    UnauthorizedCrossProject,
}

#[derive(Debug)]
pub(crate) struct ForgetJob {
    pub host: String,
    pub source_id: String,
    pub session_id: SessionId,
    pub repo_id: RepoId,
    pub worktree_id: WorktreeId,
    pub reply: SyncSender<Result<ForgetOutcome, RsvuError>>,
}

enum QueueItem {
    Ingest(IngestJob),
    Forget(ForgetJob),
}

struct SharedQueue {
    items: VecDeque<QueueItem>,
    pending_ingest_keys: HashSet<(String, String)>,
    closed: bool,
    max_pending: usize,
}

/// Thread-safe handle to the daemon's single serial writer thread.
#[derive(Clone)]
pub(crate) struct WriterQueueHandle {
    state: Arc<(Mutex<SharedQueue>, Condvar)>,
}

/// Running writer worker handle joined on graceful shutdown.
pub(crate) struct WriterQueueWorker {
    pub handle: WriterQueueHandle,
    join: Option<JoinHandle<()>>,
}

impl WriterQueueWorker {
    pub fn spawn(
        pool: Arc<StoragePool>,
        max_batch_bytes: usize,
        max_pending: usize,
        require_migrated_policy: bool,
        metrics: Arc<DaemonMetrics>,
        logs: SanitizedLogSink,
    ) -> Result<Self, RsvuError> {
        let redactor = Redactor::new_default()?;
        let state = Arc::new((
            Mutex::new(SharedQueue {
                items: VecDeque::new(),
                pending_ingest_keys: HashSet::new(),
                closed: false,
                max_pending: max_pending.max(16),
            }),
            Condvar::new(),
        ));
        let st_bg = Arc::clone(&state);
        let join = thread::Builder::new()
            .name("rsvu-writer".to_owned())
            .spawn(move || {
                run_writer_loop(
                    &st_bg,
                    &pool,
                    require_migrated_policy,
                    &redactor,
                    max_batch_bytes,
                    &metrics,
                    &logs,
                );
            })
            .map_err(|e| RsvuError::Storage {
                category: "writer_spawn",
                detail: e.kind().to_string(),
            })?;

        Ok(Self {
            handle: WriterQueueHandle { state },
            join: Some(join),
        })
    }

    pub fn shutdown_and_join(&mut self) {
        let (lock, cvar) = &*self.handle.state;
        if let Ok(mut guard) = lock.lock() {
            guard.closed = true;
            cvar.notify_all();
        }
        if let Some(j) = self.join.take() {
            let _ = j.join();
        }
    }
}

impl WriterQueueHandle {
    /// Enqueues an async ingest hint, deduplicating if the same `(host, source_id)` is already queued.
    pub fn enqueue_ingest_async(&self, job: IngestJob) -> Result<(), RsvuError> {
        let key = (job.host.clone(), job.source_id.clone());
        let (lock, cvar) = &*self.state;
        let mut guard = lock.lock().map_err(|_| RsvuError::LockPoisoned)?;
        if guard.closed {
            return Err(RsvuError::Cancelled);
        }
        if guard.pending_ingest_keys.contains(&key) {
            return Ok(());
        }
        if guard.items.len() >= guard.max_pending {
            return Err(RsvuError::SqliteBusy);
        }
        guard.pending_ingest_keys.insert(key);
        guard.items.push_back(QueueItem::Ingest(job));
        cvar.notify_one();
        Ok(())
    }

    /// Enqueues a synchronous ingest hint and waits for the writer thread to commit.
    pub fn enqueue_ingest_sync(&self, mut job: IngestJob) -> Result<(usize, u64), RsvuError> {
        let (tx, rx) = mpsc::sync_channel(1);
        job.reply = Some(tx);
        {
            let (lock, cvar) = &*self.state;
            let mut guard = lock.lock().map_err(|_| RsvuError::LockPoisoned)?;
            if guard.closed {
                return Err(RsvuError::Cancelled);
            }
            if guard.items.len() >= guard.max_pending {
                return Err(RsvuError::SqliteBusy);
            }
            guard.items.push_back(QueueItem::Ingest(job));
            cvar.notify_one();
        }
        rx.recv().map_err(|_| RsvuError::Cancelled)?
    }

    /// Enqueues a scoped session forget operation on the serial writer thread.
    pub fn enqueue_forget_sync(
        &self,
        host: String,
        source_id: String,
        session_id: SessionId,
        repo_id: RepoId,
        worktree_id: WorktreeId,
    ) -> Result<ForgetOutcome, RsvuError> {
        let (tx, rx) = mpsc::sync_channel(1);
        {
            let (lock, cvar) = &*self.state;
            let mut guard = lock.lock().map_err(|_| RsvuError::LockPoisoned)?;
            if guard.closed {
                return Err(RsvuError::Cancelled);
            }
            if guard.items.len() >= guard.max_pending {
                return Err(RsvuError::SqliteBusy);
            }
            guard.items.push_back(QueueItem::Forget(ForgetJob {
                host,
                source_id,
                session_id,
                repo_id,
                worktree_id,
                reply: tx,
            }));
            cvar.notify_one();
        }
        rx.recv().map_err(|_| RsvuError::Cancelled)?
    }
}

fn run_writer_loop(
    shared: &(Mutex<SharedQueue>, Condvar),
    pool: &StoragePool,
    require_migrated_policy: bool,
    redactor: &Redactor,
    max_batch_bytes: usize,
    metrics: &DaemonMetrics,
    logs: &SanitizedLogSink,
) {
    let (lock, cvar) = shared;
    loop {
        let item = {
            let Ok(mut guard) = lock.lock() else {
                return;
            };
            while guard.items.is_empty() && !guard.closed {
                let Ok(next) = cvar.wait(guard) else {
                    return;
                };
                guard = next;
            }
            let Some(next_item) = guard.items.pop_front() else {
                if guard.closed {
                    return;
                }
                continue;
            };
            if let QueueItem::Ingest(ref job) = next_item {
                guard
                    .pending_ingest_keys
                    .remove(&(job.host.clone(), job.source_id.clone()));
            }
            next_item
        };

        let started = Instant::now();
        match item {
            QueueItem::Ingest(job) => {
                let res = match load_effective_exclusion_policy(pool, require_migrated_policy) {
                    Ok(exclusion) => {
                        execute_ingest_job(pool, &job, &exclusion, redactor, max_batch_bytes)
                    }
                    Err(err) => Err(err),
                };
                let elapsed_us = u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);
                metrics.writes_completed.fetch_add(1, Ordering::Relaxed);
                match &res {
                    Ok((msgs, _)) => logs.record(SanitizedLogRecord {
                        event: "writer_ingest",
                        count: u64::try_from(*msgs).unwrap_or(u64::MAX),
                        elapsed_us,
                        error_code: None,
                    }),
                    Err(_) => logs.record(SanitizedLogRecord {
                        event: "writer_ingest",
                        count: 0,
                        elapsed_us,
                        error_code: Some("ingest_failed"),
                    }),
                }
                if let Some(tx) = job.reply {
                    let _ = tx.send(res);
                }
            }
            QueueItem::Forget(job) => {
                let res = execute_forget_job(pool, &job);
                let elapsed_us = u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);
                metrics.writes_completed.fetch_add(1, Ordering::Relaxed);
                let (cnt, err_tag) = match &res {
                    Ok(ForgetOutcome::Purged(n)) => (u64::try_from(*n).unwrap_or(0), None),
                    Ok(ForgetOutcome::UnauthorizedCrossProject) => (0, Some("forget_unauthorized")),
                    Err(_) => (0, Some("forget_failed")),
                };
                logs.record(SanitizedLogRecord {
                    event: "writer_forget",
                    count: cnt,
                    elapsed_us,
                    error_code: err_tag,
                });
                let _ = job.reply.send(res);
            }
        }
    }
}

fn execute_forget_job(pool: &StoragePool, job: &ForgetJob) -> Result<ForgetOutcome, RsvuError> {
    let sid = SourceId::parse(&job.source_id)?;
    let cross_owned: bool = pool.with_writer(|conn| {
        conn.query_row(
            "SELECT EXISTS(
                 SELECT 1 FROM sessions
                 WHERE host = ?1 AND source_id = ?2 AND session_id = ?3
                   AND (repo_id != ?4 OR worktree_id != ?5)
             ) OR EXISTS(
                 SELECT 1 FROM messages
                 WHERE host = ?1 AND source_id = ?2 AND session_id = ?3
                   AND (repo_id != ?4 OR worktree_id != ?5)
             )",
            params![
                &job.host,
                sid.as_str(),
                job.session_id.as_str(),
                job.repo_id.as_str(),
                job.worktree_id.as_str()
            ],
            |r| r.get::<_, bool>(0),
        )
        .map_err(|e| RsvuError::Storage {
            category: "forget_scope_check",
            detail: e.to_string(),
        })
    })?;
    if cross_owned {
        return Ok(ForgetOutcome::UnauthorizedCrossProject);
    }
    let purged = tighten_privacy_forget_session(pool, &job.host, &sid, &job.session_id)?;
    Ok(ForgetOutcome::Purged(purged))
}

fn execute_ingest_job(
    pool: &StoragePool,
    job: &IngestJob,
    exclusion: &ExclusionPolicy,
    redactor: &Redactor,
    max_batch_bytes: usize,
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
    let fallback_dir = job
        .default_workdir
        .as_deref()
        .or_else(|| job.path.parent())
        .ok_or_else(|| RsvuError::InvalidDomainValue {
            field: "default_workdir",
            reason: "cannot resolve fallback scope directory for watch job".to_owned(),
        })?;
    let source_id = SourceId::parse(&job.source_id)?;
    let now_unix = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_secs()).unwrap_or(i64::MAX));
    if job.host == "cursor" {
        let mut cursor_opts = CursorIngestOptions {
            default_workdir: job.default_workdir.clone(),
            path_prefix_remap: job.path_prefix_remap.clone(),
            ..CursorIngestOptions::default()
        };
        cursor_opts.open_config.max_batch_bytes = max_batch_bytes;
        let rep = ingest_cursor_sqlite_and_extract(
            pool,
            &job.path,
            &source_id,
            exclusion,
            redactor,
            now_unix,
            &cursor_opts,
            job.extract_mode,
            WindowBudget::default(),
        )?;
        return Ok((
            rep.messages_upserted.saturating_add(rep.messages_updated),
            rep.telemetry.batches_committed,
        ));
    }
    if job.host == "opencode" && is_sqlite_file(&job.path) {
        let mut oc_opts = OpencodeIngestOptions {
            default_workdir: job.default_workdir.clone(),
            path_prefix_remap: job.path_prefix_remap.clone(),
            ..OpencodeIngestOptions::default()
        };
        oc_opts.open_config.max_batch_bytes = max_batch_bytes;
        let rep = ingest_opencode_sqlite_and_extract(
            pool,
            &job.path,
            &source_id,
            exclusion,
            redactor,
            now_unix,
            &oc_opts,
            job.extract_mode,
            WindowBudget::default(),
        )?;
        return Ok((
            rep.messages_upserted.saturating_add(rep.messages_updated),
            rep.telemetry.batches_committed,
        ));
    }
    let default_scope = resolve_scope(fallback_dir)?;
    let opts = IngestOptions {
        batch_size: 256,
        max_batch_bytes,
        default_workdir: job.default_workdir.clone(),
        path_prefix_remap: job.path_prefix_remap.clone(),
        ..IngestOptions::default()
    };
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
    Ok((out.messages_upserted, out.committed_offset.as_u64()))
}

fn is_sqlite_file(path: &PathBuf) -> bool {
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
