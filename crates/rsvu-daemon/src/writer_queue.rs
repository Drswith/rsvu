//! Single-writer serial queue executing deduplicated incremental ingest, forget, note, and promote jobs.

use rusqlite::params;
use serde_json::Value;
use std::collections::{HashSet, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, SyncSender};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Instant;

use rsvu_core::{RepoId, RsvuError, SessionId, SourceId, WorktreeId};
use rsvu_experience::{
    CandidatePolarity, IngestExtractMode, NoteWriteRequest, PromoteDecisionRequest,
    promote_decision, tighten_privacy_forget_session, write_confirmed_note_with_polarity,
};
use rsvu_ingest::{Redactor, load_effective_exclusion_policy};
use rsvu_storage::StoragePool;

use crate::config::{DaemonMetrics, SanitizedLogRecord, SanitizedLogSink};
use crate::external_poll::{
    CompletedDbStamps, CompletedJsonlStamps, JsonlFileStamp, SqliteFileStamp,
};
use crate::writer_ingest::execute_ingest_job;

#[derive(Debug)]
pub(crate) struct IngestJob {
    pub path: PathBuf,
    pub host: String,
    pub source_id: String,
    pub default_workdir: Option<PathBuf>,
    pub path_prefix_remap: Option<(PathBuf, PathBuf)>,
    pub watch_root: Option<PathBuf>,
    pub sqlite_stamp: Option<SqliteFileStamp>,
    pub jsonl_stamp: Option<JsonlFileStamp>,
    pub extract_mode: IngestExtractMode,
    pub reply: Option<SyncSender<Result<(usize, u64), RsvuError>>>,
}

impl IngestJob {
    pub(crate) fn hint(
        path: PathBuf,
        host: String,
        source_id: String,
        default_workdir: PathBuf,
        extract_mode: IngestExtractMode,
    ) -> Self {
        Self {
            path,
            host,
            source_id,
            default_workdir: Some(default_workdir),
            path_prefix_remap: None,
            watch_root: None,
            sqlite_stamp: None,
            jsonl_stamp: None,
            extract_mode,
            reply: None,
        }
    }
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

#[derive(Debug)]
pub(crate) enum NoteWriteAction {
    WriteNote {
        req: NoteWriteRequest,
        polarity: CandidatePolarity,
    },
    Promote(PromoteDecisionRequest),
}

#[derive(Debug)]
pub(crate) struct NoteWriteJob {
    pub action: NoteWriteAction,
    pub now_unix: i64,
    pub cancel: Option<Arc<AtomicBool>>,
    pub reply: SyncSender<Result<Value, RsvuError>>,
}

enum QueueItem {
    Ingest(IngestJob),
    Forget(ForgetJob),
    NoteWrite(NoteWriteJob),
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
    #[allow(clippy::too_many_arguments)]
    pub fn spawn(
        pool: Arc<StoragePool>,
        max_batch_bytes: usize,
        max_pending: usize,
        require_migrated_policy: bool,
        completed_db_stamps: CompletedDbStamps,
        completed_jsonl_stamps: CompletedJsonlStamps,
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
                    &completed_db_stamps,
                    &completed_jsonl_stamps,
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

    /// Enqueues a confirmed note write or decision promotion/rejection on the serial writer thread.
    pub fn enqueue_note_action_cancellable(
        &self,
        action: NoteWriteAction,
        now_unix: i64,
        cancel: Option<Arc<AtomicBool>>,
    ) -> Result<Value, RsvuError> {
        if cancel.as_ref().is_some_and(|c| c.load(Ordering::Acquire)) {
            return Err(RsvuError::Cancelled);
        }
        let (tx, rx) = mpsc::sync_channel(1);
        {
            let (lock, cvar) = &*self.state;
            let mut guard = lock.lock().map_err(|_| RsvuError::LockPoisoned)?;
            if guard.closed || cancel.as_ref().is_some_and(|c| c.load(Ordering::Acquire)) {
                return Err(RsvuError::Cancelled);
            }
            if guard.items.len() >= guard.max_pending {
                return Err(RsvuError::SqliteBusy);
            }
            guard.items.push_back(QueueItem::NoteWrite(NoteWriteJob {
                action,
                now_unix,
                cancel,
                reply: tx,
            }));
            cvar.notify_one();
        }
        rx.recv().map_err(|_| RsvuError::Cancelled)?
    }
}

#[allow(clippy::too_many_arguments)]
fn run_writer_loop(
    shared: &(Mutex<SharedQueue>, Condvar),
    pool: &StoragePool,
    require_migrated_policy: bool,
    redactor: &Redactor,
    max_batch_bytes: usize,
    completed_db_stamps: &CompletedDbStamps,
    completed_jsonl_stamps: &CompletedJsonlStamps,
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
                    Ok(exclusion) => execute_ingest_job(
                        pool,
                        &job,
                        &exclusion,
                        redactor,
                        max_batch_bytes,
                        completed_db_stamps,
                        completed_jsonl_stamps,
                        logs,
                    ),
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
            QueueItem::NoteWrite(job) => {
                if job
                    .cancel
                    .as_ref()
                    .is_some_and(|c| c.load(Ordering::Acquire))
                {
                    let _ = job.reply.send(Err(RsvuError::Cancelled));
                    continue;
                }
                let res = match load_effective_exclusion_policy(pool, require_migrated_policy) {
                    Ok(exclusion) => {
                        execute_note_action(pool, &exclusion, redactor, &job.action, job.now_unix)
                    }
                    Err(err) => Err(err),
                };
                let elapsed_us = u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);
                metrics.writes_completed.fetch_add(1, Ordering::Relaxed);
                logs.record(SanitizedLogRecord {
                    event: "writer_note",
                    count: u64::from(res.is_ok()),
                    elapsed_us,
                    error_code: res.as_ref().err().map(|_| "note_write_failed"),
                });
                let _ = job.reply.send(res);
            }
        }
    }
}

fn execute_note_action(
    pool: &StoragePool,
    exclusion: &rsvu_ingest::ExclusionPolicy,
    redactor: &Redactor,
    action: &NoteWriteAction,
    now_unix: i64,
) -> Result<Value, RsvuError> {
    match action {
        NoteWriteAction::WriteNote { req, polarity } => {
            let rec = write_confirmed_note_with_polarity(
                pool, exclusion, redactor, req, *polarity, now_unix,
            )?;
            serde_json::to_value(rec).map_err(|e| RsvuError::Storage {
                category: "encode_note",
                detail: e.to_string(),
            })
        }
        NoteWriteAction::Promote(prom_req) => {
            let rep = promote_decision(pool, exclusion, redactor, prom_req, now_unix)?;
            serde_json::to_value(rep).map_err(|e| RsvuError::Storage {
                category: "encode_promote",
                detail: e.to_string(),
            })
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
