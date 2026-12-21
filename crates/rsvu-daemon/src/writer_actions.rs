//! Serial writer action executors for `forget`, `note`, and `promote` jobs (`DRS-200` / `DRS-289`).

use rusqlite::params;
use serde_json::Value;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::mpsc::SyncSender;

use rsvu_core::{RepoId, RsvuError, SessionId, SourceId, WorktreeId};
use rsvu_experience::{
    CandidatePolarity, NoteWriteRequest, PromoteDecisionRequest, promote_decision,
    tighten_privacy_forget_session, write_confirmed_note_with_polarity,
};
use rsvu_ingest::{ExclusionPolicy, Redactor};
use rsvu_storage::StoragePool;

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

pub(crate) fn execute_note_action(
    pool: &StoragePool,
    exclusion: &ExclusionPolicy,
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

pub(crate) fn execute_forget_job(
    pool: &StoragePool,
    job: &ForgetJob,
) -> Result<ForgetOutcome, RsvuError> {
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
