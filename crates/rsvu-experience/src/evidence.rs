//! On-demand original evidence & neighboring turn deep-read (`DRS-205`).

use std::path::PathBuf;

use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};

use rsvu_core::{ByteOffset, RepoId, RsvuError, SessionId, SourceId, WorktreeId, resolve_scope};

/// Explicit-context request to inspect original redacted context around an evidence coordinate.
#[derive(Debug, Clone)]
pub struct EvidenceReadRequest {
    /// Explicit caller working directory (`AGENTS.md` §1.2: never infer `cwd`).
    pub cwd: PathBuf,
    /// Upstream host identifier (`"codex"`, `"cursor"`, ...).
    pub host: String,
    /// Upstream source identifier.
    pub source_id: SourceId,
    /// Conversation session identifier.
    pub session_id: SessionId,
    /// Exact evidence byte offset (or Cursor deterministic 53-bit PK offset).
    pub evidence_offset: ByteOffset,
    /// Number of preceding turns inside the same session to include (`0..=10`).
    pub context_before: usize,
    /// Number of following turns inside the same session to include (`0..=10`).
    pub context_after: usize,
    /// Total character budget across returned message bodies (`>= 128`).
    pub max_chars: usize,
    /// Explicit cross-project authorization flag (default `false`).
    pub allow_cross_project: bool,
}

/// One redacted message turn returned within the deep-read context window.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EvidenceMessageEntry {
    /// Message identifier within the session.
    pub message_id: String,
    /// Monotonic turn sequence.
    pub turn_seq: u32,
    /// Normalized speaker role.
    pub role: String,
    /// Unix timestamp in seconds.
    pub created_at: i64,
    /// Stored evidence offset.
    pub evidence_offset: u64,
    /// True if this entry is the exact target coordinate requested.
    pub is_target: bool,
    /// Redacted message content (UTF-8 safely truncated when budget exceeded).
    pub redacted_content: String,
}

/// Sanitized coding action associated with turns in the deep-read window.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EvidenceActionEntry {
    /// Stable action identifier.
    pub action_id: String,
    /// Turn sequence in which the action occurred.
    pub turn_seq: u32,
    /// Action category (`"edit"` or `"command"`).
    pub action_kind: String,
    /// Optional repository-relative path.
    pub rel_path: Option<String>,
    /// Optional redacted command name.
    pub command_name: Option<String>,
    /// Optional process exit code.
    pub exit_code: Option<i32>,
    /// Whether the action was reverted/rejected.
    pub reverted: bool,
    /// Stored action evidence offset.
    pub evidence_offset: u64,
}

/// Active decision referencing the target evidence coordinate.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EvidenceLinkedDecision {
    /// Decision identifier.
    pub decision_id: String,
    /// Visibility tier (`"repo"`, `"worktree"`, `"global"`).
    pub scope_kind: String,
    /// Optional deterministic topic key.
    pub topic_key: Option<String>,
    /// `"confirmed"` or `"inferred"`.
    pub confirmation_state: String,
    /// Active summary claim.
    pub summary_text: String,
}

/// Structured response returned by [`read_evidence_with_conn`] and MCP `rsvu_read_evidence`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EvidenceReadResponse {
    /// Repository identity owning the target evidence.
    pub repo_id: RepoId,
    /// Worktree identity owning the target evidence.
    pub worktree_id: WorktreeId,
    /// Upstream host identifier.
    pub host: String,
    /// Upstream source identifier.
    pub source_id: String,
    /// Session identifier.
    pub session_id: String,
    /// Target evidence offset requested.
    pub target_offset: u64,
    /// Target message identifier resolved for the coordinate.
    pub target_message_id: String,
    /// Target turn sequence.
    pub target_turn_seq: u32,
    /// Ordered context messages centered around the target turn.
    pub messages: Vec<EvidenceMessageEntry>,
    /// Ordered actions recorded within the same turn window.
    pub actions: Vec<EvidenceActionEntry>,
    /// Active decisions backed by the target evidence.
    pub linked_decisions: Vec<EvidenceLinkedDecision>,
    /// True when one or more messages were omitted or truncated to fit `max_chars`.
    pub truncated: bool,
}

struct TargetRow {
    message_id: String,
    repo_id: RepoId,
    worktree_id: WorktreeId,
    turn_seq: u32,
}

/// Reads original redacted messages, actions, and linked decisions for `(host, source_id, session_id, evidence_offset)`.
///
/// Enforces `(RepoId, WorktreeId)` isolation; sibling worktrees reading repo-shared confirmed evidence
/// receive only the exact supporting turn and `repo`/`global` decisions without leaking private neighboring turns.
///
/// # Examples
/// ```
/// use rsvu_core::{ByteOffset, RsvuError, SessionId, SourceId};
/// use rsvu_experience::{EvidenceReadRequest, read_evidence_with_conn};
/// use rsvu_ingest::fts5_code_zh_callback;
/// use rsvu_storage::{CustomTokenizer, MemoryBudget, StoragePool, TokenizerKind};
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let tmp = tempfile::tempdir()?;
/// let repo = tmp.path().join("repo");
/// std::fs::create_dir_all(&repo)?;
/// let db_path = tmp.path().join("ev.db");
/// let _pool = StoragePool::open_with_tokenizer(
///     &db_path, MemoryBudget::default(), TokenizerKind::RsvuCodeZhV1,
///     Some(CustomTokenizer { name: "rsvu_code_zh", callback: fts5_code_zh_callback }),
/// )?;
/// let ro = rsvu_storage::open_readonly_query_connection(&db_path, 4096, 500)?;
/// let err = read_evidence_with_conn(&ro, &EvidenceReadRequest {
///     cwd: repo, host: "cursor".into(), source_id: SourceId::parse("src-1")?,
///     session_id: SessionId::parse("s-1")?, evidence_offset: ByteOffset::new(42),
///     context_before: 2, context_after: 2, max_chars: 2000, allow_cross_project: false,
/// }).unwrap_err();
/// assert!(matches!(err, RsvuError::NotFound { resource: "evidence" }));
/// # Ok(())
/// # }
/// ```
pub fn read_evidence_with_conn(
    conn: &Connection,
    req: &EvidenceReadRequest,
) -> Result<EvidenceReadResponse, RsvuError> {
    if req.host.trim().is_empty() {
        return Err(RsvuError::InvalidDomainValue {
            field: "host",
            reason: "host must be non-empty".to_owned(),
        });
    }
    let scope = resolve_scope(&req.cwd)?;
    let offset_i64 = req.evidence_offset.to_sqlite_i64()?;
    let target = resolve_target_row(conn, req, offset_i64)?.ok_or(RsvuError::NotFound {
        resource: "evidence",
    })?;

    let repo_shared_only = authorize_visibility(
        conn,
        &scope.repo_id,
        &scope.worktree_id,
        req,
        &target,
        offset_i64,
    )?;

    let (min_turn, max_turn) = if repo_shared_only {
        (i64::from(target.turn_seq), i64::from(target.turn_seq))
    } else {
        let before = u32::try_from(req.context_before.min(10)).unwrap_or(10);
        let after = u32::try_from(req.context_after.min(10)).unwrap_or(10);
        (
            i64::from(target.turn_seq.saturating_sub(before)),
            i64::from(target.turn_seq.saturating_add(after)),
        )
    };
    let char_budget = req.max_chars.max(128);
    let (messages, truncated) = load_bounded_window_messages(
        conn,
        req,
        &target,
        offset_i64,
        min_turn,
        max_turn,
        char_budget,
        repo_shared_only,
    )?;
    let actions = if repo_shared_only {
        Vec::new()
    } else {
        load_window_actions(conn, req, &target, min_turn, max_turn)?
    };
    let linked_decisions = load_linked_decisions(conn, req, &target, offset_i64, repo_shared_only)?;

    Ok(EvidenceReadResponse {
        repo_id: target.repo_id,
        worktree_id: target.worktree_id,
        host: req.host.clone(),
        source_id: req.source_id.as_str().to_owned(),
        session_id: req.session_id.as_str().to_owned(),
        target_offset: req.evidence_offset.as_u64(),
        target_message_id: target.message_id,
        target_turn_seq: target.turn_seq,
        messages,
        actions,
        linked_decisions,
        truncated,
    })
}

fn resolve_target_row(
    conn: &Connection,
    req: &EvidenceReadRequest,
    offset_i64: i64,
) -> Result<Option<TargetRow>, RsvuError> {
    let direct: Option<(String, String, String, i64)> = conn
        .query_row(
            "SELECT message_id, repo_id, worktree_id, turn_seq FROM messages
             WHERE host = ?1 AND source_id = ?2 AND session_id = ?3 AND byte_offset = ?4 LIMIT 1",
            params![
                &req.host,
                req.source_id.as_str(),
                req.session_id.as_str(),
                offset_i64
            ],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .optional()
        .map_err(map_ev_err)?;
    let row = match direct {
        Some(v) => Some(v),
        None => conn
            .query_row(
                "SELECT m.message_id, m.repo_id, m.worktree_id, m.turn_seq
                 FROM actions a
                 JOIN messages m
                   ON m.host = a.host AND m.source_id = a.source_id
                  AND m.session_id = a.session_id AND m.turn_seq <= a.turn_seq
                 WHERE a.host = ?1 AND a.source_id = ?2 AND a.session_id = ?3 AND a.evidence_offset = ?4
                 ORDER BY m.turn_seq DESC LIMIT 1",
                params![&req.host, req.source_id.as_str(), req.session_id.as_str(), offset_i64],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .optional()
            .map_err(map_ev_err)?,
    };
    let Some((mid, rp, wt, seq_raw)) = row else {
        return Ok(None);
    };
    Ok(Some(TargetRow {
        message_id: mid,
        repo_id: RepoId::parse(&rp)?,
        worktree_id: WorktreeId::parse(&wt)?,
        turn_seq: u32::try_from(seq_raw.max(0)).unwrap_or(0),
    }))
}

fn authorize_visibility(
    conn: &Connection,
    caller_repo: &RepoId,
    caller_wt: &WorktreeId,
    req: &EvidenceReadRequest,
    target: &TargetRow,
    offset_i64: i64,
) -> Result<bool, RsvuError> {
    if req.allow_cross_project
        || (&target.repo_id == caller_repo && &target.worktree_id == caller_wt)
    {
        return Ok(false);
    }
    if &target.repo_id == caller_repo {
        let is_repo_shared: bool = conn
            .query_row(
                "SELECT EXISTS(
                    SELECT 1 FROM decision_evidence de
                    JOIN decisions d ON d.decision_id = de.decision_id
                    WHERE d.repo_id = ?1 AND d.scope_kind = 'repo' AND d.status = 'active'
                      AND de.host = ?2 AND de.source_id = ?3 AND de.session_id = ?4
                      AND (de.message_id = ?5 OR de.evidence_offset = ?6)
                 )",
                params![
                    caller_repo.as_str(),
                    &req.host,
                    req.source_id.as_str(),
                    req.session_id.as_str(),
                    &target.message_id,
                    offset_i64
                ],
                |r| r.get(0),
            )
            .map_err(map_ev_err)?;
        if is_repo_shared {
            return Ok(true);
        }
    }
    Err(RsvuError::UnauthorizedCrossProject {
        detail: "evidence record belongs to a different repository or isolated worktree".to_owned(),
    })
}

#[allow(clippy::too_many_arguments)]
fn load_bounded_window_messages(
    conn: &Connection,
    req: &EvidenceReadRequest,
    target: &TargetRow,
    offset_i64: i64,
    min_turn: i64,
    max_turn: i64,
    char_budget: usize,
    target_only: bool,
) -> Result<(Vec<EvidenceMessageEntry>, bool), RsvuError> {
    let mut st = conn
        .prepare(
            "SELECT message_id, turn_seq, role, created_at, byte_offset, redacted_content
             FROM messages
             WHERE host = ?1 AND source_id = ?2 AND session_id = ?3
               AND repo_id = ?4 AND worktree_id = ?5
               AND turn_seq >= ?6 AND turn_seq <= ?7
             ORDER BY turn_seq ASC, byte_offset ASC",
        )
        .map_err(map_ev_err)?;
    let rows = st
        .query_map(
            params![
                &req.host,
                req.source_id.as_str(),
                req.session_id.as_str(),
                target.repo_id.as_str(),
                target.worktree_id.as_str(),
                min_turn,
                max_turn
            ],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, i64>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, i64>(3)?,
                    r.get::<_, i64>(4)?,
                    r.get::<_, String>(5)?,
                ))
            },
        )
        .map_err(map_ev_err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(map_ev_err)?;

    let mut out = Vec::new();
    let mut used_chars = 0_usize;
    let mut truncated = false;
    for (mid, seq_raw, role, ts, off, body) in rows {
        let is_target = mid == target.message_id || off == offset_i64;
        if target_only && !is_target {
            continue;
        }
        let len = body.chars().count();
        if used_chars.saturating_add(len) > char_budget {
            truncated = true;
            if is_target {
                let clipped: String = body.chars().take(char_budget).collect();
                used_chars = char_budget;
                out.push(EvidenceMessageEntry {
                    message_id: mid,
                    turn_seq: u32::try_from(seq_raw.max(0)).unwrap_or(0),
                    role,
                    created_at: ts,
                    evidence_offset: u64::try_from(off.max(0)).unwrap_or(0),
                    is_target,
                    redacted_content: clipped,
                });
            }
            continue;
        }
        used_chars = used_chars.saturating_add(len);
        out.push(EvidenceMessageEntry {
            message_id: mid,
            turn_seq: u32::try_from(seq_raw.max(0)).unwrap_or(0),
            role,
            created_at: ts,
            evidence_offset: u64::try_from(off.max(0)).unwrap_or(0),
            is_target,
            redacted_content: body,
        });
    }
    Ok((out, truncated))
}

fn load_window_actions(
    conn: &Connection,
    req: &EvidenceReadRequest,
    target: &TargetRow,
    min_turn: i64,
    max_turn: i64,
) -> Result<Vec<EvidenceActionEntry>, RsvuError> {
    let mut st = conn
        .prepare(
            "SELECT action_id, turn_seq, action_kind, rel_path, command_name, exit_code, reverted, evidence_offset
             FROM actions
             WHERE host = ?1 AND source_id = ?2 AND session_id = ?3
               AND repo_id = ?4 AND worktree_id = ?5 AND turn_seq >= ?6 AND turn_seq <= ?7
             ORDER BY turn_seq ASC, id ASC",
        )
        .map_err(map_ev_err)?;
    let rows = st
        .query_map(
            params![
                &req.host,
                req.source_id.as_str(),
                req.session_id.as_str(),
                target.repo_id.as_str(),
                target.worktree_id.as_str(),
                min_turn,
                max_turn
            ],
            |r| {
                Ok(EvidenceActionEntry {
                    action_id: r.get(0)?,
                    turn_seq: u32::try_from(r.get::<_, i64>(1)?.max(0)).unwrap_or(0),
                    action_kind: r.get(2)?,
                    rel_path: r.get(3)?,
                    command_name: r.get(4)?,
                    exit_code: r.get(5)?,
                    reverted: r.get::<_, i64>(6)? != 0,
                    evidence_offset: u64::try_from(r.get::<_, i64>(7)?.max(0)).unwrap_or(0),
                })
            },
        )
        .map_err(map_ev_err)?;
    rows.collect::<Result<Vec<_>, _>>().map_err(map_ev_err)
}

fn load_linked_decisions(
    conn: &Connection,
    req: &EvidenceReadRequest,
    target: &TargetRow,
    offset_i64: i64,
    repo_shared_only: bool,
) -> Result<Vec<EvidenceLinkedDecision>, RsvuError> {
    let sql = if repo_shared_only {
        "SELECT DISTINCT d.decision_id, d.scope_kind, d.topic_key, d.confirmation_state, d.summary_text
         FROM decision_evidence de JOIN decisions d ON d.decision_id = de.decision_id
         WHERE de.host = ?1 AND de.source_id = ?2 AND de.session_id = ?3
           AND (de.message_id = ?4 OR de.evidence_offset = ?5)
           AND d.status = 'active' AND d.scope_kind IN ('repo', 'global')"
    } else {
        "SELECT DISTINCT d.decision_id, d.scope_kind, d.topic_key, d.confirmation_state, d.summary_text
         FROM decision_evidence de JOIN decisions d ON d.decision_id = de.decision_id
         WHERE de.host = ?1 AND de.source_id = ?2 AND de.session_id = ?3
           AND (de.message_id = ?4 OR de.evidence_offset = ?5) AND d.status = 'active'"
    };
    let mut st = conn.prepare(sql).map_err(map_ev_err)?;
    let rows = st
        .query_map(
            params![
                &req.host,
                req.source_id.as_str(),
                req.session_id.as_str(),
                &target.message_id,
                offset_i64
            ],
            |r| {
                Ok(EvidenceLinkedDecision {
                    decision_id: r.get(0)?,
                    scope_kind: r.get(1)?,
                    topic_key: r.get(2)?,
                    confirmation_state: r.get(3)?,
                    summary_text: r.get(4)?,
                })
            },
        )
        .map_err(map_ev_err)?;
    rows.collect::<Result<Vec<_>, _>>().map_err(map_ev_err)
}

fn map_ev_err(err: rusqlite::Error) -> RsvuError {
    RsvuError::Storage {
        category: "evidence_read",
        detail: err.to_string(),
    }
}
