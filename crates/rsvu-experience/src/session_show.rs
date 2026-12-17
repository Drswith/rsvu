//! Redacted session timeline browser (`rsvu show <session_id>`) with `--turn`/`--offset`/`--limit`
//! pagination, `(RepoId, WorktreeId)` isolation, and anti-prompt-injection framing (`DRS-213`).

use std::path::PathBuf;

use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};

use rsvu_core::{
    ByteOffset, RepoId, RsvuError, SessionId, SourceId, TurnSeq, WorktreeId, resolve_scope,
};

use crate::evidence::{EvidenceActionEntry, EvidenceLinkedDecision, EvidenceMessageEntry};
use crate::recall_format::normalize_harness_alias;
use crate::recall_sql::load_forgotten_session_set;
use crate::session_show_format::{load_session_actions, load_session_decisions};

/// Explicit-context request for browsing a redacted session transcript (`rsvu show`).
#[derive(Debug, Clone)]
pub struct SessionShowRequest {
    /// Explicit caller working directory (`AGENTS.md` §1.2: never infer in daemon).
    pub cwd: PathBuf,
    /// Exact session identifier or unambiguous prefix.
    pub session_query: String,
    /// Optional harness/host filter (`"codex"`, `"cursor"`, ...).
    pub harness_filter: Option<String>,
    /// Optional inclusive starting turn sequence (`--turn`).
    pub from_turn: Option<TurnSeq>,
    /// Optional inclusive starting byte/evidence offset (`--offset`).
    pub from_offset: Option<ByteOffset>,
    /// Maximum turns/messages to return in this slice (`>= 1`).
    pub limit: usize,
    /// Character budget across message bodies (`>= 128`).
    pub max_chars: usize,
    /// Explicit opt-in to view sessions belonging to other repositories or worktrees.
    pub allow_cross_project: bool,
}

/// Redacted session context, coding actions, and active decisions returned by [`read_session_turns_with_conn`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionShowResponse {
    /// Owning repository identity.
    pub repo_id: RepoId,
    /// Owning worktree identity.
    pub worktree_id: WorktreeId,
    /// Upstream host identifier.
    pub host: String,
    /// Upstream source identifier.
    pub source_id: SourceId,
    /// Resolved full session identifier.
    pub session_id: SessionId,
    /// Monorepo subpath if recorded.
    pub subpath: Option<String>,
    /// Session start Unix timestamp (seconds).
    pub started_at: i64,
    /// Session last update Unix timestamp (seconds).
    pub updated_at: i64,
    /// Total redacted messages indexed in this session.
    pub total_messages: usize,
    /// Ordered redacted messages in the selected turn/offset slice.
    pub messages: Vec<EvidenceMessageEntry>,
    /// Coding actions aligned to the displayed turn window.
    pub actions: Vec<EvidenceActionEntry>,
    /// Active decisions supported by messages in this session slice.
    pub linked_decisions: Vec<EvidenceLinkedDecision>,
    /// True if more messages exist after this slice or message bodies hit `max_chars`.
    pub truncated: bool,
}

struct SessionRow {
    host: String,
    source_id: SourceId,
    session_id: SessionId,
    repo_id: RepoId,
    worktree_id: WorktreeId,
    subpath: Option<String>,
    started_at: i64,
    updated_at: i64,
}

/// Reads redacted conversation turns, actions, and linked decisions for a session (`DRS-213`).
///
/// Enforces `(RepoId, WorktreeId)` isolation unless `req.allow_cross_project` is true and
/// suppresses forgotten sessions (`forgotten_sessions`).
///
/// # Examples
/// ```
/// use rsvu_core::RsvuError;
/// use rsvu_experience::{SessionShowRequest, read_session_turns_with_conn};
/// use rsvu_ingest::fts5_code_zh_callback;
/// use rsvu_storage::{CustomTokenizer, MemoryBudget, StoragePool, TokenizerKind};
///
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let tmp = tempfile::tempdir()?;
/// let repo = tmp.path().join("repo");
/// std::fs::create_dir_all(&repo)?;
/// let db_path = tmp.path().join("show.db");
/// let _pool = StoragePool::open_with_tokenizer(
///     &db_path, MemoryBudget::default(), TokenizerKind::RsvuCodeZhV1,
///     Some(CustomTokenizer { name: "rsvu_code_zh", callback: fts5_code_zh_callback }),
/// )?;
/// let ro = rsvu_storage::open_readonly_query_connection(&db_path, 4096, 500)?;
/// let err = read_session_turns_with_conn(&ro, &SessionShowRequest {
///     cwd: repo,
///     session_query: "missing-session".to_owned(),
///     harness_filter: None,
///     from_turn: None,
///     from_offset: None,
///     limit: 20,
///     max_chars: 4000,
///     allow_cross_project: false,
/// }).unwrap_err();
/// assert!(matches!(err, RsvuError::NotFound { resource: "session" }));
/// # Ok(())
/// # }
/// ```
pub fn read_session_turns_with_conn(
    conn: &Connection,
    req: &SessionShowRequest,
) -> Result<SessionShowResponse, RsvuError> {
    let q = req.session_query.trim();
    if q.is_empty() {
        return Err(RsvuError::InvalidDomainValue {
            field: "session_id",
            reason: "session_id cannot be empty".to_owned(),
        });
    }
    let scope = resolve_scope(&req.cwd)?;
    let forgotten = load_forgotten_session_set(conn)?;
    let harness_norm = req
        .harness_filter
        .as_deref()
        .map(normalize_harness_alias)
        .filter(|s| !s.is_empty());

    let like_pat = format!("{}%", escape_sql_like(q));
    let in_scope: Vec<SessionRow> = if req.allow_cross_project {
        query_matching_sessions(
            conn,
            q,
            &like_pat,
            None,
            harness_norm.as_deref(),
            &forgotten,
        )?
    } else {
        query_matching_sessions(
            conn,
            q,
            &like_pat,
            Some(&scope),
            harness_norm.as_deref(),
            &forgotten,
        )?
    };

    if in_scope.is_empty() {
        let out_of_scope = if req.allow_cross_project {
            false
        } else {
            has_cross_project_session_match(conn, q, &like_pat, harness_norm.as_deref())?
        };
        return Err(if out_of_scope {
            RsvuError::UnauthorizedCrossProject {
                detail: "session belongs to a different repository or isolated worktree".to_owned(),
            }
        } else {
            RsvuError::NotFound {
                resource: "session",
            }
        });
    }

    let exact_matches: Vec<SessionRow> = in_scope
        .iter()
        .filter(|s| s.session_id.as_str() == q)
        .map(|s| SessionRow {
            host: s.host.clone(),
            source_id: s.source_id.clone(),
            session_id: s.session_id.clone(),
            repo_id: s.repo_id.clone(),
            worktree_id: s.worktree_id.clone(),
            subpath: s.subpath.clone(),
            started_at: s.started_at,
            updated_at: s.updated_at,
        })
        .collect();
    let pool = if exact_matches.is_empty() {
        in_scope
    } else {
        exact_matches
    };
    if pool.len() > 1 {
        return Err(RsvuError::InvalidDomainValue {
            field: "session_id",
            reason: format!(
                "ambiguous session '{q}' ({} matches; pass full ID or --harness)",
                pool.len()
            ),
        });
    }
    let Some(target) = pool.into_iter().next() else {
        return Err(RsvuError::NotFound {
            resource: "session",
        });
    };

    let total_messages_i64: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM messages WHERE host = ?1 AND source_id = ?2 AND session_id = ?3",
            params![
                &target.host,
                target.source_id.as_str(),
                target.session_id.as_str()
            ],
            |r| r.get(0),
        )
        .map_err(map_show_err)?;
    let total_messages = usize::try_from(total_messages_i64.max(0)).unwrap_or(0);

    let min_turn = req.from_turn.map_or(0_i64, TurnSeq::to_sqlite_i64);
    let min_offset = match req.from_offset {
        Some(off) => off.to_sqlite_i64()?,
        None => 0_i64,
    };
    let page_limit = i64::try_from(req.limit.clamp(1, 200)).unwrap_or(200);
    let char_budget = req.max_chars.max(128);

    let mut msg_st = conn
        .prepare(
            "SELECT message_id, turn_seq, role, created_at, byte_offset, redacted_content
             FROM messages
             WHERE host = ?1 AND source_id = ?2 AND session_id = ?3
               AND turn_seq >= ?4 AND byte_offset >= ?5
             ORDER BY turn_seq ASC, byte_offset ASC
             LIMIT ?6",
        )
        .map_err(map_show_err)?;
    let raw_msgs = msg_st
        .query_map(
            params![
                &target.host,
                target.source_id.as_str(),
                target.session_id.as_str(),
                min_turn,
                min_offset,
                page_limit + 1
            ],
            |r| {
                let seq_raw: i64 = r.get(1)?;
                let off_raw: i64 = r.get(4)?;
                Ok(EvidenceMessageEntry {
                    message_id: r.get(0)?,
                    turn_seq: u32::try_from(seq_raw.max(0)).unwrap_or(0),
                    role: r.get(2)?,
                    created_at: r.get(3)?,
                    evidence_offset: u64::try_from(off_raw.max(0)).unwrap_or(0),
                    is_target: false,
                    redacted_content: r.get(5)?,
                })
            },
        )
        .map_err(map_show_err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(map_show_err)?;

    let has_more_rows = raw_msgs.len() > usize::try_from(page_limit).unwrap_or(200);
    let mut messages = Vec::new();
    let mut used_chars = 0_usize;
    let mut truncated = has_more_rows;
    for mut entry in raw_msgs
        .into_iter()
        .take(usize::try_from(page_limit).unwrap_or(200))
    {
        let len = entry.redacted_content.chars().count();
        if messages.is_empty() {
            if len > char_budget {
                entry.redacted_content = entry.redacted_content.chars().take(char_budget).collect();
                used_chars = char_budget;
                truncated = true;
            } else {
                used_chars = len;
            }
            messages.push(entry);
            continue;
        }
        if used_chars.saturating_add(len) > char_budget {
            truncated = true;
            break;
        }
        used_chars = used_chars.saturating_add(len);
        messages.push(entry);
    }

    let (actions, linked_decisions) =
        if let (Some(first), Some(last)) = (messages.first(), messages.last()) {
            (
                load_session_actions(
                    conn,
                    &target.host,
                    &target.source_id,
                    &target.session_id,
                    i64::from(first.turn_seq),
                    i64::from(last.turn_seq),
                )?,
                load_session_decisions(conn, &target.host, &target.source_id, &target.session_id)?,
            )
        } else {
            (Vec::new(), Vec::new())
        };

    Ok(SessionShowResponse {
        repo_id: target.repo_id,
        worktree_id: target.worktree_id,
        host: target.host,
        source_id: target.source_id,
        session_id: target.session_id,
        subpath: target.subpath,
        started_at: target.started_at,
        updated_at: target.updated_at,
        total_messages,
        messages,
        actions,
        linked_decisions,
        truncated,
    })
}

fn query_matching_sessions(
    conn: &Connection,
    exact_q: &str,
    like_pat: &str,
    scope: Option<&rsvu_core::ResolvedScope>,
    harness_norm: Option<&str>,
    forgotten: &std::collections::HashSet<(String, String)>,
) -> Result<Vec<SessionRow>, RsvuError> {
    let sql = if scope.is_some() {
        "SELECT s.host, s.source_id, s.session_id, s.repo_id, s.worktree_id, s.subpath, s.started_at, s.updated_at
         FROM sessions s
         WHERE s.repo_id = ?4 AND s.worktree_id = ?5
           AND (s.session_id = ?1 OR s.session_id LIKE ?2 ESCAPE '\\')
           AND (?3 IS NULL OR LOWER(s.host) = ?3)
           AND NOT EXISTS (
               SELECT 1 FROM forgotten_sessions f
               WHERE (f.host = s.host OR f.host = '*') AND f.session_id = s.session_id
           )
         ORDER BY CASE WHEN s.session_id = ?1 THEN 0 ELSE 1 END, s.updated_at DESC
         LIMIT 32"
    } else {
        "SELECT s.host, s.source_id, s.session_id, s.repo_id, s.worktree_id, s.subpath, s.started_at, s.updated_at
         FROM sessions s
         WHERE (s.session_id = ?1 OR s.session_id LIKE ?2 ESCAPE '\\')
           AND (?3 IS NULL OR LOWER(s.host) = ?3)
           AND NOT EXISTS (
               SELECT 1 FROM forgotten_sessions f
               WHERE (f.host = s.host OR f.host = '*') AND f.session_id = s.session_id
           )
         ORDER BY CASE WHEN s.session_id = ?1 THEN 0 ELSE 1 END, s.updated_at DESC
         LIMIT 32"
    };
    let mut st = conn.prepare(sql).map_err(map_show_err)?;
    let mapper = |r: &rusqlite::Row<'_>| {
        Ok((
            r.get::<_, String>(0)?,
            r.get::<_, String>(1)?,
            r.get::<_, String>(2)?,
            r.get::<_, String>(3)?,
            r.get::<_, String>(4)?,
            r.get::<_, Option<String>>(5)?,
            r.get::<_, i64>(6)?,
            r.get::<_, i64>(7)?,
        ))
    };
    let rows = if let Some(sc) = scope {
        st.query_map(
            params![
                exact_q,
                like_pat,
                harness_norm,
                sc.repo_id.as_str(),
                sc.worktree_id.as_str()
            ],
            mapper,
        )
    } else {
        st.query_map(params![exact_q, like_pat, harness_norm], mapper)
    }
    .map_err(map_show_err)?;

    let mut out = Vec::new();
    for item in rows {
        let (h, sid_raw, sess_raw, r_str, w_str, subpath, started_at, updated_at) =
            item.map_err(map_show_err)?;
        if forgotten.contains(&(h.clone(), sess_raw.clone()))
            || harness_norm.is_some_and(|hn| normalize_harness_alias(&h) != hn)
        {
            continue;
        }
        let (Ok(source_id), Ok(session_id), Ok(repo_id), Ok(worktree_id)) = (
            SourceId::parse(&sid_raw),
            SessionId::parse(&sess_raw),
            RepoId::parse(&r_str),
            WorktreeId::parse(&w_str),
        ) else {
            continue;
        };
        out.push(SessionRow {
            host: h,
            source_id,
            session_id,
            repo_id,
            worktree_id,
            subpath,
            started_at,
            updated_at,
        });
    }
    Ok(out)
}

fn has_cross_project_session_match(
    conn: &Connection,
    exact_q: &str,
    like_pat: &str,
    harness_norm: Option<&str>,
) -> Result<bool, RsvuError> {
    let found: Option<i64> = conn
        .query_row(
            "SELECT 1 FROM sessions s
             WHERE (s.session_id = ?1 OR s.session_id LIKE ?2 ESCAPE '\\')
               AND (?3 IS NULL OR LOWER(s.host) = ?3)
               AND NOT EXISTS (
                   SELECT 1 FROM forgotten_sessions f
                   WHERE (f.host = s.host OR f.host = '*') AND f.session_id = s.session_id
               )
             LIMIT 1",
            params![exact_q, like_pat, harness_norm],
            |r| r.get(0),
        )
        .optional()
        .map_err(map_show_err)?;
    Ok(found.is_some())
}

fn escape_sql_like(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        if matches!(ch, '\\' | '%' | '_') {
            out.push('\\');
        }
        out.push(ch);
    }
    out
}

fn map_show_err(err: rusqlite::Error) -> RsvuError {
    RsvuError::Storage {
        category: "session_show",
        detail: err.to_string(),
    }
}
