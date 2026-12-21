//! Bounded SQLite readers for cross-project / recent / forgotten-session recall (`DRS-213` / `DRS-289`).

use rusqlite::{Connection, params};
use std::collections::HashSet;

use rsvu_core::{
    ByteOffset, MessageId, RepoId, ResolvedScope, RsvuError, SessionId, SourceId, TopicKey,
    WorktreeId,
};

use crate::model::{ConfirmationState, DecisionScope, EvidencePointer, RecalledDecision};
use crate::promote_store::is_user_confirmed_host;
use crate::search_fts::map_fts_sql_err;

const CROSS_PROJECT_DECISION_LIMIT: i64 = 512;
const EMPTY_QUERY_RECENT_LIMIT: i64 = 128;

pub(crate) type ScopedDecisionList = Vec<(RecalledDecision, Option<RepoId>, Option<WorktreeId>)>;

pub(crate) type MsgRowTuple = (
    String,
    String,
    String,
    String,
    i64,
    i64,
    String,
    String,
    Option<String>,
    String,
    String,
);

pub(crate) fn query_repo_max_created_at(
    conn: &Connection,
    repo_id: &RepoId,
    allow_cross_project: bool,
) -> Result<i64, RsvuError> {
    if allow_cross_project {
        conn.query_row(
            "SELECT COALESCE(MAX(created_at), 0) FROM messages",
            [],
            |r| r.get(0),
        )
        .map_err(|e| map_fts_sql_err("recall_global_max_ts", e))
    } else {
        conn.query_row(
            "SELECT COALESCE(MAX(created_at), 0) FROM messages WHERE repo_id = ?1",
            params![repo_id.as_str()],
            |r| r.get(0),
        )
        .map_err(|e| map_fts_sql_err("recall_repo_max_ts", e))
    }
}

pub(crate) fn load_scoped_recall_decisions(
    conn: &Connection,
    scope: &ResolvedScope,
    include_global: bool,
) -> Result<(ScopedDecisionList, u64), RsvuError> {
    let (decisions, scanned) =
        crate::query_cache::load_scoped_active_decisions(conn, scope, include_global)?;
    let mapped = decisions
        .into_iter()
        .map(|d| {
            let (r, w) = match d.scope {
                DecisionScope::Global => (None, None),
                DecisionScope::Repo => (Some(scope.repo_id.clone()), None),
                DecisionScope::Worktree => {
                    (Some(scope.repo_id.clone()), Some(scope.worktree_id.clone()))
                }
            };
            (d, r, w)
        })
        .collect();
    Ok((mapped, scanned))
}

pub(crate) fn load_bounded_cross_project_decisions(
    conn: &Connection,
    include_global: bool,
) -> Result<(ScopedDecisionList, u64), RsvuError> {
    let sql = if include_global {
        "SELECT decision_id, scope_kind, repo_id, worktree_id, topic_key, confirmation_state, summary_text
         FROM decisions
         WHERE status = 'active'
         ORDER BY valid_from DESC, decision_id ASC
         LIMIT ?1"
    } else {
        "SELECT decision_id, scope_kind, repo_id, worktree_id, topic_key, confirmation_state, summary_text
         FROM decisions
         WHERE status = 'active' AND scope_kind != 'global'
         ORDER BY valid_from DESC, decision_id ASC
         LIMIT ?1"
    };
    let mut st = conn
        .prepare(sql)
        .map_err(|e| map_fts_sql_err("recall_xproj_prep", e))?;
    let mut ev_st = conn
        .prepare(
            "SELECT host, source_id, session_id, message_id, evidence_offset, created_at
             FROM decision_evidence WHERE decision_id = ?1
             ORDER BY created_at DESC, evidence_offset DESC LIMIT 8",
        )
        .map_err(|e| map_fts_sql_err("recall_xproj_ev_prep", e))?;
    let rows = st
        .query_map(params![CROSS_PROJECT_DECISION_LIMIT], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, Option<String>>(3)?,
                r.get::<_, Option<String>>(4)?,
                r.get::<_, String>(5)?,
                r.get::<_, String>(6)?,
            ))
        })
        .map_err(|e| map_fts_sql_err("recall_xproj_query", e))?;

    let mut out = Vec::new();
    let mut scanned = 0_u64;
    for item in rows {
        scanned = scanned.saturating_add(1);
        let (did, sk_str, r_str, wt_opt, tk_opt, conf_str, raw_summary) =
            item.map_err(|e| map_fts_sql_err("recall_xproj_row", e))?;
        let ev_rows = ev_st
            .query_map(params![&did], |er| {
                Ok((
                    er.get::<_, String>(0)?,
                    er.get::<_, String>(1)?,
                    er.get::<_, String>(2)?,
                    er.get::<_, String>(3)?,
                    er.get::<_, i64>(4)?,
                    er.get::<_, i64>(5)?,
                ))
            })
            .map_err(|e| map_fts_sql_err("recall_xproj_ev_exec", e))?;
        let mut evidence = Vec::new();
        for ev in ev_rows {
            let (h, sid, sess, mid, off, ts) =
                ev.map_err(|e| map_fts_sql_err("recall_xproj_ev_row", e))?;
            if let (Ok(source_id), Ok(session_id), Ok(message_id), Ok(evidence_offset)) = (
                SourceId::parse(&sid),
                SessionId::parse(&sess),
                MessageId::parse(&mid),
                ByteOffset::from_sqlite_i64(off),
            ) {
                evidence.push(EvidencePointer {
                    host: h,
                    source_id,
                    session_id,
                    message_id,
                    evidence_offset,
                    created_at: ts,
                });
            }
        }
        if evidence.is_empty() {
            continue;
        }
        let d_scope = match sk_str.as_str() {
            "repo" => DecisionScope::Repo,
            "global" => DecisionScope::Global,
            _ => DecisionScope::Worktree,
        };
        let confirmation = if conf_str == "confirmed" {
            ConfirmationState::Confirmed
        } else {
            ConfirmationState::Inferred
        };
        let user_confirmed = evidence.iter().any(|ev| is_user_confirmed_host(&ev.host));
        let (polarity, clean_summary) =
            crate::query_cache::decode_stored_summary_polarity(raw_summary);
        let dec = RecalledDecision {
            decision_id: did,
            scope: d_scope,
            confirmation,
            user_confirmed,
            polarity,
            topic_key: tk_opt
                .as_deref()
                .and_then(|s| TopicKey::from_persisted(s).ok()),
            summary_text: clean_summary,
            relevance_score: 0,
            evidence,
        };
        out.push((
            dec,
            RepoId::parse(&r_str).ok(),
            wt_opt.as_deref().and_then(|w| WorktreeId::parse(w).ok()),
        ));
    }
    Ok((out, scanned))
}

pub(crate) fn query_recent_messages(
    conn: &Connection,
    scope: &ResolvedScope,
    allow_cross_project: bool,
    include_global_rules: bool,
    harness_norm: Option<&str>,
    since_unix: Option<i64>,
) -> Result<Vec<MsgRowTuple>, RsvuError> {
    let include_global_int = i64::from(include_global_rules);
    if allow_cross_project {
        let mut st = conn
            .prepare(
                "SELECT m.host, m.source_id, m.session_id, m.message_id, m.byte_offset,
                        m.created_at, m.redacted_content, m.role, s.subpath, m.repo_id, m.worktree_id
                 FROM messages m
                 LEFT JOIN sessions s
                   ON s.host = m.host AND s.source_id = m.source_id AND s.session_id = m.session_id
                 WHERE (?1 IS NULL OR LOWER(m.host) = ?1)
                   AND (?2 IS NULL OR m.created_at >= ?2)
                   AND (?3 = 1 OR (
                       m.repo_id NOT IN ('rsvu-global', 'legacy-global')
                       AND NOT EXISTS (
                           SELECT 1
                           FROM decision_evidence de_g
                           JOIN decisions d_g ON d_g.decision_id = de_g.decision_id
                           WHERE de_g.host = m.host
                             AND de_g.source_id = m.source_id
                             AND de_g.session_id = m.session_id
                             AND de_g.message_id = m.message_id
                             AND d_g.scope_kind = 'global'
                       )
                   ))
                   AND NOT EXISTS (
                       SELECT 1
                       FROM decision_evidence de2
                       JOIN decisions d2 ON d2.decision_id = de2.decision_id
                       WHERE de2.host = m.host
                         AND de2.source_id = m.source_id
                         AND de2.session_id = m.session_id
                         AND de2.message_id = m.message_id
                         AND d2.status != 'active'
                   )
                 ORDER BY m.id DESC LIMIT ?4",
            )
            .map_err(|e| map_fts_sql_err("recall_recent_xproj_prep", e))?;
        let rows = st
            .query_map(
                params![
                    harness_norm,
                    since_unix,
                    include_global_int,
                    EMPTY_QUERY_RECENT_LIMIT
                ],
                decode_msg_tuple,
            )
            .map_err(|e| map_fts_sql_err("recall_recent_xproj_query", e))?;
        rows.collect::<Result<Vec<_>, _>>()
            .map_err(|e| map_fts_sql_err("recall_recent_xproj_row", e))
    } else {
        let mut st = conn
            .prepare(
                "SELECT m.host, m.source_id, m.session_id, m.message_id, m.byte_offset,
                        m.created_at, m.redacted_content, m.role, s.subpath, m.repo_id, m.worktree_id
                 FROM messages m
                 LEFT JOIN sessions s
                   ON s.host = m.host AND s.source_id = m.source_id AND s.session_id = m.session_id
                 WHERE m.repo_id = ?1 AND m.worktree_id = ?2
                   AND (?3 IS NULL OR LOWER(m.host) = ?3)
                   AND (?4 IS NULL OR m.created_at >= ?4)
                   AND NOT EXISTS (
                       SELECT 1
                       FROM decision_evidence de2
                       JOIN decisions d2 ON d2.decision_id = de2.decision_id
                       WHERE de2.host = m.host
                         AND de2.source_id = m.source_id
                         AND de2.session_id = m.session_id
                         AND de2.message_id = m.message_id
                         AND d2.status != 'active'
                   )
                 ORDER BY m.created_at DESC LIMIT ?5",
            )
            .map_err(|e| map_fts_sql_err("recall_recent_prep", e))?;
        let rows = st
            .query_map(
                params![
                    scope.repo_id.as_str(),
                    scope.worktree_id.as_str(),
                    harness_norm,
                    since_unix,
                    EMPTY_QUERY_RECENT_LIMIT
                ],
                decode_msg_tuple,
            )
            .map_err(|e| map_fts_sql_err("recall_recent_query", e))?;
        rows.collect::<Result<Vec<_>, _>>()
            .map_err(|e| map_fts_sql_err("recall_recent_row", e))
    }
}

pub(crate) fn load_forgotten_session_set(
    conn: &Connection,
) -> Result<HashSet<(String, String)>, RsvuError> {
    let mut st = conn
        .prepare("SELECT host, session_id FROM forgotten_sessions")
        .map_err(|e| map_fts_sql_err("recall_forgotten_prep", e))?;
    let rows = st
        .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))
        .map_err(|e| map_fts_sql_err("recall_forgotten_query", e))?;
    rows.collect::<Result<HashSet<_>, _>>()
        .map_err(|e| map_fts_sql_err("recall_forgotten_row", e))
}

pub(crate) fn decode_msg_tuple(r: &rusqlite::Row<'_>) -> rusqlite::Result<MsgRowTuple> {
    Ok((
        r.get(0)?,
        r.get(1)?,
        r.get(2)?,
        r.get(3)?,
        r.get(4)?,
        r.get(5)?,
        r.get(6)?,
        r.get(7)?,
        r.get(8)?,
        r.get(9)?,
        r.get(10)?,
    ))
}
