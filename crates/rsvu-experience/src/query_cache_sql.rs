//! SQLite active-decision loader and summary polarity decoder for [`ProjectExperienceEngine`] (`DRS-289`).

use rusqlite::{Connection, params};

use rsvu_core::{ByteOffset, MessageId, ResolvedScope, RsvuError, SessionId, SourceId, TopicKey};

use crate::model::{
    CandidatePolarity, ConfirmationState, DecisionScope, EvidencePointer, RecalledDecision,
};
use crate::promote_store::is_user_confirmed_host;

const SCOPED_ACTIVE_DECISIONS_LOCAL_SQL: &str = "
    SELECT decision_id, scope_kind, topic_key, confirmation_state, summary_text, valid_from
    FROM decisions
    WHERE repo_id = ?1 AND scope_kind = 'repo' AND status = 'active' AND confirmation_state = 'confirmed'
    UNION ALL
    SELECT decision_id, scope_kind, topic_key, confirmation_state, summary_text, valid_from
    FROM decisions
    WHERE repo_id = ?1 AND scope_kind = 'worktree' AND worktree_id = ?2 AND status = 'active'
    ORDER BY valid_from DESC, decision_id ASC";

const SCOPED_ACTIVE_DECISIONS_WITH_GLOBAL_SQL: &str = "
    SELECT decision_id, scope_kind, topic_key, confirmation_state, summary_text, valid_from
    FROM decisions
    WHERE repo_id = ?1 AND scope_kind = 'repo' AND status = 'active' AND confirmation_state = 'confirmed'
    UNION ALL
    SELECT decision_id, scope_kind, topic_key, confirmation_state, summary_text, valid_from
    FROM decisions
    WHERE repo_id = ?1 AND scope_kind = 'worktree' AND worktree_id = ?2 AND status = 'active'
    UNION ALL
    SELECT decision_id, scope_kind, topic_key, confirmation_state, summary_text, valid_from
    FROM decisions
    WHERE scope_kind = 'global' AND status = 'active' AND confirmation_state = 'confirmed'
    ORDER BY valid_from DESC, decision_id ASC";

/// Returns the indexed `UNION ALL` SQL used for scoped active-decision loading (test/plan audit).
#[must_use]
pub const fn scoped_active_decisions_sql(include_global: bool) -> &'static str {
    if include_global {
        SCOPED_ACTIVE_DECISIONS_WITH_GLOBAL_SQL
    } else {
        SCOPED_ACTIVE_DECISIONS_LOCAL_SQL
    }
}

pub(crate) fn decode_stored_summary_polarity(raw_summary: String) -> (CandidatePolarity, String) {
    if let Some(rest) = raw_summary.strip_prefix("[ABANDON] ") {
        (CandidatePolarity::Abandon, rest.to_owned())
    } else if let Some(rest) = raw_summary.strip_prefix("[ADOPT] ") {
        (CandidatePolarity::Adopt, rest.to_owned())
    } else {
        (CandidatePolarity::Adopt, raw_summary)
    }
}

pub(crate) fn load_scoped_active_decisions(
    conn: &Connection,
    scope: &ResolvedScope,
    include_global: bool,
) -> Result<(Vec<RecalledDecision>, u64), RsvuError> {
    let mut stmt = conn
        .prepare(scoped_active_decisions_sql(include_global))
        .map_err(|e| RsvuError::Storage {
            category: "query_decisions",
            detail: e.to_string(),
        })?;

    let raw_rows = stmt
        .query_map(
            params![scope.repo_id.as_str(), scope.worktree_id.as_str()],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, Option<String>>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, String>(4)?,
                ))
            },
        )
        .map_err(|e| RsvuError::Storage {
            category: "query_decisions_map",
            detail: e.to_string(),
        })?;

    let mut ev_stmt = conn
        .prepare(
            "SELECT host, source_id, session_id, message_id, evidence_offset, created_at
             FROM decision_evidence
             WHERE decision_id = ?1
             ORDER BY created_at DESC, evidence_offset DESC",
        )
        .map_err(|e| RsvuError::Storage {
            category: "query_evidence_prep",
            detail: e.to_string(),
        })?;

    let mut out = Vec::new();
    let mut scanned: u64 = 0;

    for item in raw_rows {
        scanned = scanned.saturating_add(1);
        let (did, sk_str, tk_opt, conf_str, raw_summary) =
            item.map_err(|e| RsvuError::Storage {
                category: "query_decisions_row",
                detail: e.to_string(),
            })?;

        let ev_iter = ev_stmt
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
            .map_err(|e| RsvuError::Storage {
                category: "query_evidence_exec",
                detail: e.to_string(),
            })?;

        let mut evidence = Vec::new();
        for ev in ev_iter {
            let (h, sid, sess, mid, off, ts) = ev.map_err(|e| RsvuError::Storage {
                category: "query_evidence_row",
                detail: e.to_string(),
            })?;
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
        let (polarity, clean_summary) = decode_stored_summary_polarity(raw_summary);
        let topic_key = tk_opt
            .as_deref()
            .and_then(|s| TopicKey::from_persisted(s).ok());

        out.push(RecalledDecision {
            decision_id: did,
            scope: d_scope,
            confirmation,
            user_confirmed,
            polarity,
            topic_key,
            summary_text: clean_summary,
            relevance_score: 0,
            evidence,
        });
    }

    Ok((out, scanned))
}
