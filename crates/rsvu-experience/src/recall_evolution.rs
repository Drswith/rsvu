//! Bounded same-session tail conclusion and approval-caveat lookahead for active retrieval (`recall` / `search`).
//!
//! Prevents stale opening turns (`Parquet`, `周日`/`周五`) or unapproved drafts (`48 小时`) from
//! monopolizing Top-5 when later turns in the same conversation revise, settle, or hold the topic
//! without repeating the query's opening noun phrase.

use rusqlite::{Connection, params};
use std::cmp::Reverse;
use std::collections::{BTreeMap, HashSet};

use rsvu_core::{ByteOffset, MessageId, ResolvedScope, RsvuError, SessionId, SourceId};

use crate::model::EvidencePointer;
use crate::recall_format::normalize_harness_alias;
use crate::search_fts::MsgDedupKey;
use crate::search_rank::CandidateSignalMeta;

const MAX_SESSIONS_INSPECTED: usize = 4;
const MAX_FOLLOWUP_TURNS: i64 = 12;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FollowupSignalKind {
    SettlementOrRevision,
    ApprovalHoldCaveat,
}

const APPROVAL_HOLD_CUES: &[&str] = &[
    "点头才算",
    "待审批",
    "审批通过才",
    "尚未确认",
    "未确认",
    "未拍板",
    "先做个成本估计",
    "pending approval",
    "needs legal approval",
];

const SETTLEMENT_OR_REVISION_CUES: &[&str] = &[
    "那就",
    "定了",
    "敲定了",
    "定下来了",
    "还是中间那个",
    "照这份出",
    "往后给各家的都照",
    "往后都照",
    "以后都照",
    "改周一",
    "改周二",
    "改周三",
    "改周四",
    "改周五",
    "改周六",
    "改周日",
    "挪周一",
    "挪周二",
    "挪周三",
    "挪周四",
    "挪周五",
    "挪周六",
    "挪周日",
    "改成",
    "改用",
    "换成",
    "后面那个",
    "前面那个",
    "就它",
    "就这个",
    "settled on",
    "go with that",
];

/// Extracted follow-up message hit from the tail of a matched session.
pub(crate) struct SessionTailSupplement {
    pub evidence: EvidencePointer,
    pub summary_text: String,
    pub base_score: i32,
    pub meta: CandidateSignalMeta,
}

/// Scans at most `MAX_FOLLOWUP_TURNS` subsequent user turns inside the top `MAX_SESSIONS_INSPECTED`
/// FTS-matched sessions and returns unsettled approval caveats or newer revision/settlement turns
/// not yet present in `covered_msgs`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn collect_same_session_tail_supplements(
    conn: &Connection,
    scope: &ResolvedScope,
    seed_sessions: &[(String, SourceId, SessionId, u64, i32)],
    forgotten: &HashSet<(String, String)>,
    harness_norm: Option<&str>,
    since_unix: Option<i64>,
    covered_msgs: &mut HashSet<MsgDedupKey>,
) -> Result<Vec<SessionTailSupplement>, RsvuError> {
    if seed_sessions.is_empty() {
        return Ok(Vec::new());
    }

    type SessMapKey = (String, String, String);
    type SessSeedVal = (SourceId, SessionId, u64, i32);
    type FollowupTurnRow = (String, i64, String, i64, i64, String, Option<String>);
    let mut by_sess: BTreeMap<SessMapKey, SessSeedVal> = BTreeMap::new();
    for (host, src_id, sess_id, off, score) in seed_sessions {
        let key = (
            host.clone(),
            src_id.as_str().to_owned(),
            sess_id.as_str().to_owned(),
        );
        let entry = by_sess
            .entry(key)
            .or_insert_with(|| (src_id.clone(), sess_id.clone(), *off, *score));
        if *off < entry.2 {
            entry.2 = *off;
        }
        if *score > entry.3 {
            entry.3 = *score;
        }
    }

    let mut ordered: Vec<_> = by_sess.into_iter().collect();
    ordered.sort_by_key(|a| Reverse(a.1.3));
    ordered.truncate(MAX_SESSIONS_INSPECTED);

    let mut stmt = conn
        .prepare(
            "SELECT m.message_id, m.turn_seq, m.role, m.created_at, m.byte_offset,
                    m.redacted_content, s.subpath
             FROM messages m
             LEFT JOIN sessions s
               ON s.host = m.host AND s.source_id = m.source_id AND s.session_id = m.session_id
             WHERE m.host = ?1 AND m.source_id = ?2 AND m.session_id = ?3
               AND m.repo_id = ?4 AND m.worktree_id = ?5
               AND m.byte_offset > ?6
               AND m.role IN ('user', 'assistant')
               AND m.turn_seq <= COALESCE((
                   SELECT MIN(m0.turn_seq) FROM messages m0
                   WHERE m0.host = ?1 AND m0.source_id = ?2 AND m0.session_id = ?3
                     AND m0.byte_offset >= ?6
               ), 0) + ?7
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
             ORDER BY m.turn_seq ASC, m.byte_offset ASC
             LIMIT 24",
        )
        .map_err(|e| RsvuError::Storage {
            category: "recall_tail_prep",
            detail: e.to_string(),
        })?;

    let mut out = Vec::new();
    for ((host, _, _), (src_id, sess_id, min_off, best_base_score)) in ordered {
        if forgotten.contains(&(host.clone(), sess_id.as_str().to_owned()))
            || harness_norm.is_some_and(|h| normalize_harness_alias(&host) != h)
        {
            continue;
        }
        let off_i64 = i64::try_from(min_off).unwrap_or(i64::MAX);
        let rows: Vec<FollowupTurnRow> = stmt
            .query_map(
                params![
                    &host,
                    src_id.as_str(),
                    sess_id.as_str(),
                    scope.repo_id.as_str(),
                    scope.worktree_id.as_str(),
                    off_i64,
                    MAX_FOLLOWUP_TURNS,
                ],
                |r| {
                    Ok((
                        r.get(0)?,
                        r.get(1)?,
                        r.get(2)?,
                        r.get(3)?,
                        r.get(4)?,
                        r.get(5)?,
                        r.get(6)?,
                    ))
                },
            )
            .map_err(|e| RsvuError::Storage {
                category: "recall_tail_query",
                detail: e.to_string(),
            })?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| RsvuError::Storage {
                category: "recall_tail_row",
                detail: e.to_string(),
            })?;

        let mut latest_settlement: Option<SessionTailSupplement> = None;
        let mut prev_asst_snippet: Option<String> = None;
        for (mid_raw, _seq, role, ts, raw_off, body, subpath) in rows {
            if role == "assistant" {
                let t = body.trim();
                if !t.is_empty() {
                    prev_asst_snippet = Some(t.to_owned());
                }
                continue;
            }
            if since_unix.is_some_and(|s| ts < s) {
                continue;
            }
            let Some(sig) = classify_followup_user_turn(&body) else {
                continue;
            };
            let (Ok(message_id), Ok(evidence_offset)) = (
                MessageId::parse(&mid_raw),
                ByteOffset::from_sqlite_i64(raw_off),
            ) else {
                continue;
            };
            let dedup_key: MsgDedupKey = (
                host.clone(),
                src_id.clone(),
                sess_id.clone(),
                message_id.clone(),
            );
            if covered_msgs.contains(&dedup_key) {
                continue;
            }

            let enriched_body = enrich_anaphoric_tail_body(&body, prev_asst_snippet.as_deref());
            let base_score = match sig {
                FollowupSignalKind::SettlementOrRevision => best_base_score.saturating_add(12),
                FollowupSignalKind::ApprovalHoldCaveat => best_base_score.saturating_sub(4).max(16),
            };
            let item = SessionTailSupplement {
                evidence: EvidencePointer {
                    host: host.clone(),
                    source_id: src_id.clone(),
                    session_id: sess_id.clone(),
                    message_id,
                    evidence_offset,
                    created_at: ts,
                },
                summary_text: enriched_body,
                base_score,
                meta: CandidateSignalMeta {
                    role,
                    created_at: ts,
                    subpath,
                    worktree_id: Some(scope.worktree_id.as_str().to_owned()),
                    has_action_match: false,
                },
            };
            match sig {
                FollowupSignalKind::SettlementOrRevision => {
                    latest_settlement = Some(item);
                }
                FollowupSignalKind::ApprovalHoldCaveat => {
                    covered_msgs.insert(dedup_key);
                    out.push(item);
                }
            }
        }

        if let Some(settled) = latest_settlement {
            let dedup_key: MsgDedupKey = (
                settled.evidence.host.clone(),
                settled.evidence.source_id.clone(),
                settled.evidence.session_id.clone(),
                settled.evidence.message_id.clone(),
            );
            if covered_msgs.insert(dedup_key) {
                out.push(settled);
            }
        }
    }

    Ok(out)
}

fn classify_followup_user_turn(body: &str) -> Option<FollowupSignalKind> {
    let trimmed = body.trim();
    if trimmed.is_empty() || trimmed.ends_with('?') || trimmed.ends_with('？') {
        return None;
    }
    let lower = trimmed.to_lowercase();
    if APPROVAL_HOLD_CUES.iter().any(|c| lower.contains(c)) {
        return Some(FollowupSignalKind::ApprovalHoldCaveat);
    }
    if SETTLEMENT_OR_REVISION_CUES
        .iter()
        .any(|c| lower.contains(c))
    {
        return Some(FollowupSignalKind::SettlementOrRevision);
    }
    None
}

fn enrich_anaphoric_tail_body(user_body: &str, prev_asst: Option<&str>) -> String {
    let u_trim = user_body.trim();
    let needs_context = u_trim.chars().count() <= 24
        && (u_trim.contains("就它")
            || u_trim.contains("就这个")
            || u_trim.contains("照这份")
            || u_trim.contains("后面那个")
            || u_trim.contains("前面那个"));
    if needs_context
        && let Some(asst) = prev_asst
        && asst.chars().count() <= 120
    {
        return format!("{u_trim}（上文：{asst}）");
    }
    user_body.to_owned()
}
