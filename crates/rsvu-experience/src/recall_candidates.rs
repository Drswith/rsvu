//! Message & action candidate assembly for `rsvu recall` (`DRS-213`).

use rusqlite::Connection;
use std::collections::HashSet;

use rsvu_core::{
    ByteOffset, MessageId, RepoId, ResolvedScope, RsvuError, SessionId, SourceId, WorktreeId,
};

use crate::model::EvidencePointer;
use crate::recall::{RecallHit, RecallQueryRequest, extract_recall_tokens};
use crate::recall_evolution::collect_same_session_tail_supplements;
use crate::recall_format::normalize_harness_alias;
use crate::recall_fts::query_scoped_fts_candidates_filtered;
use crate::recall_sql::{MsgRowTuple, query_recent_messages};
use crate::recall_xproj::{query_cross_project_action_messages, query_cross_project_fts_bounded};
use crate::search::SearchHitKind;
use crate::search_fts::MsgDedupKey;
use crate::search_rank::{CandidateSignalMeta, lookup_action_matched_messages};
use crate::search_summary::{ExactQueryLiterals, exact_literal_bonus};

#[allow(clippy::too_many_arguments)]
pub(crate) fn append_message_candidates(
    conn: &Connection,
    scope: &ResolvedScope,
    req: &RecallQueryRequest,
    query_trimmed: &str,
    query_terms: &HashSet<String>,
    exact_lits: &ExactQueryLiterals,
    window_target: usize,
    forgotten: &HashSet<(String, String)>,
    harness_norm: Option<&str>,
    covered_msgs: &mut HashSet<MsgDedupKey>,
    ranked: &mut Vec<(RecallHit, CandidateSignalMeta)>,
) -> Result<(), RsvuError> {
    if query_trimmed.is_empty() {
        let rows = query_recent_messages(
            conn,
            scope,
            req.allow_cross_project,
            req.include_global_rules,
            harness_norm,
            req.since_unix,
        )?;
        push_msg_rows(
            rows,
            forgotten,
            harness_norm,
            req.since_unix,
            query_terms,
            exact_lits,
            true,
            false,
            covered_msgs,
            ranked,
        );
        return Ok(());
    }
    if req.allow_cross_project {
        let rows = query_cross_project_fts_bounded(
            conn,
            query_trimmed,
            req.include_global_rules,
            harness_norm,
            req.since_unix,
        )?;
        push_msg_rows(
            rows,
            forgotten,
            harness_norm,
            req.since_unix,
            query_terms,
            exact_lits,
            false,
            false,
            covered_msgs,
            ranked,
        );
        let act_rows = query_cross_project_action_messages(
            conn,
            exact_lits,
            req.include_global_rules,
            harness_norm,
            req.since_unix,
        )?;
        push_msg_rows(
            act_rows,
            forgotten,
            harness_norm,
            req.since_unix,
            query_terms,
            exact_lits,
            false,
            true,
            covered_msgs,
            ranked,
        );
        return Ok(());
    }
    let fts_rows = query_scoped_fts_candidates_filtered(
        conn,
        scope,
        query_trimmed,
        query_terms,
        window_target,
        harness_norm,
        req.since_unix,
    )?;
    let mut seed_sessions: Vec<(String, SourceId, SessionId, u64, i32)> = Vec::new();
    for row in fts_rows {
        let key = row.key();
        if forgotten.contains(&(row.host.clone(), row.session_id.as_str().to_owned()))
            || harness_norm.is_some_and(|h| normalize_harness_alias(&row.host) != h)
            || req.since_unix.is_some_and(|s| row.created_at < s)
            || covered_msgs.contains(&key)
        {
            continue;
        }
        covered_msgs.insert(key);
        let msg_terms = extract_recall_tokens(&row.redacted_content);
        let overlap = i32::try_from(query_terms.intersection(&msg_terms).count()).unwrap_or(10);
        let score = 10 + overlap * 16 + exact_literal_bonus(&row.redacted_content, exact_lits);
        seed_sessions.push((
            row.host.clone(),
            row.source_id.clone(),
            row.session_id.clone(),
            row.byte_offset.as_u64(),
            score,
        ));
        ranked.push((
            RecallHit {
                kind: SearchHitKind::Message,
                repo_id: Some(scope.repo_id.clone()),
                worktree_id: Some(scope.worktree_id.clone()),
                scope_kind: None,
                topic_key: None,
                confirmation_state: "history".to_owned(),
                polarity: None,
                host: row.host.clone(),
                session_id: row.session_id.clone(),
                created_at: row.created_at,
                evidence_offset: row.byte_offset,
                summary_text: row.redacted_content,
                relevance_score: score,
                evidence: vec![EvidencePointer {
                    host: row.host,
                    source_id: row.source_id,
                    session_id: row.session_id,
                    message_id: row.message_id,
                    evidence_offset: row.byte_offset,
                    created_at: row.created_at,
                }],
            },
            CandidateSignalMeta {
                role: row.role,
                created_at: row.created_at,
                subpath: row.subpath,
                worktree_id: Some(scope.worktree_id.as_str().to_owned()),
                has_action_match: false,
            },
        ));
    }
    for sup in collect_same_session_tail_supplements(
        conn,
        scope,
        &seed_sessions,
        forgotten,
        harness_norm,
        req.since_unix,
        covered_msgs,
    )? {
        let ev = sup.evidence;
        ranked.push((
            RecallHit {
                kind: SearchHitKind::Message,
                repo_id: Some(scope.repo_id.clone()),
                worktree_id: Some(scope.worktree_id.clone()),
                scope_kind: None,
                topic_key: None,
                confirmation_state: "history".to_owned(),
                polarity: None,
                host: ev.host.clone(),
                session_id: ev.session_id.clone(),
                created_at: ev.created_at,
                evidence_offset: ev.evidence_offset,
                summary_text: sup.summary_text,
                relevance_score: sup.base_score,
                evidence: vec![ev],
            },
            sup.meta,
        ));
    }
    for (hit, meta) in lookup_action_matched_messages(conn, scope, exact_lits, covered_msgs)? {
        let Some(ev) = hit.evidence.first().cloned() else {
            continue;
        };
        if forgotten.contains(&(ev.host.clone(), ev.session_id.as_str().to_owned()))
            || harness_norm.is_some_and(|h| normalize_harness_alias(&ev.host) != h)
            || req.since_unix.is_some_and(|s| ev.created_at < s)
        {
            continue;
        }
        ranked.push((
            RecallHit {
                kind: SearchHitKind::Message,
                repo_id: Some(scope.repo_id.clone()),
                worktree_id: Some(scope.worktree_id.clone()),
                scope_kind: None,
                topic_key: None,
                confirmation_state: hit.confirmation_state,
                polarity: None,
                host: ev.host,
                session_id: ev.session_id,
                created_at: ev.created_at,
                evidence_offset: ev.evidence_offset,
                summary_text: hit.summary_text,
                relevance_score: hit.relevance_score,
                evidence: hit.evidence,
            },
            meta,
        ));
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn push_msg_rows(
    rows: Vec<MsgRowTuple>,
    forgotten: &HashSet<(String, String)>,
    harness_norm: Option<&str>,
    since_unix: Option<i64>,
    query_terms: &HashSet<String>,
    exact_lits: &ExactQueryLiterals,
    empty_query: bool,
    from_action: bool,
    covered_msgs: &mut HashSet<MsgDedupKey>,
    ranked: &mut Vec<(RecallHit, CandidateSignalMeta)>,
) {
    for (h, sid_raw, sess_raw, mid_raw, off_raw, ts, body, role, subpath, r_str, w_str) in rows {
        if forgotten.contains(&(h.clone(), sess_raw.clone()))
            || harness_norm.is_some_and(|hn| normalize_harness_alias(&h) != hn)
            || since_unix.is_some_and(|s| ts < s)
        {
            continue;
        }
        let (Ok(source_id), Ok(session_id), Ok(message_id), Ok(evidence_offset)) = (
            SourceId::parse(&sid_raw),
            SessionId::parse(&sess_raw),
            MessageId::parse(&mid_raw),
            ByteOffset::from_sqlite_i64(off_raw),
        ) else {
            continue;
        };
        let key: MsgDedupKey = (
            h.clone(),
            source_id.clone(),
            session_id.clone(),
            message_id.clone(),
        );
        if !covered_msgs.insert(key) {
            continue;
        }
        let score = if from_action {
            28
        } else if empty_query {
            16
        } else {
            let msg_terms = extract_recall_tokens(&body);
            let ov = i32::try_from(query_terms.intersection(&msg_terms).count()).unwrap_or(10);
            10 + ov * 16 + exact_literal_bonus(&body, exact_lits)
        };
        ranked.push((
            RecallHit {
                kind: SearchHitKind::Message,
                repo_id: RepoId::parse(&r_str).ok(),
                worktree_id: WorktreeId::parse(&w_str).ok(),
                scope_kind: None,
                topic_key: None,
                confirmation_state: "history".to_owned(),
                polarity: None,
                host: h.clone(),
                session_id: session_id.clone(),
                created_at: ts,
                evidence_offset,
                summary_text: body,
                relevance_score: score,
                evidence: vec![EvidencePointer {
                    host: h,
                    source_id,
                    session_id,
                    message_id,
                    evidence_offset,
                    created_at: ts,
                }],
            },
            CandidateSignalMeta {
                role,
                created_at: ts,
                subpath,
                worktree_id: Some(w_str),
                has_action_match: from_action,
            },
        ));
    }
}
