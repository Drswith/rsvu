//! Streaming SQLite persistence for cross-window `TopicKey` reconciliation (`DRS-199` / `DRS-289`).

use rusqlite::{Connection, params};

use rsvu_core::{RepoId, RsvuError, WorktreeId};

use crate::model::{CandidatePolarity, ConfirmationState, DecisionScope};
use crate::topic_merge::map_tx_err;
pub(crate) use crate::topic_store_digest::{
    deterministic_decision_id, find_next_confirmed_milestone, list_repo_decision_worktrees,
    list_topic_candidate_worktrees, snapshot_topics_digest,
};

#[derive(Debug, Clone)]
pub(crate) struct StoredCandidateRow {
    pub repo_id: String,
    pub worktree_id: String,
    pub host: String,
    pub source_id: String,
    pub session_id: String,
    pub message_id: String,
    pub turn_seq: u32,
    pub evidence_offset: u64,
    pub rule_version: u32,
    pub confirmation: ConfirmationState,
    pub polarity: CandidatePolarity,
    pub topic_key: Option<String>,
    pub claim_text: String,
    pub created_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct ChronologicalKey {
    pub created_at: i64,
    pub host: String,
    pub source_id: String,
    pub session_id: String,
    pub turn_seq: u32,
    pub evidence_offset: u64,
}

impl StoredCandidateRow {
    pub(crate) fn chrono_key(&self) -> ChronologicalKey {
        ChronologicalKey {
            created_at: self.created_at,
            host: self.host.clone(),
            source_id: self.source_id.clone(),
            session_id: self.session_id.clone(),
            turn_seq: self.turn_seq,
            evidence_offset: self.evidence_offset,
        }
    }
}

pub(crate) enum ChainStep {
    ExactRepeat,
    SameSessionReaffirm,
    NewEntry,
}

pub(crate) fn classify_chain_step(
    head: &StoredCandidateRow,
    last_turn_seq: u32,
    cand: &StoredCandidateRow,
) -> ChainStep {
    if head.polarity == cand.polarity && head.claim_text == cand.claim_text {
        return ChainStep::ExactRepeat;
    }
    let same_sess = head.polarity == cand.polarity
        && head.host == cand.host
        && head.source_id == cand.source_id
        && head.session_id == cand.session_id
        && cand.turn_seq.saturating_sub(last_turn_seq) <= 2
        && !crate::topic_orthogonality::is_explicit_override_claim(&cand.claim_text);
    if same_sess {
        ChainStep::SameSessionReaffirm
    } else {
        ChainStep::NewEntry
    }
}

fn encode_summary(head: &StoredCandidateRow) -> String {
    let tag = if head.polarity == CandidatePolarity::Adopt {
        "ADOPT"
    } else {
        "ABANDON"
    };
    format!("[{tag}] {}", head.claim_text)
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn insert_decision_row(
    tx: &Connection,
    repo_id: &RepoId,
    local_wt: Option<&WorktreeId>,
    topic_opt: Option<&str>,
    scope_kind: DecisionScope,
    decision_id: &str,
    head: &StoredCandidateRow,
    status: &str,
    superseded_by: Option<&str>,
    valid_until: Option<i64>,
) -> Result<(), RsvuError> {
    tx.execute(
        "INSERT INTO decisions (
            decision_id, scope_kind, repo_id, worktree_id, topic_key,
            confirmation_state, status, superseded_by, valid_from, valid_until,
            rule_version, summary_text
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
        params![
            decision_id,
            scope_kind.as_sql(),
            repo_id.as_str(),
            local_wt.map(WorktreeId::as_str),
            topic_opt,
            head.confirmation.as_sql(),
            status,
            superseded_by,
            head.created_at,
            valid_until,
            i64::from(head.rule_version),
            encode_summary(head),
        ],
    )
    .map_err(map_tx_err)?;
    Ok(())
}

pub(crate) fn update_decision_on_reaffirm(
    tx: &Connection,
    decision_id: &str,
    head: &StoredCandidateRow,
) -> Result<(), RsvuError> {
    tx.execute(
        "UPDATE decisions
         SET confirmation_state = ?1, valid_from = ?2, rule_version = ?3, summary_text = ?4
         WHERE decision_id = ?5",
        params![
            head.confirmation.as_sql(),
            head.created_at,
            i64::from(head.rule_version),
            encode_summary(head),
            decision_id,
        ],
    )
    .map_err(map_tx_err)?;
    Ok(())
}

pub(crate) fn supersede_decision_row(
    tx: &Connection,
    decision_id: &str,
    superseded_by: &str,
    valid_until: i64,
) -> Result<(), RsvuError> {
    tx.execute(
        "UPDATE decisions
         SET status = 'superseded', superseded_by = ?1, valid_until = ?2
         WHERE decision_id = ?3",
        params![superseded_by, valid_until, decision_id],
    )
    .map_err(map_tx_err)?;
    Ok(())
}

pub(crate) fn insert_decision_evidence_row(
    tx: &Connection,
    decision_id: &str,
    ev: &StoredCandidateRow,
) -> Result<(), RsvuError> {
    tx.execute(
        "INSERT OR IGNORE INTO decision_evidence (
            decision_id, host, source_id, session_id, message_id, evidence_offset, created_at
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        params![
            decision_id,
            ev.host,
            ev.source_id,
            ev.session_id,
            ev.message_id,
            i64::try_from(ev.evidence_offset).unwrap_or(0),
            ev.created_at,
        ],
    )
    .map_err(map_tx_err)?;
    Ok(())
}

pub(crate) fn for_each_topic_candidate<F>(
    tx: &Connection,
    repo_id: &RepoId,
    local_wt: Option<&WorktreeId>,
    topic_opt: Option<&str>,
    mut on_row: F,
) -> Result<(), RsvuError>
where
    F: FnMut(StoredCandidateRow) -> Result<(), RsvuError>,
{
    let tier_pred = if local_wt.is_some() {
        "c.worktree_id = ?2 AND c.candidate_kind LIKE 'inferred:%'"
    } else {
        "c.candidate_kind LIKE 'confirmed:%'"
    };
    let topic_pred = match (local_wt.is_some(), topic_opt.is_some()) {
        (false, true) => "c.topic_key = ?2",
        (true, true) => "c.topic_key = ?3",
        (_, false) => "c.topic_key IS NULL",
    };
    let sql = format!(
        "SELECT c.repo_id, c.worktree_id, c.host, c.source_id, c.session_id,
                COALESCE(m.message_id, a.action_id, 'off-' || c.evidence_offset),
                c.turn_seq, c.evidence_offset, c.rule_version, c.candidate_kind,
                c.topic_key, c.claim_text, c.created_at
         FROM experience_candidates c
         LEFT JOIN messages m
           ON m.host = c.host AND m.source_id = c.source_id
          AND m.session_id = c.session_id AND m.byte_offset = c.evidence_offset
         LEFT JOIN actions a
           ON a.host = c.host AND a.source_id = c.source_id
          AND a.session_id = c.session_id AND a.evidence_offset = c.evidence_offset
         WHERE c.repo_id = ?1 AND c.status = 'active' AND {tier_pred} AND {topic_pred}
           AND NOT EXISTS (
               SELECT 1
               FROM decisions dn
               JOIN decision_evidence dne ON dne.decision_id = dn.decision_id
               WHERE dn.repo_id = c.repo_id
                 AND dn.decision_id LIKE 'note-ov-%'
                 AND (dn.scope_kind = 'repo'
                      OR (dn.scope_kind = 'worktree' AND dn.worktree_id = c.worktree_id))
                 AND dne.host = c.host
                 AND dne.source_id = c.source_id
                 AND dne.session_id = c.session_id
                 AND dne.evidence_offset = c.evidence_offset
           )
         ORDER BY c.created_at ASC, c.host ASC, c.source_id ASC, c.session_id ASC, c.turn_seq ASC, c.evidence_offset ASC"
    );
    let mut stmt = tx.prepare(&sql).map_err(map_tx_err)?;
    match (local_wt, topic_opt) {
        (None, Some(t)) => {
            stream_candidate_rows(&mut stmt, params![repo_id.as_str(), t], &mut on_row)
        }
        (Some(wt), Some(t)) => stream_candidate_rows(
            &mut stmt,
            params![repo_id.as_str(), wt.as_str(), t],
            &mut on_row,
        ),
        (None, None) => stream_candidate_rows(&mut stmt, params![repo_id.as_str()], &mut on_row),
        (Some(wt), None) => stream_candidate_rows(
            &mut stmt,
            params![repo_id.as_str(), wt.as_str()],
            &mut on_row,
        ),
    }
}

fn stream_candidate_rows<F>(
    stmt: &mut rusqlite::Statement<'_>,
    p: impl rusqlite::Params,
    on_row: &mut F,
) -> Result<(), RsvuError>
where
    F: FnMut(StoredCandidateRow) -> Result<(), RsvuError>,
{
    let mut rows = stmt.query(p).map_err(map_tx_err)?;
    while let Some(r) = rows.next().map_err(map_tx_err)? {
        let kind_str: String = r.get(9).map_err(map_tx_err)?;
        let Some((conf, pol)) = CandidatePolarity::decode_kind(&kind_str) else {
            continue;
        };
        let seq: i64 = r.get(6).map_err(map_tx_err)?;
        let off: i64 = r.get(7).map_err(map_tx_err)?;
        let rv: i64 = r.get(8).map_err(map_tx_err)?;
        on_row(StoredCandidateRow {
            repo_id: r.get(0).map_err(map_tx_err)?,
            worktree_id: r.get(1).map_err(map_tx_err)?,
            host: r.get(2).map_err(map_tx_err)?,
            source_id: r.get(3).map_err(map_tx_err)?,
            session_id: r.get(4).map_err(map_tx_err)?,
            message_id: r.get(5).map_err(map_tx_err)?,
            turn_seq: u32::try_from(seq).unwrap_or(0),
            evidence_offset: u64::try_from(off).unwrap_or(0),
            rule_version: u32::try_from(rv).unwrap_or(1),
            confirmation: conf,
            polarity: pol,
            topic_key: r.get(10).map_err(map_tx_err)?,
            claim_text: r.get(11).map_err(map_tx_err)?,
            created_at: r.get(12).map_err(map_tx_err)?,
        })?;
    }
    Ok(())
}
