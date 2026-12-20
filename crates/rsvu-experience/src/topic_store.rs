//! Streaming SQLite persistence and digest helpers for cross-window `TopicKey` reconciliation.

use rusqlite::{Connection, OptionalExtension, params};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;

use rsvu_core::{RepoId, RsvuError, WorktreeId, sha256_parts};

use crate::model::{CandidatePolarity, ConfirmationState, DecisionScope};
use crate::topic_merge::map_tx_err;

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

pub(crate) fn find_next_confirmed_milestone(
    tx: &Connection,
    repo_id: &RepoId,
    topic_str: &str,
    after_key: &ChronologicalKey,
) -> Result<Option<(ChronologicalKey, String, i64)>, RsvuError> {
    let mut st = tx
        .prepare_cached(
            "SELECT d.decision_id, e.created_at, e.host, e.source_id, e.session_id,
                    COALESCE(c.turn_seq, 0), e.evidence_offset
             FROM decisions d
             JOIN decision_evidence e ON e.decision_id = d.decision_id
             LEFT JOIN experience_candidates c
               ON c.repo_id = d.repo_id
              AND c.host = e.host
              AND c.source_id = e.source_id
              AND c.session_id = e.session_id
              AND c.evidence_offset = e.evidence_offset
             WHERE d.repo_id = ?1
               AND d.scope_kind = 'repo'
               AND d.topic_key = ?2
               AND d.status != 'revoked'
               AND (e.created_at, e.host, e.source_id, e.session_id, COALESCE(c.turn_seq, 0), e.evidence_offset)
                   > (?3, ?4, ?5, ?6, ?7, ?8)
             ORDER BY e.created_at ASC, e.host ASC, e.source_id ASC, e.session_id ASC,
                      COALESCE(c.turn_seq, 0) ASC, e.evidence_offset ASC
             LIMIT 1",
        )
        .map_err(map_tx_err)?;
    st.query_row(
        params![
            repo_id.as_str(),
            topic_str,
            after_key.created_at,
            after_key.host,
            after_key.source_id,
            after_key.session_id,
            i64::from(after_key.turn_seq),
            i64::try_from(after_key.evidence_offset).unwrap_or(i64::MAX),
        ],
        |r| {
            let did: String = r.get(0)?;
            let ts: i64 = r.get(1)?;
            let seq: i64 = r.get(5)?;
            let off: i64 = r.get(6)?;
            Ok((
                ChronologicalKey {
                    created_at: ts,
                    host: r.get(2)?,
                    source_id: r.get(3)?,
                    session_id: r.get(4)?,
                    turn_seq: u32::try_from(seq.max(0)).unwrap_or(0),
                    evidence_offset: u64::try_from(off.max(0)).unwrap_or(0),
                },
                did,
                ts,
            ))
        },
    )
    .optional()
    .map_err(map_tx_err)
}

pub(crate) fn list_repo_decision_worktrees(
    tx: &Connection,
    repo_id: &RepoId,
) -> Result<BTreeSet<String>, RsvuError> {
    let mut st = tx
        .prepare(
            "SELECT DISTINCT worktree_id FROM decisions
             WHERE repo_id = ?1 AND scope_kind = 'worktree' AND worktree_id IS NOT NULL",
        )
        .map_err(map_tx_err)?;
    let mut rows = st.query(params![repo_id.as_str()]).map_err(map_tx_err)?;
    let mut out = BTreeSet::new();
    while let Some(r) = rows.next().map_err(map_tx_err)? {
        out.insert(r.get::<_, String>(0).map_err(map_tx_err)?);
    }
    Ok(out)
}

pub(crate) fn list_topic_candidate_worktrees(
    tx: &Connection,
    repo_id: &RepoId,
    topic_str: &str,
) -> Result<BTreeSet<String>, RsvuError> {
    let mut st = tx
        .prepare(
            "SELECT DISTINCT worktree_id FROM experience_candidates
             WHERE repo_id = ?1 AND status = 'active' AND topic_key = ?2
               AND candidate_kind LIKE 'inferred:%'",
        )
        .map_err(map_tx_err)?;
    let mut rows = st
        .query(params![repo_id.as_str(), topic_str])
        .map_err(map_tx_err)?;
    let mut out = BTreeSet::new();
    while let Some(r) = rows.next().map_err(map_tx_err)? {
        out.insert(r.get::<_, String>(0).map_err(map_tx_err)?);
    }
    Ok(out)
}

pub(crate) fn snapshot_topics_digest(
    tx: &Connection,
    repo_id: &RepoId,
    local_wt: Option<&WorktreeId>,
    affected_topics: &BTreeSet<Option<String>>,
) -> Result<String, RsvuError> {
    let mut hasher = Sha256::new();
    let scope_cond = if local_wt.is_some() {
        "d.scope_kind = 'worktree' AND d.worktree_id = ?2 AND d.topic_key IS ?3"
    } else {
        "d.scope_kind = 'repo' AND d.topic_key IS ?2"
    };
    let sql = format!(
        "SELECT d.decision_id, d.status, COALESCE(d.superseded_by, ''), d.valid_from,
                COALESCE(d.valid_until, -1), d.summary_text,
                COALESCE(e.host, ''), COALESCE(e.source_id, ''), COALESCE(e.session_id, ''),
                COALESCE(e.message_id, ''), COALESCE(e.evidence_offset, -1), COALESCE(e.created_at, -1)
         FROM decisions d
         LEFT JOIN decision_evidence e ON e.decision_id = d.decision_id
         WHERE d.repo_id = ?1 AND {scope_cond}
         ORDER BY d.decision_id ASC, e.created_at ASC, e.evidence_offset ASC"
    );
    let mut st = tx.prepare_cached(&sql).map_err(map_tx_err)?;
    for topic_opt in affected_topics {
        hasher.update(b"\x1e");
        hasher.update(topic_opt.as_deref().unwrap_or("<null>").as_bytes());
        hasher.update(b"\n");
        let t_param = topic_opt.as_deref();
        match local_wt {
            Some(wt) => stream_digest_rows(
                &mut st,
                params![repo_id.as_str(), wt.as_str(), t_param],
                &mut hasher,
            )?,
            None => stream_digest_rows(&mut st, params![repo_id.as_str(), t_param], &mut hasher)?,
        }
    }
    Ok(hex_sha256(hasher))
}

fn stream_digest_rows(
    st: &mut rusqlite::Statement<'_>,
    p: impl rusqlite::Params,
    hasher: &mut Sha256,
) -> Result<(), RsvuError> {
    let mut rows = st.query(p).map_err(map_tx_err)?;
    while let Some(r) = rows.next().map_err(map_tx_err)? {
        for idx in 0..12_usize {
            if idx > 0 {
                hasher.update(b"|");
            }
            if matches!(idx, 3 | 4 | 10 | 11) {
                hasher.update(r.get::<_, i64>(idx).map_err(map_tx_err)?.to_le_bytes());
            } else {
                hasher.update(r.get::<_, String>(idx).map_err(map_tx_err)?.as_bytes());
            }
        }
        hasher.update(b"\n");
    }
    Ok(())
}

pub(crate) fn deterministic_decision_id(scope: DecisionScope, cand: &StoredCandidateRow) -> String {
    let wt_bytes = if scope == DecisionScope::Worktree {
        cand.worktree_id.as_bytes()
    } else {
        b""
    };
    let digest = sha256_parts(&[
        scope.as_sql().as_bytes(),
        cand.repo_id.as_bytes(),
        wt_bytes,
        cand.topic_key.as_deref().unwrap_or("").as_bytes(),
        cand.host.as_bytes(),
        cand.source_id.as_bytes(),
        cand.session_id.as_bytes(),
        &cand.turn_seq.to_le_bytes(),
        &cand.evidence_offset.to_le_bytes(),
        &cand.rule_version.to_le_bytes(),
    ]);
    format!("dec-{}", &digest[..24])
}

fn hex_sha256(hasher: Sha256) -> String {
    const LUT: &[u8; 16] = b"0123456789abcdef";
    let bytes = hasher.finalize();
    let mut s = String::with_capacity(64);
    for &b in &bytes {
        s.push(char::from(LUT[usize::from(b >> 4)]));
        s.push(char::from(LUT[usize::from(b & 0x0f)]));
    }
    s
}
