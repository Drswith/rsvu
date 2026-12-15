//! SQLite persistence and digest helpers for cross-window `TopicKey` reconciliation.

use rusqlite::{Transaction, params};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;

use rsvu_core::{RepoId, RsvuError, WorktreeId};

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

pub(crate) type ChainEntry = (String, StoredCandidateRow, Vec<StoredCandidateRow>);

fn is_supersession_override(claim: &str) -> bool {
    ["正式推翻", "正式取代", "改为", "切换为"]
        .iter()
        .any(|m| claim.contains(m))
}

pub(crate) fn fold_candidate_chain(
    scope_kind: DecisionScope,
    cands: Vec<StoredCandidateRow>,
) -> Vec<ChainEntry> {
    let mut chain: Vec<ChainEntry> = Vec::new();
    for cand in cands {
        if let Some((_, head, ev_list)) = chain.last_mut() {
            let exact_repeat = head.polarity == cand.polarity && head.claim_text == cand.claim_text;
            let same_sess_reaffirm = head.polarity == cand.polarity
                && head.host == cand.host
                && head.source_id == cand.source_id
                && head.session_id == cand.session_id
                && ev_list
                    .last()
                    .is_some_and(|prev| cand.turn_seq.saturating_sub(prev.turn_seq) <= 2)
                && !is_supersession_override(&cand.claim_text);
            if exact_repeat {
                ev_list.push(cand);
                continue;
            }
            if same_sess_reaffirm {
                ev_list.push(cand.clone());
                *head = cand;
                continue;
            }
        }
        let did = deterministic_decision_id(scope_kind, &cand);
        let head = cand.clone();
        chain.push((did, head, vec![cand]));
    }
    chain
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn write_decision_and_evidence(
    tx: &Transaction<'_>,
    repo_id: &RepoId,
    local_wt: Option<&WorktreeId>,
    topic_opt: Option<&str>,
    scope_kind: DecisionScope,
    status: &str,
    superseded_by: Option<&str>,
    valid_until: Option<i64>,
    entry: &ChainEntry,
) -> Result<(), RsvuError> {
    let (did, head, ev_list) = entry;
    let summary_tagged = format!(
        "[{}] {}",
        if head.polarity == CandidatePolarity::Adopt {
            "ADOPT"
        } else {
            "ABANDON"
        },
        head.claim_text
    );
    tx.execute(
        "INSERT INTO decisions (
            decision_id, scope_kind, repo_id, worktree_id, topic_key,
            confirmation_state, status, superseded_by, valid_from, valid_until,
            rule_version, summary_text
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
        params![
            did,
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
            summary_tagged,
        ],
    )
    .map_err(map_tx_err)?;

    for ev in ev_list {
        tx.execute(
            "INSERT OR IGNORE INTO decision_evidence (
                decision_id, host, source_id, session_id, message_id, evidence_offset, created_at
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![
                did,
                ev.host,
                ev.source_id,
                ev.session_id,
                ev.message_id,
                i64::try_from(ev.evidence_offset).unwrap_or(0),
                ev.created_at,
            ],
        )
        .map_err(map_tx_err)?;
    }
    Ok(())
}

pub(crate) fn load_topic_candidates(
    tx: &Transaction<'_>,
    repo_id: &RepoId,
    local_wt: Option<&WorktreeId>,
    topic_opt: Option<&str>,
) -> Result<Vec<StoredCandidateRow>, RsvuError> {
    let sql = match (local_wt.is_some(), topic_opt.is_some()) {
        (false, true) => {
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
             WHERE c.repo_id = ?1 AND c.status = 'active' AND c.topic_key = ?2
               AND c.candidate_kind LIKE 'confirmed:%'
             ORDER BY c.created_at ASC, c.host ASC, c.source_id ASC, c.session_id ASC, c.turn_seq ASC, c.evidence_offset ASC"
        }
        (true, true) => {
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
             WHERE c.repo_id = ?1 AND c.worktree_id = ?2 AND c.status = 'active' AND c.topic_key = ?3
               AND c.candidate_kind LIKE 'inferred:%'
             ORDER BY c.created_at ASC, c.host ASC, c.source_id ASC, c.session_id ASC, c.turn_seq ASC, c.evidence_offset ASC"
        }
        (false, false) => {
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
             WHERE c.repo_id = ?1 AND c.status = 'active' AND c.topic_key IS NULL
               AND c.candidate_kind LIKE 'confirmed:%'
             ORDER BY c.created_at ASC, c.host ASC, c.source_id ASC, c.session_id ASC, c.turn_seq ASC, c.evidence_offset ASC"
        }
        (true, false) => {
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
             WHERE c.repo_id = ?1 AND c.worktree_id = ?2 AND c.status = 'active' AND c.topic_key IS NULL
               AND c.candidate_kind LIKE 'inferred:%'
             ORDER BY c.created_at ASC, c.host ASC, c.source_id ASC, c.session_id ASC, c.turn_seq ASC, c.evidence_offset ASC"
        }
    };
    let mut stmt = tx.prepare(sql).map_err(map_tx_err)?;
    let raw_vec = match (local_wt, topic_opt) {
        (None, Some(t)) => collect_rows(&mut stmt, params![repo_id.as_str(), t])?,
        (Some(wt), Some(t)) => collect_rows(&mut stmt, params![repo_id.as_str(), wt.as_str(), t])?,
        (None, None) => collect_rows(&mut stmt, params![repo_id.as_str()])?,
        (Some(wt), None) => collect_rows(&mut stmt, params![repo_id.as_str(), wt.as_str()])?,
    };
    let mut out = Vec::with_capacity(raw_vec.len());
    for (r_id, w_id, h, s_id, sess, mid, seq, off, rv, kind_str, tk, claim, ts) in raw_vec {
        let Some((conf, pol)) = CandidatePolarity::decode_kind(&kind_str) else {
            continue;
        };
        out.push(StoredCandidateRow {
            repo_id: r_id,
            worktree_id: w_id,
            host: h,
            source_id: s_id,
            session_id: sess,
            message_id: mid,
            turn_seq: u32::try_from(seq).unwrap_or(0),
            evidence_offset: u64::try_from(off).unwrap_or(0),
            rule_version: u32::try_from(rv).unwrap_or(1),
            confirmation: conf,
            polarity: pol,
            topic_key: tk,
            claim_text: claim,
            created_at: ts,
        });
    }
    Ok(out)
}

type RawCandTuple = (
    String,
    String,
    String,
    String,
    String,
    String,
    i64,
    i64,
    i64,
    String,
    Option<String>,
    String,
    i64,
);

fn collect_rows(
    stmt: &mut rusqlite::Statement<'_>,
    p: impl rusqlite::Params,
) -> Result<Vec<RawCandTuple>, RsvuError> {
    let rows = stmt
        .query_map(p, |r| {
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
                r.get(11)?,
                r.get(12)?,
            ))
        })
        .map_err(map_tx_err)?;
    rows.collect::<Result<Vec<_>, _>>().map_err(map_tx_err)
}

pub(crate) fn list_repo_decision_worktrees(
    tx: &Transaction<'_>,
    repo_id: &RepoId,
) -> Result<BTreeSet<String>, RsvuError> {
    let mut st = tx
        .prepare(
            "SELECT DISTINCT worktree_id FROM decisions
             WHERE repo_id = ?1 AND scope_kind = 'worktree' AND worktree_id IS NOT NULL",
        )
        .map_err(map_tx_err)?;
    let rows = st
        .query_map(params![repo_id.as_str()], |r| r.get::<_, String>(0))
        .map_err(map_tx_err)?;
    let mut out = BTreeSet::new();
    for item in rows {
        out.insert(item.map_err(map_tx_err)?);
    }
    Ok(out)
}

pub(crate) fn list_topic_candidate_worktrees(
    tx: &Transaction<'_>,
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
    let rows = st
        .query_map(params![repo_id.as_str(), topic_str], |r| {
            r.get::<_, String>(0)
        })
        .map_err(map_tx_err)?;
    let mut out = BTreeSet::new();
    for item in rows {
        out.insert(item.map_err(map_tx_err)?);
    }
    Ok(out)
}

pub(crate) fn snapshot_decisions_digest(
    tx: &Transaction<'_>,
    repo_id: &RepoId,
    local_wt: Option<&WorktreeId>,
) -> Result<String, RsvuError> {
    let mut hasher = Sha256::new();
    let sql = if local_wt.is_some() {
        "SELECT d.decision_id, d.status, COALESCE(d.superseded_by, ''), d.valid_from,
                COALESCE(d.valid_until, -1), d.summary_text,
                COALESCE(e.host, ''), COALESCE(e.source_id, ''), COALESCE(e.session_id, ''),
                COALESCE(e.message_id, ''), COALESCE(e.evidence_offset, -1), COALESCE(e.created_at, -1)
         FROM decisions d
         LEFT JOIN decision_evidence e ON e.decision_id = d.decision_id
         WHERE d.repo_id = ?1 AND d.scope_kind = 'worktree' AND d.worktree_id = ?2
         ORDER BY d.decision_id ASC, e.created_at ASC, e.evidence_offset ASC"
    } else {
        "SELECT d.decision_id, d.status, COALESCE(d.superseded_by, ''), d.valid_from,
                COALESCE(d.valid_until, -1), d.summary_text,
                COALESCE(e.host, ''), COALESCE(e.source_id, ''), COALESCE(e.session_id, ''),
                COALESCE(e.message_id, ''), COALESCE(e.evidence_offset, -1), COALESCE(e.created_at, -1)
         FROM decisions d
         LEFT JOIN decision_evidence e ON e.decision_id = d.decision_id
         WHERE d.repo_id = ?1 AND d.scope_kind = 'repo'
         ORDER BY d.decision_id ASC, e.created_at ASC, e.evidence_offset ASC"
    };
    type DigRow = (
        String,
        String,
        String,
        i64,
        i64,
        String,
        String,
        String,
        String,
        String,
        i64,
        i64,
    );
    let mut st = tx.prepare(sql).map_err(map_tx_err)?;
    let map_dig = |r: &rusqlite::Row<'_>| -> rusqlite::Result<DigRow> {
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
            r.get(11)?,
        ))
    };
    let rows: Vec<DigRow> = if let Some(wt) = local_wt {
        st.query_map(params![repo_id.as_str(), wt.as_str()], map_dig)
            .map_err(map_tx_err)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(map_tx_err)?
    } else {
        st.query_map(params![repo_id.as_str()], map_dig)
            .map_err(map_tx_err)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(map_tx_err)?
    };
    for (did, st_s, sup, vf, vu, sum, eh, es, esess, emid, eoff, ets) in rows {
        hasher.update(
            format!("{did}|{st_s}|{sup}|{vf}|{vu}|{sum}|{eh}|{es}|{esess}|{emid}|{eoff}|{ets}\n")
                .as_bytes(),
        );
    }
    Ok(hex_sha256(hasher))
}

pub(crate) fn deterministic_decision_id(scope: DecisionScope, cand: &StoredCandidateRow) -> String {
    let mut h = Sha256::new();
    h.update(scope.as_sql().as_bytes());
    h.update(b"\x1f");
    h.update(cand.repo_id.as_bytes());
    h.update(b"\x1f");
    if scope == DecisionScope::Worktree {
        h.update(cand.worktree_id.as_bytes());
    }
    h.update(b"\x1f");
    h.update(cand.topic_key.as_deref().unwrap_or("").as_bytes());
    h.update(b"\x1f");
    h.update(cand.host.as_bytes());
    h.update(b"\x1f");
    h.update(cand.source_id.as_bytes());
    h.update(b"\x1f");
    h.update(cand.session_id.as_bytes());
    h.update(b"\x1f");
    h.update(cand.turn_seq.to_le_bytes());
    h.update(b"\x1f");
    h.update(cand.evidence_offset.to_le_bytes());
    h.update(b"\x1f");
    h.update(cand.rule_version.to_le_bytes());
    format!("dec-{}", &hex_sha256(h)[..24])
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
