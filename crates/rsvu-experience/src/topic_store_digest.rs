//! Milestone queries, worktree enumeration, and SHA-256 topic state digests (`DRS-199` / `DRS-289`).

use rusqlite::{Connection, OptionalExtension, params};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;

use rsvu_core::{RepoId, RsvuError, WorktreeId, sha256_parts};

use crate::model::DecisionScope;
use crate::topic_merge::map_tx_err;
use crate::topic_store::{ChronologicalKey, StoredCandidateRow};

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
