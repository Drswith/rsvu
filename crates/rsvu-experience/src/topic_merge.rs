//! Cross-window deterministic `TopicKey` supersession and cross-tier resolution.

use rusqlite::{Connection, params};
use std::collections::{BTreeMap, BTreeSet};

use rsvu_core::{RepoId, RsvuError, WorktreeId};

use crate::model::DecisionScope;
use crate::topic_store::{
    ChainStep, ChronologicalKey, StoredCandidateRow, classify_chain_step,
    deterministic_decision_id, find_next_confirmed_milestone, for_each_topic_candidate,
    insert_decision_evidence_row, insert_decision_row, list_repo_decision_worktrees,
    list_topic_candidate_worktrees, snapshot_topics_digest, supersede_decision_row,
    update_decision_on_reaffirm,
};

pub(crate) fn map_tx_err(err: rusqlite::Error) -> RsvuError {
    if rsvu_storage::is_sqlite_nomem(&err) {
        return RsvuError::SqliteNoMem {
            committed_items: 0,
            remaining_items: 0,
            retries: 0,
        };
    }
    RsvuError::Storage {
        category: "experience_tx",
        detail: err.to_string(),
    }
}

/// Reconciles active and superseded `decisions` across all surviving candidates for `affected_topics`.
///
/// Returns `(shared_changed, mutated_worktrees, anchored_topic_count)`.
pub(crate) fn reconcile_affected_topics_in_tx(
    tx: &Connection,
    repo_id: &RepoId,
    worktree_id: &WorktreeId,
    affected_topics: &BTreeSet<Option<String>>,
) -> Result<(bool, BTreeSet<String>, usize), RsvuError> {
    if affected_topics.is_empty() {
        return Ok((false, BTreeSet::new(), 0));
    }

    let mut worktrees: BTreeSet<String> = BTreeSet::new();
    worktrees.insert(worktree_id.as_str().to_owned());
    for wt in list_repo_decision_worktrees(tx, repo_id)? {
        worktrees.insert(wt);
    }

    let before_shared = snapshot_topics_digest(tx, repo_id, None, affected_topics)?;
    let mut before_local = BTreeMap::new();
    for wt in &worktrees {
        let wt_id = WorktreeId::parse(wt)?;
        before_local.insert(
            wt.clone(),
            snapshot_topics_digest(tx, repo_id, Some(&wt_id), affected_topics)?,
        );
    }

    let mut anchored_count = 0_usize;
    for topic_opt in affected_topics {
        match topic_opt {
            Some(topic_str) => {
                anchored_count += 1;
                reconcile_confirmed_repo_tier(tx, repo_id, topic_str)?;
                let mut topic_wts = list_topic_candidate_worktrees(tx, repo_id, topic_str)?;
                topic_wts.insert(worktree_id.as_str().to_owned());
                for wt_str in topic_wts {
                    let wt_id = WorktreeId::parse(&wt_str)?;
                    reconcile_inferred_worktree_tier(tx, repo_id, &wt_id, topic_str)?;
                    worktrees.insert(wt_str);
                }
            }
            None => sync_unanchored_decisions(tx, repo_id, worktree_id)?,
        }
    }

    let after_shared = snapshot_topics_digest(tx, repo_id, None, affected_topics)?;
    let mut mutated_wts = BTreeSet::new();
    for wt in &worktrees {
        let wt_id = WorktreeId::parse(wt)?;
        let after_dig = snapshot_topics_digest(tx, repo_id, Some(&wt_id), affected_topics)?;
        if before_local.get(wt).map(String::as_str) != Some(after_dig.as_str()) {
            mutated_wts.insert(wt.clone());
        }
    }

    Ok((before_shared != after_shared, mutated_wts, anchored_count))
}

fn reconcile_confirmed_repo_tier(
    tx: &Connection,
    repo_id: &RepoId,
    topic_str: &str,
) -> Result<(), RsvuError> {
    tx.execute(
        "DELETE FROM decisions
         WHERE repo_id = ?1 AND scope_kind = 'repo' AND topic_key = ?2",
        params![repo_id.as_str(), topic_str],
    )
    .map_err(map_tx_err)?;

    struct PendingConfirmed {
        decision_id: String,
        head: StoredCandidateRow,
        last_turn_seq: u32,
    }

    let mut pending: Option<PendingConfirmed> = None;
    for_each_topic_candidate(tx, repo_id, None, Some(topic_str), |cand| {
        if let Some(ref mut cur) = pending {
            match classify_chain_step(&cur.head, cur.last_turn_seq, &cand) {
                ChainStep::ExactRepeat => {
                    insert_decision_evidence_row(tx, &cur.decision_id, &cand)?;
                    cur.last_turn_seq = cand.turn_seq;
                    return Ok(());
                }
                ChainStep::SameSessionReaffirm => {
                    insert_decision_evidence_row(tx, &cur.decision_id, &cand)?;
                    update_decision_on_reaffirm(tx, &cur.decision_id, &cand)?;
                    cur.last_turn_seq = cand.turn_seq;
                    cur.head = cand;
                    return Ok(());
                }
                ChainStep::NewEntry => {}
            }
        }

        let new_did = deterministic_decision_id(DecisionScope::Repo, &cand);
        if let Some(prev) = pending.take() {
            supersede_decision_row(tx, &prev.decision_id, &new_did, cand.created_at)?;
        }
        insert_decision_row(
            tx,
            repo_id,
            None,
            Some(topic_str),
            DecisionScope::Repo,
            &new_did,
            &cand,
            "active",
            None,
            None,
        )?;
        insert_decision_evidence_row(tx, &new_did, &cand)?;
        let seq = cand.turn_seq;
        pending = Some(PendingConfirmed {
            decision_id: new_did,
            head: cand,
            last_turn_seq: seq,
        });
        Ok(())
    })?;
    Ok(())
}

fn reconcile_inferred_worktree_tier(
    tx: &Connection,
    repo_id: &RepoId,
    wt_id: &WorktreeId,
    topic_str: &str,
) -> Result<(), RsvuError> {
    tx.execute(
        "DELETE FROM decisions
         WHERE repo_id = ?1 AND scope_kind = 'worktree' AND worktree_id = ?2 AND topic_key = ?3",
        params![repo_id.as_str(), wt_id.as_str(), topic_str],
    )
    .map_err(map_tx_err)?;

    struct PendingInferred {
        decision_id: String,
        head: StoredCandidateRow,
        last_turn_seq: u32,
        last_ev_key: ChronologicalKey,
    }

    let mut pending: Option<PendingInferred> = None;
    for_each_topic_candidate(tx, repo_id, Some(wt_id), Some(topic_str), |cand| {
        if let Some(ref mut cur) = pending {
            match classify_chain_step(&cur.head, cur.last_turn_seq, &cand) {
                ChainStep::ExactRepeat => {
                    insert_decision_evidence_row(tx, &cur.decision_id, &cand)?;
                    cur.last_turn_seq = cand.turn_seq;
                    cur.last_ev_key = cand.chrono_key();
                    return Ok(());
                }
                ChainStep::SameSessionReaffirm => {
                    insert_decision_evidence_row(tx, &cur.decision_id, &cand)?;
                    update_decision_on_reaffirm(tx, &cur.decision_id, &cand)?;
                    cur.last_turn_seq = cand.turn_seq;
                    cur.last_ev_key = cand.chrono_key();
                    cur.head = cand;
                    return Ok(());
                }
                ChainStep::NewEntry => {}
            }
        }

        let new_did = deterministic_decision_id(DecisionScope::Worktree, &cand);
        if let Some(prev) = pending.take() {
            let local_next = (cand.chrono_key(), new_did.as_str(), cand.created_at);
            let conf_next =
                find_next_confirmed_milestone(tx, repo_id, topic_str, &prev.last_ev_key)?;
            let chosen = match conf_next {
                Some((ck, cdid, cts)) if ck < local_next.0 => (cdid, cts),
                _ => (local_next.1.to_owned(), local_next.2),
            };
            supersede_decision_row(tx, &prev.decision_id, &chosen.0, chosen.1)?;
        }
        insert_decision_row(
            tx,
            repo_id,
            Some(wt_id),
            Some(topic_str),
            DecisionScope::Worktree,
            &new_did,
            &cand,
            "active",
            None,
            None,
        )?;
        insert_decision_evidence_row(tx, &new_did, &cand)?;
        let seq = cand.turn_seq;
        let ev_key = cand.chrono_key();
        pending = Some(PendingInferred {
            decision_id: new_did,
            head: cand,
            last_turn_seq: seq,
            last_ev_key: ev_key,
        });
        Ok(())
    })?;

    if let Some(last) = pending
        && let Some((_, cdid, cts)) =
            find_next_confirmed_milestone(tx, repo_id, topic_str, &last.last_ev_key)?
    {
        supersede_decision_row(tx, &last.decision_id, &cdid, cts)?;
    }
    Ok(())
}

fn sync_unanchored_decisions(
    tx: &Connection,
    repo_id: &RepoId,
    worktree_id: &WorktreeId,
) -> Result<(), RsvuError> {
    tx.execute(
        "DELETE FROM decisions
         WHERE repo_id = ?1 AND topic_key IS NULL
           AND (scope_kind = 'repo' OR (scope_kind = 'worktree' AND worktree_id = ?2))",
        params![repo_id.as_str(), worktree_id.as_str()],
    )
    .map_err(map_tx_err)?;

    for local_wt in [None, Some(worktree_id)] {
        let scope_kind = if local_wt.is_none() {
            DecisionScope::Repo
        } else {
            DecisionScope::Worktree
        };
        for_each_topic_candidate(tx, repo_id, local_wt, None, |cand| {
            let did = deterministic_decision_id(scope_kind, &cand);
            insert_decision_row(
                tx, repo_id, local_wt, None, scope_kind, &did, &cand, "active", None, None,
            )?;
            insert_decision_evidence_row(tx, &did, &cand)
        })?;
    }
    Ok(())
}
