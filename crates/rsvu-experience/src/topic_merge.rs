//! Cross-window deterministic `TopicKey` supersession and cross-tier resolution.

use rusqlite::{Transaction, params};
use std::collections::{BTreeMap, BTreeSet};

use rsvu_core::{RepoId, RsvuError, WorktreeId};

use crate::model::DecisionScope;
use crate::topic_store::{
    ChronologicalKey, StoredCandidateRow, fold_candidate_chain, list_repo_decision_worktrees,
    list_topic_candidate_worktrees, load_topic_candidates, snapshot_decisions_digest,
    write_decision_and_evidence,
};

struct ConfirmedMilestone {
    decision_id: String,
    created_at: i64,
    key: ChronologicalKey,
}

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
    tx: &Transaction<'_>,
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

    let before_shared = snapshot_decisions_digest(tx, repo_id, None)?;
    let mut before_local = BTreeMap::new();
    for wt in &worktrees {
        let wt_id = WorktreeId::parse(wt)?;
        before_local.insert(
            wt.clone(),
            snapshot_decisions_digest(tx, repo_id, Some(&wt_id))?,
        );
    }

    let mut anchored_count = 0_usize;
    for topic_opt in affected_topics {
        match topic_opt {
            Some(topic_str) => {
                anchored_count += 1;
                let confirmed_chain = reconcile_confirmed_repo_tier(tx, repo_id, topic_str)?;
                let mut topic_wts = list_topic_candidate_worktrees(tx, repo_id, topic_str)?;
                topic_wts.insert(worktree_id.as_str().to_owned());
                for wt_str in topic_wts {
                    let wt_id = WorktreeId::parse(&wt_str)?;
                    reconcile_inferred_worktree_tier(
                        tx,
                        repo_id,
                        &wt_id,
                        topic_str,
                        &confirmed_chain,
                    )?;
                    worktrees.insert(wt_str);
                }
            }
            None => sync_unanchored_decisions(tx, repo_id, worktree_id)?,
        }
    }

    let after_shared = snapshot_decisions_digest(tx, repo_id, None)?;
    let mut mutated_wts = BTreeSet::new();
    for wt in &worktrees {
        let wt_id = WorktreeId::parse(wt)?;
        let after_dig = snapshot_decisions_digest(tx, repo_id, Some(&wt_id))?;
        if before_local.get(wt).map(String::as_str) != Some(after_dig.as_str()) {
            mutated_wts.insert(wt.clone());
        }
    }

    Ok((before_shared != after_shared, mutated_wts, anchored_count))
}

fn reconcile_confirmed_repo_tier(
    tx: &Transaction<'_>,
    repo_id: &RepoId,
    topic_str: &str,
) -> Result<Vec<ConfirmedMilestone>, RsvuError> {
    tx.execute(
        "DELETE FROM decisions
         WHERE repo_id = ?1 AND scope_kind = 'repo' AND topic_key = ?2",
        params![repo_id.as_str(), topic_str],
    )
    .map_err(map_tx_err)?;

    let cands = load_topic_candidates(tx, repo_id, None, Some(topic_str))?;
    if cands.is_empty() {
        return Ok(Vec::new());
    }

    let chain = fold_candidate_chain(DecisionScope::Repo, cands);
    let mut milestones = Vec::with_capacity(chain.len());
    for (i, entry) in chain.iter().enumerate() {
        let next_entry = chain.get(i + 1);
        let status = if next_entry.is_none() {
            "active"
        } else {
            "superseded"
        };
        let superseded_by = next_entry.map(|n| n.0.as_str());
        let valid_until = next_entry.map(|n| n.1.created_at);
        write_decision_and_evidence(
            tx,
            repo_id,
            None,
            Some(topic_str),
            DecisionScope::Repo,
            status,
            superseded_by,
            valid_until,
            entry,
        )?;
        for ev in &entry.2 {
            milestones.push(ConfirmedMilestone {
                decision_id: entry.0.clone(),
                created_at: ev.created_at,
                key: ev.chrono_key(),
            });
        }
    }
    Ok(milestones)
}

fn reconcile_inferred_worktree_tier(
    tx: &Transaction<'_>,
    repo_id: &RepoId,
    wt_id: &WorktreeId,
    topic_str: &str,
    confirmed_chain: &[ConfirmedMilestone],
) -> Result<(), RsvuError> {
    tx.execute(
        "DELETE FROM decisions
         WHERE repo_id = ?1 AND scope_kind = 'worktree' AND worktree_id = ?2 AND topic_key = ?3",
        params![repo_id.as_str(), wt_id.as_str(), topic_str],
    )
    .map_err(map_tx_err)?;

    let cands = load_topic_candidates(tx, repo_id, Some(wt_id), Some(topic_str))?;
    if cands.is_empty() {
        return Ok(());
    }

    let chain = fold_candidate_chain(DecisionScope::Worktree, cands);
    for (i, entry) in chain.iter().enumerate() {
        let item_key = entry
            .2
            .last()
            .map_or_else(|| entry.1.chrono_key(), StoredCandidateRow::chrono_key);

        let local_next = chain
            .get(i + 1)
            .map(|n| (n.1.chrono_key(), n.0.as_str(), n.1.created_at));
        let conf_next = confirmed_chain
            .iter()
            .find(|cm| cm.key > item_key)
            .map(|cm| (cm.key.clone(), cm.decision_id.as_str(), cm.created_at));

        let chosen_superseder = match (local_next, conf_next) {
            (Some(a), Some(b)) => Some(if a.0 <= b.0 { (a.1, a.2) } else { (b.1, b.2) }),
            (Some(a), None) => Some((a.1, a.2)),
            (None, Some(b)) => Some((b.1, b.2)),
            (None, None) => None,
        };

        let (status, superseded_by, valid_until) = match chosen_superseder {
            Some((sid, ts)) => ("superseded", Some(sid), Some(ts)),
            None => ("active", None, None),
        };
        write_decision_and_evidence(
            tx,
            repo_id,
            Some(wt_id),
            Some(topic_str),
            DecisionScope::Worktree,
            status,
            superseded_by,
            valid_until,
            entry,
        )?;
    }
    Ok(())
}

fn sync_unanchored_decisions(
    tx: &Transaction<'_>,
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
        for cand in load_topic_candidates(tx, repo_id, local_wt, None)? {
            let did = crate::topic_store::deterministic_decision_id(scope_kind, &cand);
            let entry = (did, cand.clone(), vec![cand]);
            write_decision_and_evidence(
                tx, repo_id, local_wt, None, scope_kind, "active", None, None, &entry,
            )?;
        }
    }
    Ok(())
}
