//! Cross-window deterministic `TopicKey` supersession, manual-note durability, and orthogonal coexistence.

use rusqlite::{Connection, params};
use std::collections::{BTreeMap, BTreeSet};

use rsvu_core::{RepoId, RsvuError, WorktreeId};

use crate::model::DecisionScope;
use crate::stance_modality::is_scoped_exception_claim;
use crate::topic_orthogonality::{
    MAX_COEXISTING_PATH_RULES, PRESERVE_MANUAL_NOTES_SQL, matches_reaffirm_slot,
    reset_and_load_active_notes_for_topic, select_superseded_slot_indices,
    should_note_supersede_auto_rule, should_supersede_note_on_topic,
};
use crate::topic_relocation::{
    apply_cross_path_relocation_supersession_in_tx, insert_linked_proposal_evidence_if_any,
    reconcile_unanchored_tier_in_tx,
};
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
                topic_wts.extend(worktrees.iter().cloned());
                for wt_str in topic_wts {
                    let wt_id = WorktreeId::parse(&wt_str)?;
                    reconcile_inferred_worktree_tier(tx, repo_id, &wt_id, topic_str)?;
                    worktrees.insert(wt_str);
                }
            }
            None => sync_unanchored_decisions(tx, repo_id, worktree_id)?,
        }
    }

    if anchored_count > 0 {
        apply_cross_path_relocation_supersession_in_tx(tx, repo_id)?;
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
    let del_sql = format!(
        "DELETE FROM decisions
         WHERE repo_id = ?1 AND scope_kind = 'repo' AND topic_key = ?2
           AND {PRESERVE_MANUAL_NOTES_SQL}"
    );
    tx.execute(&del_sql, params![repo_id.as_str(), topic_str])
        .map_err(map_tx_err)?;

    let mut active_notes = reset_and_load_active_notes_for_topic(tx, repo_id, None, topic_str)?;

    struct PendingConfirmed {
        decision_id: String,
        head: StoredCandidateRow,
        last_turn_seq: u32,
    }

    let mut active_slots: Vec<PendingConfirmed> = Vec::new();
    for_each_topic_candidate(tx, repo_id, None, Some(topic_str), |cand| {
        if let Some((note_did, note_ts, _)) = active_notes
            .iter()
            .rev()
            .find(|(_, n_ts, n_sum)| {
                cand.created_at <= *n_ts
                    && should_note_supersede_auto_rule(topic_str, n_sum, &cand.claim_text)
            })
            .cloned()
        {
            let old_did = deterministic_decision_id(DecisionScope::Repo, &cand);
            insert_decision_row(
                tx,
                repo_id,
                None,
                Some(topic_str),
                DecisionScope::Repo,
                &old_did,
                &cand,
                "superseded",
                Some(note_did.as_str()),
                Some(note_ts),
            )?;
            insert_decision_evidence_row(tx, &old_did, &cand)?;
            insert_linked_proposal_evidence_if_any(tx, &old_did, &cand)?;
            return Ok(());
        }

        for cur in &mut active_slots {
            if cur.head.polarity == cand.polarity && cur.head.claim_text == cand.claim_text {
                insert_decision_evidence_row(tx, &cur.decision_id, &cand)?;
                insert_linked_proposal_evidence_if_any(tx, &cur.decision_id, &cand)?;
                cur.last_turn_seq = cand.turn_seq;
                return Ok(());
            }
        }

        if let Some(slot_idx) = active_slots.iter().rposition(|cur| {
            matches!(
                classify_chain_step(&cur.head, cur.last_turn_seq, &cand),
                ChainStep::SameSessionReaffirm
            ) && matches_reaffirm_slot(topic_str, &cur.head, &cand)
        }) {
            let cur = &mut active_slots[slot_idx];
            insert_decision_evidence_row(tx, &cur.decision_id, &cand)?;
            insert_linked_proposal_evidence_if_any(tx, &cur.decision_id, &cand)?;
            update_decision_on_reaffirm(tx, &cur.decision_id, &cand)?;
            cur.last_turn_seq = cand.turn_seq;
            cur.head = cand;
            return Ok(());
        }

        let new_did = deterministic_decision_id(DecisionScope::Repo, &cand);
        let mut kept_notes = Vec::with_capacity(active_notes.len());
        for (note_did, note_ts, note_summary) in active_notes.drain(..) {
            if cand.created_at > note_ts
                && should_supersede_note_on_topic(topic_str, &note_summary, &cand)
            {
                supersede_decision_row(tx, &note_did, &new_did, cand.created_at)?;
            } else {
                kept_notes.push((note_did, note_ts, note_summary));
            }
        }
        active_notes = kept_notes;

        let head_refs: Vec<&StoredCandidateRow> = active_slots.iter().map(|s| &s.head).collect();
        let to_supersede = select_superseded_slot_indices(topic_str, &head_refs, &cand);

        let mut retained = Vec::with_capacity(active_slots.len() + 1);
        for (idx, prev) in active_slots.drain(..).enumerate() {
            if to_supersede.contains(&idx) {
                supersede_decision_row(tx, &prev.decision_id, &new_did, cand.created_at)?;
            } else {
                retained.push(prev);
            }
        }
        if retained.len() >= MAX_COEXISTING_PATH_RULES {
            let oldest = retained.remove(0);
            supersede_decision_row(tx, &oldest.decision_id, &new_did, cand.created_at)?;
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
        insert_linked_proposal_evidence_if_any(tx, &new_did, &cand)?;
        let seq = cand.turn_seq;
        retained.push(PendingConfirmed {
            decision_id: new_did,
            head: cand,
            last_turn_seq: seq,
        });
        active_slots = retained;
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
    let del_sql = format!(
        "DELETE FROM decisions
         WHERE repo_id = ?1 AND scope_kind = 'worktree' AND worktree_id = ?2 AND topic_key = ?3
           AND {PRESERVE_MANUAL_NOTES_SQL}"
    );
    tx.execute(
        &del_sql,
        params![repo_id.as_str(), wt_id.as_str(), topic_str],
    )
    .map_err(map_tx_err)?;

    let active_wt_notes =
        reset_and_load_active_notes_for_topic(tx, repo_id, Some(wt_id), topic_str)?;

    struct PendingInferred {
        decision_id: String,
        head: StoredCandidateRow,
        last_turn_seq: u32,
        last_ev_key: ChronologicalKey,
    }

    let mut active_slots: Vec<PendingInferred> = Vec::new();
    for_each_topic_candidate(tx, repo_id, Some(wt_id), Some(topic_str), |cand| {
        if !is_scoped_exception_claim(&cand.claim_text)
            && let Some((note_did, note_ts, _)) = active_wt_notes
                .iter()
                .rev()
                .find(|(_, n_ts, _)| cand.created_at <= *n_ts)
                .cloned()
        {
            let old_did = deterministic_decision_id(DecisionScope::Worktree, &cand);
            insert_decision_row(
                tx,
                repo_id,
                Some(wt_id),
                Some(topic_str),
                DecisionScope::Worktree,
                &old_did,
                &cand,
                "superseded",
                Some(note_did.as_str()),
                Some(note_ts),
            )?;
            insert_decision_evidence_row(tx, &old_did, &cand)?;
            return Ok(());
        }

        if let Some(cur) = active_slots.last_mut() {
            match classify_chain_step(&cur.head, cur.last_turn_seq, &cand) {
                ChainStep::ExactRepeat => {
                    insert_decision_evidence_row(tx, &cur.decision_id, &cand)?;
                    cur.last_turn_seq = cand.turn_seq;
                    cur.last_ev_key = cand.chrono_key();
                    return Ok(());
                }
                ChainStep::SameSessionReaffirm
                    if matches_reaffirm_slot(topic_str, &cur.head, &cand) =>
                {
                    insert_decision_evidence_row(tx, &cur.decision_id, &cand)?;
                    update_decision_on_reaffirm(tx, &cur.decision_id, &cand)?;
                    cur.last_turn_seq = cand.turn_seq;
                    cur.last_ev_key = cand.chrono_key();
                    cur.head = cand;
                    return Ok(());
                }
                _ => {}
            }
        }

        let new_did = deterministic_decision_id(DecisionScope::Worktree, &cand);
        let cand_is_exc = is_scoped_exception_claim(&cand.claim_text);
        let mut retained = Vec::with_capacity(active_slots.len() + 1);
        for prev in active_slots.drain(..) {
            if cand_is_exc || is_scoped_exception_claim(&prev.head.claim_text) {
                retained.push(prev);
            } else {
                let local_next = (cand.chrono_key(), new_did.as_str(), cand.created_at);
                let conf_next =
                    find_next_confirmed_milestone(tx, repo_id, topic_str, &prev.last_ev_key)?;
                let chosen = match conf_next {
                    Some((ck, cdid, cts)) if ck < local_next.0 => (cdid, cts),
                    _ => (local_next.1.to_owned(), local_next.2),
                };
                supersede_decision_row(tx, &prev.decision_id, &chosen.0, chosen.1)?;
            }
        }
        if retained.len() >= 4 {
            let oldest = retained.remove(0);
            supersede_decision_row(tx, &oldest.decision_id, &new_did, cand.created_at)?;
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
        retained.push(PendingInferred {
            decision_id: new_did,
            head: cand,
            last_turn_seq: seq,
            last_ev_key: ev_key,
        });
        active_slots = retained;
        Ok(())
    })?;

    for last in active_slots {
        if !is_scoped_exception_claim(&last.head.claim_text)
            && let Some((note_did, note_ts, _)) = active_wt_notes
                .iter()
                .rev()
                .find(|(_, n_ts, _)| last.last_ev_key.created_at <= *n_ts)
        {
            supersede_decision_row(tx, &last.decision_id, note_did, *note_ts)?;
        } else if !is_scoped_exception_claim(&last.head.claim_text)
            && let Some((_, cdid, cts)) =
                find_next_confirmed_milestone(tx, repo_id, topic_str, &last.last_ev_key)?
        {
            supersede_decision_row(tx, &last.decision_id, &cdid, cts)?;
        }
    }
    Ok(())
}

fn sync_unanchored_decisions(
    tx: &Connection,
    repo_id: &RepoId,
    worktree_id: &WorktreeId,
) -> Result<(), RsvuError> {
    let del_sql = format!(
        "DELETE FROM decisions
         WHERE repo_id = ?1 AND topic_key IS NULL
           AND (scope_kind = 'repo' OR (scope_kind = 'worktree' AND worktree_id = ?2))
           AND {PRESERVE_MANUAL_NOTES_SQL}"
    );
    tx.execute(&del_sql, params![repo_id.as_str(), worktree_id.as_str()])
        .map_err(map_tx_err)?;

    reconcile_unanchored_tier_in_tx(tx, repo_id, None)?;
    reconcile_unanchored_tier_in_tx(tx, repo_id, Some(worktree_id))?;
    Ok(())
}
