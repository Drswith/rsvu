//! Dual-end proposal+approval provenance linking, cross-file relocation supersession,
//! and same-session unanchored conversational revision merging (`DRS-289`).

use rusqlite::{Connection, params};

use rsvu_core::{RepoId, RsvuError, WorktreeId};

use crate::anchor_extract::extract_relocation_paths;
use crate::model::DecisionScope;
use crate::rank_format::extract_specific_terms;
use crate::stance_modality::{has_schedule_shift_verb, is_scoped_exception_claim};
use crate::topic_merge::map_tx_err;
use crate::topic_store::{
    StoredCandidateRow, deterministic_decision_id, for_each_topic_candidate,
    insert_decision_evidence_row, insert_decision_row, supersede_decision_row,
};

const UNANCHORED_REVISION_CUES: &[&str] = &[
    "已拍板采用：",
    "定了",
    "敲定了",
    "定下来了",
    "还是选",
    "还是按",
    "还是用",
    "改成",
    "改用",
    "换用",
    "切到",
    "切换到",
    "挪到",
    "改到",
    "那就",
    "照这份",
    "按这版",
    "settled on",
    "switch to ",
    "replace with ",
];

/// Links the supporting preceding proposal message (within `<= 3` turns in the same session) into
/// `decision_evidence` alongside the primary user approval turn when `cand` is a multi-turn synthesis.
pub(crate) fn insert_linked_proposal_evidence_if_any(
    tx: &Connection,
    decision_id: &str,
    cand: &StoredCandidateRow,
) -> Result<(), RsvuError> {
    let is_multi_turn_claim =
        cand.claim_text.starts_with("已拍板采用：") || cand.claim_text.starts_with('[');
    if !is_multi_turn_claim || cand.turn_seq == 0 {
        return Ok(());
    }
    let min_seq = i64::from(cand.turn_seq.saturating_sub(3));
    let max_seq = i64::from(cand.turn_seq);
    let mut st = tx
        .prepare_cached(
            "SELECT message_id, byte_offset, created_at, redacted_content
             FROM messages
             WHERE host = ?1 AND source_id = ?2 AND session_id = ?3
               AND turn_seq >= ?4 AND turn_seq < ?5
               AND role IN ('assistant', 'user')
             ORDER BY turn_seq DESC, byte_offset DESC
             LIMIT 3",
        )
        .map_err(map_tx_err)?;
    let rows: Vec<(String, i64, i64, String)> = st
        .query_map(
            params![
                &cand.host,
                &cand.source_id,
                &cand.session_id,
                min_seq,
                max_seq
            ],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .map_err(map_tx_err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(map_tx_err)?;

    let claim_terms = extract_specific_terms(&cand.claim_text);
    for (mid, off, ts, body) in rows {
        let msg_terms = extract_specific_terms(&body);
        if claim_terms.intersection(&msg_terms).next().is_some() {
            tx.execute(
                "INSERT OR IGNORE INTO decision_evidence (
                    decision_id, host, source_id, session_id, message_id, evidence_offset, created_at
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                params![
                    decision_id,
                    &cand.host,
                    &cand.source_id,
                    &cand.session_id,
                    mid,
                    off.max(0),
                    ts,
                ],
            )
            .map_err(map_tx_err)?;
            break;
        }
    }
    Ok(())
}

/// Supersedes active confirmed repo decisions on `path:<old>` whenever a newer active confirmed
/// decision on `path:<new>` explicitly declares `<old>` deleted and relocated to `<new>`.
pub(crate) fn apply_cross_path_relocation_supersession_in_tx(
    tx: &Connection,
    repo_id: &RepoId,
) -> Result<(), RsvuError> {
    let active_relocs: Vec<(String, i64, String)> = {
        let mut st = tx
            .prepare_cached(
                "SELECT decision_id, valid_from, summary_text
                 FROM decisions
                 WHERE repo_id = ?1 AND scope_kind = 'repo' AND status = 'active'
                   AND topic_key LIKE 'path:%'",
            )
            .map_err(map_tx_err)?;
        let rows = st
            .query_map(params![repo_id.as_str()], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })
            .map_err(map_tx_err)?;
        rows.collect::<Result<Vec<_>, _>>().map_err(map_tx_err)?
    };

    for (new_did, new_vf, summary) in active_relocs {
        let Some((old_tk, _new_tk)) = extract_relocation_paths(&summary) else {
            continue;
        };
        tx.execute(
            "UPDATE decisions
             SET status = 'superseded', superseded_by = ?1, valid_until = ?2
             WHERE repo_id = ?3 AND scope_kind = 'repo' AND topic_key = ?4
               AND status = 'active' AND decision_id != ?1 AND valid_from <= ?2",
            params![new_did, new_vf, repo_id.as_str(), old_tk.as_str()],
        )
        .map_err(map_tx_err)?;
    }
    Ok(())
}

/// Reconciles unanchored decisions (`topic_key IS NULL`), preserving independent rules across
/// sessions while superseding earlier drafts/choices within the same session when a subsequent
/// conversational revision or settlement turn overrides them.
pub(crate) fn reconcile_unanchored_tier_in_tx(
    tx: &Connection,
    repo_id: &RepoId,
    local_wt: Option<&WorktreeId>,
) -> Result<(), RsvuError> {
    let scope_kind = if local_wt.is_none() {
        DecisionScope::Repo
    } else {
        DecisionScope::Worktree
    };

    struct SessionSlot {
        decision_id: String,
        head: StoredCandidateRow,
        leading_subject: Option<String>,
    }

    let mut slots: Vec<SessionSlot> = Vec::new();
    for_each_topic_candidate(tx, repo_id, local_wt, None, |mut cand| {
        let did = deterministic_decision_id(scope_kind, &cand);
        let lower_claim = cand.claim_text.to_lowercase();
        let is_rev = !is_scoped_exception_claim(&cand.claim_text)
            && (UNANCHORED_REVISION_CUES
                .iter()
                .any(|c| lower_claim.contains(c))
                || has_schedule_shift_verb(&lower_claim));

        let mut inherited_subject: Option<String> = None;
        if is_rev {
            for slot in &mut slots {
                if should_supersede_same_session_slot(&slot.head, &cand) {
                    if inherited_subject.is_none() {
                        inherited_subject = slot
                            .leading_subject
                            .clone()
                            .or_else(|| extract_leading_topic_phrase(&slot.head.claim_text));
                    }
                    supersede_decision_row(tx, &slot.decision_id, &did, cand.created_at)?;
                }
            }
            slots.retain(|slot| !should_supersede_same_session_slot(&slot.head, &cand));
        }

        if let Some(ref subj) = inherited_subject
            && !cand.claim_text.contains(subj)
        {
            cand.claim_text = format!("[{subj}] {}", cand.claim_text);
        }

        insert_decision_row(
            tx, repo_id, local_wt, None, scope_kind, &did, &cand, "active", None, None,
        )?;
        insert_decision_evidence_row(tx, &did, &cand)?;
        insert_linked_proposal_evidence_if_any(tx, &did, &cand)?;

        let leading_subject =
            inherited_subject.or_else(|| extract_leading_topic_phrase(&cand.claim_text));
        slots.push(SessionSlot {
            decision_id: did,
            head: cand,
            leading_subject,
        });
        Ok(())
    })
}

fn should_supersede_same_session_slot(
    prev: &StoredCandidateRow,
    cand: &StoredCandidateRow,
) -> bool {
    let same_sess = prev.host == cand.host
        && prev.source_id == cand.source_id
        && prev.session_id == cand.session_id
        && cand.turn_seq > prev.turn_seq
        && cand.turn_seq.saturating_sub(prev.turn_seq) <= 10;
    if !same_sess {
        return false;
    }
    let shares_term = shares_domain_overlap(&prev.claim_text, &cand.claim_text);
    let anaphoric_settle = cand.claim_text.starts_with("已拍板采用：")
        || cand.claim_text.contains("照这份")
        || cand.claim_text.contains("按这版");
    let both_schedule =
        mentions_weekday_slot(&prev.claim_text) && mentions_weekday_slot(&cand.claim_text);
    shares_term || anaphoric_settle || both_schedule
}

fn mentions_weekday_slot(text: &str) -> bool {
    for (pos, _) in text.match_indices('周') {
        if text[pos + '周'.len_utf8()..]
            .chars()
            .next()
            .is_some_and(|ch| matches!(ch, '一' | '二' | '三' | '四' | '五' | '六' | '日' | '天'))
        {
            return true;
        }
    }
    for prefix in ["星期", "礼拜"] {
        for (pos, _) in text.match_indices(prefix) {
            if text[pos + prefix.len()..].chars().next().is_some_and(|ch| {
                matches!(ch, '一' | '二' | '三' | '四' | '五' | '六' | '日' | '天')
            }) {
                return true;
            }
        }
    }
    false
}

fn shares_domain_overlap(a: &str, b: &str) -> bool {
    let ta = extract_specific_terms(a);
    let tb = extract_specific_terms(b);
    ta.intersection(&tb).next().is_some()
}

fn extract_leading_topic_phrase(claim: &str) -> Option<String> {
    if let Some(rest) = claim.strip_prefix('[')
        && let Some((inside, _)) = rest.split_once(']')
    {
        let trimmed = inside.trim();
        if !trimmed.is_empty() {
            return Some(trimmed.to_owned());
        }
    }
    for piv in ["统一", "默认", "挪到", "改到"] {
        if let Some(pos) = claim.find(piv) {
            let before = claim[..pos]
                .rsplit(['，', ',', '。', '；', ';'])
                .next()
                .unwrap_or(&claim[..pos])
                .trim();
            let n = before.chars().count();
            if (2..=20).contains(&n) {
                return Some(before.to_owned());
            }
        }
    }
    None
}
