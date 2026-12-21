//! Manual-note SQL preservation and chronological reset helpers for topic reconciliation (`DRS-289`).

use rusqlite::{Connection, params};

use rsvu_core::{RepoId, RsvuError, WorktreeId};

use crate::query_cache::decode_stored_summary_polarity;
use crate::topic_merge::map_tx_err;
use crate::topic_orthogonality::{
    has_specific_non_path_terms, is_explicit_override_claim, is_wholesale_reversal_claim,
    shares_any_non_path_subtopic,
};
use crate::topic_store::supersede_decision_row;

/// SQL predicate preserving human `rsvu note`, `rsvu promote` overrides, and imported legacy notes.
pub(crate) const PRESERVE_MANUAL_NOTES_SQL: &str = "NOT EXISTS (
    SELECT 1 FROM decision_evidence ne
    WHERE ne.decision_id = decisions.decision_id
      AND ne.host IN (
          'rsvu-note',
          'legacy-note',
          'legacy-deja-note',
          'legacy-repo-memory',
          'legacy-deja-repo-memory'
      )
)";

/// Returns true when `newer_raw` should supersede an older manual note `older_raw` on `topic_str`,
/// allowing orthogonal file-level notes (e.g. an `Adopt` rule and an unrelated `Abandon` ban) to coexist.
#[must_use]
pub(crate) fn should_newer_note_supersede_older_note(
    topic_str: &str,
    newer_decision_id: &str,
    newer_raw: &str,
    older_raw: &str,
) -> bool {
    let Some(rel_path) = topic_str.strip_prefix("path:") else {
        return true;
    };
    let (new_pol, new_clean) = decode_stored_summary_polarity(newer_raw.to_owned());
    let (old_pol, old_clean) = decode_stored_summary_polarity(older_raw.to_owned());
    if is_wholesale_reversal_claim(&new_clean) {
        return true;
    }
    if new_pol != old_pol {
        return shares_any_non_path_subtopic(rel_path, &old_clean, &new_clean);
    }
    if newer_decision_id.starts_with("note-ov-prom-") {
        return is_explicit_override_claim(&new_clean)
            || !has_specific_non_path_terms(rel_path, &new_clean)
            || shares_any_non_path_subtopic(rel_path, &old_clean, &new_clean);
    }
    true
}

/// Resets surviving non-revoked manual/imported notes for `(repo_id, local_wt, topic_str)` to their
/// baseline chronological slots and returns active manual notes `(decision_id, valid_from, summary_text)`.
pub(crate) fn reset_and_load_active_notes_for_topic(
    tx: &Connection,
    repo_id: &RepoId,
    local_wt: Option<&WorktreeId>,
    topic_str: &str,
) -> Result<Vec<(String, i64, String)>, RsvuError> {
    let notes: Vec<(String, i64, String)> = match local_wt {
        None => {
            let mut st = tx
                .prepare_cached(
                    "SELECT d.decision_id, d.valid_from, d.summary_text
                     FROM decisions d
                     WHERE d.repo_id = ?1 AND d.scope_kind = 'repo' AND d.topic_key = ?2
                       AND d.status != 'revoked'
                       AND EXISTS (
                           SELECT 1 FROM decision_evidence ne
                           WHERE ne.decision_id = d.decision_id
                             AND ne.host IN (
                                 'rsvu-note',
                                 'legacy-note',
                                 'legacy-deja-note',
                                 'legacy-repo-memory',
                                 'legacy-deja-repo-memory'
                             )
                       )
                     ORDER BY d.valid_from ASC,
                              COALESCE((
                                  SELECT MAX(m.id)
                                  FROM decision_evidence ne
                                  JOIN messages m
                                    ON m.host = ne.host
                                   AND m.source_id = ne.source_id
                                   AND m.session_id = ne.session_id
                                   AND m.message_id = ne.message_id
                                  WHERE ne.decision_id = d.decision_id
                              ), d.rowid) ASC,
                              d.rowid ASC",
                )
                .map_err(map_tx_err)?;
            st.query_map(params![repo_id.as_str(), topic_str], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })
            .map_err(map_tx_err)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(map_tx_err)?
        }
        Some(wt) => {
            let mut st = tx
                .prepare_cached(
                    "SELECT d.decision_id, d.valid_from, d.summary_text
                     FROM decisions d
                     WHERE d.repo_id = ?1 AND d.scope_kind = 'worktree' AND d.worktree_id = ?2
                       AND d.topic_key = ?3
                       AND d.status != 'revoked'
                       AND EXISTS (
                           SELECT 1 FROM decision_evidence ne
                           WHERE ne.decision_id = d.decision_id
                             AND ne.host IN (
                                 'rsvu-note',
                                 'legacy-note',
                                 'legacy-deja-note',
                                 'legacy-repo-memory',
                                 'legacy-deja-repo-memory'
                             )
                       )
                     ORDER BY d.valid_from ASC,
                              COALESCE((
                                  SELECT MAX(m.id)
                                  FROM decision_evidence ne
                                  JOIN messages m
                                    ON m.host = ne.host
                                   AND m.source_id = ne.source_id
                                   AND m.session_id = ne.session_id
                                   AND m.message_id = ne.message_id
                                  WHERE ne.decision_id = d.decision_id
                              ), d.rowid) ASC,
                              d.rowid ASC",
                )
                .map_err(map_tx_err)?;
            st.query_map(params![repo_id.as_str(), wt.as_str(), topic_str], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })
            .map_err(map_tx_err)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(map_tx_err)?
        }
    };

    if notes.is_empty() {
        return Ok(Vec::new());
    }

    let mut active_notes: Vec<(String, i64, String)> = Vec::new();
    for cur in notes {
        let mut kept = Vec::with_capacity(active_notes.len() + 1);
        for prev in active_notes.drain(..) {
            if should_newer_note_supersede_older_note(topic_str, &cur.0, &cur.2, &prev.2) {
                supersede_decision_row(tx, &prev.0, &cur.0, cur.1)?;
            } else {
                kept.push(prev);
            }
        }
        tx.execute(
            "UPDATE decisions
             SET status = 'active', superseded_by = NULL, valid_until = NULL
             WHERE decision_id = ?1",
            params![&cur.0],
        )
        .map_err(map_tx_err)?;
        kept.push(cur);
        active_notes = kept;
    }
    Ok(active_notes)
}
