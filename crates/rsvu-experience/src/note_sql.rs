//! SQLite topic superseding, version invalidation, and human formatters for `rsvu note` (`DRS-213` / `DRS-289`).

use rusqlite::{OptionalExtension, params};

use rsvu_core::{RepoId, RsvuError, WorktreeId};

use crate::note_store::{NoteRecord, NoteScopeKind};
use crate::recall_format::format_unix_utc_timestamp;
use crate::topic_merge::map_tx_err;
use crate::topic_orthogonality::{
    should_newer_note_supersede_older_note, should_note_supersede_auto_rule,
};

const IS_MANUAL_NOTE_EVIDENCE_SQL: &str = "EXISTS (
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

/// Formats note write result for human terminal display.
#[must_use]
pub fn format_note_write_human(rec: &NoteRecord) -> String {
    let topic = rec
        .topic_key
        .as_ref()
        .map_or_else(String::new, |t| format!(" topic={}", t.as_str()));
    format!(
        "Saved confirmed note {} [scope={}, repo={}, ts=\"{}\"{topic}{}]: {}\n",
        rec.decision_id,
        rec.scope_kind,
        rec.repo_id.as_str(),
        format_unix_utc_timestamp(rec.created_at),
        if rec.redacted { ", redacted=true" } else { "" },
        rec.summary_text,
    )
}

/// Formats listed confirmed notes for human terminal display.
#[must_use]
pub fn format_note_list_human(notes: &[NoteRecord]) -> String {
    if notes.is_empty() {
        return "No confirmed notes in current scope.\n".to_owned();
    }
    let mut out = format!("Confirmed notes ({}):\n", notes.len());
    for (idx, n) in notes.iter().enumerate() {
        let topic = n
            .topic_key
            .as_ref()
            .map_or_else(String::new, |t| format!(" topic={}", t.as_str()));
        out.push_str(&format!(
            "[{}] [{}] {} ts=\"{}\"{topic}\n    {}\n",
            idx + 1,
            n.scope_kind,
            n.decision_id,
            format_unix_utc_timestamp(n.created_at),
            n.summary_text,
        ));
    }
    out
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn supersede_matching_topic_in_tx(
    tx: &rusqlite::Transaction<'_>,
    scope_kind: NoteScopeKind,
    repo_id: &RepoId,
    worktree_id: &WorktreeId,
    topic_key: &str,
    new_decision_id: &str,
    new_stored_summary: &str,
    now_unix: i64,
) -> Result<(), RsvuError> {
    let newer_head: Option<(String, i64)> = match scope_kind {
        NoteScopeKind::Global => {
            tx.execute(
                "UPDATE decisions
                 SET status = 'superseded', superseded_by = ?1, valid_until = ?2
                 WHERE scope_kind = 'global' AND topic_key = ?3 AND status = 'active'
                   AND decision_id != ?1 AND valid_from <= ?2",
                params![new_decision_id, now_unix, topic_key],
            )
            .map_err(map_tx_err)?;
            tx.query_row(
                "SELECT decision_id, valid_from FROM decisions
                 WHERE scope_kind = 'global' AND topic_key = ?1 AND decision_id != ?2
                   AND status != 'revoked' AND valid_from > ?3
                 ORDER BY valid_from ASC, decision_id ASC LIMIT 1",
                params![topic_key, new_decision_id, now_unix],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()
            .map_err(map_tx_err)?
        }
        NoteScopeKind::Repo => {
            if topic_key.starts_with("path:") {
                let note_sel = format!(
                    "SELECT decision_id, summary_text FROM decisions
                     WHERE repo_id = ?1 AND scope_kind = 'repo' AND topic_key = ?2
                       AND status = 'active' AND decision_id != ?3 AND valid_from <= ?4
                       AND {IS_MANUAL_NOTE_EVIDENCE_SQL}"
                );
                let prior_notes: Vec<(String, String)> = {
                    let mut st = tx.prepare(&note_sel).map_err(map_tx_err)?;
                    let mapped = st
                        .query_map(
                            params![repo_id.as_str(), topic_key, new_decision_id, now_unix],
                            |r| Ok((r.get(0)?, r.get(1)?)),
                        )
                        .map_err(map_tx_err)?;
                    mapped.collect::<Result<Vec<_>, _>>().map_err(map_tx_err)?
                };
                for (old_nid, old_nsum) in prior_notes {
                    if should_newer_note_supersede_older_note(
                        topic_key,
                        new_decision_id,
                        new_stored_summary,
                        &old_nsum,
                    ) {
                        tx.execute(
                            "UPDATE decisions
                             SET status = 'superseded', superseded_by = ?1, valid_until = ?2
                             WHERE decision_id = ?3",
                            params![new_decision_id, now_unix, old_nid],
                        )
                        .map_err(map_tx_err)?;
                    }
                }

                let auto_sel = format!(
                    "SELECT decision_id, summary_text FROM decisions
                     WHERE repo_id = ?1 AND scope_kind = 'repo' AND topic_key = ?2
                       AND status = 'active' AND decision_id != ?3 AND valid_from <= ?4
                       AND NOT ({IS_MANUAL_NOTE_EVIDENCE_SQL})"
                );
                let auto_rows: Vec<(String, String)> = {
                    let mut st = tx.prepare(&auto_sel).map_err(map_tx_err)?;
                    let mapped = st
                        .query_map(
                            params![repo_id.as_str(), topic_key, new_decision_id, now_unix],
                            |r| Ok((r.get(0)?, r.get(1)?)),
                        )
                        .map_err(map_tx_err)?;
                    mapped.collect::<Result<Vec<_>, _>>().map_err(map_tx_err)?
                };
                for (old_did, old_sum) in auto_rows {
                    let stripped = old_sum
                        .strip_prefix("[ADOPT] ")
                        .or_else(|| old_sum.strip_prefix("[ABANDON] "))
                        .unwrap_or(old_sum.as_str());
                    if should_note_supersede_auto_rule(topic_key, new_stored_summary, stripped) {
                        tx.execute(
                            "UPDATE decisions
                             SET status = 'superseded', superseded_by = ?1, valid_until = ?2
                             WHERE decision_id = ?3",
                            params![new_decision_id, now_unix, old_did],
                        )
                        .map_err(map_tx_err)?;
                    }
                }

                let newer_candidates: Vec<(String, i64, String)> = {
                    let newer_sel = format!(
                        "SELECT decision_id, valid_from, summary_text FROM decisions
                         WHERE repo_id = ?1 AND scope_kind = 'repo' AND topic_key = ?2
                           AND decision_id != ?3 AND status != 'revoked' AND valid_from > ?4
                           AND {IS_MANUAL_NOTE_EVIDENCE_SQL}
                         ORDER BY valid_from ASC, decision_id ASC"
                    );
                    let mut st = tx.prepare(&newer_sel).map_err(map_tx_err)?;
                    let mapped = st
                        .query_map(
                            params![repo_id.as_str(), topic_key, new_decision_id, now_unix],
                            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                        )
                        .map_err(map_tx_err)?;
                    mapped.collect::<Result<Vec<_>, _>>().map_err(map_tx_err)?
                };
                newer_candidates
                    .into_iter()
                    .find(|(n_id, _, n_sum)| {
                        should_newer_note_supersede_older_note(
                            topic_key,
                            n_id,
                            n_sum,
                            new_stored_summary,
                        )
                    })
                    .map(|(id, vf, _)| (id, vf))
            } else {
                tx.execute(
                    "UPDATE decisions
                     SET status = 'superseded', superseded_by = ?1, valid_until = ?2
                     WHERE repo_id = ?3 AND scope_kind = 'repo' AND topic_key = ?4
                       AND status = 'active' AND decision_id != ?1 AND valid_from <= ?2",
                    params![new_decision_id, now_unix, repo_id.as_str(), topic_key],
                )
                .map_err(map_tx_err)?;
                tx.query_row(
                    "SELECT decision_id, valid_from FROM decisions
                     WHERE repo_id = ?1 AND scope_kind = 'repo' AND topic_key = ?2
                       AND decision_id != ?3 AND status != 'revoked' AND valid_from > ?4
                     ORDER BY valid_from ASC, decision_id ASC LIMIT 1",
                    params![repo_id.as_str(), topic_key, new_decision_id, now_unix],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()
                .map_err(map_tx_err)?
            }
        }
        NoteScopeKind::Worktree => {
            tx.execute(
                "UPDATE decisions
                 SET status = 'superseded', superseded_by = ?1, valid_until = ?2
                 WHERE repo_id = ?3 AND scope_kind = 'worktree' AND worktree_id = ?4
                   AND topic_key = ?5 AND status = 'active' AND decision_id != ?1
                   AND valid_from <= ?2",
                params![
                    new_decision_id,
                    now_unix,
                    repo_id.as_str(),
                    worktree_id.as_str(),
                    topic_key
                ],
            )
            .map_err(map_tx_err)?;
            tx.query_row(
                "SELECT decision_id, valid_from FROM decisions
                 WHERE repo_id = ?1 AND scope_kind = 'worktree' AND worktree_id = ?2
                   AND topic_key = ?3 AND decision_id != ?4 AND status != 'revoked' AND valid_from > ?5
                 ORDER BY valid_from ASC, decision_id ASC LIMIT 1",
                params![
                    repo_id.as_str(),
                    worktree_id.as_str(),
                    topic_key,
                    new_decision_id,
                    now_unix
                ],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()
            .map_err(map_tx_err)?
        }
    };

    if let Some((newer_id, newer_vf)) = newer_head {
        tx.execute(
            "UPDATE decisions
             SET status = 'superseded', superseded_by = ?1, valid_until = ?2
             WHERE decision_id = ?3",
            params![newer_id, newer_vf, new_decision_id],
        )
        .map_err(map_tx_err)?;
    }
    Ok(())
}

pub(crate) fn bump_note_scope_version(
    tx: &rusqlite::Transaction<'_>,
    scope_kind: NoteScopeKind,
    repo_id: &RepoId,
    worktree_id: &WorktreeId,
) -> Result<(), RsvuError> {
    match scope_kind {
        NoteScopeKind::Global => {
            tx.execute(
                "UPDATE global_meta SET global_rule_version = global_rule_version + 1
                 WHERE singleton_id = 1",
                [],
            )
            .map_err(map_tx_err)?;
        }
        NoteScopeKind::Repo => {
            tx.execute(
                "INSERT INTO repo_versions (repo_id, shared_version) VALUES (?1, 1)
                 ON CONFLICT(repo_id) DO UPDATE SET shared_version = shared_version + 1",
                params![repo_id.as_str()],
            )
            .map_err(map_tx_err)?;
            tx.execute(
                "INSERT INTO worktree_versions (repo_id, worktree_id, local_version) VALUES (?1, ?2, 1)
                 ON CONFLICT(repo_id, worktree_id) DO UPDATE SET local_version = local_version + 1",
                params![repo_id.as_str(), worktree_id.as_str()],
            )
            .map_err(map_tx_err)?;
        }
        NoteScopeKind::Worktree => {
            tx.execute(
                "INSERT INTO worktree_versions (repo_id, worktree_id, local_version) VALUES (?1, ?2, 1)
                 ON CONFLICT(repo_id, worktree_id) DO UPDATE SET local_version = local_version + 1",
                params![repo_id.as_str(), worktree_id.as_str()],
            )
            .map_err(map_tx_err)?;
        }
    }
    Ok(())
}
