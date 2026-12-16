//! Bounded keyset-batch (`LIMIT 128`) candidate & decision privacy purge (`DRS-208`).

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use rusqlite::{Transaction, params};

use rsvu_core::RsvuError;
use rsvu_ingest::ExclusionPolicy;

use crate::privacy_purge_scan::PURGE_SCAN_BATCH;
use crate::topic_merge::map_tx_err;

pub(crate) fn purge_candidates_and_decisions_batched_in_tx(
    tx: &Transaction<'_>,
    exclusion: &ExclusionPolicy,
    excluded_worktrees: &BTreeSet<(String, String)>,
    topics_by_scope: &mut BTreeMap<(String, String), BTreeSet<Option<String>>>,
    affected_scopes: &mut BTreeSet<(String, String)>,
) -> Result<(), RsvuError> {
    type CandRow = (
        i64,
        String,
        String,
        String,
        String,
        String,
        Option<String>,
        String,
        i64,
    );
    let mut last_id = 0_i64;
    loop {
        let batch: Vec<CandRow> = {
            let mut st = tx
                .prepare_cached(
                    "SELECT id, host, source_id, session_id, repo_id, worktree_id,
                            topic_key, claim_text, evidence_offset
                     FROM experience_candidates
                     WHERE id > ?1
                     ORDER BY id ASC
                     LIMIT ?2",
                )
                .map_err(map_tx_err)?;
            let rows = st
                .query_map(params![last_id, PURGE_SCAN_BATCH], |r| {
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
                    ))
                })
                .map_err(map_tx_err)?;
            rows.collect::<Result<Vec<_>, _>>().map_err(map_tx_err)?
        };
        if batch.is_empty() {
            break;
        }
        for (rowid, host, source_id, session_id, repo_s, wt_s, tk, claim, off) in batch {
            last_id = rowid;
            let scope_pair = (repo_s, wt_s);
            let matched = excluded_worktrees.contains(&scope_pair)
                || exclusion
                    .evaluate_source_identity(&host, Some(&session_id))
                    .is_some()
                || exclusion
                    .contains_excluded_path_reference_with_base(&claim, None)
                    .is_some()
                || tk
                    .as_deref()
                    .and_then(|t| t.split_once(':'))
                    .is_some_and(|(k, v)| {
                        matches!(k, "path" | "file")
                            && exclusion
                                .evaluate_path_with_base(Path::new(v), None)
                                .is_some()
                    });
            if !matched {
                continue;
            }
            topics_by_scope
                .entry(scope_pair.clone())
                .or_default()
                .insert(tk);
            tx.execute(
                "DELETE FROM experience_candidates WHERE id = ?1",
                params![rowid],
            )
            .map_err(map_tx_err)?;
            tx.execute(
                "DELETE FROM decision_evidence
                 WHERE host = ?1 AND source_id = ?2 AND session_id = ?3 AND evidence_offset = ?4",
                params![host, source_id, session_id, off],
            )
            .map_err(map_tx_err)?;
            affected_scopes.insert(scope_pair);
        }
    }

    type DecRow = (String, String, Option<String>, Option<String>, String);
    let mut last_dec = String::new();
    loop {
        let batch: Vec<DecRow> = {
            let mut st = tx
                .prepare_cached(
                    "SELECT decision_id, repo_id, worktree_id, topic_key, summary_text
                     FROM decisions
                     WHERE decision_id > ?1
                     ORDER BY decision_id ASC
                     LIMIT ?2",
                )
                .map_err(map_tx_err)?;
            let rows = st
                .query_map(params![&last_dec, PURGE_SCAN_BATCH], |r| {
                    Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
                })
                .map_err(map_tx_err)?;
            rows.collect::<Result<Vec<_>, _>>().map_err(map_tx_err)?
        };
        if batch.is_empty() {
            break;
        }
        for (dec_id, repo_s, wt_opt, tk, summary) in batch {
            last_dec.clone_from(&dec_id);
            let wt_excl = wt_opt
                .as_deref()
                .is_some_and(|w| excluded_worktrees.contains(&(repo_s.clone(), w.to_owned())));
            let txt_excl = exclusion
                .contains_excluded_path_reference_with_base(&summary, None)
                .is_some()
                || tk
                    .as_deref()
                    .and_then(|t| t.split_once(':'))
                    .is_some_and(|(k, v)| {
                        matches!(k, "path" | "file")
                            && exclusion
                                .evaluate_path_with_base(Path::new(v), None)
                                .is_some()
                    });
            if !(wt_excl || txt_excl) {
                continue;
            }
            tx.execute(
                "DELETE FROM decisions WHERE decision_id = ?1",
                params![dec_id],
            )
            .map_err(map_tx_err)?;
            if let Some(w) = wt_opt {
                affected_scopes.insert((repo_s, w));
            }
        }
    }

    tx.execute(
        "DELETE FROM decisions
         WHERE NOT EXISTS (
             SELECT 1 FROM decision_evidence e WHERE e.decision_id = decisions.decision_id
         )",
        [],
    )
    .map_err(map_tx_err)?;
    Ok(())
}
