//! Bounded keyset-batch (`LIMIT 128`) multi-table privacy purge scanners (`DRS-208`).

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use rusqlite::{Connection, Transaction, params};

use rsvu_core::{RsvuError, resolve_scope};
use rsvu_ingest::{ExclusionDecision, ExclusionPolicy};
use rsvu_storage::PersistedIngestState;

use crate::topic_merge::map_tx_err;

pub(crate) const PURGE_SCAN_BATCH: i64 = 128;

pub(crate) fn collect_excluded_worktrees(
    exclusion: &ExclusionPolicy,
) -> BTreeSet<(String, String)> {
    let mut out = BTreeSet::new();
    for path in exclusion.excluded_prefix_and_project_paths() {
        if let Ok(scope) = resolve_scope(&path)
            && scope.subpath.is_none()
        {
            out.insert((
                scope.repo_id.as_str().to_owned(),
                scope.worktree_id.as_str().to_owned(),
            ));
        }
    }
    out
}

pub(crate) fn scan_scope_registry_for_excluded_worktrees(
    tx: &Transaction<'_>,
    exclusion: &ExclusionPolicy,
    excluded_worktrees: &mut BTreeSet<(String, String)>,
) -> Result<(), RsvuError> {
    let mut last_repo = String::new();
    let mut last_wt = String::new();
    let mut last_path = String::new();
    loop {
        let batch: Vec<(String, String, String)> = {
            let mut st = tx
                .prepare_cached(
                    "SELECT repo_id, worktree_id, scope_path
                     FROM scope_path_registry
                     WHERE repo_id > ?1
                        OR (repo_id = ?1 AND worktree_id > ?2)
                        OR (repo_id = ?1 AND worktree_id = ?2 AND scope_path > ?3)
                     ORDER BY repo_id ASC, worktree_id ASC, scope_path ASC
                     LIMIT ?4",
                )
                .map_err(map_tx_err)?;
            let rows = st
                .query_map(
                    params![&last_repo, &last_wt, &last_path, PURGE_SCAN_BATCH],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .map_err(map_tx_err)?;
            rows.collect::<Result<Vec<_>, _>>().map_err(map_tx_err)?
        };
        if batch.is_empty() {
            break;
        }
        for (repo_s, wt_s, scope_path) in batch {
            last_repo.clone_from(&repo_s);
            last_wt.clone_from(&wt_s);
            last_path.clone_from(&scope_path);
            if matches!(
                exclusion.evaluate(Path::new(""), Some(Path::new(&scope_path))),
                ExclusionDecision::Excluded { .. }
            ) {
                excluded_worktrees.insert((repo_s.clone(), wt_s.clone()));
                tx.execute(
                    "DELETE FROM scope_path_registry
                     WHERE repo_id = ?1 AND worktree_id = ?2 AND scope_path = ?3",
                    params![repo_s, wt_s, scope_path],
                )
                .map_err(map_tx_err)?;
            }
        }
    }
    Ok(())
}

pub(crate) fn scan_progress_for_excluded_sources_and_sessions(
    tx: &Transaction<'_>,
    exclusion: &ExclusionPolicy,
    excluded_sessions: &mut BTreeSet<(String, String, String)>,
    excluded_sources: &mut BTreeSet<(String, String)>,
) -> Result<(), RsvuError> {
    let mut last_host = String::new();
    let mut last_src = String::new();
    loop {
        let batch: Vec<(String, String, Option<String>)> = {
            let mut st = tx
                .prepare_cached(
                    "SELECT host, source_id, db_cursor FROM source_progress
                     WHERE host > ?1 OR (host = ?1 AND source_id > ?2)
                     ORDER BY host ASC, source_id ASC
                     LIMIT ?3",
                )
                .map_err(map_tx_err)?;
            let rows = st
                .query_map(params![&last_host, &last_src, PURGE_SCAN_BATCH], |r| {
                    Ok((r.get(0)?, r.get(1)?, r.get(2)?))
                })
                .map_err(map_tx_err)?;
            rows.collect::<Result<Vec<_>, _>>().map_err(map_tx_err)?
        };
        if batch.is_empty() {
            break;
        }
        for (host, source_id, cursor_opt) in batch {
            last_host.clone_from(&host);
            last_src.clone_from(&source_id);
            if exclusion.evaluate_source_identity(&host, None).is_some()
                || matches!(
                    exclusion.evaluate(Path::new(&source_id), None),
                    ExclusionDecision::Excluded { .. }
                )
            {
                excluded_sources.insert((host.clone(), source_id.clone()));
            }
            let Some(raw) = cursor_opt else {
                continue;
            };
            let Ok(parsed) = serde_json::from_str::<PersistedIngestState>(&raw) else {
                continue;
            };
            if parsed.default_workdir.as_deref().is_some_and(|w| {
                matches!(
                    exclusion.evaluate(Path::new(""), Some(Path::new(w))),
                    ExclusionDecision::Excluded { .. }
                )
            }) {
                excluded_sources.insert((host.clone(), source_id.clone()));
            }
            if parsed.active_workdir.as_deref().is_some_and(|w| {
                matches!(
                    exclusion.evaluate(Path::new(""), Some(Path::new(w))),
                    ExclusionDecision::Excluded { .. }
                )
            }) {
                excluded_sessions.insert((
                    host.clone(),
                    source_id.clone(),
                    parsed.active_session_id,
                ));
            }
            for (sid, st) in parsed.sessions {
                if exclusion
                    .evaluate_source_identity(&host, Some(&sid))
                    .is_some()
                    || st.workdir.as_deref().is_some_and(|w| {
                        matches!(
                            exclusion.evaluate(Path::new(""), Some(Path::new(w))),
                            ExclusionDecision::Excluded { .. }
                        )
                    })
                {
                    excluded_sessions.insert((host.clone(), source_id.clone(), sid));
                }
            }
        }
    }
    Ok(())
}

pub(crate) fn purge_messages_batched_in_tx(
    tx: &Transaction<'_>,
    exclusion: &ExclusionPolicy,
    excluded_worktrees: &BTreeSet<(String, String)>,
    topics_by_scope: &mut BTreeMap<(String, String), BTreeSet<Option<String>>>,
    affected_scopes: &mut BTreeSet<(String, String)>,
) -> Result<usize, RsvuError> {
    type MsgRow = (
        i64,
        String,
        String,
        String,
        String,
        String,
        String,
        i64,
        String,
    );
    let mut last_id = 0_i64;
    let mut purged = 0_usize;

    loop {
        let batch: Vec<MsgRow> = {
            let mut st = tx
                .prepare_cached(
                    "SELECT id, host, source_id, session_id, message_id,
                            repo_id, worktree_id, byte_offset, redacted_content
                     FROM messages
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
        for (rowid, host, source_id, session_id, mid, repo_s, wt_s, off, old_text) in batch {
            last_id = rowid;
            let scope_pair = (repo_s.clone(), wt_s.clone());
            let wt_excl = excluded_worktrees.contains(&scope_pair);
            let id_excl = exclusion
                .evaluate_source_identity(&host, Some(&session_id))
                .is_some();
            let text_excl = exclusion
                .contains_excluded_path_reference_with_base(&old_text, None)
                .is_some();
            if !(wt_excl || id_excl || text_excl) {
                continue;
            }
            tx.execute(
                "INSERT INTO fts_messages(fts_messages, rowid, redacted_content)
                 VALUES ('delete', ?1, ?2)",
                params![rowid, old_text],
            )
            .map_err(map_tx_err)?;
            tx.execute("DELETE FROM messages WHERE id = ?1", params![rowid])
                .map_err(map_tx_err)?;
            delete_offset_artifacts_in_tx(
                tx,
                &host,
                &source_id,
                &session_id,
                Some(&mid),
                off,
                &scope_pair,
                topics_by_scope,
            )?;
            affected_scopes.insert(scope_pair);
            purged += 1;
        }
    }
    Ok(purged)
}

pub(crate) fn purge_actions_batched_in_tx(
    tx: &Transaction<'_>,
    exclusion: &ExclusionPolicy,
    excluded_worktrees: &BTreeSet<(String, String)>,
    topics_by_scope: &mut BTreeMap<(String, String), BTreeSet<Option<String>>>,
    affected_scopes: &mut BTreeSet<(String, String)>,
) -> Result<(), RsvuError> {
    type ActRow = (
        i64,
        String,
        String,
        String,
        String,
        String,
        Option<String>,
        Option<String>,
        i64,
    );
    let mut last_id = 0_i64;
    loop {
        let batch: Vec<ActRow> = {
            let mut st = tx
                .prepare_cached(
                    "SELECT id, host, source_id, session_id, repo_id, worktree_id,
                            rel_path, command_name, evidence_offset
                     FROM actions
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
        for (rowid, host, source_id, session_id, repo_s, wt_s, rel_path, cmd, off) in batch {
            last_id = rowid;
            let scope_pair = (repo_s, wt_s);
            let matched = excluded_worktrees.contains(&scope_pair)
                || exclusion
                    .evaluate_source_identity(&host, Some(&session_id))
                    .is_some()
                || rel_path.as_deref().is_some_and(|p| {
                    exclusion
                        .evaluate_path_with_base(Path::new(p), None)
                        .is_some()
                        || exclusion
                            .contains_excluded_path_reference_with_base(p, None)
                            .is_some()
                })
                || cmd.as_deref().is_some_and(|c| {
                    exclusion
                        .contains_excluded_path_reference_with_base(c, None)
                        .is_some()
                });
            if !matched {
                continue;
            }
            tx.execute("DELETE FROM actions WHERE id = ?1", params![rowid])
                .map_err(map_tx_err)?;
            delete_offset_artifacts_in_tx(
                tx,
                &host,
                &source_id,
                &session_id,
                None,
                off,
                &scope_pair,
                topics_by_scope,
            )?;
            affected_scopes.insert(scope_pair);
        }
    }
    Ok(())
}

pub(crate) fn clear_source_sync_state_in_tx(
    conn: &Connection,
    host: &str,
    source_id: &str,
) -> Result<(), RsvuError> {
    for sql in [
        "DELETE FROM source_progress WHERE host = ?1 AND source_id = ?2",
        "DELETE FROM external_pk_state WHERE host = ?1 AND source_id = ?2",
        "DELETE FROM cursor_pending_composers WHERE host = ?1 AND source_id = ?2",
        "DELETE FROM opencode_session_scopes WHERE host = ?1 AND source_id = ?2",
        "DELETE FROM opencode_pending_sessions WHERE host = ?1 AND source_id = ?2",
    ] {
        conn.execute(sql, params![host, source_id])
            .map_err(map_tx_err)?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn delete_offset_artifacts_in_tx(
    tx: &Transaction<'_>,
    host: &str,
    source_id: &str,
    session_id: &str,
    message_id: Option<&str>,
    evidence_offset: i64,
    scope_pair: &(String, String),
    topics_by_scope: &mut BTreeMap<(String, String), BTreeSet<Option<String>>>,
) -> Result<(), RsvuError> {
    {
        let mut st = tx
            .prepare_cached(
                "SELECT DISTINCT topic_key FROM experience_candidates
                 WHERE host = ?1 AND source_id = ?2 AND session_id = ?3 AND evidence_offset = ?4",
            )
            .map_err(map_tx_err)?;
        let rows = st
            .query_map(params![host, source_id, session_id, evidence_offset], |r| {
                r.get::<_, Option<String>>(0)
            })
            .map_err(map_tx_err)?;
        let topics = topics_by_scope.entry(scope_pair.clone()).or_default();
        for tk in rows {
            topics.insert(tk.map_err(map_tx_err)?);
        }
    }
    tx.execute(
        "DELETE FROM experience_candidates
         WHERE host = ?1 AND source_id = ?2 AND session_id = ?3 AND evidence_offset = ?4",
        params![host, source_id, session_id, evidence_offset],
    )
    .map_err(map_tx_err)?;
    tx.execute(
        "DELETE FROM actions
         WHERE host = ?1 AND source_id = ?2 AND session_id = ?3 AND evidence_offset = ?4",
        params![host, source_id, session_id, evidence_offset],
    )
    .map_err(map_tx_err)?;
    if let Some(mid) = message_id {
        tx.execute(
            "DELETE FROM decision_evidence
             WHERE host = ?1 AND source_id = ?2 AND session_id = ?3
               AND (message_id = ?4 OR evidence_offset = ?5)",
            params![host, source_id, session_id, mid, evidence_offset],
        )
        .map_err(map_tx_err)?;
    } else {
        tx.execute(
            "DELETE FROM decision_evidence
             WHERE host = ?1 AND source_id = ?2 AND session_id = ?3 AND evidence_offset = ?4",
            params![host, source_id, session_id, evidence_offset],
        )
        .map_err(map_tx_err)?;
    }
    Ok(())
}
