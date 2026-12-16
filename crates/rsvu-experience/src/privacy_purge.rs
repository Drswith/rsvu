//! Atomic migration+purge, bounded multi-table privacy reconciliation, and shared purge helpers (`DRS-208`).

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use rusqlite::{OptionalExtension, TransactionBehavior, params};

use rsvu_core::{RepoId, RsvuError, SourceId, WorktreeId};
use rsvu_ingest::{ExclusionDecision, ExclusionPolicy, load_effective_exclusion_policy_on_conn};
use rsvu_storage::{
    ForgottenSessionRecord, PersistedExclusionRule, PrivacyMigrationState, StoragePool,
    finalize_privacy_migration_in_tx, stage_legacy_privacy_rules_in_tx,
};

use crate::privacy::bump_privacy_and_scope_versions;
use crate::privacy_purge_decisions::purge_candidates_and_decisions_batched_in_tx;
use crate::privacy_purge_scan::{
    clear_source_sync_state_in_tx, collect_excluded_worktrees, purge_actions_batched_in_tx,
    purge_messages_batched_in_tx, scan_progress_for_excluded_sources_and_sessions,
    scan_scope_registry_for_excluded_worktrees,
};
use crate::topic_merge::{map_tx_err, reconcile_affected_topics_in_tx};

const SESSION_BATCH_LIMIT: i64 = 128;

/// Atomically persists migrated exclusion rules/tombstones, purges matching pre-existing records
/// inside the same write transaction, and only then flips `privacy_migration_state.policy_migrated = 1`.
pub fn migrate_legacy_privacy_and_purge(
    pool: &StoragePool,
    rules: &[PersistedExclusionRule],
    tombstones: &[ForgottenSessionRecord],
    legacy_config_sha256: &str,
    now_unix: i64,
) -> Result<(PrivacyMigrationState, usize), RsvuError> {
    pool.with_writer(|conn| {
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(map_tx_err)?;
        let (excl_count, tomb_count) = stage_legacy_privacy_rules_in_tx(&tx, rules, tombstones)?;
        let effective = load_effective_exclusion_policy_on_conn(&tx, false)?;
        let purged = purge_excluded_and_forgotten_in_tx(&tx, &effective)?;
        let state = finalize_privacy_migration_in_tx(
            &tx,
            legacy_config_sha256,
            excl_count,
            tomb_count,
            now_unix,
        )?;
        tx.commit().map_err(map_tx_err)?;
        Ok((state, purged))
    })
}

/// Purges all indexed artifacts (FTS rows, messages, actions, candidates, decision evidence,
/// empty decisions, and session rows) for any stored data matching `exclusion`.
pub fn purge_excluded_and_forgotten_in_db(
    pool: &StoragePool,
    exclusion: &ExclusionPolicy,
) -> Result<usize, RsvuError> {
    pool.with_writer(|conn| {
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(map_tx_err)?;
        let purged = purge_excluded_and_forgotten_in_tx(&tx, exclusion)?;
        tx.commit().map_err(map_tx_err)?;
        Ok(purged)
    })
}

pub(crate) fn purge_excluded_and_forgotten_in_tx(
    tx: &rusqlite::Transaction<'_>,
    exclusion: &ExclusionPolicy,
) -> Result<usize, RsvuError> {
    let mut affected_scopes: BTreeSet<(String, String)> = BTreeSet::new();
    let mut topics_by_scope: BTreeMap<(String, String), BTreeSet<Option<String>>> = BTreeMap::new();

    let mut excluded_worktrees = collect_excluded_worktrees(exclusion);
    scan_scope_registry_for_excluded_worktrees(tx, exclusion, &mut excluded_worktrees)?;
    let mut progress_sessions = BTreeSet::new();
    let mut progress_sources = BTreeSet::new();
    scan_progress_for_excluded_sources_and_sessions(
        tx,
        exclusion,
        &mut progress_sessions,
        &mut progress_sources,
    )?;

    let mut purged_msgs = 0_usize;
    let mut last_host = String::new();
    let mut last_src = String::new();
    let mut last_sid = String::new();
    loop {
        let batch: Vec<(String, String, String, String, String, Option<String>)> = {
            let mut st = tx
                .prepare_cached(
                    "SELECT host, source_id, session_id, repo_id, worktree_id, subpath
                     FROM sessions
                     WHERE host > ?1
                        OR (host = ?1 AND source_id > ?2)
                        OR (host = ?1 AND source_id = ?2 AND session_id > ?3)
                     ORDER BY host ASC, source_id ASC, session_id ASC
                     LIMIT ?4",
                )
                .map_err(map_tx_err)?;
            let rows = st
                .query_map(
                    params![&last_host, &last_src, &last_sid, SESSION_BATCH_LIMIT],
                    |r| {
                        Ok((
                            r.get(0)?,
                            r.get(1)?,
                            r.get(2)?,
                            r.get(3)?,
                            r.get(4)?,
                            r.get(5)?,
                        ))
                    },
                )
                .map_err(map_tx_err)?;
            rows.collect::<Result<Vec<_>, _>>().map_err(map_tx_err)?
        };
        if batch.is_empty() {
            break;
        }
        for (host, source_id, session_id, repo_s, wt_s, subpath) in batch {
            last_host.clone_from(&host);
            last_src.clone_from(&source_id);
            last_sid.clone_from(&session_id);
            let scope_pair = (repo_s.clone(), wt_s.clone());
            let sub_excl = subpath.as_deref().is_some_and(|p| {
                exclusion
                    .evaluate_path_with_base(Path::new(p), None)
                    .is_some()
            });
            let src_excl = matches!(
                exclusion.evaluate(Path::new(&source_id), None),
                ExclusionDecision::Excluded { .. }
            );
            let id_excl = exclusion
                .evaluate_source_identity(&host, Some(&session_id))
                .is_some();
            let wt_excl = excluded_worktrees.contains(&scope_pair);
            let prog_excl = progress_sources.contains(&(host.clone(), source_id.clone()))
                || progress_sessions.contains(&(
                    host.clone(),
                    source_id.clone(),
                    session_id.clone(),
                ));
            if !(sub_excl || src_excl || id_excl || wt_excl || prog_excl) {
                continue;
            }
            let repo_id = RepoId::parse(&repo_s)?;
            let wt_id = WorktreeId::parse(&wt_s)?;
            let topics = topics_by_scope.entry(scope_pair.clone()).or_default();
            purged_msgs += delete_session_rows_and_collect_topics(
                tx,
                &host,
                &source_id,
                &session_id,
                &repo_id,
                &wt_id,
                topics,
            )?;
            affected_scopes.insert(scope_pair);
        }
    }

    purged_msgs += purge_messages_batched_in_tx(
        tx,
        exclusion,
        &excluded_worktrees,
        &mut topics_by_scope,
        &mut affected_scopes,
    )?;
    purge_actions_batched_in_tx(
        tx,
        exclusion,
        &excluded_worktrees,
        &mut topics_by_scope,
        &mut affected_scopes,
    )?;
    purge_candidates_and_decisions_batched_in_tx(
        tx,
        exclusion,
        &excluded_worktrees,
        &mut topics_by_scope,
        &mut affected_scopes,
    )?;

    for (host, source_id) in progress_sources {
        clear_source_sync_state_in_tx(tx, &host, &source_id)?;
    }

    for ((r_str, w_str), topics) in &topics_by_scope {
        let repo_id = RepoId::parse(r_str)?;
        let wt_id = WorktreeId::parse(w_str)?;
        let _ = reconcile_affected_topics_in_tx(tx, &repo_id, &wt_id, topics)?;
    }

    tx.execute(
        "DELETE FROM decisions
         WHERE NOT EXISTS (
             SELECT 1 FROM decision_evidence e WHERE e.decision_id = decisions.decision_id
         )",
        [],
    )
    .map_err(map_tx_err)?;

    if purged_msgs > 0 || !affected_scopes.is_empty() {
        bump_privacy_and_scope_versions(tx, &affected_scopes)?;
    }
    Ok(purged_msgs)
}

pub(crate) fn purge_external_sessions_in_db(
    pool: &StoragePool,
    host: &str,
    source_id: &SourceId,
    only_sessions: Option<&BTreeSet<String>>,
) -> Result<usize, RsvuError> {
    pool.with_writer(|conn| {
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(map_tx_err)?;
        let rows: Vec<(String, String, String)> = {
            let mut st = tx
                .prepare(
                    "SELECT session_id, repo_id, worktree_id FROM sessions
                     WHERE host = ?1 AND source_id = ?2",
                )
                .map_err(map_tx_err)?;
            let mapped = st
                .query_map(params![host, source_id.as_str()], |r| {
                    Ok((r.get(0)?, r.get(1)?, r.get(2)?))
                })
                .map_err(map_tx_err)?;
            mapped.collect::<Result<Vec<_>, _>>().map_err(map_tx_err)?
        };
        let mut purged = 0_usize;
        let mut scopes = BTreeSet::new();
        let mut topics_by_scope: BTreeMap<(String, String), BTreeSet<Option<String>>> =
            BTreeMap::new();
        for (sid, r_s, w_s) in rows {
            if let Some(filter) = only_sessions
                && !filter.contains(&sid)
            {
                continue;
            }
            let repo_id = RepoId::parse(&r_s)?;
            let wt_id = WorktreeId::parse(&w_s)?;
            let topics = topics_by_scope
                .entry((r_s.clone(), w_s.clone()))
                .or_default();
            purged += delete_session_rows_and_collect_topics(
                &tx,
                host,
                source_id.as_str(),
                &sid,
                &repo_id,
                &wt_id,
                topics,
            )?;
            scopes.insert((r_s, w_s));
        }
        if only_sessions.is_none() {
            clear_source_sync_state_in_tx(&tx, host, source_id.as_str())?;
        }
        for ((r_str, w_str), topics) in &topics_by_scope {
            let repo_id = RepoId::parse(r_str)?;
            let wt_id = WorktreeId::parse(w_str)?;
            let _ = reconcile_affected_topics_in_tx(&tx, &repo_id, &wt_id, topics)?;
        }
        tx.execute(
            "DELETE FROM decisions
             WHERE NOT EXISTS (
                 SELECT 1 FROM decision_evidence e WHERE e.decision_id = decisions.decision_id
             )",
            [],
        )
        .map_err(map_tx_err)?;
        if purged > 0 {
            bump_privacy_and_scope_versions(&tx, &scopes)?;
        }
        tx.commit().map_err(map_tx_err)?;
        Ok(purged)
    })
}

pub(crate) fn delete_session_rows_and_collect_topics(
    tx: &rusqlite::Transaction<'_>,
    host: &str,
    source_id: &str,
    session_id: &str,
    repo_id: &RepoId,
    worktree_id: &WorktreeId,
    topics: &mut BTreeSet<Option<String>>,
) -> Result<usize, RsvuError> {
    let mut deleted_total = 0_usize;
    let mut last_msg_id = 0_i64;
    loop {
        let batch: Vec<(i64, String, String)> = {
            let mut st = tx
                .prepare_cached(
                    "SELECT id, message_id, redacted_content FROM messages
                     WHERE id > ?1
                       AND host = ?2 AND source_id = ?3 AND session_id = ?4
                       AND repo_id = ?5 AND worktree_id = ?6
                     ORDER BY id ASC
                     LIMIT ?7",
                )
                .map_err(map_tx_err)?;
            let rows = st
                .query_map(
                    params![
                        last_msg_id,
                        host,
                        source_id,
                        session_id,
                        repo_id.as_str(),
                        worktree_id.as_str(),
                        SESSION_BATCH_LIMIT,
                    ],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .map_err(map_tx_err)?;
            rows.collect::<Result<Vec<_>, _>>().map_err(map_tx_err)?
        };
        if batch.is_empty() {
            break;
        }
        for (rowid, mid, old_text) in batch {
            last_msg_id = rowid;
            tx.execute(
                "INSERT INTO fts_messages(fts_messages, rowid, redacted_content)
                 VALUES ('delete', ?1, ?2)",
                params![rowid, old_text],
            )
            .map_err(map_tx_err)?;
            tx.execute("DELETE FROM messages WHERE id = ?1", params![rowid])
                .map_err(map_tx_err)?;
            tx.execute(
                "DELETE FROM decision_evidence
                 WHERE host = ?1 AND source_id = ?2 AND session_id = ?3 AND message_id = ?4",
                params![host, source_id, session_id, mid],
            )
            .map_err(map_tx_err)?;
            deleted_total += 1;
        }
    }

    let mut last_cand_id = 0_i64;
    loop {
        let batch: Vec<(i64, Option<String>, i64)> = {
            let mut st = tx
                .prepare_cached(
                    "SELECT id, topic_key, evidence_offset FROM experience_candidates
                     WHERE id > ?1
                       AND host = ?2 AND source_id = ?3 AND session_id = ?4
                       AND repo_id = ?5 AND worktree_id = ?6
                     ORDER BY id ASC
                     LIMIT ?7",
                )
                .map_err(map_tx_err)?;
            let rows = st
                .query_map(
                    params![
                        last_cand_id,
                        host,
                        source_id,
                        session_id,
                        repo_id.as_str(),
                        worktree_id.as_str(),
                        SESSION_BATCH_LIMIT,
                    ],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .map_err(map_tx_err)?;
            rows.collect::<Result<Vec<_>, _>>().map_err(map_tx_err)?
        };
        if batch.is_empty() {
            break;
        }
        for (rowid, tk, off) in batch {
            last_cand_id = rowid;
            topics.insert(tk);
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
        }
    }

    tx.execute(
        "DELETE FROM actions
         WHERE host = ?1 AND source_id = ?2 AND session_id = ?3
           AND repo_id = ?4 AND worktree_id = ?5",
        params![
            host,
            source_id,
            session_id,
            repo_id.as_str(),
            worktree_id.as_str()
        ],
    )
    .map_err(map_tx_err)?;
    tx.execute(
        "DELETE FROM experience_candidates
         WHERE host = ?1 AND source_id = ?2 AND session_id = ?3
           AND repo_id = ?4 AND worktree_id = ?5",
        params![
            host,
            source_id,
            session_id,
            repo_id.as_str(),
            worktree_id.as_str()
        ],
    )
    .map_err(map_tx_err)?;

    let remaining_scope: Option<(String, String)> = tx
        .query_row(
            "SELECT repo_id, worktree_id FROM messages
             WHERE host = ?1 AND source_id = ?2 AND session_id = ?3
             UNION
             SELECT repo_id, worktree_id FROM actions
             WHERE host = ?1 AND source_id = ?2 AND session_id = ?3
             LIMIT 1",
            params![host, source_id, session_id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()
        .map_err(map_tx_err)?;

    if let Some((rem_repo, rem_wt)) = remaining_scope {
        tx.execute(
            "UPDATE sessions
             SET repo_id = ?4, worktree_id = ?5, subpath = NULL
             WHERE host = ?1 AND source_id = ?2 AND session_id = ?3
               AND repo_id = ?6 AND worktree_id = ?7",
            params![
                host,
                source_id,
                session_id,
                rem_repo,
                rem_wt,
                repo_id.as_str(),
                worktree_id.as_str()
            ],
        )
        .map_err(map_tx_err)?;
    } else {
        tx.execute(
            "DELETE FROM sessions WHERE host = ?1 AND source_id = ?2 AND session_id = ?3",
            params![host, source_id, session_id],
        )
        .map_err(map_tx_err)?;
    }
    Ok(deleted_total)
}
