//! Deduplication purge helpers when an authoritative SQLite host source supersedes
//! previously indexed JSONL transcript sessions (`DRS-214`).

use std::collections::{BTreeMap, BTreeSet, HashSet};

use rusqlite::{TransactionBehavior, params};

use rsvu_core::{RepoId, RsvuError, SessionId, WorktreeId};
use rsvu_storage::StoragePool;

use crate::privacy::bump_privacy_and_scope_versions;
use crate::privacy_purge::delete_session_rows_and_collect_topics;
use crate::privacy_purge_scan::clear_source_sync_state_in_tx;
use crate::topic_merge::{map_tx_err, reconcile_affected_topics_in_tx};

/// Purges previously indexed artifacts (FTS rows, messages, actions, candidates, decision
/// evidence, empty decisions, and orphaned `source_progress` rows) for any session in
/// `session_ids` stored under `host` with a `source_id` starting with `source_prefix`.
///
/// Unlike privacy-forget operations, this does not create `forgotten_sessions` tombstones,
/// allowing the authoritative SQLite source for the same session to remain active.
///
/// # Examples
/// ```no_run
/// use std::collections::HashSet;
/// use std::path::Path;
/// use rsvu_core::SessionId;
/// use rsvu_experience::purge_host_source_prefix_sessions;
/// use rsvu_storage::{MemoryBudget, StoragePool};
/// # fn run() -> Result<(), rsvu_core::RsvuError> {
/// let pool = StoragePool::open(Path::new("/tmp/rsvu.db"), MemoryBudget::default())?;
/// let mut sids = HashSet::new();
/// sids.insert(SessionId::parse("c-live")?);
/// let _purged = purge_host_source_prefix_sessions(&pool, "cursor", "cursor-dir-", &sids)?;
/// # Ok(())
/// # }
/// ```
pub fn purge_host_source_prefix_sessions(
    pool: &StoragePool,
    host: &str,
    source_prefix: &str,
    session_ids: &HashSet<SessionId>,
) -> Result<usize, RsvuError> {
    if session_ids.is_empty() || source_prefix.is_empty() {
        return Ok(0);
    }
    pool.with_writer(|conn| {
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(map_tx_err)?;
        let rows: Vec<(String, String, String, String)> = {
            let mut st = tx
                .prepare_cached(
                    "SELECT source_id, session_id, repo_id, worktree_id
                     FROM sessions
                     WHERE host = ?1 AND instr(source_id, ?2) = 1",
                )
                .map_err(map_tx_err)?;
            let mapped = st
                .query_map(params![host, source_prefix], |r| {
                    Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
                })
                .map_err(map_tx_err)?;
            mapped.collect::<Result<Vec<_>, _>>().map_err(map_tx_err)?
        };

        let mut purged = 0_usize;
        let mut touched_sources = BTreeSet::new();
        let mut scopes = BTreeSet::new();
        let mut topics_by_scope: BTreeMap<(String, String), BTreeSet<Option<String>>> =
            BTreeMap::new();

        for (src, sid, r_s, w_s) in rows {
            let Ok(parsed_sid) = SessionId::parse(&sid) else {
                continue;
            };
            if !session_ids.contains(&parsed_sid) {
                continue;
            }
            let repo_id = RepoId::parse(&r_s)?;
            let wt_id = WorktreeId::parse(&w_s)?;
            let topics = topics_by_scope
                .entry((r_s.clone(), w_s.clone()))
                .or_default();
            purged += delete_session_rows_and_collect_topics(
                &tx, host, &src, &sid, &repo_id, &wt_id, topics,
            )?;
            touched_sources.insert(src);
            scopes.insert((r_s, w_s));
        }

        if touched_sources.is_empty() {
            tx.commit().map_err(map_tx_err)?;
            return Ok(0);
        }

        for src in &touched_sources {
            let remaining: i64 = tx
                .query_row(
                    "SELECT COUNT(*) FROM sessions WHERE host = ?1 AND source_id = ?2",
                    params![host, src],
                    |r| r.get(0),
                )
                .map_err(map_tx_err)?;
            if remaining == 0 {
                clear_source_sync_state_in_tx(&tx, host, src)?;
            }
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
