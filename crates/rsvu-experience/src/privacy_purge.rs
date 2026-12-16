//! Shared session-row purge and migrated-policy reconciliation helpers (`DRS-208`).

use std::collections::BTreeSet;
use std::path::Path;

use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};

use rsvu_core::{RepoId, RsvuError, SourceId, WorktreeId};
use rsvu_ingest::{ExclusionDecision, ExclusionPolicy};
use rsvu_storage::StoragePool;

use crate::privacy::bump_privacy_and_scope_versions;
use crate::topic_merge::{map_tx_err, reconcile_affected_topics_in_tx};

/// Purges all indexed artifacts (FTS rows, messages, actions, candidates, decision evidence,
/// empty decisions, and session rows) for any stored session matching `exclusion`.
///
/// Covers `exclude_harnesses`, `forgotten_sessions`, source path exclusions, and excluded action paths.
pub fn purge_excluded_and_forgotten_in_db(
    pool: &StoragePool,
    exclusion: &ExclusionPolicy,
) -> Result<usize, RsvuError> {
    pool.with_writer(|conn| {
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(map_tx_err)?;
        let mut affected_scopes: BTreeSet<(String, String)> = BTreeSet::new();
        let mut affected_topics_by_scope: std::collections::BTreeMap<
            (String, String),
            BTreeSet<Option<String>>,
        > = std::collections::BTreeMap::new();
        let mut purged_msgs = 0_usize;

        let sessions: Vec<(String, String, String, String, String, Option<String>)> = {
            let mut st = tx
                .prepare(
                    "SELECT host, source_id, session_id, repo_id, worktree_id, subpath
                     FROM sessions",
                )
                .map_err(map_tx_err)?;
            let rows = st
                .query_map([], |r| {
                    Ok((
                        r.get(0)?,
                        r.get(1)?,
                        r.get(2)?,
                        r.get(3)?,
                        r.get(4)?,
                        r.get(5)?,
                    ))
                })
                .map_err(map_tx_err)?;
            rows.collect::<Result<Vec<_>, _>>().map_err(map_tx_err)?
        };

        for (host, source_id, session_id, repo_s, wt_s, subpath) in sessions {
            let sub_excl = subpath
                .as_deref()
                .is_some_and(|p| exclusion.evaluate_path_with_base(Path::new(p), None).is_some());
            let src_excl = matches!(
                exclusion.evaluate(Path::new(&source_id), None),
                ExclusionDecision::Excluded { .. }
            );
            let id_excl = exclusion
                .evaluate_source_identity(&host, Some(&session_id))
                .is_some();
            if !(sub_excl || src_excl || id_excl) {
                continue;
            }
            let repo_id = RepoId::parse(&repo_s)?;
            let wt_id = WorktreeId::parse(&wt_s)?;
            let topics = affected_topics_by_scope
                .entry((repo_s.clone(), wt_s.clone()))
                .or_default();
            purged_msgs += delete_session_rows_and_collect_topics(
                &tx,
                &host,
                &source_id,
                &session_id,
                &repo_id,
                &wt_id,
                topics,
            )?;
            affected_scopes.insert((repo_s, wt_s));
        }

        // Purge any orphaned messages or actions tied to an excluded harness/forgotten session.
        type MsgPurgeRow = (i64, String, String, String, String, String, String, String);
        let orphan_msgs: Vec<MsgPurgeRow> = {
            let mut st = tx
                .prepare(
                    "SELECT id, host, source_id, session_id, message_id, repo_id, worktree_id, redacted_content
                     FROM messages",
                )
                .map_err(map_tx_err)?;
            let rows = st
                .query_map([], |r| {
                    Ok((
                        r.get(0)?,
                        r.get(1)?,
                        r.get(2)?,
                        r.get(3)?,
                        r.get(4)?,
                        r.get(5)?,
                        r.get(6)?,
                        r.get(7)?,
                    ))
                })
                .map_err(map_tx_err)?;
            rows.collect::<Result<Vec<_>, _>>().map_err(map_tx_err)?
        };

        for (rowid, host, source_id, session_id, mid, repo_s, wt_s, old_text) in orphan_msgs {
            let id_excl = exclusion
                .evaluate_source_identity(&host, Some(&session_id))
                .is_some();
            let text_excl = exclusion
                .contains_excluded_path_reference_with_base(&old_text, None)
                .is_some();
            if !(id_excl || text_excl) {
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
            tx.execute(
                "DELETE FROM decision_evidence
                 WHERE host = ?1 AND source_id = ?2 AND session_id = ?3 AND message_id = ?4",
                params![host, source_id, session_id, mid],
            )
            .map_err(map_tx_err)?;
            affected_scopes.insert((repo_s, wt_s));
            purged_msgs += 1;
        }

        // Drop source_progress / external state for excluded hosts so incremental readers re-verify.
        let cursors: Vec<(String, String)> = {
            let mut st = tx
                .prepare("SELECT host, source_id FROM source_progress")
                .map_err(map_tx_err)?;
            let rows = st
                .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
                .map_err(map_tx_err)?;
            rows.collect::<Result<Vec<_>, _>>().map_err(map_tx_err)?
        };
        for (host, source_id) in cursors {
            if exclusion.evaluate_source_identity(&host, None).is_some()
                || matches!(
                    exclusion.evaluate(Path::new(&source_id), None),
                    ExclusionDecision::Excluded { .. }
                )
            {
                clear_source_sync_state_in_tx(&tx, &host, &source_id)?;
            }
        }

        for ((r_str, w_str), topics) in &affected_topics_by_scope {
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

        if purged_msgs > 0 || !affected_scopes.is_empty() {
            bump_privacy_and_scope_versions(&tx, &affected_scopes)?;
        }
        tx.commit().map_err(map_tx_err)?;
        Ok(purged_msgs)
    })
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
        let mut topics_by_scope: std::collections::BTreeMap<
            (String, String),
            BTreeSet<Option<String>>,
        > = std::collections::BTreeMap::new();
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

fn clear_source_sync_state_in_tx(
    conn: &Connection,
    host: &str,
    source_id: &str,
) -> Result<(), RsvuError> {
    conn.execute(
        "DELETE FROM source_progress WHERE host = ?1 AND source_id = ?2",
        params![host, source_id],
    )
    .map_err(map_tx_err)?;
    conn.execute(
        "DELETE FROM external_pk_state WHERE host = ?1 AND source_id = ?2",
        params![host, source_id],
    )
    .map_err(map_tx_err)?;
    conn.execute(
        "DELETE FROM cursor_pending_composers WHERE host = ?1 AND source_id = ?2",
        params![host, source_id],
    )
    .map_err(map_tx_err)?;
    Ok(())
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
    let mut to_delete_msgs: Vec<(i64, String, String)> = Vec::new();
    {
        let mut st = tx
            .prepare(
                "SELECT id, message_id, redacted_content FROM messages
                 WHERE host = ?1 AND source_id = ?2 AND session_id = ?3
                   AND repo_id = ?4 AND worktree_id = ?5",
            )
            .map_err(map_tx_err)?;
        let rows = st
            .query_map(
                params![
                    host,
                    source_id,
                    session_id,
                    repo_id.as_str(),
                    worktree_id.as_str()
                ],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .map_err(map_tx_err)?;
        for item in rows {
            to_delete_msgs.push(item.map_err(map_tx_err)?);
        }
    }
    for (rowid, mid, old_text) in &to_delete_msgs {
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
    }

    let mut scoped_cand_offsets: Vec<i64> = Vec::new();
    {
        let mut st = tx
            .prepare(
                "SELECT DISTINCT topic_key, evidence_offset FROM experience_candidates
                 WHERE host = ?1 AND source_id = ?2 AND session_id = ?3
                   AND repo_id = ?4 AND worktree_id = ?5",
            )
            .map_err(map_tx_err)?;
        let rows = st
            .query_map(
                params![
                    host,
                    source_id,
                    session_id,
                    repo_id.as_str(),
                    worktree_id.as_str()
                ],
                |r| Ok((r.get::<_, Option<String>>(0)?, r.get::<_, i64>(1)?)),
            )
            .map_err(map_tx_err)?;
        for item in rows {
            let (tk, off) = item.map_err(map_tx_err)?;
            topics.insert(tk);
            scoped_cand_offsets.push(off);
        }
    }
    for off in scoped_cand_offsets {
        tx.execute(
            "DELETE FROM decision_evidence
             WHERE host = ?1 AND source_id = ?2 AND session_id = ?3 AND evidence_offset = ?4",
            params![host, source_id, session_id, off],
        )
        .map_err(map_tx_err)?;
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
    Ok(to_delete_msgs.len())
}
