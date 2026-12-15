//! Privacy exclusion tightening and session forgetting with immediate `privacy_policy_version` bump.

use rusqlite::{OptionalExtension, TransactionBehavior, params};
use std::collections::{BTreeMap, BTreeSet};

use rsvu_core::{RepoId, RsvuError, SessionId, SourceId, WorktreeId};
use rsvu_storage::StoragePool;

use crate::topic_merge::{map_tx_err, reconcile_affected_topics_in_tx};

/// Forgets an entire session, purges all raw & derived FTS/candidate/decision artifacts, reconciles
/// remaining session decisions, and increments `global_meta.privacy_policy_version`.
pub fn tighten_privacy_forget_session(
    pool: &StoragePool,
    host: &str,
    source_id: &SourceId,
    session_id: &SessionId,
) -> Result<usize, RsvuError> {
    pool.with_writer(|conn| {
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(map_tx_err)?;

        let mut affected_scopes: BTreeSet<(String, String)> = BTreeSet::new();
        let mut affected_topics_by_scope: BTreeMap<(String, String), BTreeSet<Option<String>>> =
            BTreeMap::new();
        let mut to_delete_fts: Vec<(i64, String)> = Vec::new();
        {
            let mut st = tx
                .prepare(
                    "SELECT id, repo_id, worktree_id, redacted_content FROM messages
                     WHERE host = ?1 AND source_id = ?2 AND session_id = ?3",
                )
                .map_err(map_tx_err)?;
            let rows = st
                .query_map(params![host, source_id.as_str(), session_id.as_str()], |r| {
                    Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
                })
                .map_err(map_tx_err)?;
            for item in rows {
                let (rowid, r_id, w_id, redacted): (i64, String, String, String) =
                    item.map_err(map_tx_err)?;
                affected_scopes.insert((r_id, w_id));
                to_delete_fts.push((rowid, redacted));
            }
        }
        {
            let mut st = tx
                .prepare(
                    "SELECT DISTINCT repo_id, worktree_id, topic_key FROM experience_candidates
                     WHERE host = ?1 AND source_id = ?2 AND session_id = ?3",
                )
                .map_err(map_tx_err)?;
            let rows = st
                .query_map(params![host, source_id.as_str(), session_id.as_str()], |r| {
                    Ok((r.get(0)?, r.get(1)?, r.get(2)?))
                })
                .map_err(map_tx_err)?;
            for item in rows {
                let (r_id, w_id, tk): (String, String, Option<String>) =
                    item.map_err(map_tx_err)?;
                affected_scopes.insert((r_id.clone(), w_id.clone()));
                affected_topics_by_scope
                    .entry((r_id, w_id))
                    .or_default()
                    .insert(tk);
            }
        }

        let purged = to_delete_fts.len();
        for (rowid, old_text) in to_delete_fts {
            tx.execute(
                "INSERT INTO fts_messages(fts_messages, rowid, redacted_content)
                 VALUES ('delete', ?1, ?2)",
                params![rowid, old_text],
            )
            .map_err(map_tx_err)?;
            tx.execute("DELETE FROM messages WHERE id = ?1", params![rowid])
                .map_err(map_tx_err)?;
        }

        tx.execute(
            "DELETE FROM actions WHERE host = ?1 AND source_id = ?2 AND session_id = ?3",
            params![host, source_id.as_str(), session_id.as_str()],
        )
        .map_err(map_tx_err)?;
        tx.execute(
            "DELETE FROM experience_candidates WHERE host = ?1 AND source_id = ?2 AND session_id = ?3",
            params![host, source_id.as_str(), session_id.as_str()],
        )
        .map_err(map_tx_err)?;
        tx.execute(
            "DELETE FROM decision_evidence WHERE host = ?1 AND source_id = ?2 AND session_id = ?3",
            params![host, source_id.as_str(), session_id.as_str()],
        )
        .map_err(map_tx_err)?;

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

        tx.execute(
            "DELETE FROM sessions WHERE host = ?1 AND source_id = ?2 AND session_id = ?3",
            params![host, source_id.as_str(), session_id.as_str()],
        )
        .map_err(map_tx_err)?;

        bump_privacy_and_scope_versions(&tx, &affected_scopes)?;
        tx.commit().map_err(map_tx_err)?;
        Ok(purged)
    })
}

/// Tightens exclusion policy against a repository-relative path prefix inside `(repo_id, worktree_id)`,
/// stripping derived candidates/decisions & matching subpackage messages, and bumping `privacy_policy_version`.
pub fn tighten_privacy_purge_path_prefix(
    pool: &StoragePool,
    repo_id: &RepoId,
    worktree_id: &WorktreeId,
    excluded_rel_prefix: &str,
) -> Result<usize, RsvuError> {
    let norm_prefix = excluded_rel_prefix.trim_start_matches("./");
    let escaped_prefix = escape_sql_like(norm_prefix);
    let subpath_pat = format!("{escaped_prefix}%");
    let content_pat = format!("%{escaped_prefix}%");
    let topic_pat = format!("path:{escaped_prefix}%");

    pool.with_writer(|conn| {
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(map_tx_err)?;

        let mut purged_total = 0_usize;
        let mut affected_topics: BTreeSet<Option<String>> = BTreeSet::new();

        // Purge sessions whose subpath matches the newly excluded directory prefix.
        let sessions_to_purge: Vec<(String, String, String)> = {
            let mut st = tx
                .prepare(
                    "SELECT host, source_id, session_id FROM sessions
                     WHERE repo_id = ?1 AND worktree_id = ?2 AND subpath LIKE ?3 ESCAPE '\\'",
                )
                .map_err(map_tx_err)?;
            let rows = st
                .query_map(
                    params![repo_id.as_str(), worktree_id.as_str(), subpath_pat],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .map_err(map_tx_err)?;
            rows.collect::<Result<Vec<_>, _>>().map_err(map_tx_err)?
        };

        for (h, s_id, sid) in sessions_to_purge {
            purged_total += delete_session_rows_and_collect_topics(
                &tx,
                &h,
                &s_id,
                &sid,
                repo_id,
                worktree_id,
                &mut affected_topics,
            )?;
        }

        // Purge scoped root-subpath messages mentioning the excluded path from FTS and raw history
        // so subsequent recomputation cannot regenerate deleted candidates.
        type MsgRow = (i64, String, String, String, String, i64, String);
        let matching_msgs: Vec<MsgRow> = {
            let mut st = tx
                .prepare(
                    "SELECT id, host, source_id, session_id, message_id, byte_offset, redacted_content
                     FROM messages
                     WHERE repo_id = ?1 AND worktree_id = ?2
                       AND redacted_content LIKE ?3 ESCAPE '\\'",
                )
                .map_err(map_tx_err)?;
            let rows = st
                .query_map(
                    params![repo_id.as_str(), worktree_id.as_str(), content_pat],
                    |r| {
                        Ok((
                            r.get(0)?,
                            r.get(1)?,
                            r.get(2)?,
                            r.get(3)?,
                            r.get(4)?,
                            r.get(5)?,
                            r.get(6)?,
                        ))
                    },
                )
                .map_err(map_tx_err)?;
            rows.collect::<Result<Vec<_>, _>>().map_err(map_tx_err)?
        };

        for (rowid, h, s_id, sid, mid, off, old_text) in matching_msgs {
            tx.execute(
                "INSERT INTO fts_messages(fts_messages, rowid, redacted_content)
                 VALUES ('delete', ?1, ?2)",
                params![rowid, old_text],
            )
            .map_err(map_tx_err)?;
            tx.execute("DELETE FROM messages WHERE id = ?1", params![rowid])
                .map_err(map_tx_err)?;
            {
                let mut cst = tx
                    .prepare(
                        "SELECT DISTINCT topic_key FROM experience_candidates
                         WHERE host = ?1 AND source_id = ?2 AND session_id = ?3
                           AND repo_id = ?4 AND worktree_id = ?5 AND evidence_offset = ?6",
                    )
                    .map_err(map_tx_err)?;
                let rows = cst
                    .query_map(
                        params![h, s_id, sid, repo_id.as_str(), worktree_id.as_str(), off],
                        |r| r.get::<_, Option<String>>(0),
                    )
                    .map_err(map_tx_err)?;
                for tk in rows {
                    affected_topics.insert(tk.map_err(map_tx_err)?);
                }
            }
            tx.execute(
                "DELETE FROM experience_candidates
                 WHERE host = ?1 AND source_id = ?2 AND session_id = ?3
                   AND repo_id = ?4 AND worktree_id = ?5 AND evidence_offset = ?6",
                params![h, s_id, sid, repo_id.as_str(), worktree_id.as_str(), off],
            )
            .map_err(map_tx_err)?;
            tx.execute(
                "DELETE FROM decision_evidence
                 WHERE host = ?1 AND source_id = ?2 AND session_id = ?3 AND message_id = ?4",
                params![h, s_id, sid, mid],
            )
            .map_err(map_tx_err)?;
            purged_total += 1;
        }

        // Strip only `(repo_id, worktree_id)` path-anchored candidates/actions matching `excluded_rel_prefix`.
        {
            let mut st = tx
                .prepare(
                    "SELECT DISTINCT topic_key FROM experience_candidates
                     WHERE repo_id = ?1 AND worktree_id = ?2 AND topic_key LIKE ?3 ESCAPE '\\'",
                )
                .map_err(map_tx_err)?;
            let rows = st
                .query_map(
                    params![repo_id.as_str(), worktree_id.as_str(), topic_pat],
                    |r| r.get::<_, Option<String>>(0),
                )
                .map_err(map_tx_err)?;
            for tk in rows {
                affected_topics.insert(tk.map_err(map_tx_err)?);
            }
        }
        purged_total += tx
            .execute(
                "DELETE FROM experience_candidates
                 WHERE repo_id = ?1 AND worktree_id = ?2 AND topic_key LIKE ?3 ESCAPE '\\'",
                params![repo_id.as_str(), worktree_id.as_str(), topic_pat],
            )
            .map_err(map_tx_err)?;
        purged_total += tx
            .execute(
                "DELETE FROM actions
                 WHERE repo_id = ?1 AND worktree_id = ?2 AND rel_path LIKE ?3 ESCAPE '\\'",
                params![repo_id.as_str(), worktree_id.as_str(), subpath_pat],
            )
            .map_err(map_tx_err)?;

        let _ = reconcile_affected_topics_in_tx(&tx, repo_id, worktree_id, &affected_topics)?;
        tx.execute(
            "DELETE FROM decisions
             WHERE NOT EXISTS (
                 SELECT 1 FROM decision_evidence e WHERE e.decision_id = decisions.decision_id
             )",
            [],
        )
        .map_err(map_tx_err)?;

        let mut scopes = BTreeSet::new();
        scopes.insert((repo_id.as_str().to_owned(), worktree_id.as_str().to_owned()));
        bump_privacy_and_scope_versions(&tx, &scopes)?;
        tx.commit().map_err(map_tx_err)?;
        Ok(purged_total)
    })
}

fn delete_session_rows_and_collect_topics(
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

fn bump_privacy_and_scope_versions(
    tx: &rusqlite::Transaction<'_>,
    scopes: &BTreeSet<(String, String)>,
) -> Result<(), RsvuError> {
    tx.execute(
        "UPDATE global_meta SET privacy_policy_version = privacy_policy_version + 1
         WHERE singleton_id = 1",
        [],
    )
    .map_err(map_tx_err)?;
    for (r_str, w_str) in scopes {
        tx.execute(
            "INSERT INTO repo_versions (repo_id, shared_version) VALUES (?1, 1)
             ON CONFLICT(repo_id) DO UPDATE SET shared_version = shared_version + 1",
            params![r_str],
        )
        .map_err(map_tx_err)?;
        tx.execute(
            "INSERT INTO worktree_versions (repo_id, worktree_id, local_version) VALUES (?1, ?2, 1)
             ON CONFLICT(repo_id, worktree_id) DO UPDATE SET local_version = local_version + 1",
            params![r_str, w_str],
        )
        .map_err(map_tx_err)?;
    }
    Ok(())
}

fn escape_sql_like(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        if matches!(ch, '\\' | '%' | '_') {
            out.push('\\');
        }
        out.push(ch);
    }
    out
}
