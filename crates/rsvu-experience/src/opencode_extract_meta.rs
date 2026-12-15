//! Bounded streaming metadata staging, exclusion purge, and O(1)-memory scope diffing (`DRS-206`).

use std::path::Path;

use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};

use rsvu_core::{RsvuError, SourceId, sha256_parts};
use rsvu_ingest::{
    ExclusionDecision, ExclusionPolicy, OPENCODE_HOST, OpencodeIngestOptions,
    stream_opencode_messages_short_tx, stream_opencode_projects_short_tx,
    stream_opencode_sessions_short_tx,
};
use rsvu_storage::{ExternalSyncDeferReason, ExternalSyncOutcome, StoragePool};

use crate::topic_merge::map_tx_err;
use crate::window_sql::{
    apply_version_bumps_in_tx, collect_source_candidate_topics, reconcile_orphaned_topics_in_tx,
};

pub(crate) fn compute_config_fingerprint(
    opts: &OpencodeIngestOptions,
    exclusion: &ExclusionPolicy,
) -> String {
    let default_wd = opts
        .default_workdir
        .as_ref()
        .map(|p| p.to_string_lossy().into_owned())
        .unwrap_or_default();
    let remap_from = opts
        .path_prefix_remap
        .as_ref()
        .map(|(a, _)| a.to_string_lossy().into_owned())
        .unwrap_or_default();
    let remap_to = opts
        .path_prefix_remap
        .as_ref()
        .map(|(_, b)| b.to_string_lossy().into_owned())
        .unwrap_or_default();
    let policy_fp = exclusion.policy_fingerprint();
    sha256_parts(&[
        default_wd.as_bytes(),
        remap_from.as_bytes(),
        remap_to.as_bytes(),
        policy_fp.as_bytes(),
    ])
}

pub(crate) fn purge_excluded_opencode_source(
    pool: &StoragePool,
    source_id: &SourceId,
) -> Result<usize, RsvuError> {
    pool.with_writer(|conn| {
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(map_tx_err)?;
        let pre_topics = collect_source_candidate_topics(&tx, OPENCODE_HOST, source_id)?;
        let affected_scopes: Vec<(String, String)> = {
            let mut st = tx
                .prepare(
                    "SELECT DISTINCT repo_id, worktree_id FROM messages
                     WHERE host = ?1 AND source_id = ?2
                     UNION
                     SELECT DISTINCT repo_id, worktree_id FROM actions
                     WHERE host = ?1 AND source_id = ?2",
                )
                .map_err(map_tx_err)?;
            let rows = st
                .query_map(params![OPENCODE_HOST, source_id.as_str()], |r| {
                    Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
                })
                .map_err(map_tx_err)?;
            rows.collect::<Result<Vec<_>, _>>().map_err(map_tx_err)?
        };
        let deleted_msgs: usize = tx
            .query_row(
                "SELECT COUNT(*) FROM messages WHERE host = ?1 AND source_id = ?2",
                params![OPENCODE_HOST, source_id.as_str()],
                |r| r.get::<_, i64>(0),
            )
            .map_err(map_tx_err)
            .map(|n| usize::try_from(n.max(0)).unwrap_or(0))?;

        for tbl in [
            "experience_candidates",
            "actions",
            "messages",
            "sessions",
            "source_progress",
            "external_pk_state",
            "opencode_session_scopes",
            "opencode_pending_sessions",
            "opencode_stage_meta",
            "opencode_seen_parts",
        ] {
            let sql = format!("DELETE FROM {tbl} WHERE host = ?1 AND source_id = ?2");
            tx.execute(&sql, params![OPENCODE_HOST, source_id.as_str()])
                .map_err(map_tx_err)?;
        }

        let mut shared_bumped = std::collections::BTreeSet::new();
        let mut local_bumped: std::collections::BTreeSet<(String, String)> =
            affected_scopes.into_iter().collect();
        reconcile_orphaned_topics_in_tx(&tx, &pre_topics, &mut shared_bumped, &mut local_bumped)?;
        apply_version_bumps_in_tx(&tx, &shared_bumped, &local_bumped)?;
        tx.commit().map_err(map_tx_err)?;
        Ok(deleted_msgs)
    })
}

pub(crate) fn stream_opencode_meta_and_queue_pending(
    pool: &StoragePool,
    opencode_db_path: &Path,
    source_id: &SourceId,
    opts: &OpencodeIngestOptions,
    exclusion: &ExclusionPolicy,
) -> Result<Result<(), ExternalSyncDeferReason>, RsvuError> {
    let sync_gen = pool.with_reader(|r| {
        let cur: i64 = r
            .query_row(
                "SELECT COALESCE(MAX(sync_gen), 0) FROM opencode_stage_meta
                 WHERE host = ?1 AND source_id = ?2",
                params![OPENCODE_HOST, source_id.as_str()],
                |row| row.get(0),
            )
            .map_err(map_tx_err)?;
        Ok(cur.saturating_add(1))
    })?;

    if let ExternalSyncOutcome::Deferred(reason) = stream_opencode_projects_short_tx(
        pool,
        opencode_db_path,
        &opts.open_config,
        |page| {
            pool.with_writer(|w| {
                let tx = w
                    .transaction_with_behavior(TransactionBehavior::Immediate)
                    .map_err(map_tx_err)?;
                {
                    let mut st = tx
                        .prepare_cached(
                            "INSERT INTO opencode_stage_meta
                             (host, source_id, kind, key_id, parent_id, role, workdir, created_at, sync_gen)
                             VALUES (?1, ?2, 'project', ?3, '', '', ?4, NULL, ?5)
                             ON CONFLICT(host, source_id, kind, key_id) DO UPDATE SET
                                workdir = excluded.workdir,
                                sync_gen = excluded.sync_gen",
                        )
                        .map_err(map_tx_err)?;
                    for p in page {
                        let wd = p.worktree.as_ref().map(|d| d.to_string_lossy().into_owned());
                        st.execute(params![
                            OPENCODE_HOST,
                            source_id.as_str(),
                            p.project_id,
                            wd,
                            sync_gen
                        ])
                        .map_err(map_tx_err)?;
                    }
                }
                tx.commit().map_err(map_tx_err)?;
                Ok(())
            })
        },
    )? {
        return Ok(Err(reason));
    }

    if let ExternalSyncOutcome::Deferred(reason) = stream_opencode_sessions_short_tx(
        pool,
        opencode_db_path,
        &opts.open_config,
        |page| {
            pool.with_writer(|w| {
                let tx = w
                    .transaction_with_behavior(TransactionBehavior::Immediate)
                    .map_err(map_tx_err)?;
                {
                    let mut st = tx
                        .prepare_cached(
                            "INSERT INTO opencode_stage_meta
                             (host, source_id, kind, key_id, parent_id, role, workdir, created_at, sync_gen)
                             VALUES (?1, ?2, 'session', ?3, ?4, '', ?5, ?6, ?7)
                             ON CONFLICT(host, source_id, kind, key_id) DO UPDATE SET
                                parent_id = excluded.parent_id,
                                workdir = excluded.workdir,
                                created_at = excluded.created_at,
                                sync_gen = excluded.sync_gen",
                        )
                        .map_err(map_tx_err)?;
                    for s in page {
                        let pid = s.project_id.as_deref().unwrap_or("");
                        let wd = s.directory.as_ref().map(|d| d.to_string_lossy().into_owned());
                        st.execute(params![
                            OPENCODE_HOST,
                            source_id.as_str(),
                            s.session_id,
                            pid,
                            wd,
                            s.time_created,
                            sync_gen
                        ])
                        .map_err(map_tx_err)?;
                    }
                }
                tx.commit().map_err(map_tx_err)?;
                Ok(())
            })
        },
    )? {
        return Ok(Err(reason));
    }

    if let ExternalSyncOutcome::Deferred(reason) = stream_opencode_messages_short_tx(
        pool,
        opencode_db_path,
        &opts.open_config,
        |page| {
            pool.with_writer(|w| {
                let tx = w
                    .transaction_with_behavior(TransactionBehavior::Immediate)
                    .map_err(map_tx_err)?;
                {
                    let mut st = tx
                        .prepare_cached(
                            "INSERT INTO opencode_stage_meta
                             (host, source_id, kind, key_id, parent_id, role, workdir, created_at, sync_gen)
                             VALUES (?1, ?2, 'message', ?3, ?4, ?5, ?6, ?7, ?8)
                             ON CONFLICT(host, source_id, kind, key_id) DO UPDATE SET
                                parent_id = excluded.parent_id,
                                role = excluded.role,
                                workdir = excluded.workdir,
                                created_at = excluded.created_at,
                                sync_gen = excluded.sync_gen",
                        )
                        .map_err(map_tx_err)?;
                    for m in page {
                        let wd = m.workdir.as_ref().map(|d| d.to_string_lossy().into_owned());
                        st.execute(params![
                            OPENCODE_HOST,
                            source_id.as_str(),
                            m.message_id,
                            m.session_id,
                            m.role,
                            wd,
                            m.created_at,
                            sync_gen
                        ])
                        .map_err(map_tx_err)?;
                    }
                }
                tx.commit().map_err(map_tx_err)?;
                Ok(())
            })
        },
    )? {
        return Ok(Err(reason));
    }

    let cfg_fp = compute_config_fingerprint(opts, exclusion);
    reconcile_session_fingerprints_tx(pool, source_id, sync_gen, &cfg_fp)?;
    Ok(Ok(()))
}

fn reconcile_session_fingerprints_tx(
    pool: &StoragePool,
    source_id: &SourceId,
    sync_gen: i64,
    cfg_fp: &str,
) -> Result<(), RsvuError> {
    pool.with_writer(|w| {
        let tx = w
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(map_tx_err)?;
        tx.execute(
            "DELETE FROM opencode_stage_meta
             WHERE host = ?1 AND source_id = ?2 AND sync_gen != ?3",
            params![OPENCODE_HOST, source_id.as_str(), sync_gen],
        )
        .map_err(map_tx_err)?;

        let has_existing_pk_state: bool = tx
            .query_row(
                "SELECT EXISTS(
                     SELECT 1 FROM external_pk_state WHERE host = ?1 AND source_id = ?2
                 )",
                params![OPENCODE_HOST, source_id.as_str()],
                |r| r.get(0),
            )
            .map_err(map_tx_err)?;

        // Queue sessions that disappeared from OpenCode's session table.
        tx.execute(
            "INSERT OR IGNORE INTO opencode_pending_sessions (host, source_id, session_id)
             SELECT sc.host, sc.source_id, sc.session_id
             FROM opencode_session_scopes sc
             WHERE sc.host = ?1 AND sc.source_id = ?2
               AND NOT EXISTS (
                   SELECT 1 FROM opencode_stage_meta sm
                   WHERE sm.host = sc.host AND sm.source_id = sc.source_id
                     AND sm.kind = 'session' AND sm.key_id = sc.session_id
               )",
            params![OPENCODE_HOST, source_id.as_str()],
        )
        .map_err(map_tx_err)?;

        // Stream sessions in primary key order and hash each session's messages using O(1) memory.
        let mut s_stmt = tx
            .prepare(
                "SELECT s.key_id, COALESCE(s.workdir, p.workdir, '')
                 FROM opencode_stage_meta s
                 LEFT JOIN opencode_stage_meta p
                   ON p.host = s.host AND p.source_id = s.source_id
                  AND p.kind = 'project' AND p.key_id = s.parent_id
                 WHERE s.host = ?1 AND s.source_id = ?2 AND s.kind = 'session'
                 ORDER BY s.key_id ASC",
            )
            .map_err(map_tx_err)?;
        let mut s_rows = s_stmt
            .query(params![OPENCODE_HOST, source_id.as_str()])
            .map_err(map_tx_err)?;

        while let Some(sr) = s_rows.next().map_err(map_tx_err)? {
            let sid: String = sr.get(0).map_err(map_tx_err)?;
            let eff_dir: String = sr.get(1).map_err(map_tx_err)?;
            let new_fp = compute_session_fp_in_conn(&tx, source_id, &sid, &eff_dir, cfg_fp)?;
            let old_fp: Option<String> = tx
                .query_row(
                    "SELECT scope_fingerprint FROM opencode_session_scopes
                     WHERE host = ?1 AND source_id = ?2 AND session_id = ?3",
                    params![OPENCODE_HOST, source_id.as_str(), &sid],
                    |r| r.get(0),
                )
                .optional()
                .map_err(map_tx_err)?;
            match old_fp {
                Some(ref prev) if prev != &new_fp => {
                    tx.execute(
                        "INSERT OR IGNORE INTO opencode_pending_sessions (host, source_id, session_id)
                         VALUES (?1, ?2, ?3)",
                        params![OPENCODE_HOST, source_id.as_str(), &sid],
                    )
                    .map_err(map_tx_err)?;
                }
                None => {
                    tx.execute(
                        "INSERT OR IGNORE INTO opencode_session_scopes
                         (host, source_id, session_id, scope_fingerprint)
                         VALUES (?1, ?2, ?3, ?4)",
                        params![OPENCODE_HOST, source_id.as_str(), &sid, &new_fp],
                    )
                    .map_err(map_tx_err)?;
                    if has_existing_pk_state {
                        tx.execute(
                            "INSERT OR IGNORE INTO opencode_pending_sessions (host, source_id, session_id)
                             VALUES (?1, ?2, ?3)",
                            params![OPENCODE_HOST, source_id.as_str(), &sid],
                        )
                        .map_err(map_tx_err)?;
                    }
                }
                Some(_) => {}
            }
        }
        drop(s_rows);
        drop(s_stmt);
        tx.commit().map_err(map_tx_err)?;
        Ok(())
    })
}

pub(crate) fn lookup_current_session_fp(
    pool: &StoragePool,
    source_id: &SourceId,
    sid: &str,
    opts: &OpencodeIngestOptions,
    exclusion: &ExclusionPolicy,
) -> Result<Option<String>, RsvuError> {
    let cfg_fp = compute_config_fingerprint(opts, exclusion);
    pool.with_reader(|r| {
        let eff_dir: Option<String> = r
            .query_row(
                "SELECT COALESCE(s.workdir, p.workdir, '')
                 FROM opencode_stage_meta s
                 LEFT JOIN opencode_stage_meta p
                   ON p.host = s.host AND p.source_id = s.source_id
                  AND p.kind = 'project' AND p.key_id = s.parent_id
                 WHERE s.host = ?1 AND s.source_id = ?2 AND s.kind = 'session' AND s.key_id = ?3",
                params![OPENCODE_HOST, source_id.as_str(), sid],
                |row| row.get(0),
            )
            .optional()
            .map_err(map_tx_err)?;
        let Some(dir) = eff_dir else {
            return Ok(None);
        };
        Ok(Some(compute_session_fp_in_conn(
            r, source_id, sid, &dir, &cfg_fp,
        )?))
    })
}

fn compute_session_fp_in_conn(
    conn: &Connection,
    source_id: &SourceId,
    sid: &str,
    eff_dir: &str,
    cfg_fp: &str,
) -> Result<String, RsvuError> {
    use sha2::{Digest, Sha256};

    let mut hasher = Sha256::new();
    hasher.update(sid.as_bytes());
    hasher.update(b"\x1e");
    hasher.update(eff_dir.as_bytes());
    hasher.update(b"\x1e");
    hasher.update(cfg_fp.as_bytes());

    let mut st = conn
        .prepare_cached(
            "SELECT key_id, role, COALESCE(workdir, '')
             FROM opencode_stage_meta
             WHERE host = ?1 AND source_id = ?2 AND kind = 'message' AND parent_id = ?3
             ORDER BY key_id ASC",
        )
        .map_err(map_tx_err)?;
    let mut rows = st
        .query(params![OPENCODE_HOST, source_id.as_str(), sid])
        .map_err(map_tx_err)?;
    while let Some(r) = rows.next().map_err(map_tx_err)? {
        let mid: String = r.get(0).map_err(map_tx_err)?;
        let role: String = r.get(1).map_err(map_tx_err)?;
        let wd: String = r.get(2).map_err(map_tx_err)?;
        hasher.update(b"\n");
        hasher.update(mid.as_bytes());
        hasher.update(b"\x1f");
        hasher.update(role.as_bytes());
        hasher.update(b"\x1f");
        hasher.update(wd.as_bytes());
    }
    let digest = hasher.finalize();
    let mut hex = String::with_capacity(64);
    for b in digest {
        hex.push_str(&format!("{b:02x}"));
    }
    Ok(hex)
}

pub(crate) fn is_source_db_excluded(opencode_db_path: &Path, exclusion: &ExclusionPolicy) -> bool {
    matches!(
        exclusion.evaluate(opencode_db_path, None),
        ExclusionDecision::Excluded { .. }
    )
}
