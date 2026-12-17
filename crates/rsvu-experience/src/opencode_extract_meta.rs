//! Bounded privacy-safe OpenCode metadata staging and O(1)-memory scope diffing (`DRS-206`).

use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use sha2::{Digest, Sha256};

use rsvu_core::{RsvuError, SourceId};
use rsvu_ingest::{
    ExclusionPolicy, OPENCODE_HOST, OpencodeDetectedSchema, OpencodeIngestOptions,
    stream_opencode_messages_for_schema_short_tx, stream_opencode_projects_short_tx,
    stream_opencode_sessions_for_schema_short_tx,
};
use rsvu_storage::{ExternalSyncDeferReason, ExternalSyncOutcome, StoragePool};

use crate::opencode_extract_purge::{
    cleanup_stage_meta, compute_config_fingerprint, has_tombstone, is_workdir_excluded, sha256_id,
};
use crate::topic_merge::map_tx_err;

pub(crate) enum SessionReconcileState {
    Excluded,
    Active(String),
}

pub(crate) fn stream_opencode_meta_and_queue_pending(
    pool: &StoragePool,
    opencode_db_path: &PathAlias,
    source_id: &SourceId,
    opts: &OpencodeIngestOptions,
    exclusion: &ExclusionPolicy,
    schema: &OpencodeDetectedSchema,
) -> Result<Result<(), ExternalSyncDeferReason>, RsvuError> {
    cleanup_stage_meta(pool, source_id)?;

    if let Some(reason) = stage_projects(pool, opencode_db_path, source_id, opts, exclusion)? {
        return Ok(Err(reason));
    }
    if let Some(reason) =
        stage_sessions(pool, opencode_db_path, source_id, opts, exclusion, schema)?
    {
        return Ok(Err(reason));
    }
    if let Some(reason) =
        stage_messages(pool, opencode_db_path, source_id, opts, exclusion, schema)?
    {
        return Ok(Err(reason));
    }

    let cfg_fp = compute_config_fingerprint(opts, exclusion);
    reconcile_session_fingerprints_tx(pool, source_id, &cfg_fp)?;
    Ok(Ok(()))
}

type PathAlias = std::path::Path;

fn stage_projects(
    pool: &StoragePool,
    opencode_db_path: &PathAlias,
    source_id: &SourceId,
    opts: &OpencodeIngestOptions,
    exclusion: &ExclusionPolicy,
) -> Result<Option<ExternalSyncDeferReason>, RsvuError> {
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
                             VALUES (?1, ?2, ?3, ?4, '', '', ?5, NULL, 1)
                             ON CONFLICT(host, source_id, kind, key_id) DO UPDATE SET
                                workdir = excluded.workdir,
                                sync_gen = 1",
                        )
                        .map_err(map_tx_err)?;
                    for p in page {
                        if is_workdir_excluded(p.worktree.as_deref(), opts, exclusion) {
                            let hashed = sha256_id(&p.project_id);
                            st.execute(params![
                                OPENCODE_HOST,
                                source_id.as_str(),
                                "excluded_project",
                                hashed,
                                Option::<String>::None
                            ])
                            .map_err(map_tx_err)?;
                        } else {
                            let wd = p.worktree.as_ref().map(|d| d.to_string_lossy().into_owned());
                            st.execute(params![
                                OPENCODE_HOST,
                                source_id.as_str(),
                                "project",
                                p.project_id,
                                wd
                            ])
                            .map_err(map_tx_err)?;
                        }
                    }
                }
                tx.commit().map_err(map_tx_err)?;
                Ok(())
            })
        },
    )? {
        return Ok(Some(reason));
    }
    Ok(None)
}

fn stage_sessions(
    pool: &StoragePool,
    opencode_db_path: &PathAlias,
    source_id: &SourceId,
    opts: &OpencodeIngestOptions,
    exclusion: &ExclusionPolicy,
    schema: &OpencodeDetectedSchema,
) -> Result<Option<ExternalSyncDeferReason>, RsvuError> {
    if let ExternalSyncOutcome::Deferred(reason) = stream_opencode_sessions_for_schema_short_tx(
        pool,
        opencode_db_path,
        &opts.open_config,
        schema,
        |page| {
            pool.with_writer(|w| {
                let tx = w
                    .transaction_with_behavior(TransactionBehavior::Immediate)
                    .map_err(map_tx_err)?;
                for s in page {
                    let parent_excluded = match s.project_id.as_deref() {
                        Some(pid) if !pid.is_empty() => {
                            has_tombstone(&tx, source_id, "excluded_project", pid)?
                        }
                        _ => false,
                    };
                    let excluded = parent_excluded
                        || exclusion
                            .evaluate_source_identity(OPENCODE_HOST, Some(&s.session_id))
                            .is_some()
                        || is_workdir_excluded(s.directory.as_deref(), opts, exclusion);
                    let mut st = tx
                        .prepare_cached(
                            "INSERT INTO opencode_stage_meta
                             (host, source_id, kind, key_id, parent_id, role, workdir, created_at, sync_gen)
                             VALUES (?1, ?2, ?3, ?4, ?5, '', ?6, ?7, 1)
                             ON CONFLICT(host, source_id, kind, key_id) DO UPDATE SET
                                parent_id = excluded.parent_id,
                                workdir = excluded.workdir,
                                created_at = excluded.created_at,
                                sync_gen = 1",
                        )
                        .map_err(map_tx_err)?;
                    if excluded {
                        let hashed = sha256_id(&s.session_id);
                        st.execute(params![
                            OPENCODE_HOST,
                            source_id.as_str(),
                            "excluded_session",
                            hashed,
                            "",
                            Option::<String>::None,
                            Option::<i64>::None
                        ])
                        .map_err(map_tx_err)?;
                    } else {
                        let pid = s.project_id.as_deref().unwrap_or("");
                        let wd = s.directory.as_ref().map(|d| d.to_string_lossy().into_owned());
                        st.execute(params![
                            OPENCODE_HOST,
                            source_id.as_str(),
                            "session",
                            s.session_id,
                            pid,
                            wd,
                            s.time_created
                        ])
                        .map_err(map_tx_err)?;
                    }
                }
                tx.commit().map_err(map_tx_err)?;
                Ok(())
            })
        },
    )? {
        return Ok(Some(reason));
    }
    Ok(None)
}

fn stage_messages(
    pool: &StoragePool,
    opencode_db_path: &PathAlias,
    source_id: &SourceId,
    opts: &OpencodeIngestOptions,
    exclusion: &ExclusionPolicy,
    schema: &OpencodeDetectedSchema,
) -> Result<Option<ExternalSyncDeferReason>, RsvuError> {
    if let ExternalSyncOutcome::Deferred(reason) = stream_opencode_messages_for_schema_short_tx(
        pool,
        opencode_db_path,
        &opts.open_config,
        schema,
        |page| {
            pool.with_writer(|w| {
                let tx = w
                    .transaction_with_behavior(TransactionBehavior::Immediate)
                    .map_err(map_tx_err)?;
                for m in page {
                    let sess_excluded =
                        has_tombstone(&tx, source_id, "excluded_session", &m.session_id)?;
                    let excluded =
                        sess_excluded || is_workdir_excluded(m.workdir.as_deref(), opts, exclusion);
                    let mut st = tx
                        .prepare_cached(
                            "INSERT INTO opencode_stage_meta
                             (host, source_id, kind, key_id, parent_id, role, workdir, created_at, sync_gen)
                             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, 1)
                             ON CONFLICT(host, source_id, kind, key_id) DO UPDATE SET
                                parent_id = excluded.parent_id,
                                role = excluded.role,
                                workdir = excluded.workdir,
                                created_at = excluded.created_at,
                                sync_gen = 1",
                        )
                        .map_err(map_tx_err)?;
                    if excluded {
                        let hashed_msg = sha256_id(&m.message_id);
                        let hashed_sess = sha256_id(&m.session_id);
                        st.execute(params![
                            OPENCODE_HOST,
                            source_id.as_str(),
                            "excluded_message",
                            hashed_msg,
                            hashed_sess,
                            "",
                            Option::<String>::None,
                            Option::<i64>::None
                        ])
                        .map_err(map_tx_err)?;
                    } else {
                        let wd = m.workdir.as_ref().map(|d| d.to_string_lossy().into_owned());
                        st.execute(params![
                            OPENCODE_HOST,
                            source_id.as_str(),
                            "message",
                            m.message_id,
                            m.session_id,
                            m.role,
                            wd,
                            m.created_at
                        ])
                        .map_err(map_tx_err)?;
                    }
                }
                tx.commit().map_err(map_tx_err)?;
                Ok(())
            })
        },
    )? {
        return Ok(Some(reason));
    }
    Ok(None)
}

fn reconcile_session_fingerprints_tx(
    pool: &StoragePool,
    source_id: &SourceId,
    cfg_fp: &str,
) -> Result<(), RsvuError> {
    pool.with_writer(|w| {
        let tx = w
            .transaction_with_behavior(TransactionBehavior::Immediate)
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

        let mut s_stmt = tx
            .prepare(
                "SELECT session_id FROM (
                     SELECT session_id FROM opencode_session_scopes WHERE host = ?1 AND source_id = ?2
                     UNION
                     SELECT session_id FROM messages WHERE host = ?1 AND source_id = ?2
                     UNION
                     SELECT key_id AS session_id FROM opencode_stage_meta
                     WHERE host = ?1 AND source_id = ?2 AND kind = 'session'
                 )
                 ORDER BY session_id ASC",
            )
            .map_err(map_tx_err)?;
        let mut s_rows = s_stmt
            .query(params![OPENCODE_HOST, source_id.as_str()])
            .map_err(map_tx_err)?;

        while let Some(sr) = s_rows.next().map_err(map_tx_err)? {
            let sid: String = sr.get(0).map_err(map_tx_err)?;
            if has_tombstone(&tx, source_id, "excluded_session", &sid)? {
                tx.execute(
                    "INSERT OR IGNORE INTO opencode_pending_sessions (host, source_id, session_id)
                     VALUES (?1, ?2, ?3)",
                    params![OPENCODE_HOST, source_id.as_str(), &sid],
                )
                .map_err(map_tx_err)?;
                continue;
            }
            let eff_dir = query_session_eff_dir(&tx, source_id, &sid)?;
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
                    let has_msgs: bool = tx
                        .query_row(
                            "SELECT EXISTS(
                                 SELECT 1 FROM messages
                                 WHERE host = ?1 AND source_id = ?2 AND session_id = ?3
                             )",
                            params![OPENCODE_HOST, source_id.as_str(), &sid],
                            |r| r.get(0),
                        )
                        .map_err(map_tx_err)?;
                    if has_existing_pk_state || has_msgs {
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

pub(crate) fn lookup_session_reconcile_state(
    pool: &StoragePool,
    source_id: &SourceId,
    sid: &str,
    opts: &OpencodeIngestOptions,
    exclusion: &ExclusionPolicy,
) -> Result<SessionReconcileState, RsvuError> {
    let cfg_fp = compute_config_fingerprint(opts, exclusion);
    pool.with_reader(|r| {
        if has_tombstone(r, source_id, "excluded_session", sid)? {
            return Ok(SessionReconcileState::Excluded);
        }
        let eff_dir = query_session_eff_dir(r, source_id, sid)?;
        Ok(SessionReconcileState::Active(compute_session_fp_in_conn(
            r, source_id, sid, &eff_dir, &cfg_fp,
        )?))
    })
}

pub(crate) fn compute_session_fp_on_conn(
    conn: &Connection,
    source_id: &SourceId,
    sid: &str,
    opts: &OpencodeIngestOptions,
    exclusion: &ExclusionPolicy,
) -> Result<String, RsvuError> {
    let cfg_fp = compute_config_fingerprint(opts, exclusion);
    let eff_dir = query_session_eff_dir(conn, source_id, sid)?;
    compute_session_fp_in_conn(conn, source_id, sid, &eff_dir, &cfg_fp)
}

fn query_session_eff_dir(
    conn: &Connection,
    source_id: &SourceId,
    sid: &str,
) -> Result<String, RsvuError> {
    let mut st = conn
        .prepare_cached(
            "SELECT COALESCE(s.workdir, p.workdir, '')
             FROM opencode_stage_meta s
             LEFT JOIN opencode_stage_meta p
               ON p.host = s.host AND p.source_id = s.source_id
              AND p.kind = 'project' AND p.key_id = s.parent_id
             WHERE s.host = ?1 AND s.source_id = ?2 AND s.kind = 'session' AND s.key_id = ?3",
        )
        .map_err(map_tx_err)?;
    Ok(st
        .query_row(params![OPENCODE_HOST, source_id.as_str(), sid], |row| {
            row.get::<_, String>(0)
        })
        .optional()
        .map_err(map_tx_err)?
        .unwrap_or_default())
}

fn compute_session_fp_in_conn(
    conn: &Connection,
    source_id: &SourceId,
    sid: &str,
    eff_dir: &str,
    cfg_fp: &str,
) -> Result<String, RsvuError> {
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
    drop(rows);
    drop(st);

    let hashed_sid = sha256_id(sid);
    let mut ex_st = conn
        .prepare_cached(
            "SELECT key_id
             FROM opencode_stage_meta
             WHERE host = ?1 AND source_id = ?2 AND kind = 'excluded_message' AND parent_id = ?3
             ORDER BY key_id ASC",
        )
        .map_err(map_tx_err)?;
    let mut ex_rows = ex_st
        .query(params![OPENCODE_HOST, source_id.as_str(), hashed_sid])
        .map_err(map_tx_err)?;
    while let Some(r) = ex_rows.next().map_err(map_tx_err)? {
        let hashed_mid: String = r.get(0).map_err(map_tx_err)?;
        hasher.update(b"\x1d");
        hasher.update(hashed_mid.as_bytes());
    }

    let digest = hasher.finalize();
    let mut hex = String::with_capacity(64);
    for b in digest {
        hex.push_str(&format!("{b:02x}"));
    }
    Ok(hex)
}
