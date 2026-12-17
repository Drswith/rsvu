//! Bounded OpenCode purge, privacy-safe exclusion tombstones, and staging cleanup (`DRS-206`).

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};

use rsvu_core::{
    MessageId, RepoId, RsvuError, SessionId, SourceId, TurnSeq, WorktreeId, sha256_parts,
};
use rsvu_ingest::{
    ExclusionDecision, ExclusionPolicy, OPENCODE_HOST, OpencodeIngestOptions, OpencodeMessageMeta,
    is_opencode_workdir_excluded,
};
use rsvu_storage::{StoragePool, delete_external_message_on_conn};

use crate::topic_merge::map_tx_err;
use crate::window_sql::{apply_version_bumps_in_tx, reconcile_orphaned_topics_in_tx};

const PURGE_BATCH_LIMIT: i64 = 128;

pub(crate) struct StageMetaCleanupGuard<'a> {
    pool: &'a StoragePool,
    source_id: &'a SourceId,
}

impl<'a> StageMetaCleanupGuard<'a> {
    pub(crate) fn new(pool: &'a StoragePool, source_id: &'a SourceId) -> Self {
        Self { pool, source_id }
    }
}

impl Drop for StageMetaCleanupGuard<'_> {
    fn drop(&mut self) {
        let _ = cleanup_stage_meta(self.pool, self.source_id);
    }
}

pub(crate) fn cleanup_stage_meta(
    pool: &StoragePool,
    source_id: &SourceId,
) -> Result<(), RsvuError> {
    pool.with_writer(|w| {
        w.execute(
            "DELETE FROM opencode_stage_meta WHERE host = ?1 AND source_id = ?2",
            params![OPENCODE_HOST, source_id.as_str()],
        )
        .map_err(map_tx_err)?;
        Ok(())
    })
}

pub(crate) fn sha256_id(raw_id: &str) -> String {
    sha256_parts(&[raw_id.as_bytes()])
}

pub(crate) fn is_workdir_excluded(
    workdir: Option<&Path>,
    opts: &OpencodeIngestOptions,
    exclusion: &ExclusionPolicy,
) -> bool {
    is_opencode_workdir_excluded(workdir, opts, exclusion)
}

pub(crate) fn is_source_db_excluded(opencode_db_path: &Path, exclusion: &ExclusionPolicy) -> bool {
    exclusion
        .evaluate_source_identity(OPENCODE_HOST, None)
        .is_some()
        || matches!(
            exclusion.evaluate(opencode_db_path, None),
            ExclusionDecision::Excluded { .. }
        )
}

pub(crate) fn has_tombstone(
    conn: &Connection,
    source_id: &SourceId,
    kind: &str,
    raw_id: &str,
) -> Result<bool, RsvuError> {
    let hashed = sha256_id(raw_id);
    let mut st = conn
        .prepare_cached(
            "SELECT EXISTS(
                 SELECT 1 FROM opencode_stage_meta
                 WHERE host = ?1 AND source_id = ?2 AND kind = ?3 AND key_id = ?4
             )",
        )
        .map_err(map_tx_err)?;
    st.query_row(
        params![OPENCODE_HOST, source_id.as_str(), kind, hashed],
        |r| r.get(0),
    )
    .map_err(map_tx_err)
}

pub(crate) fn purge_excluded_opencode_source(
    pool: &StoragePool,
    source_id: &SourceId,
) -> Result<usize, RsvuError> {
    loop {
        let drained = pool.with_writer(|conn| {
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(map_tx_err)?;
            let batch: Vec<(i64, String, String, Option<String>)> = {
                let mut st = tx
                    .prepare_cached(
                        "SELECT rowid, repo_id, worktree_id, topic_key
                         FROM experience_candidates
                         WHERE host = ?1 AND source_id = ?2
                         LIMIT ?3",
                    )
                    .map_err(map_tx_err)?;
                let rows = st
                    .query_map(
                        params![OPENCODE_HOST, source_id.as_str(), PURGE_BATCH_LIMIT],
                        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
                    )
                    .map_err(map_tx_err)?;
                rows.collect::<Result<Vec<_>, _>>().map_err(map_tx_err)?
            };
            if batch.is_empty() {
                tx.commit().map_err(map_tx_err)?;
                return Ok(true);
            }
            let mut pre_topics = Vec::with_capacity(batch.len());
            let mut local_bumped = BTreeSet::new();
            {
                let mut del = tx
                    .prepare_cached("DELETE FROM experience_candidates WHERE rowid = ?1")
                    .map_err(map_tx_err)?;
                for (rowid, repo_id, worktree_id, topic_key) in batch {
                    del.execute(params![rowid]).map_err(map_tx_err)?;
                    local_bumped.insert((repo_id.clone(), worktree_id.clone()));
                    pre_topics.push((repo_id, worktree_id, topic_key));
                }
            }
            let mut shared_bumped = BTreeSet::new();
            reconcile_orphaned_topics_in_tx(
                &tx,
                &pre_topics,
                &mut shared_bumped,
                &mut local_bumped,
            )?;
            apply_version_bumps_in_tx(&tx, &shared_bumped, &local_bumped)?;
            tx.commit().map_err(map_tx_err)?;
            Ok(false)
        })?;
        if drained {
            break;
        }
    }

    let mut total_deleted = 0_usize;
    loop {
        let count = pool.with_writer(|conn| {
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(map_tx_err)?;
            let batch: Vec<(i64, String, String)> = {
                let mut st = tx
                    .prepare_cached(
                        "SELECT rowid, repo_id, worktree_id FROM messages
                         WHERE host = ?1 AND source_id = ?2
                         LIMIT ?3",
                    )
                    .map_err(map_tx_err)?;
                let rows = st
                    .query_map(
                        params![OPENCODE_HOST, source_id.as_str(), PURGE_BATCH_LIMIT],
                        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                    )
                    .map_err(map_tx_err)?;
                rows.collect::<Result<Vec<_>, _>>().map_err(map_tx_err)?
            };
            let deleted = batch.len();
            if deleted > 0 {
                let mut local_bumped = BTreeSet::new();
                let mut del = tx
                    .prepare_cached("DELETE FROM messages WHERE rowid = ?1")
                    .map_err(map_tx_err)?;
                for (rowid, repo_id, worktree_id) in batch {
                    del.execute(params![rowid]).map_err(map_tx_err)?;
                    local_bumped.insert((repo_id, worktree_id));
                }
                drop(del);
                let shared_bumped = BTreeSet::new();
                apply_version_bumps_in_tx(&tx, &shared_bumped, &local_bumped)?;
            }
            tx.commit().map_err(map_tx_err)?;
            Ok(deleted)
        })?;
        total_deleted = total_deleted.saturating_add(count);
        if count == 0 {
            break;
        }
    }

    pool.with_writer(|conn| {
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(map_tx_err)?;
        for tbl in [
            "actions",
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
        tx.commit().map_err(map_tx_err)?;
        Ok(())
    })?;

    Ok(total_deleted)
}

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

#[allow(clippy::too_many_arguments)]
pub(crate) fn purge_deleted_part(
    conn: &Connection,
    source_id: &SourceId,
    sid_hint: Option<SessionId>,
    part_id: &str,
    deleted_count: &mut usize,
    had_mutations_or_deletes: &mut bool,
    touched_sessions: &mut BTreeMap<(RepoId, WorktreeId, SessionId), (TurnSeq, bool)>,
    shared_bumped: &mut BTreeSet<String>,
    local_bumped: &mut BTreeSet<(String, String)>,
) -> Result<(), RsvuError> {
    let Ok(mid) = MessageId::parse(part_id) else {
        return Ok(());
    };
    let sid = match sid_hint {
        Some(s) => s,
        None => {
            let stored: Option<String> = conn
                .query_row(
                    "SELECT session_id FROM messages
                     WHERE host = ?1 AND source_id = ?2 AND message_id = ?3 LIMIT 1",
                    params![OPENCODE_HOST, source_id.as_str(), mid.as_str()],
                    |r| r.get(0),
                )
                .optional()
                .map_err(map_tx_err)?;
            let Some(raw) = stored else {
                return Ok(());
            };
            let Ok(parsed) = SessionId::parse(&raw) else {
                return Ok(());
            };
            parsed
        }
    };
    if let Some(del) = delete_external_message_on_conn(conn, OPENCODE_HOST, source_id, &sid, &mid)?
    {
        *deleted_count = deleted_count.saturating_add(1);
        *had_mutations_or_deletes = true;
        let has_remaining_msgs: bool = conn
            .query_row(
                "SELECT EXISTS(
                     SELECT 1 FROM messages
                     WHERE host = ?1 AND source_id = ?2 AND session_id = ?3
                 )",
                params![OPENCODE_HOST, source_id.as_str(), sid.as_str()],
                |r| r.get(0),
            )
            .map_err(map_tx_err)?;
        if !has_remaining_msgs {
            drain_empty_session_candidates(conn, source_id, &sid, shared_bumped, local_bumped)?;
        }
        record_touched(
            touched_sessions,
            del.repo_id,
            del.worktree_id,
            sid,
            del.turn_seq,
            true,
        );
    }
    Ok(())
}

fn drain_empty_session_candidates(
    conn: &Connection,
    source_id: &SourceId,
    sid: &SessionId,
    shared_bumped: &mut BTreeSet<String>,
    local_bumped: &mut BTreeSet<(String, String)>,
) -> Result<(), RsvuError> {
    loop {
        let batch: Vec<(i64, String, String, Option<String>)> = {
            let mut st = conn
                .prepare_cached(
                    "SELECT rowid, repo_id, worktree_id, topic_key
                     FROM experience_candidates
                     WHERE host = ?1 AND source_id = ?2 AND session_id = ?3
                     LIMIT ?4",
                )
                .map_err(map_tx_err)?;
            let rows = st
                .query_map(
                    params![
                        OPENCODE_HOST,
                        source_id.as_str(),
                        sid.as_str(),
                        PURGE_BATCH_LIMIT
                    ],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
                )
                .map_err(map_tx_err)?;
            rows.collect::<Result<Vec<_>, _>>().map_err(map_tx_err)?
        };
        if batch.is_empty() {
            break;
        }
        let mut batch_topics = Vec::with_capacity(batch.len());
        let mut del = conn
            .prepare_cached("DELETE FROM experience_candidates WHERE rowid = ?1")
            .map_err(map_tx_err)?;
        for (rowid, r, w, tk) in batch {
            del.execute(params![rowid]).map_err(map_tx_err)?;
            batch_topics.push((r, w, tk));
        }
        drop(del);
        reconcile_orphaned_topics_in_tx(conn, &batch_topics, shared_bumped, local_bumped)?;
    }
    Ok(())
}

pub(crate) enum MessageMetaLookup {
    Owned(OpencodeMessageMeta),
    Absent,
    Rejected,
}

pub(crate) fn lookup_message_meta_checked(
    conn: &Connection,
    source_id: &SourceId,
    message_id: &str,
    session_id: &str,
) -> Result<MessageMetaLookup, RsvuError> {
    if has_tombstone(conn, source_id, "excluded_message", message_id)? {
        return Ok(MessageMetaLookup::Rejected);
    }
    let mut st = conn
        .prepare_cached(
            "SELECT parent_id, role, workdir, created_at FROM opencode_stage_meta
             WHERE host = ?1 AND source_id = ?2 AND kind = 'message' AND key_id = ?3",
        )
        .map_err(map_tx_err)?;
    let row: Option<(String, String, Option<String>, Option<i64>)> = st
        .query_row(
            params![OPENCODE_HOST, source_id.as_str(), message_id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .optional()
        .map_err(map_tx_err)?;
    Ok(match row {
        None => MessageMetaLookup::Absent,
        Some((parent_id, _, _, _)) if parent_id != session_id => MessageMetaLookup::Rejected,
        Some((_, role, wd, created_at)) => MessageMetaLookup::Owned(OpencodeMessageMeta {
            message_id: message_id.to_owned(),
            session_id: session_id.to_owned(),
            role,
            workdir: wd.map(PathBuf::from),
            created_at,
        }),
    })
}

pub(crate) fn lookup_session_effective_workdir(
    conn: &Connection,
    source_id: &SourceId,
    session_id: &str,
) -> Result<Option<PathBuf>, RsvuError> {
    let mut st = conn
        .prepare_cached(
            "SELECT COALESCE(s.workdir, p.workdir)
             FROM opencode_stage_meta s
             LEFT JOIN opencode_stage_meta p
               ON p.host = s.host AND p.source_id = s.source_id
              AND p.kind = 'project' AND p.key_id = s.parent_id
             WHERE s.host = ?1 AND s.source_id = ?2 AND s.kind = 'session' AND s.key_id = ?3",
        )
        .map_err(map_tx_err)?;
    let wd: Option<Option<String>> = st
        .query_row(
            params![OPENCODE_HOST, source_id.as_str(), session_id],
            |r| r.get(0),
        )
        .optional()
        .map_err(map_tx_err)?;
    Ok(wd.flatten().map(PathBuf::from))
}

pub(crate) fn record_touched(
    map: &mut BTreeMap<(RepoId, WorktreeId, SessionId), (TurnSeq, bool)>,
    repo_id: RepoId,
    worktree_id: WorktreeId,
    session_id: SessionId,
    seq: TurnSeq,
    existing_mutated: bool,
) {
    let key = (repo_id, worktree_id, session_id);
    match map.get_mut(&key) {
        Some((cur_seq, cur_flag)) => {
            if seq < *cur_seq {
                *cur_seq = seq;
            }
            *cur_flag |= existing_mutated;
        }
        None => {
            map.insert(key, (seq, existing_mutated));
        }
    }
}
