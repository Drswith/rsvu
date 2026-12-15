//! Transactional, idempotent persistence for parsed messages, actions, FTS5, and source cursors.

use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use std::collections::{BTreeSet, HashSet};

use rsvu_core::{ByteOffset, RepoId, RsvuError, SessionId, SourceId, WorktreeId};

use crate::ingest_actions::{apply_action_exit_update, upsert_single_action};
use crate::ingest_reconcile::{
    purge_stale_rows_by_keys, purge_stale_rows_from_staged, upsert_session, upsert_single_message,
};
use crate::ingest_types::{IngestCommitReport, SourceBatch, SourceCursor, SourceResumeState};
use crate::schema::map_sql_err;

/// Reads the persisted cursor (including `db_cursor` stream state) for `(host, source_id)`, if present.
pub fn load_source_cursor(
    conn: &Connection,
    host: &str,
    source_id: &SourceId,
) -> Result<Option<SourceCursor>, RsvuError> {
    let row = conn
        .query_row(
            "SELECT file_identity, byte_offset, fingerprint, parser_version, db_cursor
             FROM source_progress WHERE host = ?1 AND source_id = ?2",
            params![host, source_id.as_str()],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, i64>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, i64>(3)?,
                    r.get::<_, Option<String>>(4)?,
                ))
            },
        )
        .optional()
        .map_err(map_sql_err)?;

    let Some((file_identity, raw_offset, fingerprint, raw_ver, db_cursor)) = row else {
        return Ok(None);
    };
    let byte_offset = ByteOffset::from_sqlite_i64(raw_offset)?;
    let parser_version = u32::try_from(raw_ver).map_err(|_| RsvuError::InvalidDomainValue {
        field: "parser_version",
        reason: format!("invalid persisted parser_version {raw_ver}"),
    })?;
    Ok(Some(SourceCursor {
        file_identity,
        byte_offset,
        fingerprint,
        parser_version,
        db_cursor,
    }))
}

/// Restores fallback session scope and latest `turn_seq` from `sessions` + `messages` when `db_cursor` is absent.
pub fn load_source_resume_state(
    conn: &Connection,
    host: &str,
    source_id: &SourceId,
) -> Result<Option<SourceResumeState>, RsvuError> {
    let row = conn
        .query_row(
            "SELECT session_id, repo_id, worktree_id, subpath
             FROM sessions
             WHERE host = ?1 AND source_id = ?2
             ORDER BY updated_at DESC, rowid DESC
             LIMIT 1",
            params![host, source_id.as_str()],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, Option<String>>(3)?,
                ))
            },
        )
        .optional()
        .map_err(map_sql_err)?;

    let Some((sess_raw, repo_raw, wt_raw, subpath)) = row else {
        return Ok(None);
    };
    let session_id = SessionId::parse(&sess_raw)?;
    let repo_id = RepoId::parse(&repo_raw)?;
    let worktree_id = WorktreeId::parse(&wt_raw)?;

    let max_turn_raw: i64 = conn
        .query_row(
            "SELECT COALESCE(MAX(turn_seq), 0)
             FROM messages
             WHERE host = ?1 AND source_id = ?2 AND session_id = ?3",
            params![host, source_id.as_str(), session_id.as_str()],
            |r| r.get(0),
        )
        .map_err(map_sql_err)?;
    let last_turn_seq = u32::try_from(max_turn_raw).map_err(|_| RsvuError::InvalidDomainValue {
        field: "turn_seq",
        reason: format!("invalid persisted max turn_seq {max_turn_raw}"),
    })?;

    Ok(Some(SourceResumeState {
        session_id,
        repo_id,
        worktree_id,
        subpath,
        last_turn_seq,
    }))
}

/// Applies message, FTS5, action, and cursor updates inside a caller-managed `Transaction`.
///
/// When `defer_version_bump` is `true`, the caller commits `worktree_versions` bumps once at the
/// end of a combined ingest and experience-merge transaction.
pub fn apply_source_batch_in_tx(
    tx: &Transaction<'_>,
    host: &str,
    source_id: &SourceId,
    batch: &SourceBatch<'_>,
    defer_version_bump: bool,
) -> Result<(IngestCommitReport, BTreeSet<(String, String)>), RsvuError> {
    let mut report = IngestCommitReport::default();
    let mut mutated_scopes: BTreeSet<(String, String)> = BTreeSet::new();

    if batch.reconcile_full_source {
        report.messages_deleted = purge_stale_rows_from_staged(
            tx,
            host,
            source_id,
            batch.sessions,
            batch.messages,
            batch.actions,
            &mut mutated_scopes,
        )?;
    }

    for sess in batch.sessions {
        upsert_session(
            tx,
            host,
            source_id,
            &sess.session_id,
            &sess.repo_id,
            &sess.worktree_id,
            sess.subpath.as_deref(),
            sess.timestamp,
        )?;
    }

    for msg in batch.messages {
        let res = upsert_single_message(tx, host, source_id, msg)?;
        if res.changed {
            report.messages_upserted += 1;
            if let Some(old_scope) = res.old_scope {
                mutated_scopes.insert(old_scope);
            }
            mutated_scopes.insert((
                msg.repo_id.as_str().to_owned(),
                msg.worktree_id.as_str().to_owned(),
            ));
        } else {
            report.messages_unchanged += 1;
        }
    }

    for act in batch.actions {
        let res = upsert_single_action(tx, host, source_id, act)?;
        if res.changed {
            report.actions_upserted += 1;
            if let Some(old_scope) = res.old_scope {
                mutated_scopes.insert(old_scope);
            }
            mutated_scopes.insert((
                act.repo_id.as_str().to_owned(),
                act.worktree_id.as_str().to_owned(),
            ));
        }
    }

    for upd in batch.action_exit_updates {
        if let Some((repo_id, wt_id)) = apply_action_exit_update(tx, host, source_id, upd)? {
            report.actions_upserted += 1;
            mutated_scopes.insert((repo_id, wt_id));
        }
    }

    if !defer_version_bump {
        report.scopes_version_bumped = bump_mutated_scopes(tx, &mutated_scopes)?;
    }
    write_source_progress(tx, host, source_id, batch.new_cursor, batch.now_unix)?;

    Ok((report, mutated_scopes))
}

/// Atomically commits an incremental append or full-file reconciliation batch in one transaction.
///
/// Only `(repo_id, worktree_id)` scopes whose persisted messages or actions visibly changed
/// receive a `worktree_versions.local_version` increment.
pub fn commit_source_batch(
    conn: &mut Connection,
    host: &str,
    source_id: &SourceId,
    batch: &SourceBatch<'_>,
) -> Result<IngestCommitReport, RsvuError> {
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(map_sql_err)?;
    let (report, _) = apply_source_batch_in_tx(&tx, host, source_id, batch, false)?;
    tx.commit().map_err(map_sql_err)?;
    Ok(report)
}

/// Atomically purges stale rows absent from the ID sets and writes `final_cursor` inside a caller
/// transaction.
///
/// When `defer_version_bump` is `true`, the caller commits `worktree_versions` bumps once at the
/// end of the combined transaction.
#[allow(clippy::too_many_arguments)]
pub fn apply_purge_source_rows_in_tx(
    tx: &Transaction<'_>,
    host: &str,
    source_id: &SourceId,
    keep_sessions: &HashSet<String>,
    keep_messages: &HashSet<(String, String)>,
    keep_actions: &HashSet<(String, String)>,
    final_cursor: &SourceCursor,
    now_unix: i64,
    defer_version_bump: bool,
) -> Result<(usize, BTreeSet<(String, String)>), RsvuError> {
    let sess_ref: HashSet<(&str, &str)> = keep_sessions.iter().map(|s| (s.as_str(), "")).collect();
    let msg_ref: HashSet<(&str, &str)> = keep_messages
        .iter()
        .map(|(s, m)| (s.as_str(), m.as_str()))
        .collect();
    let act_ref: HashSet<(&str, &str)> = keep_actions
        .iter()
        .map(|(s, a)| (s.as_str(), a.as_str()))
        .collect();
    let mut mutated_scopes = BTreeSet::new();
    let deleted = purge_stale_rows_by_keys(
        tx,
        host,
        source_id,
        &sess_ref,
        &msg_ref,
        &act_ref,
        &mut mutated_scopes,
    )?;
    if !defer_version_bump {
        let _ = bump_mutated_scopes(tx, &mutated_scopes)?;
    }
    write_source_progress(tx, host, source_id, final_cursor, now_unix)?;
    Ok((deleted, mutated_scopes))
}

/// Atomically purges stale rows absent from the ID sets and publishes the final `source_progress` cursor.
///
/// Guarantees multi-batch full reconciliation never leaves an EOF cursor persisted before stale
/// history cleanup completes.
#[allow(clippy::too_many_arguments)]
pub fn purge_source_rows_except(
    conn: &mut Connection,
    host: &str,
    source_id: &SourceId,
    keep_sessions: &HashSet<String>,
    keep_messages: &HashSet<(String, String)>,
    keep_actions: &HashSet<(String, String)>,
    final_cursor: &SourceCursor,
    now_unix: i64,
) -> Result<(usize, usize), RsvuError> {
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(map_sql_err)?;
    let (deleted, mutated_scopes) = apply_purge_source_rows_in_tx(
        &tx,
        host,
        source_id,
        keep_sessions,
        keep_messages,
        keep_actions,
        final_cursor,
        now_unix,
        false,
    )?;
    let bumped = mutated_scopes.len();
    tx.commit().map_err(map_sql_err)?;
    Ok((deleted, bumped))
}

/// Runs SQLite's built-in FTS5 `'integrity-check'` verifying both index structure and parity with
/// external content table `messages` (`rank = 1` per SQLite FTS5 specification).
///
/// Must be called through [`crate::StoragePool::with_writer`] because FTS5 `'integrity-check'`
/// executes via `INSERT INTO` and rejects read-only connections.
pub fn verify_fts_integrity(conn: &mut Connection) -> Result<(), RsvuError> {
    conn.execute(
        "INSERT INTO fts_messages(fts_messages, rank) VALUES('integrity-check', 1)",
        [],
    )
    .map_err(map_sql_err)?;
    Ok(())
}

pub(crate) fn write_source_progress(
    tx: &Transaction<'_>,
    host: &str,
    source_id: &SourceId,
    cursor: &SourceCursor,
    now_unix: i64,
) -> Result<(), RsvuError> {
    tx.execute(
        "INSERT INTO source_progress (
            host, source_id, file_identity, byte_offset, db_cursor,
            fingerprint, parser_version, updated_at
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
         ON CONFLICT(host, source_id) DO UPDATE SET
            file_identity = excluded.file_identity,
            byte_offset = excluded.byte_offset,
            db_cursor = excluded.db_cursor,
            fingerprint = excluded.fingerprint,
            parser_version = excluded.parser_version,
            updated_at = excluded.updated_at",
        params![
            host,
            source_id.as_str(),
            cursor.file_identity,
            cursor.byte_offset.to_sqlite_i64()?,
            cursor.db_cursor,
            cursor.fingerprint,
            i64::from(cursor.parser_version),
            now_unix,
        ],
    )
    .map_err(map_sql_err)?;
    Ok(())
}

fn bump_mutated_scopes(
    tx: &Transaction<'_>,
    mutated_scopes: &BTreeSet<(String, String)>,
) -> Result<usize, RsvuError> {
    let mut bumped = 0_usize;
    for (repo_id, worktree_id) in mutated_scopes {
        tx.execute(
            "INSERT INTO worktree_versions (repo_id, worktree_id, local_version)
             VALUES (?1, ?2, 1)
             ON CONFLICT(repo_id, worktree_id)
             DO UPDATE SET local_version = local_version + 1",
            params![repo_id, worktree_id],
        )
        .map_err(map_sql_err)?;
        bumped += 1;
    }
    Ok(bumped)
}
