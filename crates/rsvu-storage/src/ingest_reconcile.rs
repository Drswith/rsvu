//! Internal message UPSERT, stale-row cleanup, and evidence invalidation for `ingest_store`.

use rusqlite::{Connection, OptionalExtension, Transaction, params};
use std::collections::{BTreeSet, HashSet};

use rsvu_core::{RepoId, RsvuError, SessionId, SourceId, WorktreeId};

use crate::ingest_types::{StagedAction, StagedMessage, StagedSession};
use crate::schema::map_sql_err;

struct ExistingMessageRow {
    rowid: i64,
    repo_id: String,
    worktree_id: String,
    turn_seq: i64,
    byte_offset: i64,
    byte_len: i64,
    content_hash: String,
    redacted_content: String,
}

pub(crate) struct MessageMutation {
    pub changed: bool,
    pub replaced_existing: bool,
    pub old_scope: Option<(String, String)>,
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn upsert_session(
    tx: &Connection,
    host: &str,
    source_id: &SourceId,
    session_id: &SessionId,
    repo_id: &RepoId,
    worktree_id: &WorktreeId,
    subpath: Option<&str>,
    ts: i64,
) -> Result<(), RsvuError> {
    tx.execute(
        "INSERT INTO sessions (
            host, source_id, session_id, repo_id, worktree_id, subpath, started_at, updated_at
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?7)
         ON CONFLICT(host, source_id, session_id) DO UPDATE SET
            repo_id = excluded.repo_id,
            worktree_id = excluded.worktree_id,
            subpath = excluded.subpath,
            updated_at = MAX(sessions.updated_at, excluded.updated_at)",
        params![
            host,
            source_id.as_str(),
            session_id.as_str(),
            repo_id.as_str(),
            worktree_id.as_str(),
            subpath,
            ts,
        ],
    )
    .map_err(map_sql_err)?;
    Ok(())
}

pub(crate) fn upsert_single_message(
    tx: &Connection,
    host: &str,
    source_id: &SourceId,
    msg: &StagedMessage,
) -> Result<MessageMutation, RsvuError> {
    upsert_session(
        tx,
        host,
        source_id,
        &msg.session_id,
        &msg.repo_id,
        &msg.worktree_id,
        msg.subpath.as_deref(),
        msg.created_at,
    )?;

    let existing: Option<ExistingMessageRow> = tx
        .query_row(
            "SELECT id, repo_id, worktree_id, turn_seq, byte_offset, byte_len,
                    content_hash, redacted_content
             FROM messages
             WHERE host = ?1 AND source_id = ?2 AND session_id = ?3 AND message_id = ?4",
            params![
                host,
                source_id.as_str(),
                msg.session_id.as_str(),
                msg.message_id.as_str()
            ],
            |r| {
                Ok(ExistingMessageRow {
                    rowid: r.get(0)?,
                    repo_id: r.get(1)?,
                    worktree_id: r.get(2)?,
                    turn_seq: r.get(3)?,
                    byte_offset: r.get(4)?,
                    byte_len: r.get(5)?,
                    content_hash: r.get(6)?,
                    redacted_content: r.get(7)?,
                })
            },
        )
        .optional()
        .map_err(map_sql_err)?;

    let offset_i64 = msg.byte_offset.to_sqlite_i64()?;
    let len_i64 = i64::try_from(msg.byte_len).map_err(|_| RsvuError::InvalidDomainValue {
        field: "byte_len",
        reason: "byte_len exceeds i64::MAX".to_owned(),
    })?;
    let turn_i64 = msg.turn_seq.to_sqlite_i64();

    if let Some(prev) = existing {
        let same_scope =
            prev.repo_id == msg.repo_id.as_str() && prev.worktree_id == msg.worktree_id.as_str();
        let same_loc =
            prev.turn_seq == turn_i64 && prev.byte_offset == offset_i64 && prev.byte_len == len_i64;
        if prev.content_hash == msg.content_hash && same_scope && same_loc {
            return Ok(MessageMutation {
                changed: false,
                replaced_existing: true,
                old_scope: None,
            });
        }

        let body_changed = prev.redacted_content != msg.redacted_content;
        if body_changed {
            tx.execute(
                "INSERT INTO fts_messages(fts_messages, rowid, redacted_content)
                 VALUES ('delete', ?1, ?2)",
                params![prev.rowid, prev.redacted_content],
            )
            .map_err(map_sql_err)?;
        }

        tx.execute(
            "UPDATE messages SET
                repo_id = ?1, worktree_id = ?2, turn_seq = ?3, role = ?4,
                created_at = ?5, byte_offset = ?6, byte_len = ?7,
                content_hash = ?8, redacted_content = ?9, summary = ?10
             WHERE id = ?11",
            params![
                msg.repo_id.as_str(),
                msg.worktree_id.as_str(),
                turn_i64,
                msg.role,
                msg.created_at,
                offset_i64,
                len_i64,
                msg.content_hash,
                msg.redacted_content,
                msg.summary,
                prev.rowid,
            ],
        )
        .map_err(map_sql_err)?;

        if body_changed {
            tx.execute(
                "INSERT INTO fts_messages(rowid, redacted_content) VALUES (?1, ?2)",
                params![prev.rowid, msg.redacted_content],
            )
            .map_err(map_sql_err)?;
        }

        let min_turn = prev.turn_seq.min(turn_i64);
        invalidate_message_evidence(
            tx,
            host,
            source_id.as_str(),
            msg.session_id.as_str(),
            msg.message_id.as_str(),
            min_turn,
            true,
        )?;
        let old_scope = (!same_scope).then_some((prev.repo_id, prev.worktree_id));
        return Ok(MessageMutation {
            changed: true,
            replaced_existing: true,
            old_scope,
        });
    }

    tx.execute(
        "INSERT INTO messages (
            host, source_id, session_id, message_id, repo_id, worktree_id,
            turn_seq, role, created_at, byte_offset, byte_len,
            content_hash, redacted_content, summary
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)",
        params![
            host,
            source_id.as_str(),
            msg.session_id.as_str(),
            msg.message_id.as_str(),
            msg.repo_id.as_str(),
            msg.worktree_id.as_str(),
            turn_i64,
            msg.role,
            msg.created_at,
            offset_i64,
            len_i64,
            msg.content_hash,
            msg.redacted_content,
            msg.summary,
        ],
    )
    .map_err(map_sql_err)?;

    let rowid = tx.last_insert_rowid();
    tx.execute(
        "INSERT INTO fts_messages(rowid, redacted_content) VALUES (?1, ?2)",
        params![rowid, msg.redacted_content],
    )
    .map_err(map_sql_err)?;
    Ok(MessageMutation {
        changed: true,
        replaced_existing: false,
        old_scope: None,
    })
}

pub(crate) fn purge_stale_rows_by_keys(
    tx: &Transaction<'_>,
    host: &str,
    source_id: &SourceId,
    keep_sess_keys: &HashSet<(&str, &str)>,
    keep_msg_keys: &HashSet<(&str, &str)>,
    keep_act_keys: &HashSet<(&str, &str)>,
    mutated_scopes: &mut BTreeSet<(String, String)>,
) -> Result<usize, RsvuError> {
    let mut stmt = tx
        .prepare(
            "SELECT id, session_id, message_id, repo_id, worktree_id, turn_seq, redacted_content
             FROM messages WHERE host = ?1 AND source_id = ?2",
        )
        .map_err(map_sql_err)?;
    let rows = stmt
        .query_map(params![host, source_id.as_str()], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, i64>(5)?,
                r.get::<_, String>(6)?,
            ))
        })
        .map_err(map_sql_err)?;

    let mut to_delete = Vec::new();
    for item in rows {
        let tuple = item.map_err(map_sql_err)?;
        if !keep_msg_keys.contains(&(tuple.1.as_str(), tuple.2.as_str())) {
            to_delete.push(tuple);
        }
    }
    drop(stmt);

    let deleted_count = to_delete.len();
    for (rowid, sess_id, msg_id, repo_id, wt_id, turn_seq, old_redacted) in to_delete {
        tx.execute(
            "INSERT INTO fts_messages(fts_messages, rowid, redacted_content)
             VALUES ('delete', ?1, ?2)",
            params![rowid, old_redacted],
        )
        .map_err(map_sql_err)?;
        tx.execute("DELETE FROM messages WHERE id = ?1", params![rowid])
            .map_err(map_sql_err)?;
        invalidate_message_evidence(
            tx,
            host,
            source_id.as_str(),
            &sess_id,
            &msg_id,
            turn_seq,
            true,
        )?;
        mutated_scopes.insert((repo_id, wt_id));
    }

    let mut act_stmt = tx
        .prepare(
            "SELECT id, session_id, action_id, repo_id, worktree_id
             FROM actions WHERE host = ?1 AND source_id = ?2",
        )
        .map_err(map_sql_err)?;
    let act_rows = act_stmt
        .query_map(params![host, source_id.as_str()], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, String>(4)?,
            ))
        })
        .map_err(map_sql_err)?;
    let mut stale_acts = Vec::new();
    for r in act_rows {
        let t = r.map_err(map_sql_err)?;
        if !keep_act_keys.contains(&(t.1.as_str(), t.2.as_str())) {
            stale_acts.push(t);
        }
    }
    drop(act_stmt);
    for (id, _, _, repo_id, wt_id) in stale_acts {
        tx.execute("DELETE FROM actions WHERE id = ?1", params![id])
            .map_err(map_sql_err)?;
        mutated_scopes.insert((repo_id, wt_id));
    }

    let mut sess_stmt = tx
        .prepare("SELECT session_id FROM sessions WHERE host = ?1 AND source_id = ?2")
        .map_err(map_sql_err)?;
    let sess_rows = sess_stmt
        .query_map(params![host, source_id.as_str()], |r| r.get::<_, String>(0))
        .map_err(map_sql_err)?;
    let mut stale_sessions = Vec::new();
    for r in sess_rows {
        let sid = r.map_err(map_sql_err)?;
        if !keep_sess_keys.contains(&(sid.as_str(), "")) {
            stale_sessions.push(sid);
        }
    }
    drop(sess_stmt);
    for sid in stale_sessions {
        tx.execute(
            "DELETE FROM sessions WHERE host = ?1 AND source_id = ?2 AND session_id = ?3",
            params![host, source_id.as_str(), sid],
        )
        .map_err(map_sql_err)?;
    }

    Ok(deleted_count)
}

pub(crate) fn purge_stale_rows_from_staged(
    tx: &Transaction<'_>,
    host: &str,
    source_id: &SourceId,
    keep_sessions: &[StagedSession],
    keep_messages: &[StagedMessage],
    keep_actions: &[StagedAction],
    mutated_scopes: &mut BTreeSet<(String, String)>,
) -> Result<usize, RsvuError> {
    let keep_msg_keys: HashSet<(&str, &str)> = keep_messages
        .iter()
        .map(|m| (m.session_id.as_str(), m.message_id.as_str()))
        .collect();
    let keep_act_keys: HashSet<(&str, &str)> = keep_actions
        .iter()
        .map(|a| (a.session_id.as_str(), a.action_id.as_str()))
        .collect();
    let mut keep_sess_keys: HashSet<(&str, &str)> = keep_sessions
        .iter()
        .map(|s| (s.session_id.as_str(), ""))
        .collect();
    for m in keep_messages {
        keep_sess_keys.insert((m.session_id.as_str(), ""));
    }
    for a in keep_actions {
        keep_sess_keys.insert((a.session_id.as_str(), ""));
    }
    purge_stale_rows_by_keys(
        tx,
        host,
        source_id,
        &keep_sess_keys,
        &keep_msg_keys,
        &keep_act_keys,
        mutated_scopes,
    )
}

pub(crate) fn invalidate_message_evidence(
    tx: &Connection,
    host: &str,
    source_id: &str,
    session_id: &str,
    message_id: &str,
    from_turn_seq: i64,
    mark_session_recompute: bool,
) -> Result<(), RsvuError> {
    tx.execute(
        "DELETE FROM experience_candidates
         WHERE host = ?1 AND source_id = ?2 AND session_id = ?3 AND end_turn_seq >= ?4",
        params![host, source_id, session_id, from_turn_seq],
    )
    .map_err(map_sql_err)?;
    tx.execute(
        "DELETE FROM decision_evidence
         WHERE host = ?1 AND source_id = ?2 AND session_id = ?3 AND message_id = ?4",
        params![host, source_id, session_id, message_id],
    )
    .map_err(map_sql_err)?;
    if mark_session_recompute {
        tx.execute(
            "UPDATE sessions SET pending_recompute = 1
             WHERE host = ?1 AND source_id = ?2 AND session_id = ?3",
            params![host, source_id, session_id],
        )
        .map_err(map_sql_err)?;
    }
    Ok(())
}
