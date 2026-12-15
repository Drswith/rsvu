//! Connection-level message/action upsert and deletion helpers for external SQLite sync callbacks.

use std::collections::{BTreeMap, BTreeSet, HashSet};

use rusqlite::{Connection, OptionalExtension, params};

use rsvu_core::{MessageId, RepoId, RsvuError, SessionId, SourceId, TurnSeq, WorktreeId};

use crate::ingest_actions::upsert_single_action;
use crate::ingest_reconcile::{invalidate_message_evidence, upsert_single_message};
use crate::ingest_types::{StagedAction, StagedMessage};
use crate::schema::map_sql_err;

/// Summary returned by [`upsert_external_records_on_conn`] for downstream experience extraction.
#[derive(Debug, Clone, Default)]
pub struct ExternalRecordsDelta {
    /// Count of newly inserted messages.
    pub messages_upserted: usize,
    /// Count of existing messages updated in place.
    pub messages_updated: usize,
    /// Count of inserted or updated coding actions.
    pub actions_upserted: usize,
    /// Distinct touched sessions with earliest affected turn and whether existing rows mutated.
    pub touched_sessions: Vec<(RepoId, WorktreeId, SessionId, TurnSeq, bool)>,
    /// Previous `(repo_id, worktree_id)` scopes invalidated when a record moved across scopes.
    pub old_scopes: BTreeSet<(String, String)>,
}

/// Metadata identifying the scope and turn invalidated by deleting a synced external message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeletedExternalMessage {
    /// Repository identity previously owning the deleted message.
    pub repo_id: RepoId,
    /// Worktree identity previously owning the deleted message.
    pub worktree_id: WorktreeId,
    /// Turn sequence of the deleted message.
    pub turn_seq: TurnSeq,
}

/// Upserts staged messages and actions directly on an open writer connection/transaction
/// without touching `source_progress` (which is managed by `sync_external_sqlite_source`).
pub fn upsert_external_records_on_conn(
    conn: &Connection,
    host: &str,
    source_id: &SourceId,
    messages: &[StagedMessage],
    actions: &[StagedAction],
) -> Result<ExternalRecordsDelta, RsvuError> {
    let mut delta = ExternalRecordsDelta::default();

    for msg in messages {
        let mut_res = upsert_single_message(conn, host, source_id, msg)?;
        if mut_res.changed {
            if mut_res.replaced_existing {
                delta.messages_updated = delta.messages_updated.saturating_add(1);
            } else {
                delta.messages_upserted = delta.messages_upserted.saturating_add(1);
            }
            push_touched(
                &mut delta.touched_sessions,
                &msg.repo_id,
                &msg.worktree_id,
                &msg.session_id,
                msg.turn_seq,
                mut_res.replaced_existing,
            );
        }
        if let Some(old) = mut_res.old_scope {
            delta.old_scopes.insert(old);
        }
    }

    for act in actions {
        let act_res = upsert_single_action(conn, host, source_id, act)?;
        if act_res.changed {
            delta.actions_upserted = delta.actions_upserted.saturating_add(1);
            push_touched(
                &mut delta.touched_sessions,
                &act.repo_id,
                &act.worktree_id,
                &act.session_id,
                act.turn_seq,
                true,
            );
        }
        if let Some(old) = act_res.old_scope {
            delta.old_scopes.insert(old);
        }
    }

    let mut incoming_by_loc: BTreeMap<(String, i64), HashSet<String>> = BTreeMap::new();
    for act in actions {
        let off = act.evidence_offset.to_sqlite_i64()?;
        incoming_by_loc
            .entry((act.session_id.as_str().to_owned(), off))
            .or_default()
            .insert(act.action_id.clone());
    }
    for msg in messages {
        let off = msg.byte_offset.to_sqlite_i64()?;
        let keep = incoming_by_loc
            .get(&(msg.session_id.as_str().to_owned(), off))
            .cloned()
            .unwrap_or_default();
        let mut st = conn
            .prepare_cached(
                "SELECT id, action_id, repo_id, worktree_id FROM actions
                 WHERE host = ?1 AND source_id = ?2 AND session_id = ?3 AND evidence_offset = ?4",
            )
            .map_err(map_sql_err)?;
        let stale: Vec<(i64, String, String, String)> = st
            .query_map(
                params![host, source_id.as_str(), msg.session_id.as_str(), off],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .map_err(map_sql_err)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(map_sql_err)?;
        drop(st);
        for (aid_pk, aid, rp, wt) in stale {
            if !keep.contains(&aid) {
                conn.execute("DELETE FROM actions WHERE id = ?1", params![aid_pk])
                    .map_err(map_sql_err)?;
                delta.old_scopes.insert((rp, wt));
                push_touched(
                    &mut delta.touched_sessions,
                    &msg.repo_id,
                    &msg.worktree_id,
                    &msg.session_id,
                    msg.turn_seq,
                    true,
                );
            }
        }
    }

    Ok(delta)
}

/// Deletes a single previously ingested external message, its FTS entry, associated actions,
/// and linked evidence on an open writer connection/transaction without modifying `source_progress`.
pub fn delete_external_message_on_conn(
    conn: &Connection,
    host: &str,
    source_id: &SourceId,
    session_id: &SessionId,
    message_id: &MessageId,
) -> Result<Option<DeletedExternalMessage>, RsvuError> {
    let row: Option<(i64, String, String, i64, i64, String)> = conn
        .query_row(
            "SELECT id, repo_id, worktree_id, turn_seq, byte_offset, redacted_content
             FROM messages
             WHERE host = ?1 AND source_id = ?2 AND session_id = ?3 AND message_id = ?4",
            params![
                host,
                source_id.as_str(),
                session_id.as_str(),
                message_id.as_str()
            ],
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
        .optional()
        .map_err(map_sql_err)?;

    let Some((rowid, repo_raw, wt_raw, raw_turn, raw_offset, old_redacted)) = row else {
        return Ok(None);
    };
    let repo_id = RepoId::parse(&repo_raw)?;
    let worktree_id = WorktreeId::parse(&wt_raw)?;
    let turn_seq = TurnSeq::from_sqlite_i64(raw_turn)?;

    conn.execute(
        "INSERT INTO fts_messages(fts_messages, rowid, redacted_content) VALUES ('delete', ?1, ?2)",
        params![rowid, old_redacted],
    )
    .map_err(map_sql_err)?;
    conn.execute("DELETE FROM messages WHERE id = ?1", params![rowid])
        .map_err(map_sql_err)?;
    conn.execute(
        "DELETE FROM actions
         WHERE host = ?1 AND source_id = ?2 AND session_id = ?3 AND evidence_offset = ?4",
        params![host, source_id.as_str(), session_id.as_str(), raw_offset],
    )
    .map_err(map_sql_err)?;

    invalidate_message_evidence(
        conn,
        host,
        source_id.as_str(),
        session_id.as_str(),
        message_id.as_str(),
        raw_turn,
        false,
    )?;

    conn.execute(
        "DELETE FROM sessions
         WHERE host = ?1 AND source_id = ?2 AND session_id = ?3
           AND NOT EXISTS (
               SELECT 1 FROM messages WHERE host = ?1 AND source_id = ?2 AND session_id = ?3
           )",
        params![host, source_id.as_str(), session_id.as_str()],
    )
    .map_err(map_sql_err)?;

    Ok(Some(DeletedExternalMessage {
        repo_id,
        worktree_id,
        turn_seq,
    }))
}

fn push_touched(
    out: &mut Vec<(RepoId, WorktreeId, SessionId, TurnSeq, bool)>,
    repo_id: &RepoId,
    worktree_id: &WorktreeId,
    session_id: &SessionId,
    turn_seq: TurnSeq,
    replaced_existing: bool,
) {
    if let Some(slot) = out
        .iter_mut()
        .find(|(r, w, s, _, _)| r == repo_id && w == worktree_id && s == session_id)
    {
        if turn_seq < slot.3 {
            slot.3 = turn_seq;
        }
        slot.4 |= replaced_existing;
    } else {
        out.push((
            repo_id.clone(),
            worktree_id.clone(),
            session_id.clone(),
            turn_seq,
            replaced_existing,
        ));
    }
}
