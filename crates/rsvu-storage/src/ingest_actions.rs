//! Action UPSERT and cross-batch exit-code backfill helpers for `ingest_store`.

use rusqlite::{Connection, OptionalExtension, Transaction, params};

use rsvu_core::{RsvuError, SourceId};

use crate::ingest_types::{ActionExitUpdate, StagedAction};
use crate::schema::map_sql_err;

struct ExistingActionRow {
    repo_id: String,
    worktree_id: String,
    turn_seq: i64,
    kind: String,
    rel_path: Option<String>,
    command_name: Option<String>,
    exit_code: Option<i32>,
    reverted: i64,
    evidence_offset: i64,
}

pub(crate) struct ActionMutation {
    pub changed: bool,
    pub old_scope: Option<(String, String)>,
}

pub(crate) fn upsert_single_action(
    tx: &Connection,
    host: &str,
    source_id: &SourceId,
    act: &StagedAction,
) -> Result<ActionMutation, RsvuError> {
    let existing: Option<ExistingActionRow> = tx
        .query_row(
            "SELECT repo_id, worktree_id, turn_seq, action_kind, rel_path,
                    command_name, exit_code, reverted, evidence_offset
             FROM actions
             WHERE host = ?1 AND source_id = ?2 AND session_id = ?3 AND action_id = ?4",
            params![
                host,
                source_id.as_str(),
                act.session_id.as_str(),
                act.action_id
            ],
            |r| {
                Ok(ExistingActionRow {
                    repo_id: r.get(0)?,
                    worktree_id: r.get(1)?,
                    turn_seq: r.get(2)?,
                    kind: r.get(3)?,
                    rel_path: r.get(4)?,
                    command_name: r.get(5)?,
                    exit_code: r.get(6)?,
                    reverted: r.get(7)?,
                    evidence_offset: r.get(8)?,
                })
            },
        )
        .optional()
        .map_err(map_sql_err)?;

    let rev_int = i64::from(u8::from(act.reverted));
    let turn_i64 = act.turn_seq.to_sqlite_i64();
    let offset_i64 = act.evidence_offset.to_sqlite_i64()?;
    let mut old_scope = None;

    if let Some(prev) = existing {
        let same_scope =
            prev.repo_id == act.repo_id.as_str() && prev.worktree_id == act.worktree_id.as_str();
        if same_scope
            && prev.turn_seq == turn_i64
            && prev.kind == act.action_kind
            && prev.rel_path == act.rel_path
            && prev.command_name == act.command_name
            && prev.exit_code == act.exit_code
            && prev.reverted == rev_int
            && prev.evidence_offset == offset_i64
        {
            return Ok(ActionMutation {
                changed: false,
                old_scope: None,
            });
        }
        if !same_scope {
            old_scope = Some((prev.repo_id, prev.worktree_id));
        }
    }

    tx.execute(
        "INSERT INTO actions (
            host, source_id, session_id, action_id, repo_id, worktree_id,
            turn_seq, action_kind, rel_path, command_name, exit_code,
            reverted, evidence_offset, created_at
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)
         ON CONFLICT(host, source_id, session_id, action_id) DO UPDATE SET
            repo_id = excluded.repo_id,
            worktree_id = excluded.worktree_id,
            turn_seq = excluded.turn_seq,
            action_kind = excluded.action_kind,
            rel_path = excluded.rel_path,
            command_name = excluded.command_name,
            exit_code = excluded.exit_code,
            reverted = excluded.reverted,
            evidence_offset = excluded.evidence_offset",
        params![
            host,
            source_id.as_str(),
            act.session_id.as_str(),
            act.action_id,
            act.repo_id.as_str(),
            act.worktree_id.as_str(),
            turn_i64,
            act.action_kind,
            act.rel_path,
            act.command_name,
            act.exit_code,
            rev_int,
            offset_i64,
            act.created_at,
        ],
    )
    .map_err(map_sql_err)?;
    Ok(ActionMutation {
        changed: true,
        old_scope,
    })
}

pub(crate) fn apply_action_exit_update(
    tx: &Transaction<'_>,
    host: &str,
    source_id: &SourceId,
    upd: &ActionExitUpdate,
) -> Result<Option<(String, String)>, RsvuError> {
    let existing: Option<(i64, String, String, Option<i32>)> = tx
        .query_row(
            "SELECT id, repo_id, worktree_id, exit_code
             FROM actions
             WHERE host = ?1 AND source_id = ?2 AND session_id = ?3 AND action_id = ?4",
            params![
                host,
                source_id.as_str(),
                upd.session_id.as_str(),
                upd.action_id
            ],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .optional()
        .map_err(map_sql_err)?;

    let Some((id, repo_id, wt_id, cur_code)) = existing else {
        return Ok(None);
    };
    if cur_code == Some(upd.exit_code) {
        return Ok(None);
    }
    tx.execute(
        "UPDATE actions SET exit_code = ?1 WHERE id = ?2",
        params![upd.exit_code, id],
    )
    .map_err(map_sql_err)?;
    Ok(Some((repo_id, wt_id)))
}
