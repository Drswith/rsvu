//! Per-batch transactional apply and window recomputation helpers for OpenCode SQLite extraction (`DRS-206`).

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

use rusqlite::{Connection, OptionalExtension, params};

use rsvu_core::{
    MessageId, RepoId, RsvuError, RuleVersion, SessionId, SourceId, TurnSeq, WorktreeId,
};
use rsvu_ingest::{
    ExclusionPolicy, OPENCODE_HOST, OpencodeIngestOptions, OpencodeMessageMeta, Redactor,
    parse_opencode_part_json, stage_opencode_part,
};
use rsvu_storage::{
    ExternalRowChange, SqlKeyValue, StagedAction, StagedMessage, delete_external_message_on_conn,
    upsert_external_records_on_conn,
};

use crate::model::{IngestExtractMode, WindowBudget, WindowExtractReport};
use crate::topic_merge::map_tx_err;
use crate::window_sql::{
    apply_version_bumps_in_tx, collect_source_candidate_topics, reconcile_orphaned_topics_in_tx,
    record_version_bumps,
};
use crate::window_tx::recompute_session_experience_on_conn;

#[derive(Default)]
pub(crate) struct OpencodeBatchStats {
    pub(crate) messages_upserted: usize,
    pub(crate) messages_updated: usize,
    pub(crate) messages_deleted: usize,
    pub(crate) actions_upserted: usize,
    pub(crate) excluded_records: usize,
    pub(crate) windows: Vec<WindowExtractReport>,
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn apply_opencode_batch_on_conn(
    conn: &Connection,
    source_id: &SourceId,
    changes: &[ExternalRowChange],
    next_seq_cache: &mut BTreeMap<String, u32>,
    opts: &OpencodeIngestOptions,
    exclusion: &ExclusionPolicy,
    redactor: &Redactor,
    now_unix: i64,
    mode: IngestExtractMode,
    budget: WindowBudget,
    rule_version: RuleVersion,
) -> Result<OpencodeBatchStats, RsvuError> {
    let pre_topics = collect_source_candidate_topics(conn, OPENCODE_HOST, source_id)?;
    let mut staged_msgs: Vec<StagedMessage> = Vec::new();
    let mut staged_acts: Vec<StagedAction> = Vec::new();
    let mut touched_sessions: BTreeMap<(RepoId, WorktreeId, SessionId), (TurnSeq, bool)> =
        BTreeMap::new();
    let mut deleted_count = 0_usize;
    let mut excluded_count = 0_usize;
    let mut had_mutations_or_deletes = false;

    for ch in changes {
        match ch {
            ExternalRowChange::Upsert(row) | ExternalRowChange::Update(row) => {
                let SqlKeyValue::Text(ref part_id) = row.pk else {
                    continue;
                };
                let Some(message_id) = row.fields.first().and_then(|v| v.as_deref()) else {
                    purge_deleted_part(
                        conn,
                        source_id,
                        None,
                        part_id,
                        &mut deleted_count,
                        &mut had_mutations_or_deletes,
                        &mut touched_sessions,
                    )?;
                    continue;
                };
                let Some(session_id_raw) = row.fields.get(1).and_then(|v| v.as_deref()) else {
                    purge_deleted_part(
                        conn,
                        source_id,
                        None,
                        part_id,
                        &mut deleted_count,
                        &mut had_mutations_or_deletes,
                        &mut touched_sessions,
                    )?;
                    continue;
                };
                let sid_opt = SessionId::parse(session_id_raw).ok();
                let time_raw = row
                    .fields
                    .get(2)
                    .and_then(|v| v.as_deref())
                    .and_then(|s| s.parse::<i64>().ok());
                let Some(data_json) = row.fields.get(3).and_then(|v| v.as_deref()) else {
                    purge_deleted_part(
                        conn,
                        source_id,
                        sid_opt,
                        part_id,
                        &mut deleted_count,
                        &mut had_mutations_or_deletes,
                        &mut touched_sessions,
                    )?;
                    continue;
                };

                let owned_msg =
                    lookup_owned_message_meta(conn, source_id, message_id, session_id_raw)?;
                let sess_wd = lookup_session_effective_workdir(conn, source_id, session_id_raw)?;
                let Some(parsed) = parse_opencode_part_json(
                    part_id,
                    message_id,
                    session_id_raw,
                    time_raw,
                    data_json,
                    owned_msg.as_ref(),
                    sess_wd.as_deref(),
                    now_unix,
                ) else {
                    purge_deleted_part(
                        conn,
                        source_id,
                        sid_opt,
                        part_id,
                        &mut deleted_count,
                        &mut had_mutations_or_deletes,
                        &mut touched_sessions,
                    )?;
                    continue;
                };

                let mid = MessageId::parse(&parsed.part_id)?;
                let turn_seq = resolve_fallback_turn_seq(
                    conn,
                    source_id,
                    &parsed.session_id,
                    &mid,
                    next_seq_cache,
                )?;
                match stage_opencode_part(&parsed, opts, exclusion, redactor, turn_seq)? {
                    Some((msg, acts)) => {
                        staged_msgs.push(msg);
                        staged_acts.extend(acts);
                    }
                    None => {
                        excluded_count = excluded_count.saturating_add(1);
                        purge_deleted_part(
                            conn,
                            source_id,
                            Some(parsed.session_id),
                            part_id,
                            &mut deleted_count,
                            &mut had_mutations_or_deletes,
                            &mut touched_sessions,
                        )?;
                    }
                }
            }
            ExternalRowChange::Delete(SqlKeyValue::Text(part_id)) => {
                purge_deleted_part(
                    conn,
                    source_id,
                    None,
                    part_id,
                    &mut deleted_count,
                    &mut had_mutations_or_deletes,
                    &mut touched_sessions,
                )?;
            }
            ExternalRowChange::Delete(_) => {}
        }
    }

    let rec_delta = upsert_external_records_on_conn(
        conn,
        OPENCODE_HOST,
        source_id,
        &staged_msgs,
        &staged_acts,
    )?;
    if rec_delta.messages_updated > 0 || !rec_delta.old_scopes.is_empty() {
        had_mutations_or_deletes = true;
    }
    for (r, w, s, seq, existing_mutated) in rec_delta.touched_sessions {
        record_touched(&mut touched_sessions, r, w, s, seq, existing_mutated);
    }

    let mut shared_bumped = BTreeSet::new();
    let mut local_bumped = BTreeSet::new();
    for (r, w) in rec_delta.old_scopes {
        local_bumped.insert((r, w));
    }

    let mut batch_windows = Vec::with_capacity(touched_sessions.len());
    for ((repo_id, worktree_id, session_id), (from_seq, force_prefix)) in touched_sessions {
        let eff_mode = if force_prefix {
            IngestExtractMode::PrefixPenetratingRecompute {
                from_turn: from_seq,
            }
        } else {
            mode
        };
        let mut rep = recompute_session_experience_on_conn(
            conn,
            OPENCODE_HOST,
            source_id,
            &session_id,
            &repo_id,
            &worktree_id,
            from_seq,
            eff_mode,
            budget,
            rule_version,
        )?;
        if deleted_count > 0 {
            rep.local_version_bumped = true;
        }
        record_version_bumps(
            &rep,
            &repo_id,
            &worktree_id,
            &mut shared_bumped,
            &mut local_bumped,
        );
        batch_windows.push(rep);
    }

    if had_mutations_or_deletes {
        reconcile_orphaned_topics_in_tx(conn, &pre_topics, &mut shared_bumped, &mut local_bumped)?;
    }
    apply_version_bumps_in_tx(conn, &shared_bumped, &local_bumped)?;

    Ok(OpencodeBatchStats {
        messages_upserted: rec_delta.messages_upserted,
        messages_updated: rec_delta.messages_updated,
        messages_deleted: deleted_count,
        actions_upserted: rec_delta.actions_upserted,
        excluded_records: excluded_count,
        windows: batch_windows,
    })
}

fn lookup_owned_message_meta(
    conn: &Connection,
    source_id: &SourceId,
    message_id: &str,
    session_id: &str,
) -> Result<Option<OpencodeMessageMeta>, RsvuError> {
    let mut st = conn
        .prepare_cached(
            "SELECT role, workdir, created_at FROM opencode_stage_meta
             WHERE host = ?1 AND source_id = ?2 AND kind = 'message'
               AND key_id = ?3 AND parent_id = ?4",
        )
        .map_err(map_tx_err)?;
    let row: Option<(String, Option<String>, Option<i64>)> = st
        .query_row(
            params![OPENCODE_HOST, source_id.as_str(), message_id, session_id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()
        .map_err(map_tx_err)?;
    Ok(row.map(|(role, wd, created_at)| OpencodeMessageMeta {
        message_id: message_id.to_owned(),
        session_id: session_id.to_owned(),
        role,
        workdir: wd.map(PathBuf::from),
        created_at,
    }))
}

fn lookup_session_effective_workdir(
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

fn purge_deleted_part(
    conn: &Connection,
    source_id: &SourceId,
    sid_hint: Option<SessionId>,
    part_id: &str,
    deleted_count: &mut usize,
    had_mutations_or_deletes: &mut bool,
    touched_sessions: &mut BTreeMap<(RepoId, WorktreeId, SessionId), (TurnSeq, bool)>,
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
        conn.execute(
            "DELETE FROM experience_candidates
             WHERE host = ?1 AND source_id = ?2 AND session_id = ?3
               AND NOT EXISTS (
                   SELECT 1 FROM messages m
                   WHERE m.host = ?1 AND m.source_id = ?2 AND m.session_id = ?3
               )",
            params![OPENCODE_HOST, source_id.as_str(), sid.as_str()],
        )
        .map_err(map_tx_err)?;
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

fn resolve_fallback_turn_seq(
    conn: &Connection,
    source_id: &SourceId,
    session_id: &SessionId,
    message_id: &MessageId,
    cache: &mut BTreeMap<String, u32>,
) -> Result<u32, RsvuError> {
    let existing: Option<i64> = conn
        .query_row(
            "SELECT turn_seq FROM messages
             WHERE host = ?1 AND source_id = ?2 AND session_id = ?3 AND message_id = ?4",
            params![
                OPENCODE_HOST,
                source_id.as_str(),
                session_id.as_str(),
                message_id.as_str()
            ],
            |r| r.get(0),
        )
        .optional()
        .map_err(map_tx_err)?;
    if let Some(raw) = existing {
        return Ok(u32::try_from(raw.max(0)).unwrap_or(0));
    }
    let next = match cache.get(session_id.as_str()).copied() {
        Some(v) => v,
        None => {
            let max_raw: Option<i64> = conn
                .query_row(
                    "SELECT MAX(turn_seq) FROM messages
                     WHERE host = ?1 AND source_id = ?2 AND session_id = ?3",
                    params![OPENCODE_HOST, source_id.as_str(), session_id.as_str()],
                    |r| r.get(0),
                )
                .optional()
                .map_err(map_tx_err)?
                .flatten();
            max_raw.map_or(0, |m| u32::try_from(m.max(-1) + 1).unwrap_or(0))
        }
    };
    cache.insert(session_id.as_str().to_owned(), next.saturating_add(1));
    Ok(next)
}

fn record_touched(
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
