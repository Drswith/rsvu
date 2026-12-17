//! Per-batch transactional apply and window recomputation helpers for Cursor extraction (`DRS-205`).

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

use rusqlite::{Connection, OptionalExtension, params};

use rsvu_core::{
    MessageId, RepoId, RsvuError, RuleVersion, SessionId, SourceId, TurnSeq, WorktreeId,
};
use rsvu_ingest::{
    CURSOR_HOST, CursorComposerMeta, CursorIngestOptions, ExclusionPolicy, Redactor,
    StageSkipReason, parse_cursor_bubble_json, parse_cursor_bubble_pk, parse_cursor_composer_json,
    parse_cursor_composer_pk, stage_cursor_bubble_classified,
};
use rsvu_storage::{
    ExternalRowChange, SqlKeyValue, StagedAction, StagedMessage, delete_external_message_on_conn,
    record_scope_path_in_tx, upsert_external_records_on_conn,
};

use crate::model::{IngestExtractMode, WindowBudget, WindowExtractReport};
use crate::topic_merge::map_tx_err;
use crate::window_sql::{
    apply_version_bumps_in_tx, collect_source_candidate_topics, reconcile_orphaned_topics_in_tx,
    record_version_bumps,
};
use crate::window_tx::recompute_session_experience_on_conn;

#[derive(Default)]
pub(crate) struct BatchStats {
    pub(crate) messages_upserted: usize,
    pub(crate) messages_updated: usize,
    pub(crate) messages_deleted: usize,
    pub(crate) actions_upserted: usize,
    pub(crate) excluded_records: usize,
    pub(crate) unresolvable_scope_records: usize,
    pub(crate) windows: Vec<WindowExtractReport>,
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn apply_cursor_batch_on_conn(
    conn: &Connection,
    source_id: &SourceId,
    changes: &[ExternalRowChange],
    composer_meta: &mut BTreeMap<String, CursorComposerMeta>,
    preexisting_sessions: &BTreeSet<String>,
    record_pending_composers: bool,
    next_seq_cache: &mut BTreeMap<String, u32>,
    opts: &CursorIngestOptions,
    exclusion: &ExclusionPolicy,
    redactor: &Redactor,
    now_unix: i64,
    mode: IngestExtractMode,
    budget: WindowBudget,
    rule_version: RuleVersion,
) -> Result<BatchStats, RsvuError> {
    let pre_topics = collect_source_candidate_topics(conn, CURSOR_HOST, source_id)?;
    let mut staged_msgs: Vec<StagedMessage> = Vec::new();
    let mut staged_acts: Vec<StagedAction> = Vec::new();
    let mut scope_paths: BTreeMap<(RepoId, WorktreeId), PathBuf> = BTreeMap::new();
    let mut touched_sessions: BTreeMap<(RepoId, WorktreeId, SessionId), (TurnSeq, bool)> =
        BTreeMap::new();
    let mut deleted_count = 0_usize;
    let mut excluded_count = 0_usize;
    let mut unresolvable_count = 0_usize;
    let mut had_mutations_or_deletes = false;

    for ch in changes {
        match ch {
            ExternalRowChange::Upsert(row) | ExternalRowChange::Update(row) => {
                let SqlKeyValue::Text(ref pk) = row.pk else {
                    continue;
                };
                let is_update = matches!(ch, ExternalRowChange::Update(_));
                let payload_opt = row.fields.first().and_then(|f| f.as_deref());
                if let Some(cid) = parse_cursor_composer_pk(pk) {
                    match payload_opt.and_then(parse_cursor_composer_json) {
                        Some(meta) => {
                            composer_meta.insert(cid.clone(), meta);
                        }
                        None => {
                            composer_meta.remove(&cid);
                        }
                    }
                    if record_pending_composers
                        && (is_update
                            || preexisting_sessions.contains(&cid)
                            || payload_opt.is_none())
                    {
                        conn.execute(
                            "INSERT OR IGNORE INTO cursor_pending_composers (host, source_id, composer_id)
                             VALUES (?1, ?2, ?3)",
                            params![CURSOR_HOST, source_id.as_str(), cid],
                        )
                        .map_err(map_tx_err)?;
                    }
                    continue;
                }
                let Some((sid, mid)) = parse_cursor_bubble_pk(pk) else {
                    continue;
                };
                let Some(payload) = payload_opt else {
                    purge_deleted_bubble(
                        conn,
                        source_id,
                        sid,
                        &mid,
                        &mut deleted_count,
                        &mut had_mutations_or_deletes,
                        &mut touched_sessions,
                    )?;
                    continue;
                };
                let meta = composer_meta.get(sid.as_str());
                let Some(parsed) = parse_cursor_bubble_json(pk, payload, meta, now_unix) else {
                    purge_deleted_bubble(
                        conn,
                        source_id,
                        sid,
                        &mid,
                        &mut deleted_count,
                        &mut had_mutations_or_deletes,
                        &mut touched_sessions,
                    )?;
                    continue;
                };
                let fallback_seq = resolve_fallback_turn_seq(
                    conn,
                    source_id,
                    &parsed.session_id,
                    &parsed.message_id,
                    next_seq_cache,
                )?;
                match stage_cursor_bubble_classified(
                    pk,
                    &parsed,
                    meta,
                    opts,
                    exclusion,
                    redactor,
                    fallback_seq,
                )? {
                    Ok((msg, acts)) => {
                        if let Some(dir) = parsed
                            .workdir_hint
                            .as_deref()
                            .or_else(|| meta.and_then(|m| m.workspace_path.as_deref()))
                            .or(opts.default_workdir.as_deref())
                        {
                            scope_paths
                                .entry((msg.repo_id.clone(), msg.worktree_id.clone()))
                                .or_insert_with(|| dir.to_path_buf());
                        }
                        staged_msgs.push(msg);
                        staged_acts.extend(acts);
                    }
                    Err(reason) => {
                        excluded_count = excluded_count.saturating_add(1);
                        if reason == StageSkipReason::UnresolvableScope {
                            unresolvable_count = unresolvable_count.saturating_add(1);
                        }
                        purge_deleted_bubble(
                            conn,
                            source_id,
                            sid,
                            &mid,
                            &mut deleted_count,
                            &mut had_mutations_or_deletes,
                            &mut touched_sessions,
                        )?;
                    }
                }
            }
            ExternalRowChange::Delete(SqlKeyValue::Text(pk)) => {
                if let Some(cid) = parse_cursor_composer_pk(pk) {
                    composer_meta.remove(&cid);
                    if record_pending_composers {
                        conn.execute(
                            "INSERT OR IGNORE INTO cursor_pending_composers (host, source_id, composer_id)
                             VALUES (?1, ?2, ?3)",
                            params![CURSOR_HOST, source_id.as_str(), cid],
                        )
                        .map_err(map_tx_err)?;
                    }
                } else if let Some((sid, mid)) = parse_cursor_bubble_pk(pk) {
                    purge_deleted_bubble(
                        conn,
                        source_id,
                        sid,
                        &mid,
                        &mut deleted_count,
                        &mut had_mutations_or_deletes,
                        &mut touched_sessions,
                    )?;
                }
            }
            ExternalRowChange::Delete(_) => {}
        }
    }

    let rec_delta =
        upsert_external_records_on_conn(conn, CURSOR_HOST, source_id, &staged_msgs, &staged_acts)?;
    for ((r, w), p) in scope_paths {
        record_scope_path_in_tx(conn, &r, &w, &p)?;
    }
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
            CURSOR_HOST,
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

    Ok(BatchStats {
        messages_upserted: rec_delta.messages_upserted,
        messages_updated: rec_delta.messages_updated,
        messages_deleted: deleted_count,
        actions_upserted: rec_delta.actions_upserted,
        excluded_records: excluded_count,
        unresolvable_scope_records: unresolvable_count,
        windows: batch_windows,
    })
}

fn purge_deleted_bubble(
    conn: &Connection,
    source_id: &SourceId,
    sid: SessionId,
    mid: &MessageId,
    deleted_count: &mut usize,
    had_mutations_or_deletes: &mut bool,
    touched_sessions: &mut BTreeMap<(RepoId, WorktreeId, SessionId), (TurnSeq, bool)>,
) -> Result<(), RsvuError> {
    if let Some(del) = delete_external_message_on_conn(conn, CURSOR_HOST, source_id, &sid, mid)? {
        *deleted_count = deleted_count.saturating_add(1);
        *had_mutations_or_deletes = true;
        conn.execute(
            "DELETE FROM experience_candidates
             WHERE host = ?1 AND source_id = ?2 AND session_id = ?3
               AND NOT EXISTS (
                   SELECT 1 FROM messages m
                   WHERE m.host = ?1 AND m.source_id = ?2 AND m.session_id = ?3
               )",
            params![CURSOR_HOST, source_id.as_str(), sid.as_str()],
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
                CURSOR_HOST,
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
                    params![CURSOR_HOST, source_id.as_str(), session_id.as_str()],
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
