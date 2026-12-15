//! Atomic Cursor SQLite WAL sync, exclusion/redaction, and sliding-window experience extraction (`DRS-205`).

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use serde::Serialize;

use rsvu_core::{RepoId, RsvuError, RuleVersion, SessionId, SourceId, TurnSeq, WorktreeId};
use rsvu_ingest::{
    CURSOR_HOST, CursorComposerMeta, CursorIngestOptions, ExclusionPolicy, Redactor,
    load_composer_bubbles_short_tx, load_cursor_composer_meta_short_tx, parse_cursor_bubble_json,
    parse_cursor_bubble_pk, parse_cursor_composer_json, parse_cursor_composer_pk,
    stage_cursor_bubble,
};
use rsvu_storage::{
    ExternalRowChange, ExternalSyncOutcome, ExternalSyncTelemetry, SqlKeyValue, StagedAction,
    StagedMessage, StoragePool, delete_external_message_on_conn, sync_external_sqlite_source,
    upsert_external_records_on_conn,
};

use crate::model::{
    DEFAULT_RULE_VERSION_NUM, IngestExtractMode, WindowBudget, WindowExtractReport,
};
use crate::topic_merge::map_tx_err;
use crate::window_sql::{
    apply_version_bumps_in_tx, collect_source_candidate_topics, reconcile_orphaned_topics_in_tx,
    record_version_bumps,
};
use crate::window_tx::recompute_session_experience_on_conn;

/// Summary report produced by [`ingest_cursor_sqlite_and_extract`].
#[derive(Debug, Clone, Serialize)]
pub struct CursorExperienceIngestReport {
    /// Sync pass outcome (`Completed` or `Deferred`).
    pub outcome: ExternalSyncOutcome,
    /// Detected journal mode of the external Cursor SQLite DB (`"wal"`, `"delete"`, ...).
    pub external_journal_mode: String,
    /// Newly inserted message count.
    pub messages_upserted: usize,
    /// Existing message count updated in place.
    pub messages_updated: usize,
    /// Deleted message count reconciled from source deletions or privacy exclusions.
    pub messages_deleted: usize,
    /// Inserted or updated coding action count.
    pub actions_upserted: usize,
    /// Bubble count skipped by fail-closed exclusion or unresolvable workdir checks.
    pub excluded_records: usize,
    /// Low-level WAL sync diagnostics and heap highwater telemetry.
    pub telemetry: ExternalSyncTelemetry,
    /// Per-session experience extraction and `TopicKey` merge window reports.
    pub windows: Vec<WindowExtractReport>,
}

/// Atomically ingests and reconciles a Cursor SQLite `cursorDiskKV` database using bounded
/// short read-only snapshots, fail-closed exclusion/redaction, and sliding-window extraction.
#[allow(clippy::too_many_arguments)]
pub fn ingest_cursor_sqlite_and_extract(
    pool: &StoragePool,
    cursor_db_path: &Path,
    source_id: &SourceId,
    exclusion: &ExclusionPolicy,
    redactor: &Redactor,
    now_unix: i64,
    opts: &CursorIngestOptions,
    mode: IngestExtractMode,
    budget: WindowBudget,
) -> Result<CursorExperienceIngestReport, RsvuError> {
    let rule_version = RuleVersion::new(DEFAULT_RULE_VERSION_NUM)?;
    let preexisting_sessions = load_existing_cursor_sessions(pool, source_id)?;
    let mut composer_meta: BTreeMap<String, CursorComposerMeta> =
        load_cursor_composer_meta_short_tx(pool, cursor_db_path, &opts.open_config)?;

    let mut messages_upserted = 0_usize;
    let mut messages_updated = 0_usize;
    let mut messages_deleted = 0_usize;
    let mut actions_upserted = 0_usize;
    let mut excluded_records = 0_usize;
    let mut windows = Vec::new();
    let mut next_seq_cache: BTreeMap<String, u32> = BTreeMap::new();
    let mut mutated_composers: BTreeSet<String> = BTreeSet::new();

    let sync_rep = sync_external_sqlite_source(
        pool,
        CURSOR_HOST,
        source_id,
        cursor_db_path,
        &opts.table_spec,
        &opts.open_config,
        |conn, changes| {
            let stats = apply_cursor_batch_on_conn(
                conn,
                source_id,
                changes,
                &mut composer_meta,
                &preexisting_sessions,
                Some(&mut mutated_composers),
                &mut next_seq_cache,
                opts,
                exclusion,
                redactor,
                now_unix,
                mode,
                budget,
                rule_version,
            )?;
            messages_upserted = messages_upserted.saturating_add(stats.messages_upserted);
            messages_updated = messages_updated.saturating_add(stats.messages_updated);
            messages_deleted = messages_deleted.saturating_add(stats.messages_deleted);
            actions_upserted = actions_upserted.saturating_add(stats.actions_upserted);
            excluded_records = excluded_records.saturating_add(stats.excluded_records);
            windows.extend(stats.windows);
            Ok(())
        },
    )?;

    if sync_rep.outcome == ExternalSyncOutcome::Completed && !mutated_composers.is_empty() {
        for cid in mutated_composers {
            let rows =
                load_composer_bubbles_short_tx(pool, cursor_db_path, &opts.open_config, &cid)?;
            if rows.is_empty() {
                continue;
            }
            let updates: Vec<ExternalRowChange> =
                rows.into_iter().map(ExternalRowChange::Update).collect();
            let stats = pool.with_writer(|w| {
                let tx = w
                    .transaction_with_behavior(TransactionBehavior::Immediate)
                    .map_err(map_tx_err)?;
                let st = apply_cursor_batch_on_conn(
                    &tx,
                    source_id,
                    &updates,
                    &mut composer_meta,
                    &preexisting_sessions,
                    None,
                    &mut next_seq_cache,
                    opts,
                    exclusion,
                    redactor,
                    now_unix,
                    mode,
                    budget,
                    rule_version,
                )?;
                tx.commit().map_err(map_tx_err)?;
                Ok(st)
            })?;
            messages_upserted = messages_upserted.saturating_add(stats.messages_upserted);
            messages_updated = messages_updated.saturating_add(stats.messages_updated);
            messages_deleted = messages_deleted.saturating_add(stats.messages_deleted);
            actions_upserted = actions_upserted.saturating_add(stats.actions_upserted);
            excluded_records = excluded_records.saturating_add(stats.excluded_records);
            windows.extend(stats.windows);
        }
    }

    Ok(CursorExperienceIngestReport {
        outcome: sync_rep.outcome,
        external_journal_mode: sync_rep.external_journal_mode,
        messages_upserted,
        messages_updated,
        messages_deleted,
        actions_upserted,
        excluded_records,
        telemetry: sync_rep.telemetry,
        windows,
    })
}

fn load_existing_cursor_sessions(
    pool: &StoragePool,
    source_id: &SourceId,
) -> Result<BTreeSet<String>, RsvuError> {
    pool.with_reader(|r| {
        let mut st = r
            .prepare("SELECT session_id FROM sessions WHERE host = ?1 AND source_id = ?2")
            .map_err(map_tx_err)?;
        let rows = st
            .query_map(params![CURSOR_HOST, source_id.as_str()], |row| {
                row.get::<_, String>(0)
            })
            .map_err(map_tx_err)?;
        let mut out = BTreeSet::new();
        for item in rows {
            out.insert(item.map_err(map_tx_err)?);
        }
        Ok(out)
    })
}

struct BatchStats {
    messages_upserted: usize,
    messages_updated: usize,
    messages_deleted: usize,
    actions_upserted: usize,
    excluded_records: usize,
    windows: Vec<WindowExtractReport>,
}

#[allow(clippy::too_many_arguments)]
fn apply_cursor_batch_on_conn(
    conn: &Connection,
    source_id: &SourceId,
    changes: &[ExternalRowChange],
    composer_meta: &mut BTreeMap<String, CursorComposerMeta>,
    preexisting_sessions: &BTreeSet<String>,
    mut mutated_composers: Option<&mut BTreeSet<String>>,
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
    let mut touched_sessions: BTreeMap<(RepoId, WorktreeId, SessionId), (TurnSeq, bool)> =
        BTreeMap::new();
    let mut deleted_count = 0_usize;
    let mut excluded_count = 0_usize;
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
                    if (is_update || preexisting_sessions.contains(&cid) || payload_opt.is_none())
                        && let Some(ref mut set) = mutated_composers
                    {
                        set.insert(cid);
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
                match stage_cursor_bubble(
                    pk,
                    &parsed,
                    meta,
                    opts,
                    exclusion,
                    redactor,
                    fallback_seq,
                )? {
                    Some((msg, acts)) => {
                        staged_msgs.push(msg);
                        staged_acts.extend(acts);
                    }
                    None => {
                        excluded_count = excluded_count.saturating_add(1);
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
                    if let Some(ref mut set) = mutated_composers {
                        set.insert(cid);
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
        windows: batch_windows,
    })
}

fn purge_deleted_bubble(
    conn: &Connection,
    source_id: &SourceId,
    sid: SessionId,
    mid: &rsvu_core::MessageId,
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
    message_id: &rsvu_core::MessageId,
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
