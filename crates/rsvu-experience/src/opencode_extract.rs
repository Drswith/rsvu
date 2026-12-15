//! Atomic OpenCode SQLite WAL sync, exclusion/redaction, and sliding-window extraction (`DRS-206`).

use std::collections::{BTreeMap, HashSet};
use std::path::Path;

use rusqlite::{TransactionBehavior, params};
use serde::Serialize;

use rsvu_core::{RsvuError, RuleVersion, SourceId, sha256_parts};
use rsvu_ingest::{
    ExclusionPolicy, OPENCODE_HOST, OpencodeIngestOptions, OpencodeMetaSnapshot, Redactor,
    load_opencode_meta_short_tx, load_opencode_session_parts_short_tx,
};
use rsvu_storage::{
    ExternalRowChange, ExternalSyncOutcome, ExternalSyncTelemetry, SqlKeyValue, StoragePool,
    sync_external_sqlite_source,
};

use crate::model::{
    DEFAULT_RULE_VERSION_NUM, IngestExtractMode, WindowBudget, WindowExtractReport,
};
use crate::opencode_extract_batch::{OpencodeBatchStats, apply_opencode_batch_on_conn};
use crate::topic_merge::map_tx_err;

/// Summary report produced by [`ingest_opencode_sqlite_and_extract`].
#[derive(Debug, Clone, Serialize)]
pub struct OpencodeExperienceIngestReport {
    /// Sync pass outcome (`Completed` or `Deferred`).
    pub outcome: ExternalSyncOutcome,
    /// Detected journal mode of the external OpenCode SQLite DB (`"wal"`, `"delete"`, ...).
    pub external_journal_mode: String,
    /// Newly inserted message count.
    pub messages_upserted: usize,
    /// Existing message count updated in place.
    pub messages_updated: usize,
    /// Deleted message count reconciled from source deletions, scope moves, or exclusions.
    pub messages_deleted: usize,
    /// Inserted or updated coding action count.
    pub actions_upserted: usize,
    /// Part count skipped by fail-closed exclusion or unresolvable workdir checks.
    pub excluded_records: usize,
    /// Low-level WAL sync diagnostics and heap highwater telemetry.
    pub telemetry: ExternalSyncTelemetry,
    /// Per-session experience extraction and `TopicKey` merge window reports.
    pub windows: Vec<WindowExtractReport>,
}

/// Atomically ingests and reconciles an OpenCode SQLite `part` database using bounded
/// short read-only snapshots, durable `opencode_pending_sessions` scope move reconciliation,
/// fail-closed exclusion/redaction, and sliding-window extraction.
#[allow(clippy::too_many_arguments)]
pub fn ingest_opencode_sqlite_and_extract(
    pool: &StoragePool,
    opencode_db_path: &Path,
    source_id: &SourceId,
    exclusion: &ExclusionPolicy,
    redactor: &Redactor,
    now_unix: i64,
    opts: &OpencodeIngestOptions,
    mode: IngestExtractMode,
    budget: WindowBudget,
) -> Result<OpencodeExperienceIngestReport, RsvuError> {
    let rule_version = RuleVersion::new(DEFAULT_RULE_VERSION_NUM)?;
    let meta = match load_opencode_meta_short_tx(pool, opencode_db_path, &opts.open_config)? {
        Ok(snap) => snap,
        Err(reason) => {
            return Ok(OpencodeExperienceIngestReport {
                outcome: ExternalSyncOutcome::Deferred(reason),
                external_journal_mode: "unknown".to_owned(),
                messages_upserted: 0,
                messages_updated: 0,
                messages_deleted: 0,
                actions_upserted: 0,
                excluded_records: 0,
                telemetry: ExternalSyncTelemetry::default(),
                windows: Vec::new(),
            });
        }
    };

    let desired_fps = compute_session_scope_fingerprints(&meta);
    queue_scope_changes_atomic(pool, source_id, &desired_fps)?;

    let mut report = OpencodeExperienceIngestReport {
        outcome: ExternalSyncOutcome::Completed,
        external_journal_mode: "unknown".to_owned(),
        messages_upserted: 0,
        messages_updated: 0,
        messages_deleted: 0,
        actions_upserted: 0,
        excluded_records: 0,
        telemetry: ExternalSyncTelemetry::default(),
        windows: Vec::new(),
    };
    let mut next_seq_cache: BTreeMap<String, u32> = BTreeMap::new();

    let sync_rep = sync_external_sqlite_source(
        pool,
        OPENCODE_HOST,
        source_id,
        opencode_db_path,
        &opts.table_spec,
        &opts.open_config,
        |conn, changes| {
            let stats = apply_opencode_batch_on_conn(
                conn,
                source_id,
                changes,
                &meta,
                &mut next_seq_cache,
                opts,
                exclusion,
                redactor,
                now_unix,
                mode,
                budget,
                rule_version,
            )?;
            accumulate_report(&mut report, stats);
            Ok(())
        },
    )?;
    report.outcome = sync_rep.outcome;
    report.external_journal_mode = sync_rep.external_journal_mode;
    report.telemetry = sync_rep.telemetry;

    if report.outcome == ExternalSyncOutcome::Completed {
        let pending = load_pending_sessions(pool, source_id)?;
        for sid in pending {
            let rows = match load_opencode_session_parts_short_tx(
                pool,
                opencode_db_path,
                &opts.open_config,
                &sid,
            )? {
                Ok(v) => v,
                Err(reason) => {
                    report.outcome = ExternalSyncOutcome::Deferred(reason);
                    break;
                }
            };

            let present_part_ids: HashSet<String> = rows
                .iter()
                .filter_map(|r| match r.pk {
                    SqlKeyValue::Text(ref k) => Some(k.clone()),
                    _ => None,
                })
                .collect();

            let next_fp = desired_fps.get(&sid).cloned();
            let stats = pool.with_writer(|w| {
                let tx = w
                    .transaction_with_behavior(TransactionBehavior::Immediate)
                    .map_err(map_tx_err)?;
                let changes: Vec<ExternalRowChange> = if next_fp.is_none() {
                    load_session_part_ids(&tx, source_id, &sid)?
                        .into_iter()
                        .map(|mid| ExternalRowChange::Delete(SqlKeyValue::Text(mid)))
                        .collect()
                } else {
                    let mut out: Vec<ExternalRowChange> =
                        rows.into_iter().map(ExternalRowChange::Update).collect();
                    for mid in load_session_part_ids(&tx, source_id, &sid)? {
                        if !present_part_ids.contains(&mid) {
                            out.push(ExternalRowChange::Delete(SqlKeyValue::Text(mid)));
                        }
                    }
                    out
                };
                let st = if changes.is_empty() {
                    OpencodeBatchStats::default()
                } else {
                    apply_opencode_batch_on_conn(
                        &tx,
                        source_id,
                        &changes,
                        &meta,
                        &mut next_seq_cache,
                        opts,
                        exclusion,
                        redactor,
                        now_unix,
                        mode,
                        budget,
                        rule_version,
                    )?
                };
                match next_fp {
                    Some(fp) => {
                        tx.execute(
                            "INSERT INTO opencode_session_scopes (host, source_id, session_id, scope_fingerprint)
                             VALUES (?1, ?2, ?3, ?4)
                             ON CONFLICT(host, source_id, session_id) DO UPDATE SET
                                 scope_fingerprint = excluded.scope_fingerprint",
                            params![OPENCODE_HOST, source_id.as_str(), sid, fp],
                        )
                        .map_err(map_tx_err)?;
                    }
                    None => {
                        tx.execute(
                            "DELETE FROM opencode_session_scopes
                             WHERE host = ?1 AND source_id = ?2 AND session_id = ?3",
                            params![OPENCODE_HOST, source_id.as_str(), sid],
                        )
                        .map_err(map_tx_err)?;
                    }
                }
                tx.execute(
                    "DELETE FROM opencode_pending_sessions
                     WHERE host = ?1 AND source_id = ?2 AND session_id = ?3",
                    params![OPENCODE_HOST, source_id.as_str(), sid],
                )
                .map_err(map_tx_err)?;
                tx.commit().map_err(map_tx_err)?;
                Ok(st)
            })?;
            accumulate_report(&mut report, stats);
        }
    }

    Ok(report)
}

fn compute_session_scope_fingerprints(meta: &OpencodeMetaSnapshot) -> BTreeMap<String, String> {
    let mut by_sess_msgs: BTreeMap<&str, Vec<(&str, &str, String)>> = BTreeMap::new();
    for msg in meta.messages.values() {
        let dir = msg
            .workdir
            .as_ref()
            .map(|p| p.to_string_lossy().into_owned())
            .unwrap_or_default();
        by_sess_msgs
            .entry(msg.session_id.as_str())
            .or_default()
            .push((msg.message_id.as_str(), msg.role.as_str(), dir));
    }

    let mut out = BTreeMap::new();
    for sid in meta.sessions.keys() {
        let eff_dir = meta
            .effective_session_workdir(sid)
            .map(|p| p.to_string_lossy().into_owned())
            .unwrap_or_default();
        let mut msg_lines = String::new();
        if let Some(entries) = by_sess_msgs.get_mut(sid.as_str()) {
            entries.sort_by(|a, b| a.0.cmp(b.0));
            for (mid, role, dir) in entries.iter() {
                msg_lines.push_str(mid);
                msg_lines.push('\x1f');
                msg_lines.push_str(role);
                msg_lines.push('\x1f');
                msg_lines.push_str(dir);
                msg_lines.push('\n');
            }
        }
        let fp = sha256_parts(&[sid.as_bytes(), eff_dir.as_bytes(), msg_lines.as_bytes()]);
        out.insert(sid.clone(), fp);
    }
    out
}

fn queue_scope_changes_atomic(
    pool: &StoragePool,
    source_id: &SourceId,
    desired_fps: &BTreeMap<String, String>,
) -> Result<(), RsvuError> {
    pool.with_writer(|w| {
        let tx = w
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(map_tx_err)?;
        let stored = {
            let mut st = tx
                .prepare(
                    "SELECT session_id, scope_fingerprint FROM opencode_session_scopes
                     WHERE host = ?1 AND source_id = ?2",
                )
                .map_err(map_tx_err)?;
            let rows = st
                .query_map(params![OPENCODE_HOST, source_id.as_str()], |r| {
                    Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
                })
                .map_err(map_tx_err)?;
            rows.collect::<Result<BTreeMap<_, _>, _>>()
                .map_err(map_tx_err)?
        };

        let has_existing_pk_state: bool = tx
            .query_row(
                "SELECT EXISTS(
                     SELECT 1 FROM external_pk_state WHERE host = ?1 AND source_id = ?2
                 )",
                params![OPENCODE_HOST, source_id.as_str()],
                |r| r.get(0),
            )
            .map_err(map_tx_err)?;

        for (sid, old_fp) in &stored {
            if desired_fps.get(sid) != Some(old_fp) {
                tx.execute(
                    "INSERT OR IGNORE INTO opencode_pending_sessions (host, source_id, session_id)
                     VALUES (?1, ?2, ?3)",
                    params![OPENCODE_HOST, source_id.as_str(), sid],
                )
                .map_err(map_tx_err)?;
            }
        }
        for (sid, new_fp) in desired_fps {
            if !stored.contains_key(sid) {
                tx.execute(
                    "INSERT OR IGNORE INTO opencode_session_scopes (host, source_id, session_id, scope_fingerprint)
                     VALUES (?1, ?2, ?3, ?4)",
                    params![OPENCODE_HOST, source_id.as_str(), sid, new_fp],
                )
                .map_err(map_tx_err)?;
                if has_existing_pk_state {
                    tx.execute(
                        "INSERT OR IGNORE INTO opencode_pending_sessions (host, source_id, session_id)
                         VALUES (?1, ?2, ?3)",
                        params![OPENCODE_HOST, source_id.as_str(), sid],
                    )
                    .map_err(map_tx_err)?;
                }
            }
        }
        tx.commit().map_err(map_tx_err)?;
        Ok(())
    })
}

fn load_pending_sessions(
    pool: &StoragePool,
    source_id: &SourceId,
) -> Result<Vec<String>, RsvuError> {
    pool.with_reader(|r| {
        let mut st = r
            .prepare(
                "SELECT session_id FROM opencode_pending_sessions
                 WHERE host = ?1 AND source_id = ?2 ORDER BY session_id ASC",
            )
            .map_err(map_tx_err)?;
        let rows = st
            .query_map(params![OPENCODE_HOST, source_id.as_str()], |row| {
                row.get::<_, String>(0)
            })
            .map_err(map_tx_err)?;
        rows.collect::<Result<Vec<_>, _>>().map_err(map_tx_err)
    })
}

fn load_session_part_ids(
    conn: &rusqlite::Connection,
    source_id: &SourceId,
    session_id: &str,
) -> Result<Vec<String>, RsvuError> {
    let mut st = conn
        .prepare(
            "SELECT message_id FROM messages
             WHERE host = ?1 AND source_id = ?2 AND session_id = ?3",
        )
        .map_err(map_tx_err)?;
    let rows = st
        .query_map(
            params![OPENCODE_HOST, source_id.as_str(), session_id],
            |row| row.get::<_, String>(0),
        )
        .map_err(map_tx_err)?;
    rows.collect::<Result<Vec<_>, _>>().map_err(map_tx_err)
}

fn accumulate_report(report: &mut OpencodeExperienceIngestReport, mut stats: OpencodeBatchStats) {
    report.messages_upserted = report
        .messages_upserted
        .saturating_add(stats.messages_upserted);
    report.messages_updated = report
        .messages_updated
        .saturating_add(stats.messages_updated);
    report.messages_deleted = report
        .messages_deleted
        .saturating_add(stats.messages_deleted);
    report.actions_upserted = report
        .actions_upserted
        .saturating_add(stats.actions_upserted);
    report.excluded_records = report
        .excluded_records
        .saturating_add(stats.excluded_records);
    report.windows.append(&mut stats.windows);
}
