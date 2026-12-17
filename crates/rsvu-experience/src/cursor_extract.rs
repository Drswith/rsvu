//! Atomic Cursor SQLite WAL sync, exclusion/redaction, and sliding-window experience extraction (`DRS-205`).

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::path::Path;

use rusqlite::{Connection, TransactionBehavior, params};
use serde::Serialize;

use rsvu_core::{RsvuError, RuleVersion, SourceId};
use rsvu_ingest::{
    CURSOR_HOST, CursorComposerMeta, CursorIngestOptions, ExclusionPolicy, Redactor,
    load_composer_bubbles_short_tx, load_cursor_composer_meta_short_tx, parse_cursor_bubble_pk,
};
use rsvu_storage::{
    ExternalRowChange, ExternalSyncOutcome, ExternalSyncTelemetry, SqlKeyValue, StoragePool,
    sync_external_sqlite_source,
};

use crate::cursor_extract_batch::{BatchStats, apply_cursor_batch_on_conn};
use crate::model::{
    DEFAULT_RULE_VERSION_NUM, IngestExtractMode, WindowBudget, WindowExtractReport,
};
use crate::topic_merge::map_tx_err;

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
    /// Subset of `excluded_records` skipped due to missing or unresolvable workspace scope.
    #[serde(default)]
    pub unresolvable_scope_records: usize,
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
    if exclusion
        .evaluate_source_identity(CURSOR_HOST, None)
        .is_some()
        || matches!(
            exclusion.evaluate(cursor_db_path, None),
            rsvu_ingest::ExclusionDecision::Excluded { .. }
        )
    {
        let deleted = crate::privacy_purge::purge_external_sessions_in_db(
            pool,
            CURSOR_HOST,
            source_id,
            None,
        )?;
        return Ok(CursorExperienceIngestReport {
            outcome: ExternalSyncOutcome::Completed,
            external_journal_mode: "excluded".to_owned(),
            messages_upserted: 0,
            messages_updated: 0,
            messages_deleted: deleted,
            actions_upserted: 0,
            excluded_records: 0,
            unresolvable_scope_records: 0,
            telemetry: ExternalSyncTelemetry::default(),
            windows: Vec::new(),
        });
    }

    let mut preexisting_sessions = load_existing_cursor_sessions(pool, source_id)?;
    let forgotten_cids: BTreeSet<String> = preexisting_sessions
        .iter()
        .filter(|cid| {
            exclusion
                .evaluate_source_identity(CURSOR_HOST, Some(cid.as_str()))
                .is_some()
        })
        .cloned()
        .collect();
    let mut pre_deleted = 0_usize;
    if !forgotten_cids.is_empty() {
        pre_deleted = crate::privacy_purge::purge_external_sessions_in_db(
            pool,
            CURSOR_HOST,
            source_id,
            Some(&forgotten_cids),
        )?;
        for cid in &forgotten_cids {
            preexisting_sessions.remove(cid);
        }
    }
    let mut composer_meta: BTreeMap<String, CursorComposerMeta> =
        match load_cursor_composer_meta_short_tx(pool, cursor_db_path, &opts.open_config)? {
            Ok(meta) => meta,
            Err(reason) => {
                return Ok(CursorExperienceIngestReport {
                    outcome: ExternalSyncOutcome::Deferred(reason),
                    external_journal_mode: "unknown".to_owned(),
                    messages_upserted: 0,
                    messages_updated: 0,
                    messages_deleted: 0,
                    actions_upserted: 0,
                    excluded_records: 0,
                    unresolvable_scope_records: 0,
                    telemetry: ExternalSyncTelemetry::default(),
                    windows: Vec::new(),
                });
            }
        };

    let mut report = CursorExperienceIngestReport {
        outcome: ExternalSyncOutcome::Completed,
        external_journal_mode: "unknown".to_owned(),
        messages_upserted: 0,
        messages_updated: 0,
        messages_deleted: pre_deleted,
        actions_upserted: 0,
        excluded_records: 0,
        unresolvable_scope_records: 0,
        telemetry: ExternalSyncTelemetry::default(),
        windows: Vec::new(),
    };
    let mut next_seq_cache: BTreeMap<String, u32> = BTreeMap::new();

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
                true,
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
        let pending = load_pending_composers(pool, source_id)?;
        for cid in pending {
            let rows = match load_composer_bubbles_short_tx(
                pool,
                cursor_db_path,
                &opts.open_config,
                &cid,
            )? {
                Ok(v) => v,
                Err(reason) => {
                    report.outcome = ExternalSyncOutcome::Deferred(reason);
                    break;
                }
            };

            let present_msg_ids: HashSet<String> = rows
                .iter()
                .filter_map(|r| match r.pk {
                    SqlKeyValue::Text(ref k) => {
                        parse_cursor_bubble_pk(k).map(|(_, m)| m.as_str().to_owned())
                    }
                    _ => None,
                })
                .collect();

            let stats = pool.with_writer(|w| {
                let tx = w
                    .transaction_with_behavior(TransactionBehavior::Immediate)
                    .map_err(map_tx_err)?;
                let mut changes: Vec<ExternalRowChange> =
                    rows.into_iter().map(ExternalRowChange::Update).collect();
                for mid in load_session_message_ids(&tx, source_id, &cid)? {
                    if !present_msg_ids.contains(&mid) {
                        changes.push(ExternalRowChange::Delete(SqlKeyValue::Text(format!(
                            "bubbleId:{cid}:{mid}"
                        ))));
                    }
                }
                let st = if changes.is_empty() {
                    BatchStats::default()
                } else {
                    apply_cursor_batch_on_conn(
                        &tx,
                        source_id,
                        &changes,
                        &mut composer_meta,
                        &preexisting_sessions,
                        false,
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
                tx.execute(
                    "DELETE FROM cursor_pending_composers
                     WHERE host = ?1 AND source_id = ?2 AND composer_id = ?3",
                    params![CURSOR_HOST, source_id.as_str(), cid],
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

fn accumulate_report(report: &mut CursorExperienceIngestReport, mut stats: BatchStats) {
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
    report.unresolvable_scope_records = report
        .unresolvable_scope_records
        .saturating_add(stats.unresolvable_scope_records);
    report.windows.append(&mut stats.windows);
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
        rows.collect::<Result<BTreeSet<_>, _>>().map_err(map_tx_err)
    })
}

fn load_pending_composers(
    pool: &StoragePool,
    source_id: &SourceId,
) -> Result<Vec<String>, RsvuError> {
    pool.with_reader(|r| {
        let mut st = r
            .prepare(
                "SELECT composer_id FROM cursor_pending_composers
                 WHERE host = ?1 AND source_id = ?2 ORDER BY composer_id ASC",
            )
            .map_err(map_tx_err)?;
        let rows = st
            .query_map(params![CURSOR_HOST, source_id.as_str()], |row| {
                row.get::<_, String>(0)
            })
            .map_err(map_tx_err)?;
        rows.collect::<Result<Vec<_>, _>>().map_err(map_tx_err)
    })
}

fn load_session_message_ids(
    conn: &Connection,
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
            params![CURSOR_HOST, source_id.as_str(), session_id],
            |row| row.get::<_, String>(0),
        )
        .map_err(map_tx_err)?;
    rows.collect::<Result<Vec<_>, _>>().map_err(map_tx_err)
}
