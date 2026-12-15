//! Atomic OpenCode SQLite WAL sync, exclusion/redaction, and sliding-window extraction (`DRS-206`).

use std::collections::BTreeMap;
use std::path::Path;

use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use serde::Serialize;

use rsvu_core::{RsvuError, RuleVersion, SourceId};
use rsvu_ingest::{
    ExclusionPolicy, OPENCODE_HOST, OpencodeIngestOptions, Redactor,
    stream_opencode_session_parts_short_tx,
};
use rsvu_storage::{
    ExternalRowChange, ExternalSyncOutcome, ExternalSyncTelemetry, SqlKeyValue, StoragePool,
    sync_external_sqlite_source,
};

use crate::model::{
    DEFAULT_RULE_VERSION_NUM, IngestExtractMode, WindowBudget, WindowExtractReport,
};
use crate::opencode_extract_batch::{OpencodeBatchStats, apply_opencode_batch_on_conn};
use crate::opencode_extract_meta::{
    is_source_db_excluded, lookup_current_session_fp, purge_excluded_opencode_source,
    stream_opencode_meta_and_queue_pending,
};
use crate::topic_merge::map_tx_err;

const RECONCILE_DELETE_BATCH: usize = 128;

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
    /// Part or source count skipped by fail-closed exclusion or unresolvable workdir checks.
    pub excluded_records: usize,
    /// Low-level WAL sync diagnostics and heap highwater telemetry.
    pub telemetry: ExternalSyncTelemetry,
    /// Per-session experience extraction and `TopicKey` merge window reports.
    pub windows: Vec<WindowExtractReport>,
}

struct ExtractCtx<'a> {
    source_id: &'a SourceId,
    opts: &'a OpencodeIngestOptions,
    exclusion: &'a ExclusionPolicy,
    redactor: &'a Redactor,
    now_unix: i64,
    mode: IngestExtractMode,
    budget: WindowBudget,
    rule_version: RuleVersion,
}

impl ExtractCtx<'_> {
    fn apply_batch(
        &self,
        conn: &Connection,
        changes: &[ExternalRowChange],
        next_seq_cache: &mut BTreeMap<String, u32>,
    ) -> Result<OpencodeBatchStats, RsvuError> {
        apply_opencode_batch_on_conn(
            conn,
            self.source_id,
            changes,
            next_seq_cache,
            self.opts,
            self.exclusion,
            self.redactor,
            self.now_unix,
            self.mode,
            self.budget,
            self.rule_version,
        )
    }
}

/// Atomically ingests and reconciles an OpenCode SQLite `part` database using bounded
/// streaming short read-only snapshots, durable `opencode_pending_sessions` scope move and
/// config/exclusion reconciliation, fail-closed redaction, and sliding-window extraction.
///
/// # Examples
///
/// ```no_run
/// use std::path::Path;
/// use rsvu_core::{RsvuError, SourceId};
/// use rsvu_experience::{
///     IngestExtractMode, WindowBudget, ingest_opencode_sqlite_and_extract,
/// };
/// use rsvu_ingest::{ExclusionPolicy, OpencodeIngestOptions, Redactor};
/// use rsvu_storage::StoragePool;
///
/// fn sync_opencode(pool: &StoragePool, ext_db: &Path) -> Result<(), RsvuError> {
///     let source_id = SourceId::parse("opencode-default")?;
///     let report = ingest_opencode_sqlite_and_extract(
///         pool,
///         ext_db,
///         &source_id,
///         &ExclusionPolicy::with_standard_defaults(),
///         &Redactor::new_default()?,
///         1_741_000_000,
///         &OpencodeIngestOptions::default(),
///         IngestExtractMode::OnlineAppend,
///         WindowBudget::default(),
///     )?;
///     let _ = (report.outcome, report.messages_upserted);
///     Ok(())
/// }
/// ```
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
    if is_source_db_excluded(opencode_db_path, exclusion) {
        let deleted = purge_excluded_opencode_source(pool, source_id)?;
        return Ok(OpencodeExperienceIngestReport {
            outcome: ExternalSyncOutcome::Completed,
            external_journal_mode: "skipped_excluded".to_owned(),
            messages_upserted: 0,
            messages_updated: 0,
            messages_deleted: deleted,
            actions_upserted: 0,
            excluded_records: 1,
            telemetry: ExternalSyncTelemetry::default(),
            windows: Vec::new(),
        });
    }

    if let Err(reason) =
        stream_opencode_meta_and_queue_pending(pool, opencode_db_path, source_id, opts, exclusion)?
    {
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

    let ctx = ExtractCtx {
        source_id,
        opts,
        exclusion,
        redactor,
        now_unix,
        mode,
        budget,
        rule_version,
    };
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
            let stats = ctx.apply_batch(conn, changes, &mut next_seq_cache)?;
            accumulate_report(&mut report, stats);
            Ok(())
        },
    )?;
    report.outcome = sync_rep.outcome;
    report.external_journal_mode = sync_rep.external_journal_mode;
    report.telemetry = sync_rep.telemetry;

    if report.outcome == ExternalSyncOutcome::Completed {
        drain_pending_sessions(
            pool,
            opencode_db_path,
            &ctx,
            &mut next_seq_cache,
            &mut report,
        )?;
    }

    Ok(report)
}

fn drain_pending_sessions(
    pool: &StoragePool,
    opencode_db_path: &Path,
    ctx: &ExtractCtx<'_>,
    next_seq_cache: &mut BTreeMap<String, u32>,
    report: &mut OpencodeExperienceIngestReport,
) -> Result<(), RsvuError> {
    while let Some(sid) = peek_next_pending_session(pool, ctx.source_id)? {
        clear_seen_parts(pool, ctx.source_id, &sid)?;
        let next_fp =
            lookup_current_session_fp(pool, ctx.source_id, &sid, ctx.opts, ctx.exclusion)?;
        let Some(fp) = next_fp else {
            reconcile_session_deletions_loop(pool, ctx, &sid, None, next_seq_cache, report)?;
            continue;
        };

        let outcome = stream_opencode_session_parts_short_tx(
            pool,
            opencode_db_path,
            &ctx.opts.open_config,
            &sid,
            |page| {
                let stats = pool.with_writer(|w| {
                    let tx = w
                        .transaction_with_behavior(TransactionBehavior::Immediate)
                        .map_err(map_tx_err)?;
                    for row in &page {
                        if let SqlKeyValue::Text(ref pid) = row.pk {
                            tx.execute(
                                "INSERT OR IGNORE INTO opencode_seen_parts (host, source_id, session_id, part_id)
                                 VALUES (?1, ?2, ?3, ?4)",
                                params![OPENCODE_HOST, ctx.source_id.as_str(), sid, pid],
                            )
                            .map_err(map_tx_err)?;
                        }
                    }
                    let st = if page.is_empty() {
                        OpencodeBatchStats::default()
                    } else {
                        let changes: Vec<ExternalRowChange> =
                            page.into_iter().map(ExternalRowChange::Update).collect();
                        ctx.apply_batch(&tx, &changes, next_seq_cache)?
                    };
                    tx.commit().map_err(map_tx_err)?;
                    Ok(st)
                })?;
                accumulate_report(report, stats);
                Ok(())
            },
        )?;

        if let ExternalSyncOutcome::Deferred(reason) = outcome {
            report.outcome = ExternalSyncOutcome::Deferred(reason);
            break;
        }
        reconcile_session_deletions_loop(pool, ctx, &sid, Some(&fp), next_seq_cache, report)?;
    }
    Ok(())
}

/// Deletes stale or unseen `messages` rows for `sid` in bounded batches, then atomically
/// updates `opencode_session_scopes`, clears `opencode_seen_parts`, and removes `sid` from
/// `opencode_pending_sessions`.
fn reconcile_session_deletions_loop(
    pool: &StoragePool,
    ctx: &ExtractCtx<'_>,
    sid: &str,
    next_fp: Option<&str>,
    next_seq_cache: &mut BTreeMap<String, u32>,
    report: &mut OpencodeExperienceIngestReport,
) -> Result<(), RsvuError> {
    let unseen_only = next_fp.is_some();
    loop {
        let (done, stats) = pool.with_writer(|w| {
            let tx = w
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(map_tx_err)?;
            let delete_ids = load_delete_batch(&tx, ctx.source_id, sid, unseen_only)?;
            if delete_ids.is_empty() {
                finish_pending_session_tx(&tx, ctx.source_id, sid, next_fp)?;
                tx.commit().map_err(map_tx_err)?;
                return Ok((true, OpencodeBatchStats::default()));
            }
            let changes: Vec<ExternalRowChange> = delete_ids
                .into_iter()
                .map(|mid| ExternalRowChange::Delete(SqlKeyValue::Text(mid)))
                .collect();
            let st = ctx.apply_batch(&tx, &changes, next_seq_cache)?;
            tx.commit().map_err(map_tx_err)?;
            Ok((false, st))
        })?;
        accumulate_report(report, stats);
        if done {
            break;
        }
    }
    Ok(())
}

fn finish_pending_session_tx(
    tx: &Connection,
    source_id: &SourceId,
    sid: &str,
    next_fp: Option<&str>,
) -> Result<(), RsvuError> {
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
        "DELETE FROM opencode_seen_parts
         WHERE host = ?1 AND source_id = ?2 AND session_id = ?3",
        params![OPENCODE_HOST, source_id.as_str(), sid],
    )
    .map_err(map_tx_err)?;
    tx.execute(
        "DELETE FROM opencode_pending_sessions
         WHERE host = ?1 AND source_id = ?2 AND session_id = ?3",
        params![OPENCODE_HOST, source_id.as_str(), sid],
    )
    .map_err(map_tx_err)?;
    Ok(())
}

fn peek_next_pending_session(
    pool: &StoragePool,
    source_id: &SourceId,
) -> Result<Option<String>, RsvuError> {
    pool.with_reader(|r| {
        r.query_row(
            "SELECT session_id FROM opencode_pending_sessions
             WHERE host = ?1 AND source_id = ?2 ORDER BY session_id ASC LIMIT 1",
            params![OPENCODE_HOST, source_id.as_str()],
            |row| row.get::<_, String>(0),
        )
        .optional()
        .map_err(map_tx_err)
    })
}

fn clear_seen_parts(pool: &StoragePool, source_id: &SourceId, sid: &str) -> Result<(), RsvuError> {
    pool.with_writer(|w| {
        w.execute(
            "DELETE FROM opencode_seen_parts
             WHERE host = ?1 AND source_id = ?2 AND session_id = ?3",
            params![OPENCODE_HOST, source_id.as_str(), sid],
        )
        .map_err(map_tx_err)?;
        Ok(())
    })
}

fn load_delete_batch(
    conn: &Connection,
    source_id: &SourceId,
    session_id: &str,
    unseen_only: bool,
) -> Result<Vec<String>, RsvuError> {
    let limit = i64::try_from(RECONCILE_DELETE_BATCH).unwrap_or(128);
    let sql = if unseen_only {
        "SELECT m.message_id FROM messages m
         WHERE m.host = ?1 AND m.source_id = ?2 AND m.session_id = ?3
           AND NOT EXISTS (
               SELECT 1 FROM opencode_seen_parts p
               WHERE p.host = m.host AND p.source_id = m.source_id
                 AND p.session_id = m.session_id AND p.part_id = m.message_id
           )
         LIMIT ?4"
    } else {
        "SELECT message_id FROM messages
         WHERE host = ?1 AND source_id = ?2 AND session_id = ?3
         LIMIT ?4"
    };
    let mut st = conn.prepare_cached(sql).map_err(map_tx_err)?;
    let rows = st
        .query_map(
            params![OPENCODE_HOST, source_id.as_str(), session_id, limit],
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
