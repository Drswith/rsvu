//! Atomic OpenCode SQLite WAL sync, exclusion/redaction, and sliding-window extraction (`DRS-206`).

use std::path::Path;

use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use serde::Serialize;

use rsvu_core::{RsvuError, RuleVersion, SessionId, SourceId};
use rsvu_ingest::{
    ExclusionPolicy, OPENCODE_HOST, OpencodeDetectedSchema, OpencodeIngestOptions,
    OpencodeSchemaVersion, OpencodeV2PageCursor, Redactor, detect_opencode_schema_short_tx,
    read_opencode_v2_next_page, stream_opencode_session_parts_for_schema_short_tx,
};
use rsvu_storage::{
    ExternalRowChange, ExternalSyncOutcome, ExternalSyncTelemetry, SqlKeyValue, StoragePool,
    sync_external_sqlite_rows_with_fingerprint, sync_external_sqlite_source,
};

use crate::model::{
    DEFAULT_RULE_VERSION_NUM, IngestExtractMode, WindowBudget, WindowExtractReport,
};
use crate::opencode_extract_batch::{OpencodeBatchStats, apply_opencode_batch_on_conn};
use crate::opencode_extract_meta::{
    SessionReconcileState, lookup_session_reconcile_state, stream_opencode_meta_and_queue_pending,
};
use crate::opencode_extract_purge::{
    StageMetaCleanupGuard, is_source_db_excluded, purge_excluded_opencode_source,
};
use crate::topic_merge::map_tx_err;

const RECONCILE_DELETE_BATCH: usize = 128;
const MAX_REPORT_WINDOWS: usize = 64;

/// Summary report produced by [`ingest_opencode_sqlite_and_extract`].
#[derive(Debug, Clone, Serialize)]
pub struct OpencodeExperienceIngestReport {
    /// Detected OpenCode SQLite schema generation (`v1` or `v2`), if probed.
    pub detected_schema: Option<OpencodeSchemaVersion>,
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
    /// Subset of `excluded_records` skipped due to missing or unresolvable workspace scope.
    #[serde(default)]
    pub unresolvable_scope_records: usize,
    /// Low-level WAL sync diagnostics and heap highwater telemetry.
    pub telemetry: ExternalSyncTelemetry,
    /// Bounded sample of per-session experience extraction and `TopicKey` merge window reports.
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
    ) -> Result<OpencodeBatchStats, RsvuError> {
        apply_opencode_batch_on_conn(
            conn,
            self.source_id,
            changes,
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

fn empty_report(
    detected_schema: Option<OpencodeSchemaVersion>,
    outcome: ExternalSyncOutcome,
    external_journal_mode: &str,
    excluded_records: usize,
) -> OpencodeExperienceIngestReport {
    OpencodeExperienceIngestReport {
        detected_schema,
        outcome,
        external_journal_mode: external_journal_mode.to_owned(),
        messages_upserted: 0,
        messages_updated: 0,
        messages_deleted: 0,
        actions_upserted: 0,
        excluded_records,
        unresolvable_scope_records: 0,
        telemetry: ExternalSyncTelemetry::default(),
        windows: Vec::new(),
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
        let mut rep = empty_report(None, ExternalSyncOutcome::Completed, "skipped_excluded", 1);
        rep.messages_deleted = deleted;
        return Ok(rep);
    }

    let schema = match detect_opencode_schema_short_tx(pool, opencode_db_path, &opts.open_config)? {
        Ok(s) => s,
        Err(reason) => {
            return Ok(empty_report(
                None,
                ExternalSyncOutcome::Deferred(reason),
                "unknown",
                0,
            ));
        }
    };

    let _stage_guard = StageMetaCleanupGuard::new(pool, source_id);

    if let Err(reason) = stream_opencode_meta_and_queue_pending(
        pool,
        opencode_db_path,
        source_id,
        opts,
        exclusion,
        &schema,
    )? {
        return Ok(empty_report(
            Some(schema.version),
            ExternalSyncOutcome::Deferred(reason),
            "unknown",
            0,
        ));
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
    let mut report = empty_report(
        Some(schema.version),
        ExternalSyncOutcome::Completed,
        "unknown",
        0,
    );

    let sync_rep = match schema.version {
        OpencodeSchemaVersion::V1 => sync_external_sqlite_source(
            pool,
            OPENCODE_HOST,
            source_id,
            opencode_db_path,
            &opts.table_spec,
            &opts.open_config,
            |conn, changes| {
                let stats = ctx.apply_batch(conn, changes)?;
                accumulate_report(&mut report, stats);
                Ok(())
            },
        )?,
        OpencodeSchemaVersion::V2 => {
            let mut v2_cursor = OpencodeV2PageCursor::new(None);
            sync_external_sqlite_rows_with_fingerprint(
                pool,
                OPENCODE_HOST,
                source_id,
                opencode_db_path,
                &opts.open_config,
                |conn, max_rows, max_bytes| {
                    read_opencode_v2_next_page(conn, &schema, &mut v2_cursor, max_rows, max_bytes)
                },
                |conn, changes| {
                    let stats = ctx.apply_batch(conn, changes)?;
                    accumulate_report(&mut report, stats);
                    Ok(())
                },
            )?
        }
    };
    report.outcome = sync_rep.outcome;
    report.external_journal_mode = sync_rep.external_journal_mode;
    report.telemetry = sync_rep.telemetry;

    if report.outcome == ExternalSyncOutcome::Completed {
        drain_pending_sessions(pool, opencode_db_path, &schema, &ctx, &mut report)?;
    }

    Ok(report)
}

fn drain_pending_sessions(
    pool: &StoragePool,
    opencode_db_path: &Path,
    schema: &OpencodeDetectedSchema,
    ctx: &ExtractCtx<'_>,
    report: &mut OpencodeExperienceIngestReport,
) -> Result<(), RsvuError> {
    while let Some(sid) = peek_next_pending_session(pool, ctx.source_id)? {
        clear_seen_parts(pool, ctx.source_id, &sid)?;
        let fp = match lookup_session_reconcile_state(
            pool,
            ctx.source_id,
            &sid,
            ctx.opts,
            ctx.exclusion,
        )? {
            SessionReconcileState::Excluded => {
                reconcile_session_deletions_loop(pool, ctx, &sid, None, report)?;
                continue;
            }
            SessionReconcileState::Active(fp) => fp,
        };

        let sess_id = SessionId::parse(&sid)?;
        let outcome = stream_opencode_session_parts_for_schema_short_tx(
            pool,
            opencode_db_path,
            &ctx.opts.open_config,
            schema,
            &sess_id,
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
                        ctx.apply_batch(&tx, &changes)?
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
        reconcile_session_deletions_loop(pool, ctx, &sid, Some(&fp), report)?;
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
            let st = ctx.apply_batch(&tx, &changes)?;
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
    let has_msgs: bool = if next_fp.is_some() {
        tx.query_row(
            "SELECT EXISTS(
                 SELECT 1 FROM messages
                 WHERE host = ?1 AND source_id = ?2 AND session_id = ?3
             )",
            params![OPENCODE_HOST, source_id.as_str(), sid],
            |r| r.get(0),
        )
        .map_err(map_tx_err)?
    } else {
        false
    };
    match next_fp {
        Some(fp) if has_msgs => {
            tx.execute(
                "INSERT INTO opencode_session_scopes (host, source_id, session_id, scope_fingerprint)
                 VALUES (?1, ?2, ?3, ?4)
                 ON CONFLICT(host, source_id, session_id) DO UPDATE SET
                     scope_fingerprint = excluded.scope_fingerprint",
                params![OPENCODE_HOST, source_id.as_str(), sid, fp],
            )
            .map_err(map_tx_err)?;
        }
        _ => {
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

fn accumulate_report(r: &mut OpencodeExperienceIngestReport, stats: OpencodeBatchStats) {
    for (dst, src) in [
        (&mut r.messages_upserted, stats.messages_upserted),
        (&mut r.messages_updated, stats.messages_updated),
        (&mut r.messages_deleted, stats.messages_deleted),
        (&mut r.actions_upserted, stats.actions_upserted),
        (&mut r.excluded_records, stats.excluded_records),
        (
            &mut r.unresolvable_scope_records,
            stats.unresolvable_scope_records,
        ),
    ] {
        *dst = dst.saturating_add(src);
    }
    let rem = MAX_REPORT_WINDOWS.saturating_sub(r.windows.len());
    r.windows.extend(stats.windows.into_iter().take(rem));
}
