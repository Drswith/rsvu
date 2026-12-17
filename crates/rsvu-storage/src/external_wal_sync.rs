//! Short-transaction read-only external WAL batch sync entrypoint and indexed watermark loop (`DRS-204`).

use std::path::Path;
use std::thread;
use std::time::Duration;

use rusqlite::{Connection, OptionalExtension, params};

use rsvu_core::{RsvuError, SourceId};

use crate::external_wal::{
    ExternalDbCursor, ExternalOpenConfig, ExternalRow, ExternalRowChange, ExternalSqlErr,
    ExternalSyncDeferReason, ExternalSyncOutcome, ExternalSyncReport, ExternalSyncTelemetry,
    ExternalTableSpec, SqlKeyValue, classify_external_sql_err, validate_sql_ident,
};
use crate::external_wal_pk::{sync_monotonic_pk_fingerprint, sync_pk_fingerprint_paged};
use crate::external_wal_tx::{
    SyncTargetCtx, collect_bounded_rows, commit_local_delta_with_state, open_wal_or_cold_snapshot,
    record_heap_highwater, run_short_read_tx,
};
use crate::ingest_store::load_source_cursor;
use crate::pool::StoragePool;

/// Synchronizes rows from an external active SQLite WAL database (or bounded in-memory cold
/// backup fallback for non-WAL hosts) using short read-only snapshots and post-commit cursor advancement.
pub fn sync_external_sqlite_source<F>(
    pool: &StoragePool,
    host: &str,
    source_id: &SourceId,
    ext_db_path: &Path,
    spec: &ExternalTableSpec,
    cfg: &ExternalOpenConfig,
    mut on_batch: F,
) -> Result<ExternalSyncReport, RsvuError>
where
    F: FnMut(&Connection, &[ExternalRowChange]) -> Result<(), RsvuError>,
{
    spec.validate()?;
    run_external_sync_session(
        pool,
        host,
        source_id,
        ext_db_path,
        cfg,
        |ctx, read_conn, cursor, telemetry| match spec {
            ExternalTableSpec::IndexedWatermark {
                table,
                seq_col,
                pk_col,
                payload_cols,
            } => sync_indexed_watermark(
                ctx,
                read_conn,
                table,
                seq_col,
                pk_col,
                payload_cols,
                cfg,
                cursor,
                telemetry,
                &mut on_batch,
            ),
            ExternalTableSpec::MonotonicPkWithFingerprint {
                table,
                pk_col,
                payload_cols,
            } => sync_monotonic_pk_fingerprint(
                ctx,
                read_conn,
                table,
                pk_col,
                payload_cols,
                cfg,
                cursor,
                telemetry,
                &mut on_batch,
            ),
        },
    )
}

/// Synchronizes rows from an external SQLite database using a caller-supplied short-tx page
/// producer `next_page(conn, max_rows, max_bytes)` and generation-epoch PK fingerprint tracking.
pub fn sync_external_sqlite_rows_with_fingerprint<P, F>(
    pool: &StoragePool,
    host: &str,
    source_id: &SourceId,
    ext_db_path: &Path,
    cfg: &ExternalOpenConfig,
    mut next_page: P,
    mut on_batch: F,
) -> Result<ExternalSyncReport, RsvuError>
where
    P: FnMut(&Connection, usize, usize) -> Result<Option<Vec<ExternalRow>>, ExternalSqlErr>,
    F: FnMut(&Connection, &[ExternalRowChange]) -> Result<(), RsvuError>,
{
    run_external_sync_session(
        pool,
        host,
        source_id,
        ext_db_path,
        cfg,
        |ctx, read_conn, cursor, telemetry| {
            sync_pk_fingerprint_paged(
                ctx,
                read_conn,
                cfg,
                cursor,
                telemetry,
                &mut next_page,
                &mut on_batch,
            )
        },
    )
}

fn run_external_sync_session<R>(
    pool: &StoragePool,
    host: &str,
    source_id: &SourceId,
    ext_db_path: &Path,
    cfg: &ExternalOpenConfig,
    run: R,
) -> Result<ExternalSyncReport, RsvuError>
where
    R: FnOnce(
        &SyncTargetCtx<'_>,
        &Connection,
        &mut ExternalDbCursor,
        &mut ExternalSyncTelemetry,
    ) -> Result<ExternalSyncOutcome, RsvuError>,
{
    let existing_cursor = match pool.with_reader_timeout(cfg.slot_acquire_timeout, |r| {
        load_source_cursor(r, host, source_id)
    }) {
        Ok(c) => c,
        Err(RsvuError::SqliteBusy) => {
            return Ok(ExternalSyncReport {
                external_journal_mode: "unknown".to_owned(),
                outcome: ExternalSyncOutcome::Deferred(ExternalSyncDeferReason::Busy),
                telemetry: ExternalSyncTelemetry::default(),
            });
        }
        Err(e) => return Err(e),
    };
    let mut cursor = match existing_cursor
        .as_ref()
        .and_then(|c| c.db_cursor.as_deref())
    {
        Some(raw) => ExternalDbCursor::decode_json(raw)?,
        None => ExternalDbCursor::default(),
    };

    let mut telemetry = ExternalSyncTelemetry::default();
    let mut host_journal_mode = "unknown".to_owned();
    let ctx = SyncTargetCtx {
        pool,
        host,
        source_id,
        ext_db_path,
        timeout: cfg.slot_acquire_timeout,
    };

    let outcome = pool.with_external_reader_slot(cfg.slot_acquire_timeout, |reader_cache_kib| {
        let opened = match open_wal_or_cold_snapshot(ext_db_path, cfg, reader_cache_kib) {
            Ok(v) => v,
            Err(reason) => return Ok(ExternalSyncOutcome::Deferred(reason)),
        };
        host_journal_mode = opened.journal_mode;
        if opened.used_backup_fallback {
            telemetry.used_backup_fallback = true;
            telemetry.backup_restarts = opened.backup_restarts;
            cursor.fallback_snapshot_count = cursor.fallback_snapshot_count.saturating_add(1);
        }
        run(&ctx, &opened.conn, &mut cursor, &mut telemetry)
    })?;

    record_heap_highwater(&mut telemetry);
    Ok(ExternalSyncReport {
        external_journal_mode: host_journal_mode,
        outcome,
        telemetry,
    })
}

#[allow(clippy::too_many_arguments)]
fn sync_indexed_watermark<F>(
    ctx: &SyncTargetCtx<'_>,
    ext_conn: &Connection,
    table: &str,
    seq_col: &str,
    pk_col: &str,
    payload_cols: &[String],
    cfg: &ExternalOpenConfig,
    cursor: &mut ExternalDbCursor,
    telemetry: &mut ExternalSyncTelemetry,
    on_batch: &mut F,
) -> Result<ExternalSyncOutcome, RsvuError>
where
    F: FnMut(&Connection, &[ExternalRowChange]) -> Result<(), RsvuError>,
{
    let hw_sql = format!(
        "SELECT {seq_col}, {pk_col} FROM {table} ORDER BY {seq_col} DESC, {pk_col} DESC LIMIT 1"
    );
    let hw: Option<(SqlKeyValue, SqlKeyValue)> = match run_short_read_tx(ext_conn, telemetry, |c| {
        c.query_row(&hw_sql, [], |r| {
            Ok((
                SqlKeyValue::from_value_ref(r.get_ref(0)?),
                SqlKeyValue::from_value_ref(r.get_ref(1)?),
            ))
        })
        .optional()
        .map_err(classify_external_sql_err)
        .and_then(|opt| match opt {
            None => Ok(None),
            Some((s, p)) => Ok(Some((
                s.map_err(ExternalSqlErr::Fatal)?,
                p.map_err(ExternalSqlErr::Fatal)?,
            ))),
        })
    }) {
        Ok(v) => v,
        Err(ExternalSqlErr::Defer(reason)) => return Ok(ExternalSyncOutcome::Deferred(reason)),
        Err(ExternalSqlErr::Fatal(e)) => return Err(e),
    };

    let Some((hw_seq, hw_pk)) = hw else {
        return Ok(ExternalSyncOutcome::Completed);
    };
    if cursor.last_change_seq != SqlKeyValue::None
        && (&cursor.last_change_seq, &cursor.last_pk) >= (&hw_seq, &hw_pk)
    {
        return Ok(ExternalSyncOutcome::Completed);
    }

    let select_cols = payload_cols.join(", ");
    let batch_limit = i64::try_from(cfg.max_batch_rows.max(1)).unwrap_or(i64::MAX);
    let initial_sql = format!(
        "SELECT {seq_col}, {pk_col}, {select_cols} FROM {table}
         WHERE ({seq_col} < ?1) OR ({seq_col} = ?1 AND {pk_col} <= ?2)
         ORDER BY {seq_col} ASC, {pk_col} ASC LIMIT ?3"
    );
    let resume_sql = format!(
        "SELECT {seq_col}, {pk_col}, {select_cols} FROM {table}
         WHERE (({seq_col} > ?1) OR ({seq_col} = ?1 AND {pk_col} > ?2))
           AND (({seq_col} < ?3) OR ({seq_col} = ?3 AND {pk_col} <= ?4))
         ORDER BY {seq_col} ASC, {pk_col} ASC LIMIT ?5"
    );

    loop {
        if cursor.last_change_seq != SqlKeyValue::None
            && (&cursor.last_change_seq, &cursor.last_pk) >= (&hw_seq, &hw_pk)
        {
            break;
        }
        let rows = match run_short_read_tx(ext_conn, telemetry, |c| {
            let mut st = if cursor.last_change_seq == SqlKeyValue::None {
                c.prepare(&initial_sql).map_err(classify_external_sql_err)?
            } else {
                c.prepare(&resume_sql).map_err(classify_external_sql_err)?
            };
            let mut q = if cursor.last_change_seq == SqlKeyValue::None {
                st.query(params![&hw_seq, &hw_pk, batch_limit])
            } else {
                st.query(params![
                    &cursor.last_change_seq,
                    &cursor.last_pk,
                    &hw_seq,
                    &hw_pk,
                    batch_limit
                ])
            }
            .map_err(classify_external_sql_err)?;
            collect_bounded_rows(&mut q, payload_cols.len(), true, cfg.max_batch_bytes)
        }) {
            Ok(v) => v,
            Err(ExternalSqlErr::Defer(reason)) => return Ok(ExternalSyncOutcome::Deferred(reason)),
            Err(ExternalSqlErr::Fatal(e)) => return Err(e),
        };
        if rows.is_empty() {
            break;
        }

        commit_indexed_batch_with_nomem_shrink(ctx, &rows, cursor, telemetry, on_batch)?;

        if cfg.inter_batch_pause_ms > 0 {
            thread::sleep(Duration::from_millis(cfg.inter_batch_pause_ms));
        }
    }

    Ok(ExternalSyncOutcome::Completed)
}

/// Query specification for reading a half-open primary-key range `[lower_inclusive, upper_exclusive)`.
#[derive(Debug, Clone, Copy)]
pub struct ExternalKvPrefixQuery<'a> {
    /// Target table name in the external SQLite database.
    pub table: &'a str,
    /// Primary key column name (compared lexicographically).
    pub pk_col: &'a str,
    /// Value payload column name.
    pub val_col: &'a str,
    /// Inclusive lower bound on `pk_col`.
    pub lower_inclusive: &'a str,
    /// Exclusive upper bound on `pk_col`.
    pub upper_exclusive: &'a str,
}

/// Reads all rows matching `query`'s half-open key range `[lower_inclusive, upper_exclusive)`
/// from an external SQLite database using bounded short read-only transactions (with bounded cold
/// backup fallback for non-WAL hosts), returning `Ok(Err(reason))` if external locks or budgets defer.
pub fn read_external_kv_prefix_rows(
    pool: &StoragePool,
    ext_db_path: &Path,
    query: &ExternalKvPrefixQuery<'_>,
    cfg: &ExternalOpenConfig,
) -> Result<Result<Vec<ExternalRow>, ExternalSyncDeferReason>, RsvuError> {
    validate_sql_ident("table", query.table)?;
    validate_sql_ident("pk_col", query.pk_col)?;
    validate_sql_ident("val_col", query.val_col)?;

    let mut telemetry = ExternalSyncTelemetry::default();
    let res = pool.with_external_reader_slot(cfg.slot_acquire_timeout, |reader_cache_kib| {
        let opened = match open_wal_or_cold_snapshot(ext_db_path, cfg, reader_cache_kib) {
            Ok(v) => v,
            Err(reason) => return Ok(Err(reason)),
        };
        let read_conn = opened.conn;

        let table_exists = match read_conn.query_row(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?1",
            params![query.table],
            |r| r.get::<_, i64>(0),
        ) {
            Ok(_) => true,
            Err(rusqlite::Error::QueryReturnedNoRows) => false,
            Err(e) => match classify_external_sql_err(e) {
                ExternalSqlErr::Defer(reason) => return Ok(Err(reason)),
                ExternalSqlErr::Fatal(err) => return Err(err),
            },
        };
        if !table_exists {
            return Ok(Ok(Vec::new()));
        }

        let batch_limit = i64::try_from(cfg.max_batch_rows.max(1)).unwrap_or(i64::MAX);
        let init_sql = format!(
            "SELECT {pk}, {val} FROM {tbl}
             WHERE {pk} >= ?1 AND {pk} < ?2 ORDER BY {pk} ASC LIMIT ?3",
            pk = query.pk_col,
            val = query.val_col,
            tbl = query.table
        );
        let next_sql = format!(
            "SELECT {pk}, {val} FROM {tbl}
             WHERE {pk} > ?1 AND {pk} < ?2 ORDER BY {pk} ASC LIMIT ?3",
            pk = query.pk_col,
            val = query.val_col,
            tbl = query.table
        );

        let mut after_pk: Option<String> = None;
        let mut out = Vec::new();
        loop {
            let page = match run_short_read_tx(&read_conn, &mut telemetry, |c| {
                let mut st = if after_pk.is_none() {
                    c.prepare(&init_sql).map_err(classify_external_sql_err)?
                } else {
                    c.prepare(&next_sql).map_err(classify_external_sql_err)?
                };
                let bound_low = after_pk.as_deref().unwrap_or(query.lower_inclusive);
                let mut q = st
                    .query(params![bound_low, query.upper_exclusive, batch_limit])
                    .map_err(classify_external_sql_err)?;
                collect_bounded_rows(&mut q, 1, false, cfg.max_batch_bytes)
            }) {
                Ok(v) => v,
                Err(ExternalSqlErr::Defer(reason)) => return Ok(Err(reason)),
                Err(ExternalSqlErr::Fatal(e)) => return Err(e),
            };
            let Some(last) = page.last() else {
                break;
            };
            after_pk = Some(last.pk.display_key());
            out.extend(page);
        }
        Ok(Ok(out))
    });
    match res {
        Ok(inner) => Ok(inner),
        Err(RsvuError::SqliteBusy) => Ok(Err(ExternalSyncDeferReason::Busy)),
        Err(e) => Err(e),
    }
}

fn commit_indexed_batch_with_nomem_shrink<F>(
    ctx: &SyncTargetCtx<'_>,
    rows: &[ExternalRow],
    cursor: &mut ExternalDbCursor,
    telemetry: &mut ExternalSyncTelemetry,
    on_batch: &mut F,
) -> Result<(), RsvuError>
where
    F: FnMut(&Connection, &[ExternalRowChange]) -> Result<(), RsvuError>,
{
    let mut offset = 0_usize;
    let mut chunk_len = rows.len().max(1);
    while offset < rows.len() {
        let end = (offset + chunk_len).min(rows.len());
        let slice = &rows[offset..end];
        let Some(last) = slice.last() else {
            break;
        };
        let mut next_cursor = cursor.clone();
        next_cursor.last_change_seq = last.change_seq.clone();
        next_cursor.last_pk = last.pk.clone();
        next_cursor.total_synced_rows = next_cursor
            .total_synced_rows
            .saturating_add(u64::try_from(slice.len()).unwrap_or(0));

        let changes: Vec<ExternalRowChange> = slice
            .iter()
            .cloned()
            .map(ExternalRowChange::Upsert)
            .collect();
        match commit_local_delta_with_state(ctx, &changes, &next_cursor, on_batch, |_, _| Ok(())) {
            Ok(()) => {
                *cursor = next_cursor;
                telemetry.batches_committed = telemetry.batches_committed.saturating_add(1);
                telemetry.rows_upserted = telemetry
                    .rows_upserted
                    .saturating_add(u64::try_from(slice.len()).unwrap_or(0));
                offset = end;
            }
            Err(RsvuError::SqliteNoMem { .. }) if slice.len() > 1 => {
                chunk_len = (slice.len() / 2).max(1);
            }
            Err(err) => return Err(err),
        }
    }
    Ok(())
}
