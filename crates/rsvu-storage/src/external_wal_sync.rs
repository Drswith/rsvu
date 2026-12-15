//! Short-transaction read-only external WAL batch sync entrypoint and indexed watermark loop (`DRS-204`).

use std::path::Path;
use std::thread;
use std::time::Duration;

use rusqlite::{Connection, OptionalExtension, params};

use rsvu_core::{RsvuError, SourceId};

use crate::external_wal::{
    ExternalDbCursor, ExternalOpenConfig, ExternalRow, ExternalRowChange, ExternalSqlErr,
    ExternalSyncDeferReason, ExternalSyncOutcome, ExternalSyncReport, ExternalSyncTelemetry,
    ExternalTableSpec, SqlKeyValue, classify_external_sql_err, open_external_readonly,
};
use crate::external_wal_backup::create_bounded_cold_snapshot;
use crate::external_wal_pk::sync_monotonic_pk_fingerprint;
use crate::external_wal_tx::{
    SyncTargetCtx, collect_bounded_rows, commit_local_delta_with_state, record_heap_highwater,
    run_short_read_tx,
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
        let (primary_conn, journal_mode) =
            match open_external_readonly(ext_db_path, cfg.busy_timeout_ms, reader_cache_kib) {
                Ok(pair) => pair,
                Err(reason) => return Ok(ExternalSyncOutcome::Deferred(reason)),
            };
        host_journal_mode.clone_from(&journal_mode);

        let read_conn = if journal_mode.eq_ignore_ascii_case("wal") {
            primary_conn
        } else {
            let (mem_snap, restarts) = match create_bounded_cold_snapshot(
                &primary_conn,
                reader_cache_kib,
                &cfg.backup_policy,
            ) {
                Ok(res) => res,
                Err(reason) => return Ok(ExternalSyncOutcome::Deferred(reason)),
            };
            drop(primary_conn);
            telemetry.used_backup_fallback = true;
            telemetry.backup_restarts = restarts;
            cursor.fallback_snapshot_count = cursor.fallback_snapshot_count.saturating_add(1);
            mem_snap
        };

        match spec {
            ExternalTableSpec::IndexedWatermark {
                table,
                seq_col,
                pk_col,
                payload_cols,
            } => sync_indexed_watermark(
                &ctx,
                &read_conn,
                table,
                seq_col,
                pk_col,
                payload_cols,
                cfg,
                &mut cursor,
                &mut telemetry,
                &mut on_batch,
            ),
            ExternalTableSpec::MonotonicPkWithFingerprint {
                table,
                pk_col,
                payload_cols,
            } => sync_monotonic_pk_fingerprint(
                &ctx,
                &read_conn,
                table,
                pk_col,
                payload_cols,
                cfg,
                &mut cursor,
                &mut telemetry,
                &mut on_batch,
            ),
        }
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
