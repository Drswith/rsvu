//! Short-transaction read-only external WAL batch sync entrypoint and indexed watermark loop (`DRS-204`).

use std::path::Path;
use std::thread;
use std::time::Duration;

use rusqlite::{Connection, OptionalExtension, params};

use rsvu_core::{RsvuError, SourceId};

use crate::external_wal::{
    ExternalDbCursor, ExternalOpenConfig, ExternalRowChange, ExternalSqlErr, ExternalSyncOutcome,
    ExternalSyncReport, ExternalSyncTelemetry, ExternalTableSpec, SqlKeyValue,
    classify_external_sql_err, open_external_readonly,
};
use crate::external_wal_backup::{TempSnapshotGuard, create_bounded_cold_snapshot};
use crate::external_wal_pk::{
    collect_bounded_rows, commit_local_delta, record_heap_highwater, run_short_read_tx,
    sync_monotonic_pk_fingerprint,
};
use crate::ingest_store::load_source_cursor;
use crate::pool::StoragePool;

/// Synchronizes rows from an external active SQLite WAL database (or bounded cold backup fallback
/// for non-WAL hosts) using short read-only snapshots and post-commit cursor advancement.
///
/// The external connection is opened with `SQLITE_OPEN_READONLY` and `PRAGMA query_only = ON`,
/// respects the pool's reader quota (`with_external_reader_slot`), closes its external snapshot
/// *before* opening any local write transaction, and advances `source_progress.db_cursor` only
/// atomically inside the local commit.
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
    let existing_cursor = pool.with_reader(|r| load_source_cursor(r, host, source_id))?;
    let mut cursor = match existing_cursor
        .as_ref()
        .and_then(|c| c.db_cursor.as_deref())
    {
        Some(raw) => ExternalDbCursor::decode_json(raw)?,
        None => ExternalDbCursor::default(),
    };

    let mut telemetry = ExternalSyncTelemetry::default();
    let mut host_journal_mode = "unknown".to_owned();

    let outcome = pool.with_external_reader_slot(cfg.slot_acquire_timeout, |reader_cache_kib| {
        let (primary_conn, journal_mode) =
            match open_external_readonly(ext_db_path, cfg.busy_timeout_ms, reader_cache_kib) {
                Ok(pair) => pair,
                Err(reason) => return Ok(ExternalSyncOutcome::Deferred(reason)),
            };
        host_journal_mode.clone_from(&journal_mode);

        let mut _snap_guard: Option<TempSnapshotGuard> = None;
        let read_conn = if journal_mode.eq_ignore_ascii_case("wal") {
            primary_conn
        } else {
            let temp_dir = pool
                .db_path()
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or_else(|| Path::new("/tmp"));
            let (guard, restarts) = match create_bounded_cold_snapshot(
                &primary_conn,
                temp_dir,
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
            let (snap_conn, _) =
                match open_external_readonly(guard.path(), cfg.busy_timeout_ms, reader_cache_kib) {
                    Ok(pair) => pair,
                    Err(reason) => return Ok(ExternalSyncOutcome::Deferred(reason)),
                };
            _snap_guard = Some(guard);
            snap_conn
        };

        match spec {
            ExternalTableSpec::IndexedWatermark {
                table,
                seq_col,
                pk_col,
                payload_cols,
            } => sync_indexed_watermark(
                pool,
                &read_conn,
                host,
                source_id,
                ext_db_path,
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
                pool,
                &read_conn,
                host,
                source_id,
                ext_db_path,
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
    pool: &StoragePool,
    ext_conn: &Connection,
    host: &str,
    source_id: &SourceId,
    ext_db_path: &Path,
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

        let Some(last) = rows.last() else {
            break;
        };
        let mut next_cursor = cursor.clone();
        next_cursor.last_change_seq = last.change_seq.clone();
        next_cursor.last_pk = last.pk.clone();
        next_cursor.total_synced_rows = next_cursor
            .total_synced_rows
            .saturating_add(u64::try_from(rows.len()).unwrap_or(0));

        let count = rows.len();
        let changes: Vec<ExternalRowChange> =
            rows.into_iter().map(ExternalRowChange::Upsert).collect();
        commit_local_delta(
            pool,
            host,
            source_id,
            ext_db_path,
            &changes,
            &next_cursor,
            on_batch,
        )?;
        *cursor = next_cursor;
        telemetry.batches_committed = telemetry.batches_committed.saturating_add(1);
        telemetry.rows_upserted = telemetry
            .rows_upserted
            .saturating_add(u64::try_from(count).unwrap_or(0));

        if cfg.inter_batch_pause_ms > 0 {
            thread::sleep(Duration::from_millis(cfg.inter_batch_pause_ms));
        }
    }

    Ok(ExternalSyncOutcome::Completed)
}
