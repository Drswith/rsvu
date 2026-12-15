//! Streaming bounded-page short read-only table reader for external SQLite hosts (`DRS-206`).

use std::path::Path;

use rusqlite::params;

use rsvu_core::RsvuError;

use crate::external_wal::{
    ExternalOpenConfig, ExternalRow, ExternalSqlErr, ExternalSyncDeferReason, ExternalSyncOutcome,
    ExternalSyncTelemetry, SqlKeyValue, classify_external_sql_err, open_external_readonly,
    validate_sql_ident,
};
use crate::external_wal_backup::create_bounded_cold_snapshot;
use crate::external_wal_tx::{collect_bounded_rows, run_short_read_tx};
use crate::pool::StoragePool;

/// Query specification for streaming paginated read-only inspection of an external SQLite table.
#[derive(Debug, Clone, Copy)]
pub struct ExternalTableReadQuery<'a> {
    /// Target table name in the external SQLite database.
    pub table: &'a str,
    /// Primary key column name (ordered ascending across pages).
    pub pk_col: &'a str,
    /// Payload columns decoded into [`ExternalRow::fields`] in the same order.
    pub payload_cols: &'a [&'a str],
    /// Optional exact equality filter `(column_name, value)` applied in `WHERE`.
    pub eq_filter: Option<(&'a str, &'a str)>,
}

/// Streams bounded pages of rows from `query.table` using short read-only transactions
/// (with bounded cold-snapshot fallback for non-WAL hosts), invoking `on_page` incrementally
/// without accumulating the full table in memory.
///
/// # Examples
/// ```no_run
/// use std::path::Path;
/// use rsvu_storage::{
///     ExternalOpenConfig, ExternalTableReadQuery, MemoryBudget, StoragePool,
///     stream_external_table_pages,
/// };
/// # fn run() -> Result<(), rsvu_core::RsvuError> {
/// let pool = StoragePool::open(Path::new("/tmp/local.db"), MemoryBudget::default())?;
/// let query = ExternalTableReadQuery {
///     table: "session",
///     pk_col: "id",
///     payload_cols: &["directory"],
///     eq_filter: None,
/// };
/// let _outcome = stream_external_table_pages(
///     &pool,
///     Path::new("/tmp/opencode.db"),
///     &query,
///     &ExternalOpenConfig::default(),
///     |page| {
///         let _ = page.len();
///         Ok(())
///     },
/// )?;
/// # Ok(())
/// # }
/// ```
pub fn stream_external_table_pages<F>(
    pool: &StoragePool,
    ext_db_path: &Path,
    query: &ExternalTableReadQuery<'_>,
    cfg: &ExternalOpenConfig,
    mut on_page: F,
) -> Result<ExternalSyncOutcome, RsvuError>
where
    F: FnMut(Vec<ExternalRow>) -> Result<(), RsvuError>,
{
    validate_sql_ident("table", query.table)?;
    validate_sql_ident("pk_col", query.pk_col)?;
    for col in query.payload_cols {
        validate_sql_ident("payload_col", col)?;
    }
    if let Some((f_col, _)) = query.eq_filter {
        validate_sql_ident("filter_col", f_col)?;
    }

    let select_cols = if query.payload_cols.is_empty() {
        query.pk_col.to_owned()
    } else {
        format!("{}, {}", query.pk_col, query.payload_cols.join(", "))
    };
    let (init_sql, next_sql) = match query.eq_filter {
        Some((f_col, _)) => (
            format!(
                "SELECT {select_cols} FROM {tbl} WHERE {f_col} = ?1 ORDER BY {pk} ASC LIMIT ?2",
                tbl = query.table,
                pk = query.pk_col
            ),
            format!(
                "SELECT {select_cols} FROM {tbl} WHERE {f_col} = ?1 AND {pk} > ?2 ORDER BY {pk} ASC LIMIT ?3",
                tbl = query.table,
                pk = query.pk_col
            ),
        ),
        None => (
            format!(
                "SELECT {select_cols} FROM {tbl} ORDER BY {pk} ASC LIMIT ?1",
                tbl = query.table,
                pk = query.pk_col
            ),
            format!(
                "SELECT {select_cols} FROM {tbl} WHERE {pk} > ?1 ORDER BY {pk} ASC LIMIT ?2",
                tbl = query.table,
                pk = query.pk_col
            ),
        ),
    };

    let mut telemetry = ExternalSyncTelemetry::default();
    let res = pool.with_external_reader_slot(cfg.slot_acquire_timeout, |reader_cache_kib| {
        let (primary_conn, journal_mode) =
            match open_external_readonly(ext_db_path, cfg.busy_timeout_ms, reader_cache_kib) {
                Ok(pair) => pair,
                Err(reason) => return Ok(ExternalSyncOutcome::Deferred(reason)),
            };
        let read_conn = if journal_mode.eq_ignore_ascii_case("wal") {
            primary_conn
        } else {
            let (mem_snap, _) = match create_bounded_cold_snapshot(
                &primary_conn,
                reader_cache_kib,
                &cfg.backup_policy,
            ) {
                Ok(snap) => snap,
                Err(reason) => return Ok(ExternalSyncOutcome::Deferred(reason)),
            };
            drop(primary_conn);
            mem_snap
        };

        let table_exists = match read_conn.query_row(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?1",
            params![query.table],
            |r| r.get::<_, i64>(0),
        ) {
            Ok(_) => true,
            Err(rusqlite::Error::QueryReturnedNoRows) => false,
            Err(e) => match classify_external_sql_err(e) {
                ExternalSqlErr::Defer(reason) => return Ok(ExternalSyncOutcome::Deferred(reason)),
                ExternalSqlErr::Fatal(err) => return Err(err),
            },
        };
        if !table_exists {
            return Ok(ExternalSyncOutcome::Completed);
        }

        let batch_limit = i64::try_from(cfg.max_batch_rows.max(1)).unwrap_or(i64::MAX);
        let mut after_pk: Option<SqlKeyValue> = None;
        loop {
            let page = match run_short_read_tx(&read_conn, &mut telemetry, |c| {
                match (query.eq_filter, &after_pk) {
                    (Some((_, f_val)), None) => {
                        let st = c.prepare(&init_sql).map_err(classify_external_sql_err)?;
                        query_rows_filtered(
                            st,
                            params![f_val, batch_limit],
                            query.payload_cols.len(),
                            cfg.max_batch_bytes,
                        )
                    }
                    (Some((_, f_val)), Some(pk)) => {
                        let st = c.prepare(&next_sql).map_err(classify_external_sql_err)?;
                        query_rows_filtered(
                            st,
                            params![f_val, pk, batch_limit],
                            query.payload_cols.len(),
                            cfg.max_batch_bytes,
                        )
                    }
                    (None, None) => {
                        let st = c.prepare(&init_sql).map_err(classify_external_sql_err)?;
                        query_rows_filtered(
                            st,
                            params![batch_limit],
                            query.payload_cols.len(),
                            cfg.max_batch_bytes,
                        )
                    }
                    (None, Some(pk)) => {
                        let st = c.prepare(&next_sql).map_err(classify_external_sql_err)?;
                        query_rows_filtered(
                            st,
                            params![pk, batch_limit],
                            query.payload_cols.len(),
                            cfg.max_batch_bytes,
                        )
                    }
                }
            }) {
                Ok(v) => v,
                Err(ExternalSqlErr::Defer(reason)) => {
                    return Ok(ExternalSyncOutcome::Deferred(reason));
                }
                Err(ExternalSqlErr::Fatal(e)) => return Err(e),
            };
            let Some(last) = page.last() else {
                break;
            };
            after_pk = Some(last.pk.clone());
            on_page(page)?;
        }
        Ok(ExternalSyncOutcome::Completed)
    });
    match res {
        Ok(outcome) => Ok(outcome),
        Err(RsvuError::SqliteBusy) => {
            Ok(ExternalSyncOutcome::Deferred(ExternalSyncDeferReason::Busy))
        }
        Err(e) => Err(e),
    }
}

fn query_rows_filtered<P: rusqlite::Params>(
    mut st: rusqlite::Statement<'_>,
    params: P,
    payload_len: usize,
    max_batch_bytes: usize,
) -> Result<Vec<ExternalRow>, ExternalSqlErr> {
    let mut rows = st.query(params).map_err(classify_external_sql_err)?;
    collect_bounded_rows(&mut rows, payload_len, false, max_batch_bytes)
}
