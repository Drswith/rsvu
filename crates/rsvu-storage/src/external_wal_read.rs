//! Streaming bounded-page short read-only table reader for external SQLite hosts (`DRS-206`).

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use rusqlite::{Connection, params};

use rsvu_core::RsvuError;

use crate::external_wal::{
    ExternalOpenConfig, ExternalRow, ExternalSqlErr, ExternalSyncDeferReason, ExternalSyncOutcome,
    ExternalSyncTelemetry, SqlKeyValue, classify_external_sql_err, validate_sql_ident,
};
use crate::external_wal_tx::{collect_bounded_rows, open_wal_or_cold_snapshot, run_short_read_tx};
use crate::pool::StoragePool;

/// Observed table inventory, column names, and emptiness flags for an external SQLite database.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ExternalSchemaProbe {
    /// Observed host `PRAGMA journal_mode` (normalized lowercase).
    pub journal_mode: String,
    /// Table names present in `sqlite_master`.
    pub tables: BTreeSet<String>,
    /// Ordered column names (`PRAGMA table_info`) for each inspected existing table.
    pub table_columns: BTreeMap<String, Vec<String>>,
    /// Subset of inspected existing tables containing at least one row.
    pub non_empty_tables: BTreeSet<String>,
}

/// Probes `sqlite_master`, column definitions, and non-emptiness for `inspect_tables`
/// inside a single bounded short read-only transaction (with cold-snapshot fallback for non-WAL).
pub fn probe_external_schema_short_tx(
    pool: &StoragePool,
    ext_db_path: &Path,
    cfg: &ExternalOpenConfig,
    inspect_tables: &[&str],
) -> Result<Result<ExternalSchemaProbe, ExternalSyncDeferReason>, RsvuError> {
    for tbl in inspect_tables {
        validate_sql_ident("inspect_table", tbl)?;
    }

    let mut telemetry = ExternalSyncTelemetry::default();
    let res = pool.with_external_reader_slot(cfg.slot_acquire_timeout, |reader_cache_kib| {
        let opened = match open_wal_or_cold_snapshot(ext_db_path, cfg, reader_cache_kib) {
            Ok(v) => v,
            Err(reason) => return Ok(Err(reason)),
        };
        let mut probe = ExternalSchemaProbe {
            journal_mode: opened.journal_mode,
            ..ExternalSchemaProbe::default()
        };
        match run_short_read_tx(&opened.conn, &mut telemetry, |c| {
            let mut tbl_st = c
                .prepare("SELECT name FROM sqlite_master WHERE type = 'table'")
                .map_err(classify_external_sql_err)?;
            let mut tbl_rows = tbl_st.query([]).map_err(classify_external_sql_err)?;
            while let Some(r) = tbl_rows.next().map_err(classify_external_sql_err)? {
                let name: String = r.get(0).map_err(classify_external_sql_err)?;
                probe.tables.insert(name);
            }
            drop(tbl_rows);
            drop(tbl_st);

            for &tbl in inspect_tables {
                if !probe.tables.contains(tbl) {
                    continue;
                }
                let pragma_sql = format!("PRAGMA table_info({tbl})");
                let mut col_st = c.prepare(&pragma_sql).map_err(classify_external_sql_err)?;
                let mut col_rows = col_st.query([]).map_err(classify_external_sql_err)?;
                let mut cols = Vec::new();
                while let Some(r) = col_rows.next().map_err(classify_external_sql_err)? {
                    let col_name: String = r.get(1).map_err(classify_external_sql_err)?;
                    cols.push(col_name);
                }
                drop(col_rows);
                drop(col_st);
                probe.table_columns.insert(tbl.to_owned(), cols);

                let exists_sql = format!("SELECT EXISTS(SELECT 1 FROM {tbl})");
                let has_rows: i64 = c
                    .query_row(&exists_sql, [], |r| r.get(0))
                    .map_err(classify_external_sql_err)?;
                if has_rows != 0 {
                    probe.non_empty_tables.insert(tbl.to_owned());
                }
            }
            Ok(())
        }) {
            Ok(()) => Ok(Ok(probe)),
            Err(ExternalSqlErr::Defer(reason)) => Ok(Err(reason)),
            Err(ExternalSqlErr::Fatal(err)) => Err(err),
        }
    });
    match res {
        Ok(inner) => Ok(inner),
        Err(RsvuError::SqliteBusy) => Ok(Err(ExternalSyncDeferReason::Busy)),
        Err(e) => Err(e),
    }
}

/// Streams bounded pages of [`ExternalRow`] produced by a caller-supplied short read-only
/// `next_page(conn, max_rows, max_bytes)` callback until it returns `Ok(None)`.
///
/// Returning `Ok(Some(empty_vec))` indicates rows were scanned and filtered without reaching EOF
/// yet; the loop advances in a fresh short read transaction until `Ok(None)` is returned.
pub fn stream_external_rows_short_tx<P, F>(
    pool: &StoragePool,
    ext_db_path: &Path,
    cfg: &ExternalOpenConfig,
    mut next_page: P,
    mut on_page: F,
) -> Result<ExternalSyncOutcome, RsvuError>
where
    P: FnMut(&Connection, usize, usize) -> Result<Option<Vec<ExternalRow>>, ExternalSqlErr>,
    F: FnMut(Vec<ExternalRow>) -> Result<(), RsvuError>,
{
    let mut telemetry = ExternalSyncTelemetry::default();
    let max_rows = cfg.max_batch_rows.max(1);
    let max_bytes = cfg.max_batch_bytes.max(1024);
    let res = pool.with_external_reader_slot(cfg.slot_acquire_timeout, |reader_cache_kib| {
        let opened = match open_wal_or_cold_snapshot(ext_db_path, cfg, reader_cache_kib) {
            Ok(v) => v,
            Err(reason) => return Ok(ExternalSyncOutcome::Deferred(reason)),
        };
        loop {
            let page_opt = match run_short_read_tx(&opened.conn, &mut telemetry, |c| {
                next_page(c, max_rows, max_bytes)
            }) {
                Ok(v) => v,
                Err(ExternalSqlErr::Defer(reason)) => {
                    return Ok(ExternalSyncOutcome::Deferred(reason));
                }
                Err(ExternalSqlErr::Fatal(e)) => return Err(e),
            };
            let Some(page) = page_opt else {
                break;
            };
            if !page.is_empty() {
                on_page(page)?;
            }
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
        let opened = match open_wal_or_cold_snapshot(ext_db_path, cfg, reader_cache_kib) {
            Ok(v) => v,
            Err(reason) => return Ok(ExternalSyncOutcome::Deferred(reason)),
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
