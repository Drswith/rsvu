//! Helper routines for monotonic-PK fingerprint reconciliation, bounded row decoding, and local commits.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use rusqlite::types::ValueRef;
use rusqlite::{Connection, OptionalExtension, Row, TransactionBehavior, params};
use sha2::{Digest, Sha256};

use rsvu_core::{ByteOffset, RsvuError, SourceId};
use rsvu_sqlite_ffi::current_heap_limits;

use crate::external_wal::{
    ExternalDbCursor, ExternalOpenConfig, ExternalRow, ExternalRowChange, ExternalSqlErr,
    ExternalSyncOutcome, ExternalSyncTelemetry, SqlKeyValue, classify_external_sql_err,
};
use crate::ingest_store::write_source_progress;
use crate::ingest_types::SourceCursor;
use crate::pool::StoragePool;
use crate::schema::map_sql_err;

const EXTERNAL_SOURCE_PARSER_VERSION: u32 = 1;

#[allow(clippy::too_many_arguments)]
pub(crate) fn sync_monotonic_pk_fingerprint<F>(
    pool: &StoragePool,
    ext_conn: &Connection,
    host: &str,
    source_id: &SourceId,
    ext_db_path: &Path,
    table: &str,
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
    let old_watermark = cursor.last_pk.clone();
    let max_pk_sql = format!("SELECT {pk_col} FROM {table} ORDER BY {pk_col} DESC LIMIT 1");
    let hw_pk: Option<SqlKeyValue> = match run_short_read_tx(ext_conn, telemetry, |c| {
        c.query_row(&max_pk_sql, [], |r| {
            Ok(SqlKeyValue::from_value_ref(r.get_ref(0)?))
        })
        .optional()
        .map_err(classify_external_sql_err)
        .and_then(|opt| opt.transpose().map_err(ExternalSqlErr::Fatal))
    }) {
        Ok(v) => v,
        Err(ExternalSqlErr::Defer(reason)) => return Ok(ExternalSyncOutcome::Deferred(reason)),
        Err(ExternalSqlErr::Fatal(e)) => return Err(e),
    };

    let select_cols = payload_cols.join(", ");
    let batch_limit = i64::try_from(cfg.max_batch_rows.max(1)).unwrap_or(i64::MAX);

    if let Some(ref target_pk) = hw_pk {
        let init_sql = format!(
            "SELECT {pk_col}, {select_cols} FROM {table} WHERE {pk_col} <= ?1 ORDER BY {pk_col} ASC LIMIT ?2"
        );
        let inc_sql = format!(
            "SELECT {pk_col}, {select_cols} FROM {table} WHERE {pk_col} > ?1 AND {pk_col} <= ?2 ORDER BY {pk_col} ASC LIMIT ?3"
        );
        loop {
            if cursor.last_pk != SqlKeyValue::None && &cursor.last_pk >= target_pk {
                break;
            }
            let rows = match run_short_read_tx(ext_conn, telemetry, |c| {
                let mut st = if cursor.last_pk == SqlKeyValue::None {
                    c.prepare(&init_sql).map_err(classify_external_sql_err)?
                } else {
                    c.prepare(&inc_sql).map_err(classify_external_sql_err)?
                };
                let mut q = if cursor.last_pk == SqlKeyValue::None {
                    st.query(params![target_pk, batch_limit])
                } else {
                    st.query(params![&cursor.last_pk, target_pk, batch_limit])
                }
                .map_err(classify_external_sql_err)?;
                collect_bounded_rows(&mut q, payload_cols.len(), false, cfg.max_batch_bytes)
            }) {
                Ok(v) => v,
                Err(ExternalSqlErr::Defer(reason)) => {
                    return Ok(ExternalSyncOutcome::Deferred(reason));
                }
                Err(ExternalSqlErr::Fatal(e)) => return Err(e),
            };
            if rows.is_empty() {
                break;
            }
            let Some(last) = rows.last() else {
                break;
            };
            let mut next_cursor = cursor.clone();
            next_cursor.last_pk = last.pk.clone();
            next_cursor.total_synced_rows = next_cursor
                .total_synced_rows
                .saturating_add(u64::try_from(rows.len()).unwrap_or(0));
            for r in &rows {
                next_cursor
                    .pk_fingerprints
                    .insert(r.pk.display_key(), r.content_sha256.clone());
            }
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
        }
    }

    if old_watermark != SqlKeyValue::None && !cursor.pk_fingerprints.is_empty() {
        reconcile_old_pk_fingerprints(
            pool,
            ext_conn,
            host,
            source_id,
            ext_db_path,
            table,
            pk_col,
            &select_cols,
            payload_cols.len(),
            &old_watermark,
            cfg,
            cursor,
            telemetry,
            on_batch,
        )
    } else {
        Ok(ExternalSyncOutcome::Completed)
    }
}

#[allow(clippy::too_many_arguments)]
fn reconcile_old_pk_fingerprints<F>(
    pool: &StoragePool,
    ext_conn: &Connection,
    host: &str,
    source_id: &SourceId,
    ext_db_path: &Path,
    table: &str,
    pk_col: &str,
    select_cols: &str,
    payload_len: usize,
    old_watermark: &SqlKeyValue,
    cfg: &ExternalOpenConfig,
    cursor: &mut ExternalDbCursor,
    telemetry: &mut ExternalSyncTelemetry,
    on_batch: &mut F,
) -> Result<ExternalSyncOutcome, RsvuError>
where
    F: FnMut(&Connection, &[ExternalRowChange]) -> Result<(), RsvuError>,
{
    let batch_limit = i64::try_from(cfg.max_batch_rows.max(1)).unwrap_or(i64::MAX);
    let page_sql_start = format!(
        "SELECT {pk_col}, {select_cols} FROM {table} WHERE {pk_col} <= ?1 ORDER BY {pk_col} ASC LIMIT ?2"
    );
    let page_sql_next = format!(
        "SELECT {pk_col}, {select_cols} FROM {table} WHERE {pk_col} > ?1 AND {pk_col} <= ?2 ORDER BY {pk_col} ASC LIMIT ?3"
    );
    let mut scan_pk = SqlKeyValue::None;
    let mut seen_keys = Vec::<String>::new();

    loop {
        let rows = match run_short_read_tx(ext_conn, telemetry, |c| {
            let mut st = if scan_pk == SqlKeyValue::None {
                c.prepare(&page_sql_start)
                    .map_err(classify_external_sql_err)?
            } else {
                c.prepare(&page_sql_next)
                    .map_err(classify_external_sql_err)?
            };
            let mut q = if scan_pk == SqlKeyValue::None {
                st.query(params![old_watermark, batch_limit])
            } else {
                st.query(params![&scan_pk, old_watermark, batch_limit])
            }
            .map_err(classify_external_sql_err)?;
            collect_bounded_rows(&mut q, payload_len, false, cfg.max_batch_bytes)
        }) {
            Ok(v) => v,
            Err(ExternalSqlErr::Defer(reason)) => return Ok(ExternalSyncOutcome::Deferred(reason)),
            Err(ExternalSqlErr::Fatal(e)) => return Err(e),
        };
        if rows.is_empty() {
            break;
        }
        let mut changes = Vec::new();
        let mut next_fps = cursor.pk_fingerprints.clone();
        for row in &rows {
            let key = row.pk.display_key();
            seen_keys.push(key.clone());
            if let Some(prev_hash) = next_fps.get(&key)
                && prev_hash != &row.content_sha256
            {
                next_fps.insert(key, row.content_sha256.clone());
                changes.push(ExternalRowChange::Update(row.clone()));
            }
        }
        if !changes.is_empty() {
            let updated_n = u64::try_from(changes.len()).unwrap_or(0);
            let mut next_cursor = cursor.clone();
            next_cursor.pk_fingerprints = next_fps;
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
            telemetry.rows_updated = telemetry.rows_updated.saturating_add(updated_n);
        }
        let Some(last) = rows.last() else {
            break;
        };
        scan_pk = last.pk.clone();
    }

    let seen_set: BTreeSet<&str> = seen_keys.iter().map(String::as_str).collect();
    let old_bound = old_watermark.display_key();
    let mut deletions = Vec::new();
    let mut remaining_fps: BTreeMap<String, String> = BTreeMap::new();
    for (k, v) in &cursor.pk_fingerprints {
        let within_old = match old_watermark {
            SqlKeyValue::Integer(bound) => k.parse::<i64>().is_ok_and(|id| id <= *bound),
            SqlKeyValue::Text(_) => k <= &old_bound,
            SqlKeyValue::None => false,
        };
        if within_old && !seen_set.contains(k.as_str()) {
            deletions.push(ExternalRowChange::Delete(k.clone()));
        } else {
            remaining_fps.insert(k.clone(), v.clone());
        }
    }
    if !deletions.is_empty() {
        let deleted_n = u64::try_from(deletions.len()).unwrap_or(0);
        let mut next_cursor = cursor.clone();
        next_cursor.pk_fingerprints = remaining_fps;
        commit_local_delta(
            pool,
            host,
            source_id,
            ext_db_path,
            &deletions,
            &next_cursor,
            on_batch,
        )?;
        *cursor = next_cursor;
        telemetry.batches_committed = telemetry.batches_committed.saturating_add(1);
        telemetry.rows_deleted = telemetry.rows_deleted.saturating_add(deleted_n);
    }

    Ok(ExternalSyncOutcome::Completed)
}

pub(crate) fn run_short_read_tx<T, F>(
    conn: &Connection,
    telemetry: &mut ExternalSyncTelemetry,
    f: F,
) -> Result<T, ExternalSqlErr>
where
    F: FnOnce(&Connection) -> Result<T, ExternalSqlErr>,
{
    let started = Instant::now();
    conn.execute_batch("BEGIN DEFERRED;")
        .map_err(classify_external_sql_err)?;
    let res = f(conn);
    let _ = conn.execute_batch("ROLLBACK;");
    let elapsed_us = u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);
    telemetry.external_tx_count = telemetry.external_tx_count.saturating_add(1);
    telemetry.external_tx_us_max = telemetry.external_tx_us_max.max(elapsed_us);
    telemetry.external_tx_us_samples.push(elapsed_us);
    record_heap_highwater(telemetry);
    if !conn.is_autocommit() {
        return Err(ExternalSqlErr::Fatal(RsvuError::Storage {
            category: "external_tx_cleanup",
            detail: "external read connection remained non-autocommit after ROLLBACK".to_owned(),
        }));
    }
    res
}

pub(crate) fn collect_bounded_rows(
    rows: &mut rusqlite::Rows<'_>,
    payload_len: usize,
    has_seq: bool,
    max_batch_bytes: usize,
) -> Result<Vec<ExternalRow>, ExternalSqlErr> {
    let mut out = Vec::new();
    let mut approx_bytes = 0_usize;
    while let Some(row) = rows.next().map_err(classify_external_sql_err)? {
        let parsed = decode_external_row(row, payload_len, has_seq)?;
        approx_bytes = approx_bytes.saturating_add(64).saturating_add(
            parsed
                .fields
                .iter()
                .map(|f| f.as_deref().map_or(0, str::len))
                .sum::<usize>(),
        );
        out.push(parsed);
        if approx_bytes >= max_batch_bytes.max(1024) {
            break;
        }
    }
    Ok(out)
}

fn decode_external_row(
    row: &Row<'_>,
    payload_len: usize,
    has_seq: bool,
) -> Result<ExternalRow, ExternalSqlErr> {
    let (change_seq, pk, start_col) = if has_seq {
        let seq = SqlKeyValue::from_value_ref(row.get_ref(0).map_err(classify_external_sql_err)?)
            .map_err(ExternalSqlErr::Fatal)?;
        let pk = SqlKeyValue::from_value_ref(row.get_ref(1).map_err(classify_external_sql_err)?)
            .map_err(ExternalSqlErr::Fatal)?;
        (seq, pk, 2_usize)
    } else {
        let pk = SqlKeyValue::from_value_ref(row.get_ref(0).map_err(classify_external_sql_err)?)
            .map_err(ExternalSqlErr::Fatal)?;
        (SqlKeyValue::None, pk, 1_usize)
    };
    let mut fields = Vec::with_capacity(payload_len);
    let mut hasher = Sha256::new();
    for idx in 0..payload_len {
        let vref = row
            .get_ref(start_col + idx)
            .map_err(classify_external_sql_err)?;
        fields.push(encode_typed_field(&mut hasher, vref)?);
    }
    let content_sha256 = format!("{:x}", hasher.finalize());
    Ok(ExternalRow {
        change_seq,
        pk,
        fields,
        content_sha256,
    })
}

fn encode_typed_field(
    hasher: &mut Sha256,
    vref: ValueRef<'_>,
) -> Result<Option<String>, ExternalSqlErr> {
    match vref {
        ValueRef::Null => {
            hasher.update([0x00]);
            Ok(None)
        }
        ValueRef::Integer(i) => {
            hasher.update([0x01]);
            hasher.update(i.to_le_bytes());
            Ok(Some(i.to_string()))
        }
        ValueRef::Real(f) => {
            hasher.update([0x02]);
            hasher.update(f.to_bits().to_le_bytes());
            Ok(Some(f.to_string()))
        }
        ValueRef::Text(bytes) => {
            hasher.update([0x03]);
            hasher.update((bytes.len() as u64).to_le_bytes());
            hasher.update(bytes);
            let s = std::str::from_utf8(bytes).map_err(|e| {
                ExternalSqlErr::Fatal(RsvuError::Storage {
                    category: "external_payload_utf8",
                    detail: e.to_string(),
                })
            })?;
            Ok(Some(s.to_owned()))
        }
        ValueRef::Blob(bytes) => {
            hasher.update([0x04]);
            hasher.update((bytes.len() as u64).to_le_bytes());
            hasher.update(bytes);
            Ok(Some(format!("blob:{}b", bytes.len())))
        }
    }
}

pub(crate) fn commit_local_delta<F>(
    pool: &StoragePool,
    host: &str,
    source_id: &SourceId,
    ext_db_path: &Path,
    changes: &[ExternalRowChange],
    next_cursor: &ExternalDbCursor,
    on_batch: &mut F,
) -> Result<(), RsvuError>
where
    F: FnMut(&Connection, &[ExternalRowChange]) -> Result<(), RsvuError>,
{
    let encoded_cursor = next_cursor.encode_json()?;
    let now_unix = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_secs()).unwrap_or(i64::MAX));
    let source_cursor = SourceCursor {
        file_identity: format!("sqlite:{}", ext_db_path.display()),
        byte_offset: ByteOffset::new(next_cursor.total_synced_rows),
        fingerprint: next_cursor.last_pk.display_key(),
        parser_version: EXTERNAL_SOURCE_PARSER_VERSION,
        db_cursor: Some(encoded_cursor),
    };

    pool.with_writer(|w| {
        let tx = w
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(map_sql_err)?;
        on_batch(&tx, changes)?;
        write_source_progress(&tx, host, source_id, &source_cursor, now_unix)?;
        tx.commit().map_err(map_sql_err)?;
        Ok(())
    })
}

pub(crate) fn record_heap_highwater(telemetry: &mut ExternalSyncTelemetry) {
    let heap = current_heap_limits();
    let used = u64::try_from(heap.memory_used_bytes.max(0)).unwrap_or(0);
    let high = u64::try_from(heap.memory_highwater_bytes.max(0)).unwrap_or(0);
    telemetry.sqlite_heap_highwater_bytes =
        telemetry.sqlite_heap_highwater_bytes.max(used).max(high);
}
