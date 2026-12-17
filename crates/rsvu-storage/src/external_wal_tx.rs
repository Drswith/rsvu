//! Shared short read transaction wrapper, bounded row decoder, and atomic local delta committer.

use std::path::Path;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use rusqlite::types::ValueRef;
use rusqlite::{Connection, ErrorCode, Row, Transaction, TransactionBehavior};
use sha2::{Digest, Sha256};

use rsvu_core::{ByteOffset, RsvuError, SourceId};
use rsvu_sqlite_ffi::current_heap_limits;

use crate::external_wal::{
    ExternalDbCursor, ExternalOpenConfig, ExternalRow, ExternalRowChange, ExternalSyncDeferReason,
    ExternalSyncTelemetry, SqlKeyValue, open_external_readonly,
};
use crate::external_wal_backup::create_bounded_cold_snapshot;
use crate::ingest_store::write_source_progress;
use crate::ingest_types::SourceCursor;
use crate::pool::StoragePool;
use crate::schema::map_sql_err;

const EXTERNAL_SOURCE_PARSER_VERSION: u32 = 1;

/// Classification of an external SQLite error into a safe defer reason or fatal error.
#[derive(Debug)]
pub enum ExternalSqlErr {
    /// Recoverable contention or access issue where local cursors must remain unchanged.
    Defer(ExternalSyncDeferReason),
    /// Non-recoverable schema, encoding, memory, or storage failure.
    Fatal(RsvuError),
}

impl From<ExternalSqlErr> for RsvuError {
    fn from(value: ExternalSqlErr) -> Self {
        match value {
            ExternalSqlErr::Defer(ExternalSyncDeferReason::Busy) => Self::SqliteBusy,
            ExternalSqlErr::Defer(ExternalSyncDeferReason::ReadOnlyAccessUnavailable) => {
                Self::Storage {
                    category: "external_readonly_unavailable",
                    detail: "external database lacks read-only access".to_owned(),
                }
            }
            ExternalSqlErr::Defer(ExternalSyncDeferReason::BackupBudgetExceeded) => Self::Storage {
                category: "external_backup_budget_exceeded",
                detail: "cold backup snapshot exceeded configured time/restart budget".to_owned(),
            },
            ExternalSqlErr::Fatal(e) => e,
        }
    }
}

/// Maps a [`rusqlite::Error`] from an external read-only connection into [`ExternalSqlErr`].
#[must_use]
pub fn classify_external_sql_err(err: rusqlite::Error) -> ExternalSqlErr {
    match err {
        rusqlite::Error::SqliteFailure(ffi, msg) => match ffi.code {
            ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked => {
                ExternalSqlErr::Defer(ExternalSyncDeferReason::Busy)
            }
            ErrorCode::OutOfMemory => ExternalSqlErr::Fatal(RsvuError::SqliteNoMem {
                committed_items: 0,
                remaining_items: 1,
                retries: 0,
            }),
            ErrorCode::CannotOpen | ErrorCode::ReadOnly | ErrorCode::PermissionDenied => {
                ExternalSqlErr::Defer(ExternalSyncDeferReason::ReadOnlyAccessUnavailable)
            }
            _ => ExternalSqlErr::Fatal(RsvuError::Storage {
                category: "external_sqlite",
                detail: msg.unwrap_or_else(|| format!("sqlite code {:?}", ffi.code)),
            }),
        },
        other => ExternalSqlErr::Fatal(RsvuError::Storage {
            category: "external_sqlite",
            detail: other.to_string(),
        }),
    }
}

/// Computes the deterministic length-prefixed SHA-256 digest of optional text payload fields.
#[must_use]
pub fn hash_external_row_fields(fields: &[Option<String>]) -> String {
    let mut hasher = Sha256::new();
    for field in fields {
        match field {
            None => hasher.update([0x00]),
            Some(text) => {
                let bytes = text.as_bytes();
                hasher.update([0x03]);
                hasher.update((bytes.len() as u64).to_le_bytes());
                hasher.update(bytes);
            }
        }
    }
    format!("{:x}", hasher.finalize())
}

pub(crate) struct ExternalOpenedConn {
    pub(crate) conn: Connection,
    pub(crate) journal_mode: String,
    pub(crate) used_backup_fallback: bool,
    pub(crate) backup_restarts: u32,
}

pub(crate) fn open_wal_or_cold_snapshot(
    ext_db_path: &Path,
    cfg: &ExternalOpenConfig,
    reader_cache_kib: u32,
) -> Result<ExternalOpenedConn, ExternalSyncDeferReason> {
    let (primary_conn, journal_mode) =
        open_external_readonly(ext_db_path, cfg.busy_timeout_ms, reader_cache_kib)?;
    if journal_mode.eq_ignore_ascii_case("wal") {
        Ok(ExternalOpenedConn {
            conn: primary_conn,
            journal_mode,
            used_backup_fallback: false,
            backup_restarts: 0,
        })
    } else {
        let (mem_snap, restarts) =
            create_bounded_cold_snapshot(&primary_conn, reader_cache_kib, &cfg.backup_policy)?;
        drop(primary_conn);
        Ok(ExternalOpenedConn {
            conn: mem_snap,
            journal_mode,
            used_backup_fallback: true,
            backup_restarts: restarts,
        })
    }
}

pub(crate) struct SyncTargetCtx<'a> {
    pub(crate) pool: &'a StoragePool,
    pub(crate) host: &'a str,
    pub(crate) source_id: &'a SourceId,
    pub(crate) ext_db_path: &'a Path,
    pub(crate) timeout: std::time::Duration,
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
    Ok(ExternalRow {
        change_seq,
        pk,
        fields,
        content_sha256: format!("{:x}", hasher.finalize()),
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

pub(crate) fn commit_local_delta_with_state<F, S>(
    ctx: &SyncTargetCtx<'_>,
    changes: &[ExternalRowChange],
    next_cursor: &ExternalDbCursor,
    on_batch: &mut F,
    extra_state_tx: S,
) -> Result<(), RsvuError>
where
    F: FnMut(&Connection, &[ExternalRowChange]) -> Result<(), RsvuError>,
    S: FnOnce(&Transaction<'_>, &[ExternalRowChange]) -> Result<(), RsvuError>,
{
    let encoded_cursor = next_cursor.encode_json()?;
    let now_unix = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_secs()).unwrap_or(i64::MAX));
    let source_cursor = SourceCursor {
        file_identity: format!("sqlite:{}", ctx.ext_db_path.display()),
        byte_offset: ByteOffset::new(next_cursor.total_synced_rows),
        fingerprint: next_cursor.last_pk.display_key(),
        parser_version: EXTERNAL_SOURCE_PARSER_VERSION,
        db_cursor: Some(encoded_cursor),
    };

    ctx.pool.with_writer(|w| {
        let tx = w
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(map_sql_err)?;
        if !changes.is_empty() {
            on_batch(&tx, changes)?;
            extra_state_tx(&tx, changes)?;
        }
        write_source_progress(&tx, ctx.host, ctx.source_id, &source_cursor, now_unix)?;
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
