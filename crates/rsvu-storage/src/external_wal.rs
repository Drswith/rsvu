//! Non-invasive read-only external WAL database types, cursor state, and safety guards (`DRS-204`).

use std::path::Path;
use std::time::Duration;

use rusqlite::types::{ToSqlOutput, Value as SqlValue, ValueRef};
use rusqlite::{Connection, ErrorCode, OpenFlags, ToSql};
use serde::{Deserialize, Serialize};

use rsvu_core::RsvuError;

use crate::external_wal_backup::BackupFallbackPolicy;

/// Current JSON schema version persisted inside `source_progress.db_cursor` for external SQLite sources.
pub const EXTERNAL_DB_CURSOR_VERSION: u32 = 1;

/// Configuration governing non-invasive short-transaction external WAL reads.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExternalOpenConfig {
    /// Initial SQLite `PRAGMA busy_timeout` in milliseconds (default `50` ms).
    pub busy_timeout_ms: u32,
    /// Maximum rows fetched inside a single short external read transaction (default `256`).
    pub max_batch_rows: usize,
    /// Soft byte ceiling per batch before closing the external read snapshot (default `256 KiB`).
    pub max_batch_bytes: usize,
    /// Optional cooperative pause between consecutive external batches (ms).
    pub inter_batch_pause_ms: u64,
    /// Maximum time allowed waiting to reserve one reader slot from [`crate::StoragePool`].
    pub slot_acquire_timeout: Duration,
    /// Bounded `Online Backup` cold-snapshot policy for non-WAL hosts.
    pub backup_policy: BackupFallbackPolicy,
}

impl Default for ExternalOpenConfig {
    fn default() -> Self {
        Self {
            busy_timeout_ms: 50,
            max_batch_rows: 256,
            max_batch_bytes: 256 * 1024,
            inter_batch_pause_ms: 0,
            slot_acquire_timeout: Duration::from_millis(500),
            backup_policy: BackupFallbackPolicy::default(),
        }
    }
}

/// Typed SQL key preserving native SQLite B-tree ordering across `INTEGER` and `TEXT` keys.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Default, Serialize, Deserialize)]
#[serde(tag = "k", content = "v")]
pub enum SqlKeyValue {
    /// Uninitialized watermark before any row has been committed.
    #[default]
    None,
    /// Signed 64-bit SQLite integer key (compared numerically in `ORDER BY`).
    Integer(i64),
    /// UTF-8 SQLite text key (compared lexicographically in `ORDER BY`).
    Text(String),
}

impl SqlKeyValue {
    /// Returns a human-readable string representation used for audit maps and diagnostics.
    #[must_use]
    pub fn display_key(&self) -> String {
        match self {
            Self::None => String::new(),
            Self::Integer(v) => v.to_string(),
            Self::Text(s) => s.clone(),
        }
    }

    /// Returns typed `(pk_kind, pk_int, pk_text)` tuple for collision-free SQLite PK storage.
    #[must_use]
    pub fn sql_parts(&self) -> (i64, i64, &str) {
        match self {
            Self::None => (0, 0, ""),
            Self::Integer(v) => (1, *v, ""),
            Self::Text(s) => (2, 0, s.as_str()),
        }
    }

    pub(crate) fn from_sql_parts(
        pk_kind: i64,
        pk_int: i64,
        pk_text: String,
    ) -> Result<Self, RsvuError> {
        match pk_kind {
            1 => Ok(Self::Integer(pk_int)),
            2 => Ok(Self::Text(pk_text)),
            other => Err(RsvuError::Storage {
                category: "external_pk_kind",
                detail: format!("invalid stored pk_kind {other}"),
            }),
        }
    }

    pub(crate) fn from_value_ref(v: ValueRef<'_>) -> Result<Self, RsvuError> {
        match v {
            ValueRef::Null => Ok(Self::None),
            ValueRef::Integer(i) => Ok(Self::Integer(i)),
            ValueRef::Text(bytes) => {
                let s = std::str::from_utf8(bytes).map_err(|e| RsvuError::Storage {
                    category: "external_key_utf8",
                    detail: e.to_string(),
                })?;
                Ok(Self::Text(s.to_owned()))
            }
            other => Err(RsvuError::Storage {
                category: "external_key_type",
                detail: format!("unsupported key type {:?}", other.data_type()),
            }),
        }
    }
}

impl ToSql for SqlKeyValue {
    fn to_sql(&self) -> rusqlite::Result<ToSqlOutput<'_>> {
        match self {
            Self::None => Ok(ToSqlOutput::Owned(SqlValue::Null)),
            Self::Integer(i) => Ok(ToSqlOutput::Owned(SqlValue::Integer(*i))),
            Self::Text(s) => Ok(ToSqlOutput::Borrowed(ValueRef::Text(s.as_bytes()))),
        }
    }
}

/// Persisted external sync watermark stored atomically inside local `source_progress.db_cursor`.
///
/// # Examples
///
/// ```
/// use rsvu_storage::{ExternalDbCursor, SqlKeyValue};
///
/// let mut cur = ExternalDbCursor::default();
/// cur.last_change_seq = SqlKeyValue::Integer(42);
/// cur.last_pk = SqlKeyValue::Text("row-42".to_owned());
/// let json = cur.encode_json()?;
/// let decoded = ExternalDbCursor::decode_json(&json)?;
/// assert_eq!(decoded, cur);
/// # Ok::<(), rsvu_core::RsvuError>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExternalDbCursor {
    /// Schema marker enabling safe forward evolution.
    pub schema_version: u32,
    /// Last locally committed change sequence watermark (for `IndexedWatermark`).
    pub last_change_seq: SqlKeyValue,
    /// Last locally committed primary key tie-breaker.
    pub last_pk: SqlKeyValue,
    /// Cumulative rows synced cleanly across batches.
    pub total_synced_rows: u64,
    /// Count of bounded cold-snapshot fallbacks executed for this source.
    pub fallback_snapshot_count: u64,
    /// Monotonic generation epoch stamped on live keys during PK-snapshot passes.
    #[serde(default)]
    pub sync_gen: u64,
}

impl Default for ExternalDbCursor {
    fn default() -> Self {
        Self {
            schema_version: EXTERNAL_DB_CURSOR_VERSION,
            last_change_seq: SqlKeyValue::None,
            last_pk: SqlKeyValue::None,
            total_synced_rows: 0,
            fallback_snapshot_count: 0,
            sync_gen: 0,
        }
    }
}

impl ExternalDbCursor {
    /// Serializes cursor state as JSON for `source_progress.db_cursor`.
    pub fn encode_json(&self) -> Result<String, RsvuError> {
        serde_json::to_string(self).map_err(|e| RsvuError::Storage {
            category: "external_cursor_encode",
            detail: e.to_string(),
        })
    }

    /// Decodes cursor JSON from `source_progress.db_cursor`, rejecting unknown schema versions.
    pub fn decode_json(raw: &str) -> Result<Self, RsvuError> {
        let cur: Self = serde_json::from_str(raw).map_err(|e| RsvuError::Storage {
            category: "external_cursor_decode",
            detail: e.to_string(),
        })?;
        if cur.schema_version != EXTERNAL_DB_CURSOR_VERSION {
            return Err(RsvuError::Storage {
                category: "external_cursor_version",
                detail: format!("unsupported external cursor version {}", cur.schema_version),
            });
        }
        Ok(cur)
    }
}

/// External table schema contract selected for incremental read-only synchronization.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExternalTableSpec {
    /// Table carries an indexed monotonic change sequence `(seq_col, pk_col)`.
    IndexedWatermark {
        /// Table name (validated SQL identifier).
        table: String,
        /// Indexed change sequence column name.
        seq_col: String,
        /// Unique primary key column name.
        pk_col: String,
        /// Ordered payload column names hashed and returned per row.
        payload_cols: Vec<String>,
    },
    /// Append-heavy table with monotonic PK only, using content SHA-256 for updates/deletes.
    MonotonicPkWithFingerprint {
        /// Table name (validated SQL identifier).
        table: String,
        /// Monotonic unique primary key column name.
        pk_col: String,
        /// Ordered payload column names hashed and returned per row.
        payload_cols: Vec<String>,
    },
}

impl ExternalTableSpec {
    pub(crate) fn validate(&self) -> Result<(), RsvuError> {
        match self {
            Self::IndexedWatermark {
                table,
                seq_col,
                pk_col,
                payload_cols,
            } => {
                validate_sql_ident("table", table)?;
                validate_sql_ident("seq_col", seq_col)?;
                validate_sql_ident("pk_col", pk_col)?;
                validate_payload_cols(payload_cols)
            }
            Self::MonotonicPkWithFingerprint {
                table,
                pk_col,
                payload_cols,
            } => {
                validate_sql_ident("table", table)?;
                validate_sql_ident("pk_col", pk_col)?;
                validate_payload_cols(payload_cols)
            }
        }
    }
}

fn validate_payload_cols(cols: &[String]) -> Result<(), RsvuError> {
    if cols.is_empty() {
        return Err(RsvuError::InvalidDomainValue {
            field: "payload_cols",
            reason: "external sync requires at least one payload column".to_owned(),
        });
    }
    for c in cols {
        validate_sql_ident("payload_col", c)?;
    }
    Ok(())
}

/// Validates that `ident` is a safe unquoted SQLite identifier (`[A-Za-z_][A-Za-z0-9_]*`, 1..=64).
pub fn validate_sql_ident(field: &'static str, ident: &str) -> Result<(), RsvuError> {
    let bytes = ident.as_bytes();
    if bytes.is_empty() || bytes.len() > 64 {
        return Err(RsvuError::InvalidDomainValue {
            field,
            reason: "SQL identifier length must be 1..=64".to_owned(),
        });
    }
    let first = bytes[0];
    if !(first.is_ascii_alphabetic() || first == b'_') {
        return Err(RsvuError::InvalidDomainValue {
            field,
            reason: format!("invalid leading character in SQL identifier '{ident}'"),
        });
    }
    if !bytes[1..]
        .iter()
        .all(|b| b.is_ascii_alphanumeric() || *b == b'_')
    {
        return Err(RsvuError::InvalidDomainValue {
            field,
            reason: format!("invalid character in SQL identifier '{ident}'"),
        });
    }
    Ok(())
}

/// One external row read within a short read-only snapshot transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExternalRow {
    /// Change sequence key (`SqlKeyValue::None` in `MonotonicPkWithFingerprint` mode).
    pub change_seq: SqlKeyValue,
    /// Primary key value.
    pub pk: SqlKeyValue,
    /// Decoded payload columns aligned with `payload_cols`.
    pub fields: Vec<Option<String>>,
    /// Typed SHA-256 digest of all payload columns.
    pub content_sha256: String,
}

/// Logical row change emitted to the caller's atomic local ingest callback.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExternalRowChange {
    /// Newly seen row or updated indexed-watermark row.
    Upsert(ExternalRow),
    /// Existing PK whose content digest changed in `MonotonicPkWithFingerprint` mode.
    Update(ExternalRow),
    /// Previously tracked PK missing from the external table snapshot.
    Delete(SqlKeyValue),
}

/// Reason an external sync pass safely deferred without advancing `db_cursor`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ExternalSyncDeferReason {
    /// External writer lock/checkpoint contention exceeded `busy_timeout_ms`.
    Busy,
    /// Host DB is absent or lacks read-only WAL/SHM access permissions.
    ReadOnlyAccessUnavailable,
    /// Non-WAL fallback `Online Backup` exceeded time, busy-retry, or restart budget.
    BackupBudgetExceeded,
}

impl std::fmt::Display for ExternalSyncDeferReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Busy => write!(f, "external SQLite source busy"),
            Self::ReadOnlyAccessUnavailable => write!(f, "external read-only access unavailable"),
            Self::BackupBudgetExceeded => write!(f, "bounded cold backup budget exceeded"),
        }
    }
}

impl std::error::Error for ExternalSyncDeferReason {}

/// Outcome of one external sync invocation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ExternalSyncOutcome {
    /// Reached high-water mark cleanly (including empty delta).
    Completed,
    /// Stopped safely before or between batches; persisted cursor remains intact.
    Deferred(ExternalSyncDeferReason),
}

/// Diagnostic and performance counters captured during external sync (zero raw content).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct ExternalSyncTelemetry {
    /// Number of locally committed incremental batches.
    pub batches_committed: u64,
    /// Total rows emitted as `Upsert`.
    pub rows_upserted: u64,
    /// Total rows emitted as `Update`.
    pub rows_updated: u64,
    /// Total rows emitted as `Delete`.
    pub rows_deleted: u64,
    /// Number of short read-only transactions opened against the external source.
    pub external_tx_count: u64,
    /// Maximum external read transaction duration in microseconds.
    pub external_tx_us_max: u64,
    /// All external read transaction durations (microseconds) for P50/P95 analysis.
    pub external_tx_us_samples: Vec<u64>,
    /// Whether non-WAL bounded `Online Backup` cold-snapshot fallback was used.
    pub used_backup_fallback: bool,
    /// Number of backup progress resets observed during cold fallback.
    pub backup_restarts: u32,
    /// Peak SQLite allocator usage observed during this sync pass (bytes).
    pub sqlite_heap_highwater_bytes: u64,
}

/// Complete report returned by [`crate::sync_external_sqlite_source`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExternalSyncReport {
    /// Observed host `PRAGMA journal_mode` (never mutated).
    pub external_journal_mode: String,
    /// Completion or safe-defer status.
    pub outcome: ExternalSyncOutcome,
    /// Quantified batch, duration, and heap telemetry.
    pub telemetry: ExternalSyncTelemetry,
}

#[derive(Debug)]
pub(crate) enum ExternalSqlErr {
    Defer(ExternalSyncDeferReason),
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

pub(crate) fn classify_external_sql_err(err: rusqlite::Error) -> ExternalSqlErr {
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

/// Opens `db_path` strictly with `SQLITE_OPEN_READ_ONLY`, configures non-invasive PRAGMAs
/// (`query_only = ON`, `busy_timeout`, `cache_size = -reader_cache_kib`, `mmap_size = 0`),
/// verifies read-back invariants, and returns `(Connection, journal_mode)` without mutating host files.
pub fn open_external_readonly(
    db_path: &Path,
    busy_timeout_ms: u32,
    reader_cache_kib: u32,
) -> Result<(Connection, String), ExternalSyncDeferReason> {
    if !db_path.is_file() {
        return Err(ExternalSyncDeferReason::ReadOnlyAccessUnavailable);
    }
    let flags = OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX;
    let conn =
        Connection::open_with_flags(db_path, flags).map_err(
            |e| match classify_external_sql_err(e) {
                ExternalSqlErr::Defer(r) => r,
                ExternalSqlErr::Fatal(_) => ExternalSyncDeferReason::ReadOnlyAccessUnavailable,
            },
        )?;

    // Clamp to `i32::MAX` because `rusqlite 0.32.1::Connection::busy_timeout` panics above `i32::MAX` ms.
    let clamped_ms = busy_timeout_ms.min(i32::MAX as u32);
    if conn
        .busy_timeout(Duration::from_millis(u64::from(clamped_ms)))
        .is_err()
    {
        return Err(ExternalSyncDeferReason::Busy);
    }

    let pragmas = format!(
        "PRAGMA query_only = ON; PRAGMA cache_size = -{reader_cache_kib}; \
         PRAGMA mmap_size = 0; PRAGMA temp_store = FILE;"
    );
    conn.execute_batch(&pragmas)
        .map_err(|e| match classify_external_sql_err(e) {
            ExternalSqlErr::Defer(r) => r,
            ExternalSqlErr::Fatal(_) => ExternalSyncDeferReason::ReadOnlyAccessUnavailable,
        })?;

    let query_only: i64 = conn
        .pragma_query_value(None, "query_only", |r| r.get(0))
        .map_err(|_| ExternalSyncDeferReason::ReadOnlyAccessUnavailable)?;
    if query_only != 1 {
        return Err(ExternalSyncDeferReason::ReadOnlyAccessUnavailable);
    }

    let journal_mode: String = conn
        .query_row("PRAGMA journal_mode;", [], |r| r.get(0))
        .map_err(|e| match classify_external_sql_err(e) {
            ExternalSqlErr::Defer(r) => r,
            ExternalSqlErr::Fatal(_) => ExternalSyncDeferReason::ReadOnlyAccessUnavailable,
        })?;

    Ok((conn, journal_mode.to_lowercase()))
}

/// Evaluates whether APFS `clonefile` is safe for an external SQLite file.
///
/// Only permitted when host writes are guaranteed frozen AND no companion `-wal` or `-journal`
/// uncommitted sidecars exist; returns `false` for all live WAL databases.
#[must_use]
pub fn can_use_apfs_clonefile(db_path: &Path, journal_mode: &str, write_frozen: bool) -> bool {
    if !write_frozen || journal_mode.eq_ignore_ascii_case("wal") {
        return false;
    }
    let Some(base) = db_path.to_str() else {
        return false;
    };
    !Path::new(&format!("{base}-wal")).exists() && !Path::new(&format!("{base}-journal")).exists()
}
