//! Pure in-memory bounded `Online Backup` cold-snapshot fallback (`DRS-204`).
//!
//! Copies strictly into an in-memory SQLite database constrained by `sqlite3_hard_heap_limit64`
//! so unredacted external session data is never written to temporary files on disk.

use std::thread;
use std::time::{Duration, Instant};

use rusqlite::backup::{Backup, StepResult};
use rusqlite::{Connection, ErrorCode};
use serde::{Deserialize, Serialize};

use crate::external_wal::ExternalSyncDeferReason;

/// Hard resource & time ceilings preventing `Online Backup` from thrashing or resetting forever.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackupFallbackPolicy {
    /// Enable cold-snapshot fallback when external DB is non-WAL (default `true`).
    pub enabled: bool,
    /// Total wall-clock budget for the entire snapshot copy before aborting (default `3s`).
    pub max_total_duration: Duration,
    /// Maximum `SQLITE_BUSY` / `SQLITE_LOCKED` backoff retries permitted.
    pub max_busy_retries: u32,
    /// Maximum backup progress restarts caused by concurrent host writes before aborting.
    pub max_backup_restarts: u32,
    /// Page count copied per `Backup::step` call.
    pub pages_per_step: i32,
}

impl Default for BackupFallbackPolicy {
    fn default() -> Self {
        Self {
            enabled: true,
            max_total_duration: Duration::from_secs(3),
            max_busy_retries: 5,
            max_backup_restarts: 3,
            pages_per_step: 64,
        }
    }
}

fn is_busy_sqlite_err(err: &rusqlite::Error) -> bool {
    matches!(
        err,
        rusqlite::Error::SqliteFailure(
            rusqlite::ffi::Error {
                code: ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked,
                ..
            },
            _
        )
    )
}

/// Copies a bounded cold snapshot from `src_conn` strictly into an in-memory SQLite connection.
///
/// Zero bytes are ever persisted to disk. Aborts and drops the in-memory connection immediately if
/// total wall time, busy retries, concurrent write restarts, or `SQLITE_NOMEM` exceed budgets.
pub(crate) fn create_bounded_cold_snapshot(
    src_conn: &Connection,
    reader_cache_kib: u32,
    policy: &BackupFallbackPolicy,
) -> Result<(Connection, u32), ExternalSyncDeferReason> {
    if !policy.enabled {
        return Err(ExternalSyncDeferReason::BackupBudgetExceeded);
    }

    let mut dst_conn =
        Connection::open_in_memory().map_err(|_| ExternalSyncDeferReason::BackupBudgetExceeded)?;
    dst_conn
        .execute_batch(&format!(
            "PRAGMA cache_size = -{reader_cache_kib}; PRAGMA mmap_size = 0; PRAGMA temp_store = MEMORY;"
        ))
        .map_err(|_| ExternalSyncDeferReason::BackupBudgetExceeded)?;

    let backup = Backup::new(src_conn, &mut dst_conn)
        .map_err(|_| ExternalSyncDeferReason::BackupBudgetExceeded)?;

    let deadline = Instant::now() + policy.max_total_duration;
    let mut busy_retries = 0_u32;
    let mut restarts = 0_u32;
    let mut prev_remaining: Option<i32> = None;

    loop {
        if Instant::now() >= deadline {
            return Err(ExternalSyncDeferReason::BackupBudgetExceeded);
        }
        match backup.step(policy.pages_per_step.max(1)) {
            Ok(StepResult::Done) => {
                drop(backup);
                dst_conn
                    .execute_batch("PRAGMA query_only = ON;")
                    .map_err(|_| ExternalSyncDeferReason::BackupBudgetExceeded)?;
                let qo: i64 = dst_conn
                    .pragma_query_value(None, "query_only", |r| r.get(0))
                    .map_err(|_| ExternalSyncDeferReason::BackupBudgetExceeded)?;
                if qo != 1 {
                    return Err(ExternalSyncDeferReason::BackupBudgetExceeded);
                }
                return Ok((dst_conn, restarts));
            }
            Ok(StepResult::More) => {
                let rem = backup.progress().remaining;
                if let Some(prev) = prev_remaining
                    && rem > prev
                {
                    restarts = restarts.saturating_add(1);
                    if restarts > policy.max_backup_restarts {
                        return Err(ExternalSyncDeferReason::BackupBudgetExceeded);
                    }
                }
                prev_remaining = Some(rem);
            }
            Ok(StepResult::Busy | StepResult::Locked) => {
                busy_retries = busy_retries.saturating_add(1);
                if busy_retries > policy.max_busy_retries || Instant::now() >= deadline {
                    return Err(ExternalSyncDeferReason::BackupBudgetExceeded);
                }
                let rem_time = deadline.saturating_duration_since(Instant::now());
                thread::sleep(rem_time.min(Duration::from_millis(5)));
            }
            Ok(_) => return Err(ExternalSyncDeferReason::BackupBudgetExceeded),
            Err(err) if is_busy_sqlite_err(&err) => {
                busy_retries = busy_retries.saturating_add(1);
                if busy_retries > policy.max_busy_retries || Instant::now() >= deadline {
                    return Err(ExternalSyncDeferReason::BackupBudgetExceeded);
                }
                let rem_time = deadline.saturating_duration_since(Instant::now());
                thread::sleep(rem_time.min(Duration::from_millis(5)));
            }
            Err(_) => return Err(ExternalSyncDeferReason::BackupBudgetExceeded),
        }
    }
}
