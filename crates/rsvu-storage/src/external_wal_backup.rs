//! Bounded cold-snapshot `Online Backup` fallback for non-WAL or legacy external databases (`DRS-204`).

use std::fs;
use std::path::{Path, PathBuf};
use std::thread;
use std::time::{Duration, Instant};

use rusqlite::backup::{Backup, StepResult};
use rusqlite::{Connection, ErrorCode, OpenFlags};
use serde::{Deserialize, Serialize};

use crate::external_wal::{ExternalSyncDeferReason, classify_external_sql_err};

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

/// RAII guard owning a temporary snapshot DB file and cleaning up all SQLite sidecars on drop.
pub(crate) struct TempSnapshotGuard {
    db_path: PathBuf,
}

impl TempSnapshotGuard {
    pub(crate) fn path(&self) -> &Path {
        &self.db_path
    }
}

impl Drop for TempSnapshotGuard {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.db_path);
        if let Some(base) = self.db_path.to_str() {
            for suffix in ["-wal", "-shm", "-journal"] {
                let _ = fs::remove_file(format!("{base}{suffix}"));
            }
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

/// Copies a bounded cold snapshot from `src_conn` into a unique file inside `temp_dir`.
///
/// Aborts and removes incomplete temporary files immediately if total wall time, busy retries,
/// or concurrent write restarts exceed `policy`.
pub(crate) fn create_bounded_cold_snapshot(
    src_conn: &Connection,
    temp_dir: &Path,
    reader_cache_kib: u32,
    policy: &BackupFallbackPolicy,
) -> Result<(TempSnapshotGuard, u32), ExternalSyncDeferReason> {
    if !policy.enabled {
        return Err(ExternalSyncDeferReason::BackupBudgetExceeded);
    }

    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    let snap_path = temp_dir.join(format!("rsvu_ext_snap_{}_{}.db", std::process::id(), nanos));
    let guard = TempSnapshotGuard {
        db_path: snap_path.clone(),
    };

    let dst_flags = OpenFlags::SQLITE_OPEN_READ_WRITE
        | OpenFlags::SQLITE_OPEN_CREATE
        | OpenFlags::SQLITE_OPEN_NO_MUTEX;
    let mut dst_conn = Connection::open_with_flags(&snap_path, dst_flags).map_err(|e| {
        match classify_external_sql_err(e) {
            crate::external_wal::ExternalSqlErr::Defer(r) => r,
            crate::external_wal::ExternalSqlErr::Fatal(_) => {
                ExternalSyncDeferReason::BackupBudgetExceeded
            }
        }
    })?;
    let _ = dst_conn.execute_batch(&format!(
        "PRAGMA journal_mode = DELETE; PRAGMA synchronous = OFF; PRAGMA cache_size = -{reader_cache_kib}; PRAGMA temp_store = FILE;"
    ));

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
                drop(dst_conn);
                return Ok((guard, restarts));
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
