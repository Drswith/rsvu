//! 1-Writer + N-Reader bounded SQLite pool with strict PRAGMA and heap-limit self-checks.

use rusqlite::{Connection, InterruptHandle};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Condvar, Mutex};
use std::time::{Duration, Instant};

use rsvu_core::RsvuError;
use rsvu_sqlite_ffi::{configure_and_verify_heap_limits, current_heap_limits};

use crate::budget::{MemoryBudget, SelfCheckReport};
use crate::pool_conn::{
    CustomTokenizer, check_writer_invariants, ensure_private_parent_dir, open_reader_connection,
    open_writer_connection, verify_reader_pragmas,
};
use crate::schema::TokenizerKind;

/// Thread-safe synchronous SQLite pool with 1 serialized writer and bounded read-only connections.
pub struct StoragePool {
    db_path: PathBuf,
    budget: MemoryBudget,
    tokenizer_kind: TokenizerKind,
    custom_tokenizer: Option<CustomTokenizer>,
    writer: Mutex<Option<Connection>>,
    readers: (Mutex<Vec<Connection>>, Condvar),
}

struct ReaderSlot<'a> {
    pool: &'a StoragePool,
    conn: Option<Connection>,
}

impl Drop for ReaderSlot<'_> {
    fn drop(&mut self) {
        if let Some(conn) = self.conn.take() {
            self.pool.return_reader(conn);
        }
    }
}

impl StoragePool {
    /// Opens or creates the WAL database using the baseline `unicode61` tokenizer.
    pub fn open(db_path: &Path, budget: MemoryBudget) -> Result<Self, RsvuError> {
        Self::open_with_tokenizer(db_path, budget, TokenizerKind::Unicode61, None)
    }

    /// Opens or creates the WAL database, registers `custom_tokenizer` on every connection,
    /// ensures `fts_messages` uses `tokenizer_kind`, enforces heap limits, and runs self-check.
    pub fn open_with_tokenizer(
        db_path: &Path,
        budget: MemoryBudget,
        tokenizer_kind: TokenizerKind,
        custom_tokenizer: Option<CustomTokenizer>,
    ) -> Result<Self, RsvuError> {
        if tokenizer_kind == TokenizerKind::RsvuCodeZhV1 {
            let Some(custom) = custom_tokenizer else {
                return Err(RsvuError::SelfCheckFailed(
                    "RsvuCodeZhV1 requires a CustomTokenizer registration".to_owned(),
                ));
            };
            if custom.name != tokenizer_kind.sql_clause() {
                return Err(RsvuError::SelfCheckFailed(format!(
                    "custom tokenizer name '{}' does not match '{}'",
                    custom.name,
                    tokenizer_kind.sql_clause()
                )));
            }
        }

        budget.validate()?;
        let _ = configure_and_verify_heap_limits(
            budget.soft_heap_limit_bytes,
            budget.hard_heap_limit_bytes,
        )?;

        ensure_private_parent_dir(db_path)?;

        let writer = open_writer_connection(
            db_path,
            budget.writer_cache_kib,
            tokenizer_kind,
            custom_tokenizer,
            true,
        )?;

        let mut reader_vec = Vec::with_capacity(budget.reader_count);
        for _ in 0..budget.reader_count {
            let reader =
                open_reader_connection(db_path, budget.reader_cache_kib, custom_tokenizer)?;
            let _ = verify_reader_pragmas(&reader, budget.reader_cache_kib)?;
            reader_vec.push(reader);
        }

        let pool = Self {
            db_path: db_path.to_path_buf(),
            budget,
            tokenizer_kind,
            custom_tokenizer,
            writer: Mutex::new(Some(writer)),
            readers: (Mutex::new(reader_vec), Condvar::new()),
        };
        let _ = pool.self_check()?;
        Ok(pool)
    }

    /// Returns the database file path.
    #[must_use]
    pub fn db_path(&self) -> &Path {
        &self.db_path
    }

    /// Returns the active memory budget.
    #[must_use]
    pub const fn budget(&self) -> MemoryBudget {
        self.budget
    }

    /// Returns the active FTS5 tokenizer configured for this pool.
    #[must_use]
    pub const fn tokenizer_kind(&self) -> TokenizerKind {
        self.tokenizer_kind
    }

    /// Executes a closure with exclusive access to the single writer connection.
    ///
    /// Guarantees no writer connection with an open uncommitted transaction is ever reused:
    /// cleans up via `ROLLBACK` or drops the tainted connection so the next call reopens cleanly.
    pub fn with_writer<T, F>(&self, f: F) -> Result<T, RsvuError>
    where
        F: FnOnce(&mut Connection) -> Result<T, RsvuError>,
    {
        let mut guard = self.writer.lock().map_err(|_| RsvuError::LockPoisoned)?;
        let mut conn = match guard.take() {
            Some(c) => c,
            None => open_writer_connection(
                &self.db_path,
                self.budget.writer_cache_kib,
                self.tokenizer_kind,
                self.custom_tokenizer,
                false,
            )?,
        };
        let res = f(&mut conn);
        if !conn.is_autocommit() {
            let rb = conn.execute_batch("ROLLBACK;");
            if rb.is_err() || !conn.is_autocommit() {
                drop(conn);
                return match res {
                    Err(e) => Err(e),
                    Ok(_) => Err(RsvuError::Storage {
                        category: "sqlite_rollback",
                        detail: match rb {
                            Err(e) => format!("failed to roll back dirty writer tx: {e}"),
                            Ok(()) => "writer remained non-autocommit after rollback".to_owned(),
                        },
                    }),
                };
            }
            *guard = Some(conn);
            return match res {
                Err(e) => Err(e),
                Ok(_) => Err(RsvuError::Storage {
                    category: "sqlite_rollback",
                    detail: "writer closure left an active uncommitted transaction".to_owned(),
                }),
            };
        }
        *guard = Some(conn);
        res
    }

    /// Checks out a bounded read-only connection, executes `f`, and returns it on drop.
    pub fn with_reader<T, F>(&self, f: F) -> Result<T, RsvuError>
    where
        F: FnOnce(&Connection) -> Result<T, RsvuError>,
    {
        let (lock, cvar) = &self.readers;
        let mut guard = lock.lock().map_err(|_| RsvuError::LockPoisoned)?;
        let conn = loop {
            if let Some(c) = guard.pop() {
                break c;
            }
            guard = cvar.wait(guard).map_err(|_| RsvuError::LockPoisoned)?;
        };
        drop(guard);

        let slot = ReaderSlot {
            pool: self,
            conn: Some(conn),
        };
        let Some(conn_ref) = slot.conn.as_ref() else {
            return Err(RsvuError::SelfCheckFailed("empty reader slot".to_owned()));
        };
        f(conn_ref)
    }

    /// Checks out a read-only connection with timeout & cancellation support.
    ///
    /// Supplies the connection's SQLite [`InterruptHandle`] to `on_acquire` immediately after
    /// checkout and runs `on_release` strictly before returning the connection to the pool so
    /// callers can detach any interrupt handle prior to reuse.
    pub fn with_reader_cancellable<T, F, R>(
        &self,
        cancel: &AtomicBool,
        timeout: Duration,
        on_acquire: impl FnOnce(InterruptHandle),
        on_release: R,
        f: F,
    ) -> Result<T, RsvuError>
    where
        R: FnOnce(),
        F: FnOnce(&Connection) -> Result<T, RsvuError>,
    {
        struct ReleaseGuard<R: FnOnce()>(Option<R>);
        impl<R: FnOnce()> Drop for ReleaseGuard<R> {
            fn drop(&mut self) {
                if let Some(cb) = self.0.take() {
                    cb();
                }
            }
        }

        let deadline = Instant::now() + timeout;
        let (lock, cvar) = &self.readers;
        let mut guard = lock.lock().map_err(|_| RsvuError::LockPoisoned)?;
        let conn = loop {
            if cancel.load(Ordering::Acquire) {
                return Err(RsvuError::Cancelled);
            }
            if let Some(c) = guard.pop() {
                break c;
            }
            let now = Instant::now();
            if now >= deadline {
                return Err(RsvuError::SqliteBusy);
            }
            let wait_slice = deadline
                .saturating_duration_since(now)
                .min(Duration::from_millis(10));
            let (next_guard, _) = cvar
                .wait_timeout(guard, wait_slice)
                .map_err(|_| RsvuError::LockPoisoned)?;
            guard = next_guard;
        };
        drop(guard);

        let slot = ReaderSlot {
            pool: self,
            conn: Some(conn),
        };
        let _release_guard = ReleaseGuard(Some(on_release));
        let Some(conn_ref) = slot.conn.as_ref() else {
            return Err(RsvuError::SelfCheckFailed("empty reader slot".to_owned()));
        };
        on_acquire(conn_ref.get_interrupt_handle());
        if cancel.load(Ordering::Acquire) {
            return Err(RsvuError::Cancelled);
        }
        let out = f(conn_ref);
        if cancel.load(Ordering::Acquire) {
            return Err(RsvuError::Cancelled);
        }
        out
    }

    fn checkout_reader_with_timeout(&self, timeout: Duration) -> Result<ReaderSlot<'_>, RsvuError> {
        let deadline = Instant::now() + timeout;
        let (lock, cvar) = &self.readers;
        let mut guard = lock.lock().map_err(|_| RsvuError::LockPoisoned)?;
        let conn = loop {
            if let Some(c) = guard.pop() {
                break c;
            }
            let now = Instant::now();
            if now >= deadline {
                return Err(RsvuError::SqliteBusy);
            }
            let wait_slice = deadline
                .saturating_duration_since(now)
                .min(Duration::from_millis(10));
            let (next_guard, _) = cvar
                .wait_timeout(guard, wait_slice)
                .map_err(|_| RsvuError::LockPoisoned)?;
            guard = next_guard;
        };
        drop(guard);
        Ok(ReaderSlot {
            pool: self,
            conn: Some(conn),
        })
    }

    /// Checks out a bounded read-only connection within `timeout`, returning `SqliteBusy` if elapsed.
    pub fn with_reader_timeout<T, F>(&self, timeout: Duration, f: F) -> Result<T, RsvuError>
    where
        F: FnOnce(&Connection) -> Result<T, RsvuError>,
    {
        let slot = self.checkout_reader_with_timeout(timeout)?;
        let Some(conn_ref) = slot.conn.as_ref() else {
            return Err(RsvuError::SelfCheckFailed("empty reader slot".to_owned()));
        };
        f(conn_ref)
    }

    /// Reserves one bounded reader slot from this pool for an external source read pass.
    ///
    /// Flushes idle cached pages on the held internal reader via `PRAGMA shrink_memory` and
    /// supplies `budget.reader_cache_kib` so the external connection stays inside the unified
    /// `sqlite3_hard_heap_limit64` quota (`DRS-204`).
    pub fn with_external_reader_slot<T, F>(&self, timeout: Duration, f: F) -> Result<T, RsvuError>
    where
        F: FnOnce(u32) -> Result<T, RsvuError>,
    {
        let slot = self.checkout_reader_with_timeout(timeout)?;
        if let Some(conn_ref) = slot.conn.as_ref() {
            let _ = conn_ref.execute_batch("PRAGMA shrink_memory;");
        }
        f(self.budget.reader_cache_kib)
    }

    /// Reads back PRAGMAs, compile options, and global heap limits to verify runtime invariants.
    pub fn self_check(&self) -> Result<SelfCheckReport, RsvuError> {
        let writer_inv =
            self.with_writer(|w| check_writer_invariants(w, self.budget.writer_cache_kib))?;

        let (reader_cache, verified_reader_count) = {
            let guard = self.readers.0.lock().map_err(|_| RsvuError::LockPoisoned)?;
            if guard.is_empty() {
                drop(guard);
                let rc =
                    self.with_reader(|r| verify_reader_pragmas(r, self.budget.reader_cache_kib))?;
                (rc, 1usize)
            } else {
                let mut rc_val = 0_i64;
                for r in guard.iter() {
                    rc_val = verify_reader_pragmas(r, self.budget.reader_cache_kib)?;
                }
                (rc_val, guard.len())
            }
        };

        let heap = current_heap_limits();
        let req_hard = i64::try_from(self.budget.hard_heap_limit_bytes).map_err(|_| {
            RsvuError::InvalidMemoryBudget("hard_heap_limit exceeds i64".to_owned())
        })?;
        let req_soft = i64::try_from(self.budget.soft_heap_limit_bytes).map_err(|_| {
            RsvuError::InvalidMemoryBudget("soft_heap_limit exceeds i64".to_owned())
        })?;
        if heap.hard_limit_bytes != req_hard || heap.soft_limit_bytes != req_soft {
            return Err(RsvuError::HeapLimitMismatch {
                req_soft: self.budget.soft_heap_limit_bytes,
                req_hard: self.budget.hard_heap_limit_bytes,
                act_soft: heap.soft_limit_bytes,
                act_hard: heap.hard_limit_bytes,
            });
        }

        Ok(SelfCheckReport {
            schema_version: writer_inv.schema_version,
            journal_mode: writer_inv.journal_mode.to_lowercase(),
            writer_cache_size_pragma: writer_inv.writer_cache,
            reader_cache_size_pragma: reader_cache,
            verified_reader_count,
            mmap_size_pragma: writer_inv.mmap_size,
            temp_store_pragma: writer_inv.temp_store,
            fts5_enabled: writer_inv.fts5_enabled,
            memory_management_enabled: writer_inv.memory_management_enabled,
            heap,
            policy_versions: writer_inv.policy_versions,
        })
    }

    fn return_reader(&self, conn: Connection) {
        let (lock, cvar) = &self.readers;
        match lock.lock() {
            Ok(mut guard) => guard.push(conn),
            Err(poisoned) => poisoned.into_inner().push(conn),
        }
        cvar.notify_one();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::map_sql_err;

    #[test]
    fn pool_self_check_verifies_wal_pragmas_and_heap_limits()
    -> Result<(), Box<dyn std::error::Error>> {
        let tmp = tempfile::tempdir()?;
        let db_path = tmp.path().join("rsvu-test.db");
        let pool = StoragePool::open(&db_path, MemoryBudget::default())?;
        let report = pool.self_check()?;

        assert_eq!(report.journal_mode, "wal");
        assert_eq!(report.writer_cache_size_pragma, -8192);
        assert_eq!(report.reader_cache_size_pragma, -4096);
        assert_eq!(report.verified_reader_count, 2);
        assert_eq!(report.mmap_size_pragma, 0);
        assert_eq!(report.temp_store_pragma, 1);
        assert!(report.fts5_enabled);
        assert!(report.memory_management_enabled);
        assert_eq!(report.heap.hard_limit_bytes, 32 * 1024 * 1024);
        assert_eq!(report.heap.soft_limit_bytes, 22 * 1024 * 1024);
        Ok(())
    }

    #[test]
    fn with_writer_cleans_or_replaces_dirty_transaction_before_reuse()
    -> Result<(), Box<dyn std::error::Error>> {
        let tmp = tempfile::tempdir()?;
        let db_path = tmp.path().join("dirty-writer.db");
        let pool = StoragePool::open(&db_path, MemoryBudget::default())?;

        let err = pool.with_writer(|w| {
            w.execute_batch("BEGIN IMMEDIATE;").map_err(map_sql_err)?;
            assert!(!w.is_autocommit());
            Err::<(), _>(RsvuError::SqliteBusy)
        });
        assert!(matches!(err, Err(RsvuError::SqliteBusy)));

        pool.with_writer(|w| {
            assert!(w.is_autocommit());
            let tx = w
                .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
                .map_err(map_sql_err)?;
            tx.commit().map_err(map_sql_err)?;
            Ok(())
        })?;
        Ok(())
    }
}
