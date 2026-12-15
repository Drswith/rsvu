//! 1-Writer + N-Reader bounded SQLite pool with strict PRAGMA and heap-limit self-checks.

use rusqlite::{Connection, OpenFlags, OptionalExtension};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Condvar, Mutex};

use rsvu_core::RsvuError;
use rsvu_sqlite_ffi::{configure_and_verify_heap_limits, current_heap_limits};

use crate::budget::{MemoryBudget, SelfCheckReport, WriterInvariants};
use crate::schema::{SCHEMA_VERSION, init_schema, map_sql_err, read_global_meta};

/// Thread-safe synchronous SQLite pool with 1 serialized writer and bounded read-only connections.
pub struct StoragePool {
    db_path: PathBuf,
    budget: MemoryBudget,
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
    /// Opens or creates the WAL database at `db_path`, enforces heap limits, and runs self-check.
    pub fn open(db_path: &Path, budget: MemoryBudget) -> Result<Self, RsvuError> {
        budget.validate()?;
        let _ = configure_and_verify_heap_limits(
            budget.soft_heap_limit_bytes,
            budget.hard_heap_limit_bytes,
        )?;

        ensure_private_parent_dir(db_path)?;

        let writer = open_writer_connection(db_path, budget.writer_cache_kib)?;

        let mut reader_vec = Vec::with_capacity(budget.reader_count);
        for _ in 0..budget.reader_count {
            let reader = open_reader_connection(db_path, budget.reader_cache_kib)?;
            let _ = verify_reader_pragmas(&reader, budget.reader_cache_kib)?;
            reader_vec.push(reader);
        }

        let pool = Self {
            db_path: db_path.to_path_buf(),
            budget,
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
            None => open_writer_connection(&self.db_path, self.budget.writer_cache_kib)?,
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

fn check_writer_invariants(
    w: &Connection,
    writer_cache_kib: u32,
) -> Result<WriterInvariants, RsvuError> {
    let jm: String = w
        .query_row("PRAGMA journal_mode;", [], |r| r.get(0))
        .map_err(map_sql_err)?;
    let wc: i64 = w
        .pragma_query_value(None, "cache_size", |r| r.get(0))
        .map_err(map_sql_err)?;
    let mm: i64 = w
        .query_row("PRAGMA mmap_size;", [], |r| r.get(0))
        .optional()
        .map_err(map_sql_err)?
        .unwrap_or(0);
    let ts: i64 = w
        .pragma_query_value(None, "temp_store", |r| r.get(0))
        .map_err(map_sql_err)?;
    let fk: i64 = w
        .pragma_query_value(None, "foreign_keys", |r| r.get(0))
        .map_err(map_sql_err)?;

    let mut stmt = w.prepare("PRAGMA compile_options;").map_err(map_sql_err)?;
    let rows = stmt
        .query_map([], |r| r.get::<_, String>(0))
        .map_err(map_sql_err)?;
    let mut has_fts5 = false;
    let mut has_mem_mgmt = false;
    for opt in rows {
        let s = opt.map_err(map_sql_err)?;
        if s == "ENABLE_FTS5" {
            has_fts5 = true;
        } else if s == "ENABLE_MEMORY_MANAGEMENT" {
            has_mem_mgmt = true;
        }
    }

    if !jm.eq_ignore_ascii_case("wal") {
        return Err(RsvuError::SelfCheckFailed(format!(
            "expected WAL mode, got '{jm}'"
        )));
    }
    let expected_w = -i64::from(writer_cache_kib);
    if wc != expected_w || mm != 0 || ts != 1 || fk != 1 {
        return Err(RsvuError::SelfCheckFailed(format!(
            "writer pragma mismatch: cache={wc}, mmap={mm}, temp_store={ts}, foreign_keys={fk}"
        )));
    }
    if !has_fts5 || !has_mem_mgmt {
        return Err(RsvuError::SelfCheckFailed(format!(
            "missing SQLite compile options: fts5={has_fts5}, memory_management={has_mem_mgmt}"
        )));
    }
    let global_meta = read_global_meta(w)?;
    if global_meta.schema_version != SCHEMA_VERSION {
        return Err(RsvuError::SelfCheckFailed(format!(
            "unsupported schema_version {} in global_meta, expected {SCHEMA_VERSION}",
            global_meta.schema_version
        )));
    }
    Ok(WriterInvariants {
        schema_version: global_meta.schema_version,
        journal_mode: jm,
        writer_cache: wc,
        mmap_size: mm,
        temp_store: ts,
        fts5_enabled: has_fts5,
        memory_management_enabled: has_mem_mgmt,
        policy_versions: global_meta.policy_versions,
    })
}

fn verify_reader_pragmas(r: &Connection, reader_cache_kib: u32) -> Result<i64, RsvuError> {
    let rc: i64 = r
        .pragma_query_value(None, "cache_size", |row| row.get(0))
        .map_err(map_sql_err)?;
    let qo: i64 = r
        .pragma_query_value(None, "query_only", |row| row.get(0))
        .map_err(map_sql_err)?;
    let mm: i64 = r
        .query_row("PRAGMA mmap_size;", [], |row| row.get(0))
        .optional()
        .map_err(map_sql_err)?
        .unwrap_or(0);
    let ts: i64 = r
        .pragma_query_value(None, "temp_store", |row| row.get(0))
        .map_err(map_sql_err)?;
    let fk: i64 = r
        .pragma_query_value(None, "foreign_keys", |row| row.get(0))
        .map_err(map_sql_err)?;
    let expected_r = -i64::from(reader_cache_kib);
    if rc != expected_r || qo != 1 || mm != 0 || ts != 1 || fk != 1 {
        return Err(RsvuError::SelfCheckFailed(format!(
            "reader pragma mismatch: cache={rc}, query_only={qo}, mmap={mm}, temp_store={ts}, foreign_keys={fk}"
        )));
    }
    Ok(rc)
}

fn open_writer_connection(db_path: &Path, cache_kib: u32) -> Result<Connection, RsvuError> {
    let flags = OpenFlags::SQLITE_OPEN_READ_WRITE
        | OpenFlags::SQLITE_OPEN_CREATE
        | OpenFlags::SQLITE_OPEN_NO_MUTEX;
    let mut conn = Connection::open_with_flags(db_path, flags).map_err(map_sql_err)?;
    conn.pragma_update(None, "busy_timeout", 1000_i64)
        .map_err(map_sql_err)?;
    init_schema(&mut conn)?;
    let _: String = conn
        .query_row("PRAGMA journal_mode = WAL;", [], |r| r.get(0))
        .map_err(map_sql_err)?;
    apply_common_pragmas(&conn, cache_kib, 1000)?;
    conn.pragma_update(None, "synchronous", "NORMAL")
        .map_err(map_sql_err)?;
    Ok(conn)
}

fn open_reader_connection(db_path: &Path, cache_kib: u32) -> Result<Connection, RsvuError> {
    let flags = OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX;
    let conn = Connection::open_with_flags(db_path, flags).map_err(map_sql_err)?;
    apply_common_pragmas(&conn, cache_kib, 50)?;
    conn.pragma_update(None, "query_only", true)
        .map_err(map_sql_err)?;
    Ok(conn)
}

fn apply_common_pragmas(
    conn: &Connection,
    cache_kib: u32,
    busy_timeout_ms: i64,
) -> Result<(), RsvuError> {
    let neg_kib = -i64::from(cache_kib);
    conn.pragma_update(None, "busy_timeout", busy_timeout_ms)
        .map_err(map_sql_err)?;
    conn.pragma_update(None, "foreign_keys", true)
        .map_err(map_sql_err)?;
    conn.pragma_update(None, "cache_size", neg_kib)
        .map_err(map_sql_err)?;
    conn.pragma_update(None, "mmap_size", 0_i64)
        .map_err(map_sql_err)?;
    conn.pragma_update(None, "temp_store", "FILE")
        .map_err(map_sql_err)?;
    Ok(())
}

fn ensure_private_parent_dir(db_path: &Path) -> Result<(), RsvuError> {
    if let Some(parent) = db_path.parent()
        && !parent.as_os_str().is_empty()
        && !parent.exists()
    {
        fs::create_dir_all(parent).map_err(|e| RsvuError::Storage {
            category: "fs_mkdir",
            detail: e.kind().to_string(),
        })?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = fs::set_permissions(parent, fs::Permissions::from_mode(0o700));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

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
