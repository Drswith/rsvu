//! Internal SQLite connection construction and PRAGMA invariant verification helpers.

use rusqlite::{Connection, OpenFlags, OptionalExtension};
use std::fs;
use std::path::Path;

use rsvu_core::RsvuError;
use rsvu_sqlite_ffi::{SafeTokenizerFn, register_fts5_tokenizer};

use crate::budget::WriterInvariants;
use crate::schema::{
    SCHEMA_VERSION, TokenizerKind, ensure_fts_tokenizer, init_schema, map_sql_err, read_global_meta,
};

/// Optional custom FTS5 tokenizer registration attached to every connection in a [`crate::StoragePool`].
#[derive(Clone, Copy)]
pub struct CustomTokenizer {
    /// SQLite FTS5 tokenizer name used inside `tokenize='...'`.
    pub name: &'static str,
    /// Pure safe tokenization callback registered via [`register_fts5_tokenizer`].
    pub callback: SafeTokenizerFn,
}

impl std::fmt::Debug for CustomTokenizer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CustomTokenizer")
            .field("name", &self.name)
            .finish()
    }
}

pub(crate) fn check_writer_invariants(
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

pub(crate) fn verify_reader_pragmas(
    r: &Connection,
    reader_cache_kib: u32,
) -> Result<i64, RsvuError> {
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

pub(crate) fn open_writer_connection(
    db_path: &Path,
    cache_kib: u32,
    tokenizer_kind: TokenizerKind,
    custom_tokenizer: Option<CustomTokenizer>,
    init_and_migrate: bool,
) -> Result<Connection, RsvuError> {
    let flags = OpenFlags::SQLITE_OPEN_READ_WRITE
        | OpenFlags::SQLITE_OPEN_CREATE
        | OpenFlags::SQLITE_OPEN_NO_MUTEX;
    let mut conn = Connection::open_with_flags(db_path, flags).map_err(map_sql_err)?;
    if let Some(custom) = custom_tokenizer {
        register_fts5_tokenizer(&conn, custom.name, custom.callback)?;
    }
    conn.pragma_update(None, "busy_timeout", 1000_i64)
        .map_err(map_sql_err)?;
    if init_and_migrate {
        init_schema(&mut conn)?;
        ensure_fts_tokenizer(&mut conn, tokenizer_kind)?;
    }
    let _: String = conn
        .query_row("PRAGMA journal_mode = WAL;", [], |r| r.get(0))
        .map_err(map_sql_err)?;
    apply_common_pragmas(&conn, cache_kib, 1000)?;
    conn.pragma_update(None, "synchronous", "NORMAL")
        .map_err(map_sql_err)?;
    Ok(conn)
}

pub(crate) fn open_reader_connection(
    db_path: &Path,
    cache_kib: u32,
    custom_tokenizer: Option<CustomTokenizer>,
) -> Result<Connection, RsvuError> {
    let flags = OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX;
    let conn = Connection::open_with_flags(db_path, flags).map_err(map_sql_err)?;
    if let Some(custom) = custom_tokenizer {
        register_fts5_tokenizer(&conn, custom.name, custom.callback)?;
    }
    apply_common_pragmas(&conn, cache_kib, 50)?;
    conn.pragma_update(None, "query_only", true)
        .map_err(map_sql_err)?;
    Ok(conn)
}

/// Opens a bounded read-only, non-creating SQLite connection for latency-critical hooks.
///
/// Fails closed if `db_path` does not exist as a regular file, is empty/uninitialized, or fails
/// `global_meta.schema_version` validation without creating files or rebuilding FTS indexes.
pub fn open_readonly_query_connection(
    db_path: &Path,
    cache_kib: u32,
    busy_timeout_ms: u32,
) -> Result<Connection, RsvuError> {
    open_readonly_query_connection_with_tokenizer(db_path, cache_kib, busy_timeout_ms, None)
}

/// Opens a bounded read-only, non-creating SQLite connection and registers an optional custom
/// FTS5 tokenizer (e.g., `rsvu_code_zh`) for scoped `search` queries without mutating the DB.
pub fn open_readonly_query_connection_with_tokenizer(
    db_path: &Path,
    cache_kib: u32,
    busy_timeout_ms: u32,
    custom_tokenizer: Option<CustomTokenizer>,
) -> Result<Connection, RsvuError> {
    if !db_path.is_file() {
        return Err(RsvuError::Storage {
            category: "db_missing",
            detail: format!("database file does not exist: {}", db_path.display()),
        });
    }
    let flags = OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX;
    let conn = Connection::open_with_flags(db_path, flags).map_err(map_sql_err)?;
    if let Some(custom) = custom_tokenizer {
        register_fts5_tokenizer(&conn, custom.name, custom.callback)?;
    }
    apply_common_pragmas(&conn, cache_kib, i64::from(busy_timeout_ms))?;
    conn.pragma_update(None, "query_only", true)
        .map_err(map_sql_err)?;
    let meta = read_global_meta(&conn)?;
    if meta.schema_version != SCHEMA_VERSION {
        return Err(RsvuError::SelfCheckFailed(format!(
            "unsupported schema_version {} in database, expected {SCHEMA_VERSION}",
            meta.schema_version
        )));
    }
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

pub(crate) fn ensure_private_parent_dir(db_path: &Path) -> Result<(), RsvuError> {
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
