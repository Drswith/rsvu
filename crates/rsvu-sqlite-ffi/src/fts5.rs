//! Isolated C FFI bridge registering a pure-safe Rust function as an SQLite FTS5 tokenizer.

use rusqlite::{Connection, ffi};
use std::ffi::{CString, c_char, c_int, c_void};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::ptr;

use rsvu_core::RsvuError;

/// SQLite FTS5 `flags` bitmask constants verified against `sqlite3.h`.
const FTS5_TOKENIZE_QUERY: c_int = 0x0001;
const FTS5_TOKENIZE_PREFIX: c_int = 0x0002;
const FTS5_TOKENIZE_DOCUMENT: c_int = 0x0004;
const FTS5_TOKENIZE_AUX: c_int = 0x0008;
const FTS5_TOKEN_COLOCATED: c_int = 0x0001;

// Compile-time ABI verification against bundled `libsqlite3-sys` headers.
const _: () = {
    assert!(ffi::FTS5_TOKENIZE_QUERY as c_int == FTS5_TOKENIZE_QUERY);
    assert!(ffi::FTS5_TOKENIZE_PREFIX as c_int == FTS5_TOKENIZE_PREFIX);
    assert!(ffi::FTS5_TOKENIZE_DOCUMENT as c_int == FTS5_TOKENIZE_DOCUMENT);
    assert!(ffi::FTS5_TOKENIZE_AUX as c_int == FTS5_TOKENIZE_AUX);
    assert!(ffi::FTS5_TOKEN_COLOCATED as c_int == FTS5_TOKEN_COLOCATED);
};

/// Context in which SQLite FTS5 invokes the custom tokenizer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fts5TokenizeMode {
    /// Document indexing or auxiliary highlight/snippet extraction (`COLOCATED` allowed).
    Document,
    /// `MATCH` query or prefix query parsing (`COLOCATED` strictly forbidden by FTS5).
    Query {
        /// True when FTS5 is evaluating a trailing `*` prefix token.
        is_prefix: bool,
    },
}

/// Sink callback invoked by a [`SafeTokenizerFn`] for each emitted token.
pub type TokenSink<'a> = dyn FnMut(&str, usize, usize, bool) -> Result<(), ()> + 'a;

/// Pure safe Rust callback signature invoked by the FFI wrapper.
///
/// The `emit` sink takes `(term, start_byte, end_byte, colocated)` where `start_byte..end_byte`
/// are UTF-8 character boundaries in `text`, and returns `Err(())` if SQLite or invariant checks
/// requested early termination.
pub type SafeTokenizerFn = fn(text: &str, mode: Fts5TokenizeMode, emit: &mut TokenSink<'_>);

#[repr(C)]
struct Fts5TokenizerOpaque {
    _private: [u8; 0],
}

type XTokenFn = unsafe extern "C" fn(
    p_ctx: *mut c_void,
    tflags: c_int,
    p_token: *const c_char,
    n_token: c_int,
    i_start: c_int,
    i_end: c_int,
) -> c_int;

#[repr(C)]
struct Fts5TokenizerVTable {
    x_create: Option<
        unsafe extern "C" fn(
            *mut c_void,
            *mut *const c_char,
            c_int,
            *mut *mut Fts5TokenizerOpaque,
        ) -> c_int,
    >,
    x_delete: Option<unsafe extern "C" fn(*mut Fts5TokenizerOpaque)>,
    x_tokenize: Option<
        unsafe extern "C" fn(
            *mut Fts5TokenizerOpaque,
            *mut c_void,
            c_int,
            *const c_char,
            c_int,
            Option<XTokenFn>,
        ) -> c_int,
    >,
}

#[repr(C)]
struct Fts5Api {
    i_version: c_int,
    x_create_tokenizer: Option<
        unsafe extern "C" fn(
            *mut Fts5Api,
            *const c_char,
            *mut c_void,
            *mut Fts5TokenizerVTable,
            Option<unsafe extern "C" fn(*mut c_void)>,
        ) -> c_int,
    >,
}

struct TokenizerContext {
    callback: SafeTokenizerFn,
}

/// Registers a pure-safe Rust tokenizer under `name` on an open `rusqlite::Connection`.
pub fn register_fts5_tokenizer(
    conn: &Connection,
    name: &str,
    callback: SafeTokenizerFn,
) -> Result<(), RsvuError> {
    let c_name = CString::new(name).map_err(|_| RsvuError::InvalidDomainValue {
        field: "tokenizer_name",
        reason: "tokenizer name cannot contain NUL byte".to_owned(),
    })?;

    // SAFETY: `conn.handle()` yields the valid open `*mut sqlite3` owned by `Connection` for the
    // duration of this synchronous call; `fetch_fts5_api` only prepares, steps, and finalizes a
    // read-only `SELECT fts5(?1)` statement per SQLite's official FTS5 extension protocol.
    #[allow(unsafe_code)]
    let api_ptr = unsafe { fetch_fts5_api(conn.handle()) }?;

    let ctx_box = Box::new(TokenizerContext { callback });
    let user_data = Box::into_raw(ctx_box).cast::<c_void>();

    let mut vtable = Fts5TokenizerVTable {
        x_create: Some(fts5_x_create),
        x_delete: Some(fts5_x_delete),
        x_tokenize: Some(fts5_x_tokenize),
    };

    // SAFETY: `api_ptr` was validated non-null with `i_version >= 2` from SQLite's `"fts5_api_ptr"`
    // pointer-passing interface. If `x_create_tokenizer` is `None` or returns an error (such as
    // `SQLITE_NOMEM` in `fts5CreateTokenizer` before linking `pUserData`), SQLite does NOT invoke
    // `fts5_x_destroy`, so we reclaim `user_data` immediately here; on `SQLITE_OK`, ownership of
    // `user_data` transfers to SQLite and is freed once via `fts5_x_destroy` on connection close.
    #[allow(unsafe_code)]
    let rc = unsafe {
        let Some(create_fn) = (*api_ptr).x_create_tokenizer else {
            drop(Box::from_raw(user_data.cast::<TokenizerContext>()));
            return Err(RsvuError::SelfCheckFailed(
                "fts5_api.xCreateTokenizer is null".to_owned(),
            ));
        };
        let create_rc = create_fn(
            api_ptr,
            c_name.as_ptr(),
            user_data,
            &mut vtable,
            Some(fts5_x_destroy),
        );
        if create_rc != ffi::SQLITE_OK {
            drop(Box::from_raw(user_data.cast::<TokenizerContext>()));
        }
        create_rc
    };

    if rc != ffi::SQLITE_OK {
        return Err(RsvuError::Storage {
            category: "fts5_register",
            detail: format!("xCreateTokenizer failed with SQLite code {rc}"),
        });
    }
    Ok(())
}

#[allow(unsafe_code)]
unsafe fn fetch_fts5_api(db: *mut ffi::sqlite3) -> Result<*mut Fts5Api, RsvuError> {
    let sql = b"SELECT fts5(?1)\0";
    let mut stmt: *mut ffi::sqlite3_stmt = ptr::null_mut();
    // SAFETY: `db` is a live `sqlite3*`, `sql` is NUL-terminated static SQL, and `stmt` is local.
    let prep_rc = unsafe {
        ffi::sqlite3_prepare_v2(
            db,
            sql.as_ptr().cast::<c_char>(),
            -1,
            &mut stmt,
            ptr::null_mut(),
        )
    };
    if prep_rc != ffi::SQLITE_OK || stmt.is_null() {
        if !stmt.is_null() {
            // SAFETY: `stmt` was allocated by `sqlite3_prepare_v2` and must be finalized once.
            unsafe {
                let _ = ffi::sqlite3_finalize(stmt);
            }
        }
        return Err(RsvuError::SelfCheckFailed(format!(
            "SELECT fts5(?1) prepare failed with code {prep_rc}"
        )));
    }

    let mut api_ptr: *mut Fts5Api = ptr::null_mut();
    let ptr_type = b"fts5_api_ptr\0";
    // SAFETY: SQLite 3.20+ `fts5(?1)` expects a pointer to an `fts5_api*` slot tagged with static
    // NUL-terminated `"fts5_api_ptr"` and writes the process-static `fts5_api*` during `step`.
    let step_rc = unsafe {
        let bind_rc = ffi::sqlite3_bind_pointer(
            stmt,
            1,
            (&raw mut api_ptr).cast::<c_void>(),
            ptr_type.as_ptr().cast::<c_char>(),
            None,
        );
        let s_rc = if bind_rc == ffi::SQLITE_OK {
            ffi::sqlite3_step(stmt)
        } else {
            bind_rc
        };
        let _ = ffi::sqlite3_finalize(stmt);
        s_rc
    };

    if step_rc != ffi::SQLITE_ROW || api_ptr.is_null() {
        return Err(RsvuError::SelfCheckFailed(format!(
            "fts5_api pointer lookup failed (step_rc={step_rc})"
        )));
    }
    // SAFETY: `api_ptr` was populated by SQLite's built-in FTS5 module and checked non-null.
    let version = unsafe { (*api_ptr).i_version };
    if version < 2 {
        return Err(RsvuError::SelfCheckFailed(format!(
            "unsupported fts5_api version {version}"
        )));
    }
    Ok(api_ptr)
}

#[allow(unsafe_code)]
unsafe extern "C" fn fts5_x_destroy(p_user_data: *mut c_void) {
    if !p_user_data.is_null() {
        // SAFETY: `p_user_data` was created via `Box::into_raw(Box<TokenizerContext>)` in
        // `register_fts5_tokenizer` and SQLite calls `xDestroy` at most once per registration.
        let _ = catch_unwind(AssertUnwindSafe(|| unsafe {
            drop(Box::from_raw(p_user_data.cast::<TokenizerContext>()));
        }));
    }
}

#[allow(unsafe_code)]
unsafe extern "C" fn fts5_x_create(
    p_user_data: *mut c_void,
    _az_arg: *mut *const c_char,
    _n_arg: c_int,
    pp_out: *mut *mut Fts5TokenizerOpaque,
) -> c_int {
    if p_user_data.is_null() || pp_out.is_null() {
        return ffi::SQLITE_ERROR;
    }
    let res = catch_unwind(AssertUnwindSafe(|| {
        // SAFETY: `p_user_data` points to the live `TokenizerContext` registered on this DB.
        let callback = unsafe { (*p_user_data.cast::<TokenizerContext>()).callback };
        let inst = Box::new(TokenizerContext { callback });
        // SAFETY: `pp_out` was checked non-null and receives ownership of the instance pointer.
        unsafe {
            *pp_out = Box::into_raw(inst).cast::<Fts5TokenizerOpaque>();
        }
        ffi::SQLITE_OK
    }));
    res.unwrap_or(ffi::SQLITE_ERROR)
}

#[allow(unsafe_code)]
unsafe extern "C" fn fts5_x_delete(p_tok: *mut Fts5TokenizerOpaque) {
    if !p_tok.is_null() {
        // SAFETY: `p_tok` was allocated by `fts5_x_create` via `Box::into_raw` and is freed once.
        let _ = catch_unwind(AssertUnwindSafe(|| unsafe {
            drop(Box::from_raw(p_tok.cast::<TokenizerContext>()));
        }));
    }
}

#[allow(unsafe_code)]
unsafe extern "C" fn fts5_x_tokenize(
    p_tok: *mut Fts5TokenizerOpaque,
    p_ctx: *mut c_void,
    flags: c_int,
    p_text: *const c_char,
    n_text: c_int,
    x_token_opt: Option<XTokenFn>,
) -> c_int {
    let outcome = catch_unwind(AssertUnwindSafe(|| {
        if p_tok.is_null() || n_text < 0 {
            return ffi::SQLITE_ERROR;
        }
        let Some(x_token) = x_token_opt else {
            return ffi::SQLITE_ERROR;
        };
        if n_text == 0 {
            return ffi::SQLITE_OK;
        }
        if p_text.is_null() {
            return ffi::SQLITE_ERROR;
        }
        let Ok(byte_len) = usize::try_from(n_text) else {
            return ffi::SQLITE_TOOBIG;
        };

        // SAFETY: `p_tok` is valid for the duration of `xTokenize`; `p_text` is non-null and valid
        // for `byte_len` bytes as guaranteed by SQLite FTS5 (`byte_len > 0` checked above).
        let (callback, raw_bytes) = unsafe {
            (
                (*p_tok.cast::<TokenizerContext>()).callback,
                std::slice::from_raw_parts(p_text.cast::<u8>(), byte_len),
            )
        };

        let mode = if (flags & FTS5_TOKENIZE_QUERY) != 0 {
            Fts5TokenizeMode::Query {
                is_prefix: (flags & FTS5_TOKENIZE_PREFIX) != 0,
            }
        } else {
            Fts5TokenizeMode::Document
        };

        let mut aborted_rc: c_int = ffi::SQLITE_OK;
        let mut base_offset: usize = 0;

        for chunk in raw_bytes.utf8_chunks() {
            let valid = chunk.valid();
            if !valid.is_empty() {
                let mut emit = |term: &str, rel_start: usize, rel_end: usize, colocated: bool| {
                    if term.is_empty() {
                        return Ok(());
                    }
                    if rel_start >= rel_end
                        || rel_end > valid.len()
                        || !valid.is_char_boundary(rel_start)
                        || !valid.is_char_boundary(rel_end)
                    {
                        aborted_rc = ffi::SQLITE_ERROR;
                        return Err(());
                    }
                    let abs_start = base_offset.saturating_add(rel_start);
                    let abs_end = base_offset.saturating_add(rel_end);
                    let (Ok(n_tok), Ok(i_start), Ok(i_end)) = (
                        c_int::try_from(term.len()),
                        c_int::try_from(abs_start),
                        c_int::try_from(abs_end),
                    ) else {
                        aborted_rc = ffi::SQLITE_TOOBIG;
                        return Err(());
                    };
                    let tflags = if colocated && mode == Fts5TokenizeMode::Document {
                        FTS5_TOKEN_COLOCATED
                    } else {
                        0
                    };
                    // SAFETY: `term` is a live Rust `&str` buffer valid across the synchronous
                    // `x_token` call, and `i_start..i_end` fall strictly within `0..=n_text` at
                    // verified UTF-8 character boundaries.
                    let rc = unsafe {
                        x_token(
                            p_ctx,
                            tflags,
                            term.as_ptr().cast::<c_char>(),
                            n_tok,
                            i_start,
                            i_end,
                        )
                    };
                    if rc != ffi::SQLITE_OK {
                        aborted_rc = rc;
                        return Err(());
                    }
                    Ok(())
                };
                callback(valid, mode, &mut emit);
                if aborted_rc != ffi::SQLITE_OK {
                    return aborted_rc;
                }
            }
            base_offset = base_offset
                .saturating_add(valid.len())
                .saturating_add(chunk.invalid().len());
        }
        ffi::SQLITE_OK
    }));

    outcome.unwrap_or(ffi::SQLITE_ERROR)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    static FTS_TEST_LOCK: Mutex<()> = Mutex::new(());

    fn test_whitespace_and_colocated(text: &str, mode: Fts5TokenizeMode, emit: &mut TokenSink<'_>) {
        let mut cursor = 0_usize;
        for part in text.split_whitespace() {
            if let Some(rel) = text[cursor..].find(part) {
                let s = cursor + rel;
                let e = s + part.len();
                let lower = part.to_ascii_lowercase();
                if emit(&lower, s, e, false).is_err() {
                    return;
                }
                if mode == Fts5TokenizeMode::Document && part.contains('_') {
                    for sub in part.split('_').filter(|w| !w.is_empty()) {
                        let sub_l = sub.to_ascii_lowercase();
                        if emit(&sub_l, s, e, true).is_err() {
                            return;
                        }
                    }
                }
                cursor = e;
            }
        }
    }

    #[test]
    fn register_reregister_query_and_cleanup_succeed() -> Result<(), Box<dyn std::error::Error>> {
        let _guard = FTS_TEST_LOCK.lock().map_err(|_| "poisoned")?;
        let conn = Connection::open_in_memory()?;
        register_fts5_tokenizer(&conn, "test_tok", test_whitespace_and_colocated)?;
        register_fts5_tokenizer(&conn, "test_tok", test_whitespace_and_colocated)?;

        conn.execute_batch(
            "CREATE VIRTUAL TABLE docs USING fts5(body, tokenize='test_tok');
             INSERT INTO docs(body) VALUES ('hello parse_gitdir_file world');",
        )?;

        let exact_hits: i64 = conn.query_row(
            "SELECT COUNT(*) FROM docs WHERE docs MATCH '\"parse_gitdir_file\"'",
            [],
            |r| r.get(0),
        )?;
        assert_eq!(exact_hits, 1);

        let sub_hits: i64 = conn.query_row(
            "SELECT COUNT(*) FROM docs WHERE docs MATCH 'gitdir'",
            [],
            |r| r.get(0),
        )?;
        assert_eq!(sub_hits, 1);

        let prefix_hits: i64 = conn.query_row(
            "SELECT COUNT(*) FROM docs WHERE docs MATCH 'parse*'",
            [],
            |r| r.get(0),
        )?;
        assert_eq!(prefix_hits, 1);

        conn.execute("INSERT INTO docs(docs) VALUES('integrity-check')", [])?;
        drop(conn);
        Ok(())
    }

    #[test]
    fn rejects_invalid_utf8_offset_from_callback() -> Result<(), Box<dyn std::error::Error>> {
        let _guard = FTS_TEST_LOCK.lock().map_err(|_| "poisoned")?;
        fn bad_offset_tok(_text: &str, _mode: Fts5TokenizeMode, emit: &mut TokenSink<'_>) {
            let _ = emit("bad", 1, 2, false);
        }

        let conn = Connection::open_in_memory()?;
        register_fts5_tokenizer(&conn, "bad_tok", bad_offset_tok)?;
        conn.execute_batch("CREATE VIRTUAL TABLE bad_docs USING fts5(body, tokenize='bad_tok');")?;
        let res = conn.execute("INSERT INTO bad_docs(body) VALUES ('中文')", []);
        assert!(res.is_err());
        Ok(())
    }

    #[test]
    fn failed_tokenizer_registration_under_oom_reclaims_context_cleanly()
    -> Result<(), Box<dyn std::error::Error>> {
        let _guard = FTS_TEST_LOCK.lock().map_err(|_| "poisoned")?;
        let conn = Connection::open_in_memory()?;
        // Tighten SQLite hard heap limit right above current usage so `fts5CreateTokenizer` OOMs.
        let snap = crate::current_heap_limits();
        let used = u64::try_from(snap.memory_used_bytes.max(1024))?;
        // SAFETY: Setting temporary process-wide limit back to `snap` before returning.
        #[allow(unsafe_code)]
        unsafe {
            let _ = ffi::sqlite3_hard_heap_limit64(i64::try_from(used + 8)?);
        }
        let res = register_fts5_tokenizer(
            &conn,
            &"long_name_".repeat(50),
            test_whitespace_and_colocated,
        );
        // SAFETY: Restoring original hard heap limit (0 = unlimited when snap.hard_limit_bytes == 0).
        #[allow(unsafe_code)]
        unsafe {
            let _ = ffi::sqlite3_hard_heap_limit64(snap.hard_limit_bytes);
        }
        // Regardless of whether allocation succeeded or hit SQLITE_NOMEM, closing `conn` must not crash or double-free.
        if let Err(err) = res {
            assert!(matches!(
                err,
                RsvuError::Storage {
                    category: "fts5_register",
                    ..
                }
            ));
        }
        drop(conn);
        Ok(())
    }
}
