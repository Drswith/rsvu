//! Isolated C FFI boundary for SQLite process-global heap limits, memory reclamation, and FTS5 tokenizers.
#![deny(unsafe_code)]
#![deny(clippy::undocumented_unsafe_blocks)]

pub mod fts5;

use rusqlite::ffi;
use serde::{Deserialize, Serialize};

use rsvu_core::RsvuError;

pub use fts5::{Fts5TokenizeMode, SafeTokenizerFn, TokenSink, register_fts5_tokenizer};

/// Point-in-time snapshot of SQLite global allocator limits and current usage.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct HeapLimitSnapshot {
    /// Active `sqlite3_soft_heap_limit64` in bytes.
    pub soft_limit_bytes: i64,
    /// Active `sqlite3_hard_heap_limit64` in bytes.
    pub hard_limit_bytes: i64,
    /// Current bytes allocated by SQLite (`sqlite3_memory_used`).
    pub memory_used_bytes: i64,
    /// Peak bytes allocated by SQLite (`sqlite3_memory_highwater`).
    pub memory_highwater_bytes: i64,
}

/// Applies process-wide SQLite hard and soft heap limits, then reads both back to verify enforcement.
pub fn configure_and_verify_heap_limits(
    soft_bytes: u64,
    hard_bytes: u64,
) -> Result<HeapLimitSnapshot, RsvuError> {
    if soft_bytes == 0 || hard_bytes == 0 || soft_bytes > hard_bytes {
        return Err(RsvuError::InvalidMemoryBudget(format!(
            "soft_bytes ({soft_bytes}) and hard_bytes ({hard_bytes}) must satisfy 0 < soft <= hard"
        )));
    }
    let req_soft = i64::try_from(soft_bytes)
        .map_err(|_| RsvuError::InvalidMemoryBudget("soft_bytes exceeds i64::MAX".to_owned()))?;
    let req_hard = i64::try_from(hard_bytes)
        .map_err(|_| RsvuError::InvalidMemoryBudget("hard_bytes exceeds i64::MAX".to_owned()))?;

    // SAFETY: `sqlite3_hard_heap_limit64` and `sqlite3_soft_heap_limit64` take plain 64-bit signed
    // integers, dereference no caller pointers, and synchronize internally via SQLite's global mutex.
    #[allow(unsafe_code)]
    unsafe {
        let _ = ffi::sqlite3_hard_heap_limit64(req_hard);
        let _ = ffi::sqlite3_soft_heap_limit64(req_soft);
    }

    let snap = current_heap_limits();
    if snap.hard_limit_bytes != req_hard || snap.soft_limit_bytes != req_soft {
        return Err(RsvuError::HeapLimitMismatch {
            req_soft: soft_bytes,
            req_hard: hard_bytes,
            act_soft: snap.soft_limit_bytes,
            act_hard: snap.hard_limit_bytes,
        });
    }
    Ok(snap)
}

/// Queries current SQLite heap limits (passing `-1` leaves configured limits unchanged) and usage.
#[must_use]
pub fn current_heap_limits() -> HeapLimitSnapshot {
    // SAFETY: Passing `-1` to `sqlite3_soft_heap_limit64` and `sqlite3_hard_heap_limit64` is the
    // documented read-only query mode; `sqlite3_memory_used` and `sqlite3_memory_highwater(0)` are
    // thread-safe mutex-guarded reads taking no caller pointers.
    #[allow(unsafe_code)]
    unsafe {
        HeapLimitSnapshot {
            soft_limit_bytes: ffi::sqlite3_soft_heap_limit64(-1),
            hard_limit_bytes: ffi::sqlite3_hard_heap_limit64(-1),
            memory_used_bytes: ffi::sqlite3_memory_used(),
            memory_highwater_bytes: ffi::sqlite3_memory_highwater(0),
        }
    }
}

/// Requests SQLite to free up to `target_bytes` of clean page-cache memory across connections.
#[must_use]
pub fn release_reclaimable_memory(target_bytes: i32) -> i32 {
    if target_bytes <= 0 {
        return 0;
    }
    // SAFETY: `sqlite3_release_memory` accepts a plain `c_int` byte target, dereferences no
    // caller pointers, and is thread-safe under `SQLITE_ENABLE_MEMORY_MANAGEMENT` (or a safe no-op
    // returning 0 when disabled).
    #[allow(unsafe_code)]
    unsafe {
        ffi::sqlite3_release_memory(target_bytes)
    }
}
