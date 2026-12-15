//! Structured, discriminable error types across `rsvu` subsystems.

use std::path::PathBuf;

/// Primary error enum distinguishing recoverable operational conditions from fatal errors.
#[derive(Debug, thiserror::Error)]
pub enum RsvuError {
    /// Validation failure when constructing a strong domain type.
    #[error("invalid domain value for {field}: {reason}")]
    InvalidDomainValue {
        /// Domain type or field name.
        field: &'static str,
        /// Concrete validation failure reason.
        reason: String,
    },

    /// Target working directory lacks read/traverse permissions; recall scope must not widen.
    #[error("access denied while resolving scope for path: {path}")]
    ScopeAccessDenied {
        /// Path that failed permission check.
        path: PathBuf,
    },

    /// Target working directory does not exist or has a malformed Git pointer.
    #[error("unable to resolve scope for path {path}: {reason}")]
    ScopeUnresolvable {
        /// Path requested by caller.
        path: PathBuf,
        /// Resolution failure summary.
        reason: String,
    },

    /// Invalid SQLite memory budget configuration.
    #[error("invalid SQLite memory budget: {0}")]
    InvalidMemoryBudget(String),

    /// SQLite heap limit verification failed on startup read-back.
    #[error(
        "SQLite heap limit mismatch: requested ({req_soft}, {req_hard}), actual ({act_soft}, {act_hard})"
    )]
    HeapLimitMismatch {
        /// Requested soft limit in bytes.
        req_soft: u64,
        /// Requested hard limit in bytes.
        req_hard: u64,
        /// Actual soft limit read back from SQLite.
        act_soft: i64,
        /// Actual hard limit read back from SQLite.
        act_hard: i64,
    },

    /// Required SQLite compile option or PRAGMA invariant is missing.
    #[error("SQLite self-check failed: {0}")]
    SelfCheckFailed(String),

    /// SQLite database is temporarily locked (`SQLITE_BUSY`).
    #[error("SQLite database is busy")]
    SqliteBusy,

    /// SQLite hit `SQLITE_NOMEM`; failed batch rolled back and cursor was preserved.
    #[error(
        "SQLite out of memory after {retries} shrink retries (committed {committed_items} items, {remaining_items} pending)"
    )]
    SqliteNoMem {
        /// Number of items durably committed before hitting persistent OOM.
        committed_items: usize,
        /// Number of items left uncommitted (cursor preserved at boundary).
        remaining_items: usize,
        /// Number of batch-shrinking retry attempts performed.
        retries: usize,
    },

    /// Trailing JSONL record has no terminating newline yet.
    #[error("incomplete trailing record of {bytes} bytes")]
    IncompleteLine {
        /// Buffered byte count awaiting completion.
        bytes: usize,
    },

    /// Binary or IPC protocol version mismatch between forwarder and daemon.
    #[error("protocol mismatch: client={client_version}, server={server_version}")]
    ProtocolMismatch {
        /// Client protocol/binary version.
        client_version: String,
        /// Server protocol/binary version.
        server_version: String,
    },

    /// Operation cancelled by caller or MCP `notifications/cancelled`.
    #[error("operation cancelled")]
    Cancelled,

    /// Cross-project recall or evidence read rejected without explicit authorization.
    #[error("unauthorized cross-project access: {detail}")]
    UnauthorizedCrossProject {
        /// Sanitized authorization failure reason.
        detail: String,
    },

    /// Requested domain resource or evidence record was not found.
    #[error("requested {resource} was not found")]
    NotFound {
        /// Domain resource category (`"evidence"`, ...).
        resource: &'static str,
    },

    /// Internal synchronization lock was poisoned.
    #[error("internal synchronization lock poisoned")]
    LockPoisoned,

    /// Underlying storage error message (kept opaque from raw user content).
    #[error("storage failure ({category}): {detail}")]
    Storage {
        /// Error category code.
        category: &'static str,
        /// Sanitized diagnostic detail.
        detail: String,
    },
}
