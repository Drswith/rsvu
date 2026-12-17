//! Configuration, atomic counters, and privacy-safe structured logging for `rsvu-daemon`.

use std::path::PathBuf;
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Mutex};

use rsvu_ipc::{
    DEFAULT_MAX_RESPONSE_BYTES, IPC_PROTOCOL_VERSION, MIN_COMPAT_PROTOCOL_VERSION, RuntimePaths,
};
use rsvu_storage::{MemoryBudget, MemoryBudgetProfile};

/// Directory watched by FSEvents and reconciled by the daemon writer queue.
#[derive(Debug, Clone)]
pub struct WatchSourceConfig {
    /// Root directory containing session JSONL files.
    pub root_dir: PathBuf,
    /// Host label persisted into `sessions` / `messages` (`"codex"`, ...).
    pub host: String,
    /// Fallback workspace directory when an ingested file lacks session metadata `cwd`.
    pub default_workdir: Option<PathBuf>,
    /// Optional logical-to-physical path remap applied before scope resolution.
    pub path_prefix_remap: Option<(PathBuf, PathBuf)>,
}

/// External SQLite database (`Cursor state.vscdb` / `OpenCode opencode.db`) monitored via
/// parent-dir FSEvents + periodic bounded short read-only transaction polling (`DRS-215`).
#[derive(Debug, Clone)]
pub struct ExternalSqliteWatchConfig {
    /// Path to external SQLite database file.
    pub db_path: PathBuf,
    /// Host label persisted into `sessions` / `messages` (`"cursor"` | `"opencode"`).
    pub host: String,
    /// Fallback workspace directory when an external record lacks path metadata.
    pub default_workdir: Option<PathBuf>,
    /// Optional logical-to-physical path remap applied before scope resolution.
    pub path_prefix_remap: Option<(PathBuf, PathBuf)>,
}

/// Complete configuration for starting [`crate::DaemonServer`].
#[derive(Debug, Clone)]
pub struct DaemonConfig {
    /// Private `0700` runtime directory, `0600` socket, and lock files.
    pub runtime_paths: RuntimePaths,
    /// Path to `rsvu` WAL SQLite database.
    pub db_path: PathBuf,
    /// Directories watched with FSEvents + low-frequency reconciliation.
    pub watch_sources: Vec<WatchSourceConfig>,
    /// External SQLite databases tracked via FSEvents + short-tx incremental polling.
    pub external_sqlite_sources: Vec<ExternalSqliteWatchConfig>,
    /// Periodic polling interval for external SQLite WAL files (ms, `0` disables polling).
    pub external_poll_interval_ms: u64,
    /// Automatically discover Codex / Claude Code / Cursor / OpenCode sources on startup/poll.
    pub auto_discover_sources: bool,
    /// Optional home directory override used when `auto_discover_sources` is enabled.
    pub auto_discover_home: Option<PathBuf>,
    /// Bounded read-only SQLite connection pool size (also read worker threads).
    pub max_concurrent_reads: usize,
    /// SQLite page cache and process-wide heap-limit calibration quota (`baseline` | `expanded`).
    pub memory_budget: MemoryBudget,
    /// Maximum staged input bytes per atomic ingest batch commit.
    pub max_write_batch_bytes: usize,
    /// Maximum serialized IPC response size in bytes.
    pub max_response_bytes: usize,
    /// Bounded pending write job capacity.
    pub max_pending_write_jobs: usize,
    /// Coalescing debounce delay for bursty file modifications (ms).
    pub debounce_ms: u64,
    /// Maximum time a modified file can wait before flushing under continuous appends (ms).
    pub max_coalesce_delay_ms: u64,
    /// Background safety reconciliation interval when idle (seconds, `0` disables timer).
    pub reconcile_interval_secs: u64,
    /// Server-side opt-in allowing explicit cross-project queries (`false` by default).
    pub allow_cross_project_queries: bool,
    /// Per-read SQLite slot acquire timeout (ms).
    pub read_timeout_ms: u64,
    /// Optional recursive SQLite query step limit activated only when query matches test hook marker.
    pub test_slow_query_steps: Option<u64>,
    /// Binary semantic version advertised during `Hello` / `AttachMcpSession`.
    pub server_version: String,
    /// Minimum internal IPC protocol version accepted by this daemon.
    pub min_protocol_version: u32,
    /// Maximum internal IPC protocol version advertised by this daemon.
    pub max_protocol_version: u32,
    /// Optional sleep duration (ms) before dropping `daemon.lock` during shutdown (test hook).
    pub test_block_drain_ms: Option<u64>,
    /// Optional MCP `protocolVersion` override returned in `initialize` (test hook).
    pub test_mcp_protocol_version: Option<String>,
    /// Echo sanitized log records to stderr.
    pub log_to_stderr: bool,
    /// Refuse ingestion unless legacy privacy policy migration has completed (`privacy_migration_state`).
    pub require_migrated_policy: bool,
}

impl DaemonConfig {
    /// Constructs a default daemon configuration given resolved runtime paths and DB file path.
    #[must_use]
    pub fn with_defaults(runtime_paths: RuntimePaths, db_path: PathBuf) -> Self {
        Self {
            runtime_paths,
            db_path,
            watch_sources: Vec::new(),
            external_sqlite_sources: Vec::new(),
            external_poll_interval_ms: 15_000,
            auto_discover_sources: false,
            auto_discover_home: None,
            max_concurrent_reads: 2,
            memory_budget: MemoryBudget::default(),
            max_write_batch_bytes: 256 * 1024,
            max_response_bytes: DEFAULT_MAX_RESPONSE_BYTES,
            max_pending_write_jobs: 256,
            debounce_ms: 40,
            max_coalesce_delay_ms: 250,
            reconcile_interval_secs: 300,
            allow_cross_project_queries: false,
            read_timeout_ms: 5_000,
            test_slow_query_steps: None,
            server_version: env!("CARGO_PKG_VERSION").to_owned(),
            min_protocol_version: MIN_COMPAT_PROTOCOL_VERSION,
            max_protocol_version: IPC_PROTOCOL_VERSION,
            test_block_drain_ms: None,
            test_mcp_protocol_version: None,
            log_to_stderr: false,
            require_migrated_policy: false,
        }
    }

    /// Applies a calibrated [`MemoryBudgetProfile`] (`baseline` or `expanded`) to `memory_budget`
    /// and updates `max_concurrent_reads` to match the profile's reader pool size.
    #[must_use]
    pub fn with_memory_profile(mut self, profile: MemoryBudgetProfile) -> Self {
        let budget = profile.budget();
        self.memory_budget = budget;
        self.max_concurrent_reads = budget.reader_count;
        self
    }
}

/// Sanitized telemetry counters exposed via IPC `Pong` and metrics snapshots.
#[derive(Debug, Default)]
pub struct DaemonMetrics {
    /// Raw filesystem events delivered by watcher before coalescing.
    pub events_received: AtomicU64,
    /// Coalesced batches flushed by [`crate::EventCoalescer`].
    pub batches_flushed: AtomicU64,
    /// Completed ingest/forget jobs executed by single writer queue.
    pub writes_completed: AtomicU64,
    /// Total read queries dispatched.
    pub reads_started: AtomicU64,
    /// Total read queries interrupted due to disconnect or explicit `Cancel`.
    pub reads_cancelled: AtomicU64,
    /// Requests rejected (context/auth/payload/protocol).
    pub requests_rejected: AtomicU64,
}

/// Privacy-safe structured log entry containing strictly counters, timings, and error codes.
///
/// Never carries raw session text, prompts, file contents, or credentials.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SanitizedLogRecord {
    /// Short static event tag (`"ipc_request"`, `"writer_commit"`, `"read_cancelled"`, ...).
    pub event: &'static str,
    /// Cardinality or byte count associated with event.
    pub count: u64,
    /// Duration in microseconds.
    pub elapsed_us: u64,
    /// Optional static error category string.
    pub error_code: Option<&'static str>,
}

/// Thread-safe bounded ring of sanitized log records for runtime telemetry and audit tests.
#[derive(Debug, Clone)]
pub struct SanitizedLogSink {
    records: Arc<Mutex<Vec<SanitizedLogRecord>>>,
    log_to_stderr: bool,
}

impl SanitizedLogSink {
    /// Creates a new log sink with optional stderr emission.
    #[must_use]
    pub fn new(log_to_stderr: bool) -> Self {
        Self {
            records: Arc::new(Mutex::new(Vec::new())),
            log_to_stderr,
        }
    }

    /// Appends a sanitized telemetry record (`count`, `elapsed_us`, `error_code` only).
    pub fn record(&self, entry: SanitizedLogRecord) {
        if self.log_to_stderr {
            use std::io::Write;
            let err = entry.error_code.unwrap_or("ok");
            let _ = writeln!(
                std::io::stderr(),
                "rsvu_daemon event={} count={} elapsed_us={} status={}",
                entry.event,
                entry.count,
                entry.elapsed_us,
                err
            );
        }
        if let Ok(mut guard) = self.records.lock() {
            if guard.len() >= 1024 {
                guard.drain(..256);
            }
            guard.push(entry);
        }
    }

    /// Returns a cloned snapshot of buffered sanitized log records.
    #[must_use]
    pub fn snapshot(&self) -> Vec<SanitizedLogRecord> {
        self.records.lock().map(|g| g.clone()).unwrap_or_default()
    }
}
