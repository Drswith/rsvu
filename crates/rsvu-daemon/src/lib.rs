//! User-private Unix domain socket daemon, macOS FSEvents coalescer, and single-writer scheduler (`DRS-200`).
#![forbid(unsafe_code)]

pub mod coalescer;
pub mod config;
pub(crate) mod conn;
pub(crate) mod daemon_scope;
pub(crate) mod external_poll;
pub mod handler;
pub(crate) mod handler_cli;
pub(crate) mod handler_evidence;
pub(crate) mod handler_helpers;
pub mod inflight;
pub(crate) mod mcp_args;
pub(crate) mod mcp_conn;
pub(crate) mod mcp_handler;
pub(crate) mod mcp_response;
pub(crate) mod mcp_schemas;
pub mod server;
pub mod watcher;
pub(crate) mod watcher_dispatch;
pub(crate) mod worker_pool;
pub(crate) mod writer_actions;
pub(crate) mod writer_ingest;
pub mod writer_queue;

pub use coalescer::{EventCoalescer, normalize_watch_path};
pub use config::{
    DaemonConfig, DaemonMetrics, ExternalSqliteWatchConfig, SanitizedLogRecord, SanitizedLogSink,
    WatchSourceConfig,
};
pub use server::{DaemonController, DaemonServer, DaemonStartError};
