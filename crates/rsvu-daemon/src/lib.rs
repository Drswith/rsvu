//! User-private Unix domain socket daemon, macOS FSEvents coalescer, and single-writer scheduler (`DRS-200`).
#![forbid(unsafe_code)]

pub mod coalescer;
pub mod config;
pub(crate) mod conn;
pub mod handler;
pub(crate) mod handler_evidence;
pub(crate) mod handler_helpers;
pub mod inflight;
pub(crate) mod mcp_conn;
pub(crate) mod mcp_handler;
pub(crate) mod mcp_schemas;
pub mod server;
pub mod watcher;
pub(crate) mod worker_pool;
pub mod writer_queue;

pub use coalescer::{EventCoalescer, normalize_watch_path};
pub use config::{
    DaemonConfig, DaemonMetrics, SanitizedLogRecord, SanitizedLogSink, WatchSourceConfig,
};
pub use server::{DaemonController, DaemonServer, DaemonStartError};
