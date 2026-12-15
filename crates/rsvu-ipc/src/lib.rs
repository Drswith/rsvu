//! Zero-Tokio IPC protocol frames, private runtime directories, and `flock(2)` locks (`DRS-200`).
#![forbid(unsafe_code)]

pub mod client;
pub mod lock;
pub mod protocol;
pub mod runtime_paths;

pub use client::{IpcCancelSender, IpcClient, connect_or_spawn_daemon};
pub use lock::AdvisoryLock;
pub use protocol::{
    DEFAULT_MAX_RESPONSE_BYTES, IPC_PROTOCOL_VERSION, IpcEnvelope, IpcError, IpcErrorCode,
    IpcRequest, IpcResponse, IpcResponseEnvelope, MAX_IPC_FRAME_BYTES, MIN_COMPAT_PROTOCOL_VERSION,
    RequestContext, SearchScopeMode, read_frame_bounded, write_frame_bounded,
};
pub use runtime_paths::{
    RuntimePaths, ensure_private_dir_at, open_private_file_nofollow, write_private_file_nofollow,
};

/// Validates explicit request context construction.
///
/// # Examples
///
/// ```
/// use rsvu_core::SessionId;
/// use rsvu_ipc::RequestContext;
///
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let ctx = RequestContext {
///     cwd: std::path::PathBuf::from("/workspace/order-core"),
///     host: "codex".to_owned(),
///     session_id: SessionId::parse("doc-sess-1")?,
/// };
/// ctx.validate()?;
/// # Ok(())
/// # }
/// ```
pub fn validate_context(ctx: &RequestContext) -> Result<(), IpcError> {
    ctx.validate()
}
