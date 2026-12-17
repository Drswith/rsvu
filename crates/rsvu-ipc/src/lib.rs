//! Zero-Tokio IPC protocol frames, private runtime directories, and `flock(2)` locks (`DRS-200`).
#![forbid(unsafe_code)]

pub mod cli_types;
pub mod client;
mod client_connect;
mod frame_io;
pub mod lock;
pub mod mcp;
pub mod protocol;
pub mod runtime_paths;
pub mod upgrade;

pub use cli_types::{
    NoteListIpcRequest, NoteWriteIpcRequest, RecallIpcRequest, ShowSessionIpcRequest,
};
pub use client::{IpcCancelSender, IpcClient, connect_or_spawn_daemon};
pub use frame_io::{
    read_frame_bounded, read_frame_bounded_until, write_frame_bounded, write_frame_bounded_until,
};
pub use lock::AdvisoryLock;
pub use protocol::{
    DEFAULT_MAX_RESPONSE_BYTES, IPC_PROTOCOL_VERSION, IpcEnvelope, IpcError, IpcErrorCode,
    IpcRequest, IpcResponse, IpcResponseEnvelope, MAX_IPC_FRAME_BYTES, MIN_COMPAT_PROTOCOL_VERSION,
    RequestContext, SearchScopeMode, is_ipc_timeout,
};
pub use runtime_paths::{
    RuntimePaths, ensure_private_dir_at, open_private_file_nofollow, write_private_file_nofollow,
};
pub use upgrade::{
    UpgradePolicy, compare_semver, connect_or_upgrade_daemon, verify_server_policy_info,
};

/// Validates explicit request context construction.
///
/// # Examples
///
/// ```
/// use rsvu_core::SessionId;
/// use rsvu_ipc::mcp::{ForwarderConfig, JsonRpcId, McpForwarderState};
/// use rsvu_ipc::RequestContext;
///
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let ctx = RequestContext {
///     cwd: std::path::PathBuf::from("/workspace/order-core"),
///     host: "codex".to_owned(),
///     session_id: SessionId::parse("doc-sess-1")?,
/// };
/// ctx.validate()?;
///
/// let mut state = McpForwarderState::new(ForwarderConfig::default());
/// state.on_host_bytes(b"{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"ping\"}\n");
/// assert_eq!(state.tracker.pending_host_to_core(), 1);
/// assert!(!state.is_host_id_cancelled(&JsonRpcId::Int(1)));
/// # Ok(())
/// # }
/// ```
pub fn validate_context(ctx: &RequestContext) -> Result<(), IpcError> {
    ctx.validate()
}
