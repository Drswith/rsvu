//! Zero-Tokio `poll(2)` MCP stdio forwarding state machine, session cache, and bridge loop.

pub mod bridge;
mod classify;
pub mod jsonrpc;
pub mod queues;
pub mod session;
pub mod state;
pub mod stderr_diag;

pub use bridge::{run_poll_bridge, run_poll_bridge_with_reconnect};
pub use jsonrpc::{
    Direction, JSONRPC_CORE_DISCONNECTED, JSONRPC_DAEMON_DRAINING, JSONRPC_INTERNAL_ERROR,
    JSONRPC_INVALID_PARAMS, JSONRPC_INVALID_REQUEST, JSONRPC_METHOD_NOT_FOUND, JSONRPC_PARSE_ERROR,
    JSONRPC_PROTOCOL_INCOMPATIBLE, JSONRPC_REQUEST_CANCELLED, JsonRpcFrameKind, JsonRpcId,
    ParsedJsonRpcFrame, classify_jsonrpc_line, parse_jsonrpc_frame,
    synthesize_disconnect_error_line, synthesize_incompatible_error_line,
    synthesize_jsonrpc_error_line, synthesize_jsonrpc_result_line, synthesize_protocol_error_line,
};
pub use queues::{BridgeSummary, ForwarderConfig, InFlightTracker, OutboundQueue};
pub use session::{
    CoreReconnector, FatalReconnectReason, McpSessionCache, ReconnectOutcome,
    SocketCoreReconnector, SpawnUpgradeConfig,
};
pub use state::McpForwarderState;
pub use stderr_diag::{NonBlockingFdGuard, write_diag_nonblocking_safe};
