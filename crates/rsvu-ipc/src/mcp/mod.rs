//! Zero-Tokio `poll(2)` MCP stdio forwarding state machine, JSON-RPC codec, and bridge loop.

pub mod bridge;
pub mod jsonrpc;
pub mod queues;
pub mod state;
pub mod stderr_diag;

pub use bridge::run_poll_bridge;
pub use jsonrpc::{
    Direction, JSONRPC_CORE_DISCONNECTED, JSONRPC_INTERNAL_ERROR, JSONRPC_INVALID_PARAMS,
    JSONRPC_INVALID_REQUEST, JSONRPC_METHOD_NOT_FOUND, JSONRPC_PARSE_ERROR,
    JSONRPC_REQUEST_CANCELLED, JsonRpcFrameKind, JsonRpcId, ParsedJsonRpcFrame,
    classify_jsonrpc_line, parse_jsonrpc_frame, synthesize_disconnect_error_line,
    synthesize_jsonrpc_error_line, synthesize_jsonrpc_result_line, synthesize_protocol_error_line,
};
pub use queues::{BridgeSummary, ForwarderConfig, InFlightTracker, OutboundQueue};
pub use state::McpForwarderState;
pub use stderr_diag::{NonBlockingFdGuard, write_diag_nonblocking_safe};
