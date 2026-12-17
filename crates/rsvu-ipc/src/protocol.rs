//! Bounded NDJSON IPC protocol frames and explicit request context contract (`DRS-200`).

use serde::{Deserialize, Serialize};
use std::path::PathBuf;

use crate::cli_types::{
    NoteListIpcRequest, NoteWriteIpcRequest, RecallIpcRequest, ShowSessionIpcRequest,
};
use rsvu_core::{ProjectVersion, RsvuError, SessionId};

/// Current internal IPC protocol version shared between clients, forwarders, and daemon.
pub const IPC_PROTOCOL_VERSION: u32 = 1;
/// Minimum backwards-compatible protocol version accepted by the daemon.
pub const MIN_COMPAT_PROTOCOL_VERSION: u32 = 1;
/// Maximum allowed raw NDJSON IPC frame length in bytes (`1 MiB`).
pub const MAX_IPC_FRAME_BYTES: usize = 1024 * 1024;
/// Default maximum response frame payload length (`512 KiB`).
pub const DEFAULT_MAX_RESPONSE_BYTES: usize = 512 * 1024;

/// Explicit request context carried on every IPC call (`AGENTS.md` §1.2: never infer `cwd`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RequestContext {
    /// Absolute caller working directory.
    pub cwd: PathBuf,
    /// Calling client/host identifier (`"codex"`, `"cursor"`, `"cli"`, ...).
    pub host: String,
    /// Validated caller session ID.
    pub session_id: SessionId,
}

impl RequestContext {
    /// Validates that `cwd` is non-empty/absolute, `host` is non-empty, and `session_id`
    /// satisfies [`SessionId::parse`] even after JSON deserialization.
    pub fn validate(&self) -> Result<(), IpcError> {
        if self.cwd.as_os_str().is_empty() || !self.cwd.is_absolute() {
            return Err(IpcError {
                code: IpcErrorCode::MissingContext,
                message: "explicit absolute cwd is required in RequestContext".to_owned(),
            });
        }
        if self.host.trim().is_empty() {
            return Err(IpcError {
                code: IpcErrorCode::MissingContext,
                message: "non-empty host identifier is required in RequestContext".to_owned(),
            });
        }
        if SessionId::parse(self.session_id.as_str()).is_err() {
            return Err(IpcError {
                code: IpcErrorCode::MissingContext,
                message: "valid non-empty session_id is required in RequestContext".to_owned(),
            });
        }
        Ok(())
    }
}

/// Project recall isolation mode (`CurrentProject` by default).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum SearchScopeMode {
    /// Strictly isolated to caller's `(RepoId, WorktreeId)`.
    #[default]
    CurrentProject,
    /// Explicit cross-project query requiring explicit server authorization.
    CrossProject {
        /// Must be `true` when requesting cross-project search.
        allow_cross_project: bool,
        /// Target working directories explicitly authorized for cross-project recall.
        target_cwds: Vec<PathBuf>,
    },
}

/// Discriminable IPC error categories.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IpcErrorCode {
    /// Missing or non-absolute `cwd` / `host` context.
    MissingContext,
    /// Cross-project recall attempted without explicit server policy or opt-in flag.
    UnauthorizedCrossProject,
    /// Client/forwarder and daemon IPC versions are incompatible.
    ProtocolMismatch,
    /// Request or serialized response exceeds configured frame size budget.
    PayloadTooLarge,
    /// Bounded writer queue rejected work due to backpressure.
    QueueFull,
    /// Daemon is draining in preparation for upgrade or shutdown.
    Draining,
    /// Request aborted due to client disconnect or `Cancel` frame.
    Cancelled,
    /// Bounded reader pool timed out while busy.
    Busy,
    /// Structurally malformed frame or invalid field value.
    InvalidRequest,
    /// Requested evidence coordinate or domain resource does not exist.
    NotFound,
    /// Internal server error (sanitized, free of raw session content).
    Internal,
}

/// Structured IPC error payload returned over the wire.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[error("{code:?}: {message}")]
pub struct IpcError {
    /// Machine-discriminable category.
    pub code: IpcErrorCode,
    /// Sanitized error summary (no session text or secrets).
    pub message: String,
}

/// Request envelope framed as one NDJSON line over the Unix socket.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IpcEnvelope {
    /// Per-connection monotonic request ID used for cancellation and multiplexing.
    pub request_id: u64,
    /// Request payload variant.
    pub payload: IpcRequest,
}

/// Response envelope returned as one NDJSON line over the Unix socket.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IpcResponseEnvelope {
    /// Matching `request_id` (`0` for unsolicited notifications).
    pub request_id: u64,
    /// Response payload variant.
    pub payload: IpcResponse,
}

/// IPC request payloads served by the shared daemon.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum IpcRequest {
    /// Version & capability handshake.
    Hello {
        /// Client binary package version.
        client_version: String,
        /// Minimum protocol version supported by client.
        min_protocol: u32,
        /// Maximum protocol version supported by client.
        max_protocol: u32,
    },
    /// Lightweight liveness & version check.
    Ping,
    /// Scoped `hook-prompt` execution over daemon read pool.
    HookPrompt {
        /// Explicit caller context.
        ctx: RequestContext,
        /// Current user prompt text.
        prompt: String,
        /// Maximum returned items.
        max_items: usize,
        /// Maximum formatted context characters.
        max_context_chars: usize,
        /// Include `scope_kind = 'global'` confirmed rules.
        include_global_rules: bool,
        /// Optional project-isolation override.
        #[serde(default)]
        scope_mode: SearchScopeMode,
    },
    /// Scoped `search` execution over daemon read pool.
    Search {
        /// Explicit caller context.
        ctx: RequestContext,
        /// Search query string.
        query: String,
        /// Top-K limit.
        limit: usize,
        /// Include `scope_kind = 'global'` confirmed rules.
        include_global_rules: bool,
        /// Optional project-isolation override.
        #[serde(default)]
        scope_mode: SearchScopeMode,
    },
    /// Scoped structured `query-project` execution (`"hook"` or `"search"`).
    QueryProject {
        /// Explicit caller context.
        ctx: RequestContext,
        /// Prompt text.
        prompt: String,
        /// Query mode string (`"hook"` or `"search"`).
        mode: String,
        /// Max items.
        max_items: usize,
        /// Max context characters.
        max_context_chars: usize,
        /// Include global confirmed rules.
        include_global_rules: bool,
    },
    /// Explicit source ingestion hint routed into the daemon's single-writer queue.
    IngestHint {
        /// Explicit caller context.
        ctx: RequestContext,
        /// Absolute path to JSONL source file.
        file_path: PathBuf,
        /// Source identifier key.
        source_id: String,
        /// Ingestion mode (`"online"` | `"offline"` | `"rebuild"`).
        mode: String,
    },
    /// Forgets a session via the single-writer queue.
    ForgetSession {
        /// Explicit caller context.
        ctx: RequestContext,
        /// Source identifier owning the session.
        source_id: String,
    },
    /// On-demand deep-read of original redacted message context and actions around an evidence coordinate.
    ReadEvidence {
        /// Explicit caller context.
        ctx: RequestContext,
        /// Upstream host owning the evidence (`"codex"`, `"cursor"`, ...).
        host: String,
        /// Upstream source identifier.
        source_id: String,
        /// Conversation session identifier.
        session_id: SessionId,
        /// Target evidence offset.
        evidence_offset: u64,
        /// Neighboring turns before target turn.
        context_before: usize,
        /// Neighboring turns after target turn.
        context_after: usize,
        /// Character budget for returned message bodies.
        max_chars: usize,
        /// Explicit cross-project authorization override (default `false`).
        #[serde(default)]
        allow_cross_project: bool,
    },
    /// Cancels a currently executing request on the same connection (`target_request_id`).
    Cancel {
        /// Target `request_id` to interrupt.
        target_request_id: u64,
    },
    /// Requests the daemon to stop accepting new requests, drain in-flight work, and exit.
    DrainAndStop {
        /// Maximum wait time in milliseconds to drain in-flight requests.
        timeout_ms: u64,
    },
    /// Stage 2.2/2.3 MCP JSON-RPC line forwarding placeholder (`serde_json::Value`).
    McpProxy {
        /// Explicit caller context.
        ctx: RequestContext,
        /// Raw JSON-RPC message payload.
        message: serde_json::Value,
    },
    /// Upgrades the current Unix socket connection to full-duplex MCP JSON-RPC NDJSON mode
    /// bound to the validated explicit `ctx`.
    AttachMcpSession {
        /// Explicit caller context (`cwd`, `host`, `session_id`).
        ctx: RequestContext,
    },
    /// Queries daemon database identity and live privacy migration enforcement status.
    ServerPolicyInfo,
    /// Scoped `rsvu recall` execution over daemon read pool (`DRS-213`).
    Recall(RecallIpcRequest),
    /// Scoped `rsvu show <session_id>` execution over daemon read pool (`DRS-213`).
    ShowSession(ShowSessionIpcRequest),
    /// Aggregate content-free `rsvu stats` query (`DRS-213`).
    Stats {
        /// Explicit caller context.
        ctx: RequestContext,
        /// Limit counts to caller's current `(RepoId, WorktreeId)`.
        #[serde(default)]
        project_only: bool,
    },
    /// Write a redacted user-confirmed note through the serial writer queue (`DRS-213`).
    NoteWrite(NoteWriteIpcRequest),
    /// List active confirmed notes visible in caller scope (`DRS-213`).
    NoteList(NoteListIpcRequest),
}

/// IPC response payloads returned by the daemon.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum IpcResponse {
    /// Handshake result.
    HelloAck {
        /// Daemon package version.
        server_version: String,
        /// Negotiated IPC protocol version.
        protocol_version: u32,
        /// Running daemon OS PID.
        server_pid: u32,
    },
    /// Pong with runtime daemon summary counts.
    Pong {
        /// Running daemon OS PID.
        server_pid: u32,
        /// FSEvents raw notifications observed.
        events_received: u64,
        /// Coalesced flush batches sent to writer queue.
        batches_flushed: u64,
        /// Completed writer ingest passes.
        writes_completed: u64,
    },
    /// Serialized `HookPromptResponse` JSON payload.
    HookPrompt {
        /// Structured response JSON (`rsvu_experience::HookPromptResponse`).
        data: serde_json::Value,
        /// Per-request daemon read/reload audit snapshot (`rsvu_experience::AuditSnapshot`).
        #[serde(default)]
        audit: Option<serde_json::Value>,
    },
    /// Serialized `ScopedSearchResponse` JSON payload (or cross-project results).
    Search {
        /// Structured response JSON (`rsvu_experience::ScopedSearchResponse`).
        data: serde_json::Value,
        /// Effective project version if single-project.
        #[serde(default)]
        project_version: Option<ProjectVersion>,
    },
    /// Serialized `EvidenceReadResponse` JSON payload (`DRS-205`).
    Evidence {
        /// Structured deep-read context JSON (`rsvu_experience::EvidenceReadResponse`).
        data: serde_json::Value,
    },
    /// Accepted async or completed synchronous ingest acknowledgment.
    IngestAck {
        /// Queued or committed messages count.
        committed_messages: usize,
        /// Committed `ByteOffset` if synchronously ingested.
        committed_offset: u64,
    },
    /// Completed session-forget acknowledgment.
    ForgetAck {
        /// Purged message count.
        purged_messages: usize,
    },
    /// Cancellation request accepted.
    CancelAck,
    /// Graceful drain initiated/completed.
    DrainAck,
    /// Proxy response payload.
    McpProxyResult {
        /// Raw JSON-RPC response payload.
        message: serde_json::Value,
    },
    /// Confirms the Unix socket connection has switched to raw MCP JSON-RPC NDJSON framing.
    McpSessionAttached {
        /// Daemon package version.
        server_version: String,
        /// Negotiated IPC protocol version.
        protocol_version: u32,
    },
    /// Authoritative daemon DB path and privacy-migration enforcement state.
    ServerPolicyInfo {
        /// Canonicalized SQLite database path served by this daemon.
        db_path: String,
        /// Whether this daemon was started with `--require-migrated-policy`.
        require_migrated_policy: bool,
        /// Live `privacy_migration_state.policy_migrated` value in SQLite.
        policy_migrated: bool,
    },
    /// Serialized `RecallResponse` JSON payload (`DRS-213`).
    Recall {
        /// Structured response JSON (`rsvu_experience::RecallResponse`).
        data: serde_json::Value,
        /// Per-request daemon read/reload audit snapshot (`rsvu_experience::AuditSnapshot`).
        #[serde(default)]
        audit: Option<serde_json::Value>,
    },
    /// Serialized `SessionShowResponse` JSON payload (`DRS-213`).
    SessionShow {
        /// Structured session transcript & actions JSON (`rsvu_experience::SessionShowResponse`).
        data: serde_json::Value,
    },
    /// Serialized content-free `IndexStatsReport` JSON payload (`DRS-213`).
    Stats {
        /// Structured aggregate stats JSON (`rsvu_experience::IndexStatsReport`).
        data: serde_json::Value,
    },
    /// Serialized `NoteRecord` JSON payload (`DRS-213`).
    NoteWrite {
        /// Persisted note record JSON (`rsvu_experience::NoteRecord`).
        data: serde_json::Value,
    },
    /// Serialized `Vec<NoteRecord>` JSON payload (`DRS-213`).
    NoteList {
        /// Listed confirmed notes JSON (`Vec<rsvu_experience::NoteRecord>`).
        data: serde_json::Value,
    },
    /// Discriminable IPC error.
    Error(IpcError),
}

pub use crate::frame_io::{
    read_frame_bounded, read_frame_bounded_until, write_frame_bounded, write_frame_bounded_until,
};

/// Returns `true` when `err` represents an IPC socket read/write/poll deadline timeout.
#[must_use]
pub fn is_ipc_timeout(err: &RsvuError) -> bool {
    matches!(
        err,
        RsvuError::SqliteBusy
            | RsvuError::Storage {
                category: "ipc_timeout",
                ..
            }
    )
}
