//! In-memory MCP `initialize` session cache and on-demand version-checked reconnector (`DRS-202`).

use std::io::{self, Read, Write};
use std::os::unix::net::UnixStream;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use rsvu_core::RsvuError;
use serde_json::Value;

use super::jsonrpc::{JsonRpcFrameKind, JsonRpcId, classify_jsonrpc_line, parse_jsonrpc_frame};
use crate::client::IpcClient;
use crate::protocol::{MAX_IPC_FRAME_BYTES, RequestContext};
use crate::runtime_paths::RuntimePaths;
use crate::upgrade::{UpgradePolicy, connect_or_upgrade_daemon, verify_server_policy_info};

/// Static non-recoverable reconnect failure categories triggering clean exit + stderr diagnostic.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FatalReconnectReason {
    /// Internal IPC protocol version range or binary compatibility broke.
    ProtocolMismatch,
    /// Re-negotiated MCP `protocolVersion` or `capabilities` changed across daemon upgrade.
    CapabilityChanged,
    /// Daemon rejected or failed `initialize`/`initialized` replay.
    SessionRestoreFailed,
}

impl FatalReconnectReason {
    /// Stable privacy-safe static tag emitted to `stderr` diagnostics and `-32004` errors.
    #[must_use]
    pub const fn as_tag(self) -> &'static str {
        match self {
            Self::ProtocolMismatch => "protocol_mismatch",
            Self::CapabilityChanged => "capability_changed",
            Self::SessionRestoreFailed => "session_restore_failed",
        }
    }
}

/// Result of attempting an on-demand core socket reconnect when a new host request arrives.
pub enum ReconnectOutcome {
    /// Connected, version-verified, and re-initialized MCP session ready for framing.
    Reconnected {
        /// New connected core socket.
        stream: UnixStream,
        /// Any pipelined response/notification bytes already received after `initialize` replay.
        trailing: Vec<u8>,
    },
    /// Core daemon is temporarily unreachable or draining; try again on next host request.
    TransientUnavailable,
    /// Non-recoverable protocol or capability mismatch requiring clean exit.
    FatalIncompatible(FatalReconnectReason),
}

/// Pluggable reconnector trait enabling deterministic unit/socket tests as well as daemon spawn.
pub trait CoreReconnector {
    /// Attempts bounded reconnection and MCP `initialize`/`initialized` replay using `cache`.
    fn try_reconnect(&mut self, cache: &McpSessionCache) -> ReconnectOutcome;
}

/// Optional daemon auto-spawn & rolling-upgrade configuration for long-lived `mcp-stdio` hosts.
#[derive(Debug, Clone)]
pub struct SpawnUpgradeConfig {
    /// Resolved private runtime paths (`daemon.lock`, `upgrade.lock`, `rsvu.sock`).
    pub runtime_paths: RuntimePaths,
    /// Path to the `rsvu` binary executable.
    pub daemon_bin: PathBuf,
    /// Arguments passed when spawning `rsvu daemon ...`.
    pub daemon_args: Vec<String>,
}

/// Real Unix domain socket reconnector enforcing version handshake & `initialize` replay.
pub struct SocketCoreReconnector {
    /// Socket path used when `spawn_upgrade` is `None`.
    pub socket_path: PathBuf,
    /// Explicit caller `(cwd, host, session_id)`.
    pub ctx: RequestContext,
    /// Client semantic version.
    pub client_version: String,
    /// Minimum supported IPC protocol version.
    pub min_protocol: u32,
    /// Maximum supported IPC protocol version.
    pub max_protocol: u32,
    /// Bounded timeout for connect + handshake + `initialize` replay.
    pub reconnect_timeout: Duration,
    /// Optional daemon spawn/upgrade configuration.
    pub spawn_upgrade: Option<SpawnUpgradeConfig>,
    /// Optional expected DB path enforced across reconnects.
    pub expected_db_path: Option<PathBuf>,
    /// When `true`, refuses reconnecting to daemons without migrated privacy policy.
    pub require_migrated_policy: bool,
}

impl CoreReconnector for SocketCoreReconnector {
    fn try_reconnect(&mut self, cache: &McpSessionCache) -> ReconnectOutcome {
        let client = if let Some(ref spawn_cfg) = self.spawn_upgrade {
            let policy = UpgradePolicy {
                client_version: self.client_version.clone(),
                min_protocol: self.min_protocol,
                max_protocol: self.max_protocol,
                connect_timeout: self.reconnect_timeout,
                expected_db_path: self.expected_db_path.clone(),
                require_migrated_policy: self.require_migrated_policy,
                ..UpgradePolicy::default()
            };
            connect_or_upgrade_daemon(
                &spawn_cfg.runtime_paths,
                &spawn_cfg.daemon_bin,
                &spawn_cfg.daemon_args,
                &policy,
            )
        } else {
            match IpcClient::connect(&self.socket_path, self.reconnect_timeout) {
                Ok(mut c) => {
                    match verify_server_policy_info(
                        &mut c,
                        self.expected_db_path.as_deref(),
                        self.require_migrated_policy,
                    ) {
                        Ok(()) => Ok(c),
                        Err(e) => Err(e),
                    }
                }
                Err(e) => Err(e),
            }
        };

        let client = match client {
            Ok(c) => c,
            Err(RsvuError::ProtocolMismatch { .. }) | Err(RsvuError::InvalidDomainValue { .. }) => {
                return ReconnectOutcome::FatalIncompatible(FatalReconnectReason::ProtocolMismatch);
            }
            Err(_) => return ReconnectOutcome::TransientUnavailable,
        };

        let (mut stream, mut trailing) = match client.into_mcp_stream_with_hello(
            self.ctx.clone(),
            &self.client_version,
            self.min_protocol,
            self.max_protocol,
        ) {
            Ok(pair) => pair,
            Err(RsvuError::ProtocolMismatch { .. }) => {
                return ReconnectOutcome::FatalIncompatible(FatalReconnectReason::ProtocolMismatch);
            }
            Err(_) => return ReconnectOutcome::TransientUnavailable,
        };

        if cache.negotiated
            && let Some(ref init_params) = cache.initialize_params
        {
            if let Err(reason) = replay_initialize(
                &mut stream,
                &mut trailing,
                init_params,
                cache,
                self.reconnect_timeout,
            ) {
                return ReconnectOutcome::FatalIncompatible(reason);
            }
            if cache.initialized_seen {
                let note = b"{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}\n";
                let _ = stream.set_write_timeout(Some(self.reconnect_timeout));
                if stream.write_all(note).is_err() || stream.flush().is_err() {
                    return ReconnectOutcome::TransientUnavailable;
                }
            }
        }

        let _ = stream.set_read_timeout(None);
        let _ = stream.set_write_timeout(None);
        ReconnectOutcome::Reconnected { stream, trailing }
    }
}

fn replay_initialize(
    stream: &mut UnixStream,
    trailing: &mut Vec<u8>,
    init_params: &Value,
    cache: &McpSessionCache,
    timeout: Duration,
) -> Result<(), FatalReconnectReason> {
    let init_req = serde_json::json!({
        "jsonrpc": "2.0",
        "id": "__rsvu_reinit__",
        "method": "initialize",
        "params": init_params,
    });
    let mut encoded =
        serde_json::to_vec(&init_req).map_err(|_| FatalReconnectReason::SessionRestoreFailed)?;
    encoded.push(b'\n');

    let _ = stream.set_write_timeout(Some(timeout));
    let _ = stream.set_read_timeout(Some(timeout));
    stream
        .write_all(&encoded)
        .map_err(|_| FatalReconnectReason::SessionRestoreFailed)?;
    stream
        .flush()
        .map_err(|_| FatalReconnectReason::SessionRestoreFailed)?;

    let line = read_line_preserving_trailing(stream, trailing, timeout)
        .map_err(|_| FatalReconnectReason::SessionRestoreFailed)?;
    let val: Value =
        serde_json::from_slice(&line).map_err(|_| FatalReconnectReason::SessionRestoreFailed)?;

    if val.get("id").and_then(Value::as_str) != Some("__rsvu_reinit__")
        || val.get("error").is_some()
    {
        return Err(FatalReconnectReason::SessionRestoreFailed);
    }
    let Some(result) = val.get("result") else {
        return Err(FatalReconnectReason::SessionRestoreFailed);
    };

    if let Some(ref prev_ver) = cache.negotiated_protocol_version {
        let new_ver = result.get("protocolVersion").and_then(Value::as_str);
        if new_ver != Some(prev_ver.as_str()) {
            return Err(FatalReconnectReason::CapabilityChanged);
        }
    }
    if let Some(ref prev_caps) = cache.negotiated_capabilities {
        let new_caps = result.get("capabilities");
        if new_caps != Some(prev_caps) {
            return Err(FatalReconnectReason::CapabilityChanged);
        }
    }
    Ok(())
}

fn read_line_preserving_trailing(
    stream: &mut UnixStream,
    buf: &mut Vec<u8>,
    timeout: Duration,
) -> Result<Vec<u8>, RsvuError> {
    let deadline = Instant::now() + timeout;
    let mut chunk = [0_u8; 4096];
    loop {
        if let Some(pos) = buf.iter().position(|&b| b == b'\n') {
            let mut line: Vec<u8> = buf.drain(..=pos).collect();
            let _ = line.pop();
            if line.last() == Some(&b'\r') {
                let _ = line.pop();
            }
            return Ok(line);
        }
        if buf.len() >= MAX_IPC_FRAME_BYTES {
            return Err(RsvuError::InvalidDomainValue {
                field: "mcp_reinit_frame",
                reason: "response exceeds max frame size".to_owned(),
            });
        }
        if Instant::now() >= deadline {
            return Err(RsvuError::Storage {
                category: "ipc_timeout",
                detail: "timed_out".to_owned(),
            });
        }
        match stream.read(&mut chunk) {
            Ok(0) => {
                return Err(RsvuError::IncompleteLine { bytes: buf.len() });
            }
            Ok(n) => buf.extend_from_slice(&chunk[..n]),
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => {
                return Err(RsvuError::Storage {
                    category: "ipc_read",
                    detail: e.kind().to_string(),
                });
            }
        }
    }
}

/// Retains the initial MCP `initialize` request parameters, negotiated protocol version,
/// server capabilities, and `notifications/initialized` flag in forwarder memory.
#[derive(Debug, Default, Clone)]
pub struct McpSessionCache {
    pending_init_id: Option<JsonRpcId>,
    /// True once a matching `initialize` result was returned by the daemon.
    pub negotiated: bool,
    /// Original `initialize` `params` payload, if observed.
    pub initialize_params: Option<Value>,
    /// Server-negotiated `result.protocolVersion` from `initialize`.
    pub negotiated_protocol_version: Option<String>,
    /// Server-negotiated `result.capabilities` from `initialize`.
    pub negotiated_capabilities: Option<Value>,
    /// Whether `notifications/initialized` has been forwarded.
    pub initialized_seen: bool,
}

impl McpSessionCache {
    /// Inspects one valid `Host -> Core` NDJSON line for `initialize` / `notifications/initialized`.
    pub fn observe_host_frame(&mut self, line: &[u8]) {
        match classify_jsonrpc_line(line) {
            JsonRpcFrameKind::Request { method, .. } if method == "initialize" => {
                let parsed = parse_jsonrpc_frame(line);
                if let JsonRpcFrameKind::Request { id, .. } = parsed.kind {
                    self.pending_init_id = Some(id);
                    self.initialize_params = parsed.params.or_else(|| Some(serde_json::json!({})));
                }
            }
            JsonRpcFrameKind::Notification { method } if method == "notifications/initialized" => {
                self.initialized_seen = true;
            }
            _ => {}
        }
    }

    /// Inspects one valid `Core -> Host` NDJSON line for the matching `initialize` response.
    pub fn observe_core_response(&mut self, line: &[u8]) {
        let Some(ref expected_id) = self.pending_init_id else {
            return;
        };
        let Ok(val) = serde_json::from_slice::<Value>(line) else {
            return;
        };
        let Some(resp_id) = val.get("id").and_then(JsonRpcId::from_value) else {
            return;
        };
        if &resp_id != expected_id {
            return;
        }
        self.pending_init_id = None;
        if let Some(result) = val.get("result") {
            self.negotiated = true;
            self.negotiated_protocol_version = result
                .get("protocolVersion")
                .and_then(Value::as_str)
                .map(str::to_owned);
            self.negotiated_capabilities = result.get("capabilities").cloned();
        }
    }
}
