//! Synchronous Unix domain socket IPC client and single-spawner cold-start coordination.

use std::ffi::OsStr;
use std::io::BufReader;
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use rsvu_core::RsvuError;

use crate::lock::AdvisoryLock;
use crate::protocol::{
    IPC_PROTOCOL_VERSION, IpcEnvelope, IpcError, IpcErrorCode, IpcRequest, IpcResponse,
    IpcResponseEnvelope, MAX_IPC_FRAME_BYTES, MIN_COMPAT_PROTOCOL_VERSION, RequestContext,
    read_frame_bounded, write_frame_bounded,
};
use crate::runtime_paths::RuntimePaths;

/// Synchronous blocking Unix domain socket client for `rsvu` CLI/Hook/control callers.
pub struct IpcClient {
    reader: BufReader<UnixStream>,
    writer: UnixStream,
    timeout: Duration,
    next_id: AtomicU64,
}

impl IpcClient {
    /// Connects to `socket_path` with bounded read/write socket timeouts.
    pub fn connect(socket_path: &Path, timeout: Duration) -> Result<Self, RsvuError> {
        let stream = UnixStream::connect(socket_path).map_err(|e| RsvuError::Storage {
            category: "ipc_connect",
            detail: e.kind().to_string(),
        })?;
        Self::from_stream(stream, timeout)
    }

    /// Connects to `socket_path` enforcing an absolute `deadline` across connect and subsequent I/O.
    pub fn connect_until(socket_path: &Path, deadline: Instant) -> Result<Self, RsvuError> {
        let rem = deadline.saturating_duration_since(Instant::now());
        if rem.is_zero() {
            return Err(RsvuError::Storage {
                category: "ipc_timeout",
                detail: "timed_out".to_owned(),
            });
        }
        Self::connect(socket_path, rem)
    }

    /// Updates both read and write socket timeouts and call deadline for subsequent RPCs.
    pub fn set_io_timeout(&mut self, timeout: Duration) -> Result<(), RsvuError> {
        if timeout.is_zero() {
            return Err(RsvuError::Storage {
                category: "ipc_timeout",
                detail: "timed_out".to_owned(),
            });
        }
        self.timeout = timeout;
        self.reader
            .get_ref()
            .set_read_timeout(Some(timeout))
            .map_err(|e| RsvuError::Storage {
                category: "ipc_timeout",
                detail: e.kind().to_string(),
            })?;
        self.writer
            .set_write_timeout(Some(timeout))
            .map_err(|e| RsvuError::Storage {
                category: "ipc_timeout",
                detail: e.kind().to_string(),
            })?;
        Ok(())
    }

    fn from_stream(stream: UnixStream, timeout: Duration) -> Result<Self, RsvuError> {
        stream
            .set_read_timeout(Some(timeout))
            .map_err(|e| RsvuError::Storage {
                category: "ipc_timeout",
                detail: e.kind().to_string(),
            })?;
        stream
            .set_write_timeout(Some(timeout))
            .map_err(|e| RsvuError::Storage {
                category: "ipc_timeout",
                detail: e.kind().to_string(),
            })?;
        let writer = stream.try_clone().map_err(|e| RsvuError::Storage {
            category: "ipc_clone",
            detail: e.kind().to_string(),
        })?;
        Ok(Self {
            reader: BufReader::new(stream),
            writer,
            timeout,
            next_id: AtomicU64::new(1),
        })
    }

    /// Performs the `Hello` protocol handshake and checks protocol compatibility.
    pub fn hello(&mut self) -> Result<(String, u32, u32), RsvuError> {
        self.hello_with_config(
            env!("CARGO_PKG_VERSION"),
            MIN_COMPAT_PROTOCOL_VERSION,
            IPC_PROTOCOL_VERSION,
        )
    }

    /// Performs the `Hello` protocol handshake with explicit version and protocol bounds.
    pub fn hello_with_config(
        &mut self,
        client_version: &str,
        min_protocol: u32,
        max_protocol: u32,
    ) -> Result<(String, u32, u32), RsvuError> {
        match self.call(IpcRequest::Hello {
            client_version: client_version.to_owned(),
            min_protocol,
            max_protocol,
        })? {
            IpcResponse::HelloAck {
                server_version,
                protocol_version,
                server_pid,
            } => Ok((server_version, protocol_version, server_pid)),
            IpcResponse::Error(IpcError {
                code: IpcErrorCode::ProtocolMismatch,
                message,
            }) => Err(RsvuError::ProtocolMismatch {
                client_version: client_version.to_owned(),
                server_version: message,
            }),
            IpcResponse::Error(IpcError {
                code: IpcErrorCode::Draining,
                ..
            }) => Err(RsvuError::Storage {
                category: "daemon_draining",
                detail: "daemon_draining".to_owned(),
            }),
            other => Err(RsvuError::Storage {
                category: "ipc_handshake",
                detail: format!(
                    "unexpected hello response kind: {}",
                    response_kind_tag(&other)
                ),
            }),
        }
    }

    /// Sends one request envelope and reads its response envelope.
    pub fn call(&mut self, payload: IpcRequest) -> Result<IpcResponse, RsvuError> {
        let (resp, _) = self.call_with_id(payload)?;
        Ok(resp)
    }

    /// Sends one request envelope and returns `(response, request_id)`, skipping any mismatched
    /// response envelopes (e.g. concurrent `CancelAck` or stale frames) until matching `req_id`.
    pub fn call_with_id(&mut self, payload: IpcRequest) -> Result<(IpcResponse, u64), RsvuError> {
        let req_id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let env = IpcEnvelope {
            request_id: req_id,
            payload,
        };
        write_frame_bounded(&mut self.writer, &env, MAX_IPC_FRAME_BYTES)?;
        let deadline = Instant::now() + self.timeout;
        loop {
            let line =
                read_frame_bounded(&mut self.reader, MAX_IPC_FRAME_BYTES)?.ok_or_else(|| {
                    RsvuError::Storage {
                        category: "ipc_eof",
                        detail: "daemon closed IPC stream before responding".to_owned(),
                    }
                })?;
            let resp: IpcResponseEnvelope =
                serde_json::from_str(&line).map_err(|e| RsvuError::Storage {
                    category: "ipc_decode",
                    detail: e.to_string(),
                })?;
            if resp.request_id == req_id || resp.request_id == 0 {
                return Ok((resp.payload, req_id));
            }
            if Instant::now() >= deadline {
                return Err(RsvuError::Storage {
                    category: "ipc_timeout",
                    detail: "timed_out".to_owned(),
                });
            }
        }
    }

    /// Sends a `Cancel` frame using a cloned stream handle without waiting for the slow call.
    pub fn try_clone_sender(&self) -> Result<IpcCancelSender, RsvuError> {
        let writer = self.writer.try_clone().map_err(|e| RsvuError::Storage {
            category: "ipc_clone_cancel",
            detail: e.kind().to_string(),
        })?;
        Ok(IpcCancelSender { writer })
    }

    /// Performs `Hello` + `AttachMcpSession { ctx }` handshake on `self`, returning the raw
    /// underlying `UnixStream` plus any trailing bytes already buffered by [`BufReader`].
    pub fn into_mcp_stream(self, ctx: RequestContext) -> Result<(UnixStream, Vec<u8>), RsvuError> {
        self.into_mcp_stream_with_hello(
            ctx,
            env!("CARGO_PKG_VERSION"),
            MIN_COMPAT_PROTOCOL_VERSION,
            IPC_PROTOCOL_VERSION,
        )
    }

    /// Performs configurable `Hello` + `AttachMcpSession { ctx }` handshake on `self`.
    pub fn into_mcp_stream_with_hello(
        mut self,
        ctx: RequestContext,
        client_version: &str,
        min_protocol: u32,
        max_protocol: u32,
    ) -> Result<(UnixStream, Vec<u8>), RsvuError> {
        ctx.validate()
            .map_err(|err| RsvuError::InvalidDomainValue {
                field: "request_context",
                reason: err.message,
            })?;
        let _ = self.hello_with_config(client_version, min_protocol, max_protocol)?;
        match self.call(IpcRequest::AttachMcpSession { ctx })? {
            IpcResponse::McpSessionAttached { .. } => {}
            IpcResponse::Error(IpcError {
                code: IpcErrorCode::ProtocolMismatch,
                message,
            }) => {
                return Err(RsvuError::ProtocolMismatch {
                    client_version: client_version.to_owned(),
                    server_version: message,
                });
            }
            IpcResponse::Error(IpcError {
                code: IpcErrorCode::Draining,
                ..
            }) => {
                return Err(RsvuError::Storage {
                    category: "daemon_draining",
                    detail: "daemon_draining".to_owned(),
                });
            }
            IpcResponse::Error(err) => {
                return Err(RsvuError::Storage {
                    category: "ipc_attach_mcp",
                    detail: err.to_string(),
                });
            }
            other => {
                return Err(RsvuError::Storage {
                    category: "ipc_attach_mcp",
                    detail: format!(
                        "unexpected attach response kind: {}",
                        response_kind_tag(&other)
                    ),
                });
            }
        }
        let trailing = self.reader.buffer().to_vec();
        drop(self.writer);
        let stream = self.reader.into_inner();
        let _ = stream.set_read_timeout(None);
        let _ = stream.set_write_timeout(None);
        Ok((stream, trailing))
    }
}

fn response_kind_tag(resp: &IpcResponse) -> &'static str {
    match resp {
        IpcResponse::HelloAck { .. } => "hello_ack",
        IpcResponse::Pong { .. } => "pong",
        IpcResponse::HookPrompt { .. } => "hook_prompt",
        IpcResponse::Search { .. } => "search",
        IpcResponse::IngestAck { .. } => "ingest_ack",
        IpcResponse::ForgetAck { .. } => "forget_ack",
        IpcResponse::CancelAck => "cancel_ack",
        IpcResponse::DrainAck => "drain_ack",
        IpcResponse::McpProxyResult { .. } => "mcp_proxy_result",
        IpcResponse::McpSessionAttached { .. } => "mcp_session_attached",
        IpcResponse::Error(_) => "error",
    }
}

/// Separate writable socket handle able to transmit `IpcRequest::Cancel` concurrently.
pub struct IpcCancelSender {
    writer: UnixStream,
}

impl IpcCancelSender {
    /// Sends `IpcRequest::Cancel` for `target_request_id`.
    pub fn send_cancel(&mut self, target_request_id: u64) -> Result<(), RsvuError> {
        let env = IpcEnvelope {
            request_id: target_request_id.saturating_add(1_000_000),
            payload: IpcRequest::Cancel { target_request_id },
        };
        write_frame_bounded(&mut self.writer, &env, MAX_IPC_FRAME_BYTES)
    }
}

/// Connects to an active daemon or coordinates under `startup.lock` so at most one caller
/// spawns the background daemon process when racing on cold start.
pub fn connect_or_spawn_daemon<S: AsRef<OsStr>>(
    paths: &RuntimePaths,
    daemon_bin: &Path,
    daemon_args: &[S],
    timeout: Duration,
) -> Result<IpcClient, RsvuError> {
    connect_or_spawn_daemon_with_hello(
        paths,
        daemon_bin,
        daemon_args,
        env!("CARGO_PKG_VERSION"),
        MIN_COMPAT_PROTOCOL_VERSION,
        IPC_PROTOCOL_VERSION,
        timeout,
    )
}

/// Connects to an active daemon or coordinates under `startup.lock`, verifying `Hello` compatibility
/// against the caller-supplied version and protocol bounds.
pub fn connect_or_spawn_daemon_with_hello<S: AsRef<OsStr>>(
    paths: &RuntimePaths,
    daemon_bin: &Path,
    daemon_args: &[S],
    client_version: &str,
    min_protocol: u32,
    max_protocol: u32,
    timeout: Duration,
) -> Result<IpcClient, RsvuError> {
    if let Ok(mut client) = IpcClient::connect(&paths.socket_path, timeout)
        && client
            .hello_with_config(client_version, min_protocol, max_protocol)
            .is_ok()
    {
        return Ok(client);
    }

    paths.ensure_private_dir()?;
    let deadline = Instant::now() + timeout;
    let mut startup_guard: Option<AdvisoryLock> = None;

    loop {
        if let Ok(mut client) = IpcClient::connect(&paths.socket_path, timeout) {
            match client.hello_with_config(client_version, min_protocol, max_protocol) {
                Ok(_) => return Ok(client),
                Err(err @ RsvuError::ProtocolMismatch { .. }) => return Err(err),
                Err(_) => {}
            }
        }

        if startup_guard.is_none()
            && let Some(guard) = AdvisoryLock::try_acquire_exclusive(&paths.startup_lock_path)?
        {
            if let Ok(mut client) = IpcClient::connect(&paths.socket_path, timeout) {
                match client.hello_with_config(client_version, min_protocol, max_protocol) {
                    Ok(_) => return Ok(client),
                    Err(err @ RsvuError::ProtocolMismatch { .. }) => return Err(err),
                    Err(_) => {}
                }
            }
            let _child = Command::new(daemon_bin)
                .args(daemon_args)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .map_err(|e| RsvuError::Storage {
                    category: "daemon_spawn",
                    detail: e.kind().to_string(),
                })?;
            // Hold `startup_guard` until socket is ready (or deadline) so concurrent callers never re-spawn.
            startup_guard = Some(guard);
        }

        if Instant::now() >= deadline {
            return Err(RsvuError::Storage {
                category: "daemon_start_timeout",
                detail: format!(
                    "timed out waiting for daemon socket at {}",
                    paths.socket_path.display()
                ),
            });
        }
        std::thread::sleep(Duration::from_millis(15));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn call_with_id_skips_mismatched_response_frames() -> Result<(), Box<dyn std::error::Error>> {
        let (client_sock, mut server_sock) = UnixStream::pair()?;
        let mut client = IpcClient::from_stream(client_sock, Duration::from_secs(2))?;
        let handle = std::thread::spawn(
            move || -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
                let mut rdr = BufReader::new(server_sock.try_clone()?);
                let _ = read_frame_bounded(&mut rdr, MAX_IPC_FRAME_BYTES)?;
                write_frame_bounded(
                    &mut server_sock,
                    &IpcResponseEnvelope {
                        request_id: 999,
                        payload: IpcResponse::CancelAck,
                    },
                    MAX_IPC_FRAME_BYTES,
                )?;
                write_frame_bounded(
                    &mut server_sock,
                    &IpcResponseEnvelope {
                        request_id: 1,
                        payload: IpcResponse::Pong {
                            server_pid: 42,
                            events_received: 1,
                            batches_flushed: 2,
                            writes_completed: 3,
                        },
                    },
                    MAX_IPC_FRAME_BYTES,
                )?;
                Ok(())
            },
        );
        let (resp, req_id) = client.call_with_id(IpcRequest::Ping)?;
        assert_eq!(req_id, 1);
        assert!(matches!(resp, IpcResponse::Pong { server_pid: 42, .. }));
        handle
            .join()
            .map_err(|_| "server join")?
            .map_err(|e| e.to_string())?;
        Ok(())
    }
}
