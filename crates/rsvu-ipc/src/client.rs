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
    IpcResponseEnvelope, MAX_IPC_FRAME_BYTES, MIN_COMPAT_PROTOCOL_VERSION, read_frame_bounded,
    write_frame_bounded,
};
use crate::runtime_paths::RuntimePaths;

/// Synchronous blocking Unix domain socket client for `rsvu` CLI/Hook/control callers.
pub struct IpcClient {
    reader: BufReader<UnixStream>,
    writer: UnixStream,
    next_id: AtomicU64,
}

impl IpcClient {
    /// Connects to `socket_path` with bounded read/write socket timeouts.
    pub fn connect(socket_path: &Path, timeout: Duration) -> Result<Self, RsvuError> {
        let stream = UnixStream::connect(socket_path).map_err(|e| RsvuError::Storage {
            category: "ipc_connect",
            detail: e.kind().to_string(),
        })?;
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
            next_id: AtomicU64::new(1),
        })
    }

    /// Performs the `Hello` protocol handshake and checks protocol compatibility.
    pub fn hello(&mut self) -> Result<(String, u32, u32), RsvuError> {
        match self.call(IpcRequest::Hello {
            client_version: env!("CARGO_PKG_VERSION").to_owned(),
            min_protocol: MIN_COMPAT_PROTOCOL_VERSION,
            max_protocol: IPC_PROTOCOL_VERSION,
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
                client_version: env!("CARGO_PKG_VERSION").to_owned(),
                server_version: message,
            }),
            other => Err(RsvuError::Storage {
                category: "ipc_handshake",
                detail: format!("unexpected hello response: {other:?}"),
            }),
        }
    }

    /// Sends one request envelope and reads its response envelope.
    pub fn call(&mut self, payload: IpcRequest) -> Result<IpcResponse, RsvuError> {
        let (resp, _) = self.call_with_id(payload)?;
        Ok(resp)
    }

    /// Sends one request envelope and returns `(response, request_id)`.
    pub fn call_with_id(&mut self, payload: IpcRequest) -> Result<(IpcResponse, u64), RsvuError> {
        let req_id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let env = IpcEnvelope {
            request_id: req_id,
            payload,
        };
        write_frame_bounded(&mut self.writer, &env, MAX_IPC_FRAME_BYTES)?;
        let line = read_frame_bounded(&mut self.reader, MAX_IPC_FRAME_BYTES)?.ok_or_else(|| {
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
        Ok((resp.payload, req_id))
    }

    /// Sends a `Cancel` frame using a cloned stream handle without waiting for the slow call.
    pub fn try_clone_sender(&self) -> Result<IpcCancelSender, RsvuError> {
        let writer = self.writer.try_clone().map_err(|e| RsvuError::Storage {
            category: "ipc_clone_cancel",
            detail: e.kind().to_string(),
        })?;
        Ok(IpcCancelSender { writer })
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
    if let Ok(mut client) = IpcClient::connect(&paths.socket_path, timeout)
        && client.hello().is_ok()
    {
        return Ok(client);
    }

    paths.ensure_private_dir()?;
    let deadline = Instant::now() + timeout;
    let mut spawned = false;

    loop {
        if let Ok(mut client) = IpcClient::connect(&paths.socket_path, timeout)
            && client.hello().is_ok()
        {
            return Ok(client);
        }

        if !spawned
            && let Some(_startup_guard) =
                AdvisoryLock::try_acquire_exclusive(&paths.startup_lock_path)?
        {
            // Re-check inside startup lock before spawning.
            if let Ok(mut client) = IpcClient::connect(&paths.socket_path, timeout)
                && client.hello().is_ok()
            {
                return Ok(client);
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
            spawned = true;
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
