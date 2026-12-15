//! Non-blocking `poll(2)` connection monitor detecting EOF/disconnect and dispatching `Cancel`.

use rustix::event::{PollFd, PollFlags, Timespec, poll};
use std::io::{self, Read, Write};
use std::os::unix::net::UnixStream;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

const POLL_50MS: Timespec = Timespec {
    tv_sec: 0,
    tv_nsec: 50_000_000,
};

use rsvu_core::RsvuError;
use rsvu_ipc::{
    IpcEnvelope, IpcError, IpcErrorCode, IpcRequest, IpcResponse, IpcResponseEnvelope,
    MAX_IPC_FRAME_BYTES, RequestContext,
};

use crate::handler::HandlerState;
use crate::inflight::InFlightRegistry;
use crate::mcp_conn::run_mcp_session_loop;
use crate::worker_pool::WorkerPool;

enum DispatchOutcome {
    Continue,
    UpgradeMcp(RequestContext),
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn spawn_connection_monitor(
    conn_id: u64,
    stream: UnixStream,
    handler: HandlerState,
    inflight: InFlightRegistry,
    workers: WorkerPool,
    accepting: Arc<AtomicBool>,
    stop: Arc<AtomicBool>,
    drain_deadline: Arc<Mutex<Option<Instant>>>,
) -> Result<JoinHandle<()>, io::Error> {
    let _ = stream.set_nonblocking(true);
    let writer = Arc::new(Mutex::new(stream.try_clone()?));
    thread::Builder::new()
        .name(format!("rsvu-conn-{conn_id}"))
        .spawn(move || {
            run_conn_loop(
                conn_id,
                stream,
                writer,
                handler,
                inflight,
                workers,
                accepting,
                stop,
                drain_deadline,
            );
        })
}

#[allow(clippy::too_many_arguments)]
fn run_conn_loop(
    conn_id: u64,
    mut stream: UnixStream,
    writer: Arc<Mutex<UnixStream>>,
    handler: HandlerState,
    inflight: InFlightRegistry,
    workers: WorkerPool,
    accepting: Arc<AtomicBool>,
    stop: Arc<AtomicBool>,
    drain_deadline: Arc<Mutex<Option<Instant>>>,
) {
    let mut raw_buf: Vec<u8> = Vec::with_capacity(1024);
    let mut chunk = [0_u8; 4096];
    while !stop.load(Ordering::Acquire) {
        let revents = {
            let mut pfd = [PollFd::new(&stream, PollFlags::IN)];
            match poll(&mut pfd, Some(&POLL_50MS)) {
                Ok(0) => continue,
                Ok(_) => {}
                Err(rustix::io::Errno::INTR) => continue,
                Err(_) => break,
            }
            pfd[0].revents()
        };
        let mut eof = false;
        loop {
            match stream.read(&mut chunk) {
                Ok(0) => {
                    eof = true;
                    break;
                }
                Ok(n) => {
                    if raw_buf.len().saturating_add(n) > MAX_IPC_FRAME_BYTES * 2 {
                        raw_buf.clear();
                        let _ = write_response_locked(
                            &writer,
                            &IpcResponseEnvelope {
                                request_id: 0,
                                payload: IpcResponse::Error(IpcError {
                                    code: IpcErrorCode::PayloadTooLarge,
                                    message: "incoming IPC buffer exceeded limit".to_owned(),
                                }),
                            },
                        );
                        eof = true;
                        break;
                    }
                    raw_buf.extend_from_slice(&chunk[..n]);
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(_) => {
                    eof = true;
                    break;
                }
            }
        }

        let mut upgrade_ctx: Option<RequestContext> = None;
        while let Some(pos) = raw_buf.iter().position(|&b| b == b'\n') {
            let line_bytes: Vec<u8> = raw_buf.drain(..=pos).collect();
            let line = String::from_utf8_lossy(&line_bytes[..line_bytes.len() - 1]);
            if line.trim().is_empty() {
                continue;
            }
            if line_bytes.len() > MAX_IPC_FRAME_BYTES {
                let _ = write_response_locked(
                    &writer,
                    &IpcResponseEnvelope {
                        request_id: 0,
                        payload: IpcResponse::Error(IpcError {
                            code: IpcErrorCode::PayloadTooLarge,
                            message: "IPC request frame exceeded MAX_IPC_FRAME_BYTES".to_owned(),
                        }),
                    },
                );
                continue;
            }
            if let DispatchOutcome::UpgradeMcp(ctx) = dispatch_line(
                conn_id,
                &line,
                &writer,
                &handler,
                &inflight,
                &workers,
                &accepting,
                &drain_deadline,
            ) {
                upgrade_ctx = Some(ctx);
                break;
            }
        }

        if let Some(ctx) = upgrade_ctx {
            run_mcp_session_loop(
                conn_id, ctx, stream, raw_buf, writer, handler, inflight, workers, accepting, stop,
            );
            return;
        }

        if eof || revents.contains(PollFlags::HUP) {
            break;
        }
    }
    let _ = inflight.cancel_connection(conn_id);
}

#[allow(clippy::too_many_arguments)]
fn dispatch_line(
    conn_id: u64,
    line: &str,
    writer: &Arc<Mutex<UnixStream>>,
    handler: &HandlerState,
    inflight: &InFlightRegistry,
    workers: &WorkerPool,
    accepting: &Arc<AtomicBool>,
    drain_deadline: &Arc<Mutex<Option<Instant>>>,
) -> DispatchOutcome {
    match serde_json::from_str::<IpcEnvelope>(line) {
        Ok(env) => match env.payload {
            IpcRequest::AttachMcpSession { ctx } => {
                if !accepting.load(Ordering::Acquire) {
                    let _ = write_response_locked(
                        writer,
                        &IpcResponseEnvelope {
                            request_id: env.request_id,
                            payload: IpcResponse::Error(IpcError {
                                code: IpcErrorCode::Draining,
                                message: "daemon is draining; cannot attach MCP session".to_owned(),
                            }),
                        },
                    );
                    return DispatchOutcome::Continue;
                }
                if let Err(err) = ctx.validate() {
                    let _ = write_response_locked(
                        writer,
                        &IpcResponseEnvelope {
                            request_id: env.request_id,
                            payload: IpcResponse::Error(err),
                        },
                    );
                    return DispatchOutcome::Continue;
                }
                if write_response_locked(
                    writer,
                    &IpcResponseEnvelope {
                        request_id: env.request_id,
                        payload: IpcResponse::McpSessionAttached {
                            server_version: handler.config.server_version.clone(),
                            protocol_version: handler.config.max_protocol_version,
                        },
                    },
                )
                .is_ok()
                {
                    return DispatchOutcome::UpgradeMcp(ctx);
                }
                DispatchOutcome::Continue
            }
            IpcRequest::Cancel { target_request_id } => {
                let _ = inflight.cancel_request(conn_id, target_request_id);
                let _ = write_response_locked(
                    writer,
                    &IpcResponseEnvelope {
                        request_id: env.request_id,
                        payload: IpcResponse::CancelAck,
                    },
                );
                DispatchOutcome::Continue
            }
            IpcRequest::DrainAndStop { timeout_ms } => {
                accepting.store(false, Ordering::Release);
                if let Ok(mut d) = drain_deadline.lock() {
                    *d = Some(Instant::now() + Duration::from_millis(timeout_ms));
                }
                let _ = write_response_locked(
                    writer,
                    &IpcResponseEnvelope {
                        request_id: env.request_id,
                        payload: IpcResponse::DrainAck,
                    },
                );
                DispatchOutcome::Continue
            }
            other => {
                let is_control_allowed =
                    matches!(other, IpcRequest::Hello { .. } | IpcRequest::Ping);
                if !is_control_allowed && !accepting.load(Ordering::Acquire) {
                    let _ = write_response_locked(
                        writer,
                        &IpcResponseEnvelope {
                            request_id: env.request_id,
                            payload: IpcResponse::Error(IpcError {
                                code: IpcErrorCode::Draining,
                                message: "daemon is draining; try again after restart".to_owned(),
                            }),
                        },
                    );
                    return DispatchOutcome::Continue;
                }
                let entry = inflight.register(conn_id, env.request_id);
                let h = handler.clone();
                let inf = inflight.clone();
                let wr = Arc::clone(writer);
                let accepted = workers.submit(Box::new(move || {
                    let resp = h.handle_request(env.request_id, other, &entry);
                    inf.unregister(conn_id, env.request_id);
                    let _ = write_response_locked(&wr, &resp);
                }));
                if !accepted {
                    inflight.unregister(conn_id, env.request_id);
                    let _ = write_response_locked(
                        writer,
                        &IpcResponseEnvelope {
                            request_id: env.request_id,
                            payload: IpcResponse::Error(IpcError {
                                code: IpcErrorCode::QueueFull,
                                message: "worker queue full; try again shortly".to_owned(),
                            }),
                        },
                    );
                }
                DispatchOutcome::Continue
            }
        },
        Err(_) => {
            let _ = write_response_locked(
                writer,
                &IpcResponseEnvelope {
                    request_id: 0,
                    payload: IpcResponse::Error(IpcError {
                        code: IpcErrorCode::InvalidRequest,
                        message: "malformed IPC JSON envelope".to_owned(),
                    }),
                },
            );
            DispatchOutcome::Continue
        }
    }
}

fn write_response_locked(
    writer: &Arc<Mutex<UnixStream>>,
    resp: &IpcResponseEnvelope,
) -> Result<(), RsvuError> {
    let mut encoded = serde_json::to_vec(resp).map_err(|e| RsvuError::Storage {
        category: "daemon_encode",
        detail: e.to_string(),
    })?;
    encoded.push(b'\n');
    write_raw_line_locked(writer, &encoded)
}

pub(crate) fn write_raw_line_locked(
    writer: &Arc<Mutex<UnixStream>>,
    encoded: &[u8],
) -> Result<(), RsvuError> {
    let Ok(mut stream) = writer.lock() else {
        return Err(RsvuError::LockPoisoned);
    };
    let write_deadline = Instant::now() + Duration::from_millis(500);
    let mut written = 0_usize;
    while written < encoded.len() {
        match stream.write(&encoded[written..]) {
            Ok(0) => {
                let _ = stream.shutdown(std::net::Shutdown::Both);
                return Err(RsvuError::Storage {
                    category: "daemon_write_zero",
                    detail: "socket closed while writing response".to_owned(),
                });
            }
            Ok(n) => written += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                if Instant::now() >= write_deadline {
                    // Fail closed so a partial frame never corrupts subsequent NDJSON frames.
                    let _ = stream.shutdown(std::net::Shutdown::Both);
                    return Err(RsvuError::SqliteBusy);
                }
                let mut pfd = [PollFd::new(&*stream, PollFlags::OUT)];
                let _ = poll(&mut pfd, Some(&POLL_50MS));
            }
            Err(e) => {
                let _ = stream.shutdown(std::net::Shutdown::Both);
                return Err(RsvuError::Storage {
                    category: "daemon_write",
                    detail: e.kind().to_string(),
                });
            }
        }
    }
    let _ = stream.flush();
    Ok(())
}
