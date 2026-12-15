//! Full-duplex MCP JSON-RPC NDJSON session loop over an upgraded Unix socket (`DRS-201`).

use rustix::event::{PollFd, PollFlags, Timespec, poll};
use std::collections::HashMap;
use std::io::{self, Read};
use std::os::unix::net::UnixStream;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use rsvu_ipc::mcp::{
    JSONRPC_DAEMON_DRAINING, JSONRPC_INVALID_REQUEST, JsonRpcFrameKind, JsonRpcId,
    parse_jsonrpc_frame, synthesize_jsonrpc_error_line, synthesize_protocol_error_line,
};
use rsvu_ipc::{MAX_IPC_FRAME_BYTES, RequestContext};

use crate::conn::write_raw_line_locked;
use crate::handler::HandlerState;
use crate::inflight::InFlightRegistry;
use crate::mcp_handler::handle_mcp_request;
use crate::worker_pool::WorkerPool;

const POLL_50MS: Timespec = Timespec {
    tv_sec: 0,
    tv_nsec: 50_000_000,
};
const JSONRPC_QUEUE_FULL: i64 = -32003;

#[allow(clippy::too_many_arguments)]
pub(crate) fn run_mcp_session_loop(
    conn_id: u64,
    ctx: RequestContext,
    mut stream: UnixStream,
    mut raw_buf: Vec<u8>,
    writer: Arc<Mutex<UnixStream>>,
    handler: HandlerState,
    inflight: InFlightRegistry,
    workers: WorkerPool,
    accepting: Arc<AtomicBool>,
    stop: Arc<AtomicBool>,
) {
    let active_ids: Arc<Mutex<HashMap<JsonRpcId, u64>>> = Arc::new(Mutex::new(HashMap::new()));
    let conn_broken = Arc::new(AtomicBool::new(false));
    let mut next_inflight_id: u64 = 1;
    let mut chunk = [0_u8; 4096];

    // Drain any complete JSON-RPC lines already buffered during the attach handshake.
    drain_buffered_lines(
        conn_id,
        &ctx,
        &mut raw_buf,
        &writer,
        &conn_broken,
        &handler,
        &inflight,
        &workers,
        &accepting,
        &active_ids,
        &mut next_inflight_id,
    );

    while !stop.load(Ordering::Acquire) && !conn_broken.load(Ordering::Acquire) {
        let revents = {
            let mut pfd = [PollFd::new(&stream, PollFlags::IN)];
            match poll(&mut pfd, Some(&POLL_50MS)) {
                Ok(0) => continue,
                Ok(_) => pfd[0].revents(),
                Err(rustix::io::Errno::INTR) => continue,
                Err(_) => break,
            }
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
                        let _ = write_raw_line_locked(
                            &writer,
                            &synthesize_protocol_error_line(
                                JSONRPC_INVALID_REQUEST,
                                "incoming MCP frame buffer exceeded limit",
                            ),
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

        drain_buffered_lines(
            conn_id,
            &ctx,
            &mut raw_buf,
            &writer,
            &conn_broken,
            &handler,
            &inflight,
            &workers,
            &accepting,
            &active_ids,
            &mut next_inflight_id,
        );

        if eof || revents.contains(PollFlags::HUP) || conn_broken.load(Ordering::Acquire) {
            break;
        }
    }

    let _ = inflight.cancel_connection(conn_id);
}

#[allow(clippy::too_many_arguments)]
fn drain_buffered_lines(
    conn_id: u64,
    ctx: &RequestContext,
    raw_buf: &mut Vec<u8>,
    writer: &Arc<Mutex<UnixStream>>,
    conn_broken: &Arc<AtomicBool>,
    handler: &HandlerState,
    inflight: &InFlightRegistry,
    workers: &WorkerPool,
    accepting: &Arc<AtomicBool>,
    active_ids: &Arc<Mutex<HashMap<JsonRpcId, u64>>>,
    next_inflight_id: &mut u64,
) {
    while let Some(pos) = raw_buf.iter().position(|&b| b == b'\n') {
        if conn_broken.load(Ordering::Acquire) {
            break;
        }
        let line_bytes: Vec<u8> = raw_buf.drain(..=pos).collect();
        let line = &line_bytes[..line_bytes.len() - 1];
        if line.iter().all(|b| b.is_ascii_whitespace()) {
            continue;
        }
        if line_bytes.len() > MAX_IPC_FRAME_BYTES {
            write_or_abort(
                writer,
                conn_broken,
                &synthesize_protocol_error_line(
                    JSONRPC_INVALID_REQUEST,
                    "MCP request frame exceeded MAX_IPC_FRAME_BYTES",
                ),
            );
            continue;
        }
        dispatch_mcp_line(
            conn_id,
            ctx,
            line,
            writer,
            conn_broken,
            handler,
            inflight,
            workers,
            accepting,
            active_ids,
            next_inflight_id,
        );
    }
}

#[allow(clippy::too_many_arguments)]
fn dispatch_mcp_line(
    conn_id: u64,
    ctx: &RequestContext,
    line: &[u8],
    writer: &Arc<Mutex<UnixStream>>,
    conn_broken: &Arc<AtomicBool>,
    handler: &HandlerState,
    inflight: &InFlightRegistry,
    workers: &WorkerPool,
    accepting: &Arc<AtomicBool>,
    active_ids: &Arc<Mutex<HashMap<JsonRpcId, u64>>>,
    next_inflight_id: &mut u64,
) {
    let parsed = parse_jsonrpc_frame(line);
    match parsed.kind {
        JsonRpcFrameKind::CancelNotification {
            request_id: Some(target_id),
        } => {
            if let Ok(mut guard) = active_ids.lock()
                && let Some(inflight_id) = guard.remove(&target_id)
            {
                let _ = inflight.cancel_request(conn_id, inflight_id);
            }
        }
        JsonRpcFrameKind::CancelNotification { request_id: None }
        | JsonRpcFrameKind::Notification { .. }
        | JsonRpcFrameKind::Response { .. } => {}
        JsonRpcFrameKind::Invalid { code, reason } => {
            write_or_abort(
                writer,
                conn_broken,
                &synthesize_protocol_error_line(code, reason),
            );
        }
        JsonRpcFrameKind::Request { id, method } => {
            if !accepting.load(Ordering::Acquire) {
                write_or_abort(
                    writer,
                    conn_broken,
                    &synthesize_jsonrpc_error_line(
                        &id,
                        JSONRPC_DAEMON_DRAINING,
                        "daemon is draining for upgrade",
                    ),
                );
                return;
            }
            let inflight_id = *next_inflight_id;
            *next_inflight_id = next_inflight_id.saturating_add(1);

            let inserted = if let Ok(mut guard) = active_ids.lock() {
                if guard.contains_key(&id) {
                    false
                } else {
                    guard.insert(id.clone(), inflight_id);
                    true
                }
            } else {
                false
            };
            if !inserted {
                write_or_abort(
                    writer,
                    conn_broken,
                    &synthesize_jsonrpc_error_line(
                        &id,
                        JSONRPC_INVALID_REQUEST,
                        "duplicate active MCP request id",
                    ),
                );
                return;
            }

            let entry = inflight.register(conn_id, inflight_id);
            let h = handler.clone();
            let c = ctx.clone();
            let wr = Arc::clone(writer);
            let broken = Arc::clone(conn_broken);
            let inf = inflight.clone();
            let ids = Arc::clone(active_ids);
            let id_clone = id.clone();
            let params = parsed.params;

            let accepted = workers.submit(Box::new(move || {
                let resp = handle_mcp_request(&h, &c, &id_clone, &method, params, &entry);
                if let Ok(mut guard) = ids.lock()
                    && guard.get(&id_clone).copied() == Some(inflight_id)
                {
                    let _ = guard.remove(&id_clone);
                }
                if !entry.cancel.load(Ordering::Acquire) && !broken.load(Ordering::Acquire) {
                    write_or_abort(&wr, &broken, &resp);
                }
                inf.unregister(conn_id, inflight_id);
            }));

            if !accepted {
                if let Ok(mut guard) = active_ids.lock()
                    && guard.get(&id).copied() == Some(inflight_id)
                {
                    let _ = guard.remove(&id);
                }
                inflight.unregister(conn_id, inflight_id);
                write_or_abort(
                    writer,
                    conn_broken,
                    &synthesize_jsonrpc_error_line(
                        &id,
                        JSONRPC_QUEUE_FULL,
                        "worker queue full; try again shortly",
                    ),
                );
            }
        }
    }
}

fn write_or_abort(writer: &Arc<Mutex<UnixStream>>, conn_broken: &Arc<AtomicBool>, encoded: &[u8]) {
    if conn_broken.load(Ordering::Acquire) {
        return;
    }
    if write_raw_line_locked(writer, encoded).is_err() {
        conn_broken.store(true, Ordering::Release);
    }
}
