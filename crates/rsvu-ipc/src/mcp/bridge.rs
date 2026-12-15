//! Zero-Tokio `rustix::event::poll(2)` non-blocking full-duplex MCP stdio bridge (`DRS-201`).

use rustix::event::{PollFd, PollFlags, poll};
use rustix::fd::{AsFd, BorrowedFd};
use std::io;
use std::time::{Duration, Instant};

use rsvu_core::RsvuError;

use super::queues::{BridgeSummary, ForwarderConfig};
use super::state::McpForwarderState;
use super::stderr_diag::{NonBlockingFdGuard, duration_to_timespec, write_diag_nonblocking_safe};

const READ_CHUNK_SIZE: usize = 8192;
const DIAG_WRITE_TIMEOUT: Duration = Duration::from_millis(500);
const STDIN_EOF_DRAIN_TIMEOUT: Duration = Duration::from_millis(2000);
const DRAIN_POLL_SLICE: Duration = Duration::from_millis(50);

/// Runs the full-duplex non-blocking `poll(2)` loop over `stdin_fd`, `stdout_fd`, and `core_stream`.
///
/// Zero Tokio runtimes, SQLite connections, or regex engines are ever touched here.
pub fn run_poll_bridge<I: AsFd, O: AsFd, S: AsFd>(
    stdin_fd: &I,
    stdout_fd: &O,
    stderr_fd: Option<BorrowedFd<'_>>,
    core_stream: &S,
    initial_core_bytes: &[u8],
    config: ForwarderConfig,
) -> Result<BridgeSummary, RsvuError> {
    let stdin_b = stdin_fd.as_fd();
    let stdout_b = stdout_fd.as_fd();
    let core_b = core_stream.as_fd();

    let _stdin_nb = NonBlockingFdGuard::enable(stdin_b).map_err(|e| RsvuError::Storage {
        category: "mcp_nonblock_stdin",
        detail: e.kind().to_string(),
    })?;
    let _stdout_nb = NonBlockingFdGuard::enable(stdout_b).map_err(|e| RsvuError::Storage {
        category: "mcp_nonblock_stdout",
        detail: e.kind().to_string(),
    })?;
    let _core_nb = NonBlockingFdGuard::enable(core_b).map_err(|e| RsvuError::Storage {
        category: "mcp_nonblock_core",
        detail: e.kind().to_string(),
    })?;

    let mut state = McpForwarderState::new(config);
    if !initial_core_bytes.is_empty() {
        state.on_core_bytes(initial_core_bytes);
    }
    let mut chunk = [0_u8; READ_CHUNK_SIZE];
    let mut drain_deadline: Option<Instant> = None;

    while !state.is_finished() {
        flush_queues(&mut state, stdout_b, core_b, stderr_fd);
        if state.is_finished() {
            break;
        }
        if let Some(dl) = drain_deadline
            && Instant::now() >= dl
        {
            if !state.is_core_disconnected() && state.tracker.pending_host_to_core() > 0 {
                let synth = state.on_core_disconnect();
                emit_disconnect_diag(stderr_fd, synth);
            }
            flush_host_out(&mut state, stdout_b);
            break;
        }

        let mut pfds: Vec<PollFd<'_>> = Vec::with_capacity(3);
        let stdin_slot = if state.should_poll_stdin() {
            let idx = pfds.len();
            pfds.push(PollFd::new(&stdin_b, PollFlags::IN));
            Some(idx)
        } else {
            None
        };
        let core_slot = if !state.is_core_disconnected()
            && (state.should_poll_core_read() || !state.core_out.is_empty())
        {
            let mut flags = PollFlags::empty();
            if state.should_poll_core_read() {
                flags |= PollFlags::IN;
            }
            if !state.core_out.is_empty() {
                flags |= PollFlags::OUT;
            }
            let idx = pfds.len();
            pfds.push(PollFd::new(&core_b, flags));
            Some(idx)
        } else {
            None
        };
        let stdout_slot = if !state.host_out.is_empty() {
            let idx = pfds.len();
            pfds.push(PollFd::new(&stdout_b, PollFlags::OUT));
            Some(idx)
        } else {
            None
        };

        if pfds.is_empty() {
            break;
        }

        let timeout_spec = drain_deadline.map(|dl| {
            let rem = dl
                .saturating_duration_since(Instant::now())
                .min(DRAIN_POLL_SLICE);
            duration_to_timespec(rem)
        });
        match poll(&mut pfds, timeout_spec.as_ref()) {
            Ok(_) => {}
            Err(rustix::io::Errno::INTR) => continue,
            Err(err) => {
                return Err(RsvuError::Storage {
                    category: "mcp_poll",
                    detail: io::Error::from(err).kind().to_string(),
                });
            }
        }

        if let Some(idx) = core_slot {
            let revents = pfds[idx].revents();
            if revents.intersects(PollFlags::IN | PollFlags::HUP | PollFlags::ERR) {
                drain_core_reads(&mut state, core_b, revents, stderr_fd, &mut chunk);
            }
            if !state.is_core_disconnected() && revents.contains(PollFlags::OUT) {
                flush_core_out(&mut state, core_b, stderr_fd);
            }
        }

        if let Some(idx) = stdin_slot {
            let revents = pfds[idx].revents();
            if revents.intersects(PollFlags::IN | PollFlags::HUP | PollFlags::ERR) {
                drain_stdin_reads(&mut state, stdin_b, &mut chunk);
                if state.is_stdin_eof() && drain_deadline.is_none() {
                    drain_deadline = Some(Instant::now() + STDIN_EOF_DRAIN_TIMEOUT);
                }
            }
        }

        if let Some(idx) = stdout_slot {
            let revents = pfds[idx].revents();
            if revents.intersects(PollFlags::ERR | PollFlags::HUP)
                && !revents.contains(PollFlags::OUT)
            {
                state.mark_stdout_closed();
            } else if revents.contains(PollFlags::OUT) {
                flush_host_out(&mut state, stdout_b);
            }
        }

        // Immediately push any frames newly queued by reads during this poll cycle.
        flush_queues(&mut state, stdout_b, core_b, stderr_fd);
    }

    Ok(state.summary)
}

fn drain_stdin_reads(state: &mut McpForwarderState, stdin_b: BorrowedFd<'_>, chunk: &mut [u8]) {
    while state.should_poll_stdin() {
        match rustix::io::read(stdin_b, &mut *chunk) {
            Ok(0) => {
                state.mark_stdin_eof();
                break;
            }
            Ok(n) => state.on_host_bytes(&chunk[..n]),
            Err(rustix::io::Errno::INTR) => continue,
            Err(err) if is_would_block(err) => break,
            Err(_) => {
                state.mark_stdin_eof();
                break;
            }
        }
    }
}

fn drain_core_reads(
    state: &mut McpForwarderState,
    core_b: BorrowedFd<'_>,
    revents: PollFlags,
    stderr_fd: Option<BorrowedFd<'_>>,
    chunk: &mut [u8],
) {
    let mut eof_or_err = false;
    let mut drained_to_would_block = false;
    while !state.is_core_disconnected() && state.should_poll_core_read() {
        match rustix::io::read(core_b, &mut *chunk) {
            Ok(0) => {
                eof_or_err = true;
                break;
            }
            Ok(n) => state.on_core_bytes(&chunk[..n]),
            Err(rustix::io::Errno::INTR) => continue,
            Err(err) if is_would_block(err) => {
                drained_to_would_block = true;
                break;
            }
            Err(_) => {
                eof_or_err = true;
                break;
            }
        }
    }
    if !state.is_core_disconnected()
        && (eof_or_err || (drained_to_would_block && revents.contains(PollFlags::ERR)))
    {
        let synth = state.on_core_disconnect();
        emit_disconnect_diag(stderr_fd, synth);
    }
}

fn flush_queues(
    state: &mut McpForwarderState,
    stdout_b: BorrowedFd<'_>,
    core_b: BorrowedFd<'_>,
    stderr_fd: Option<BorrowedFd<'_>>,
) {
    flush_core_out(state, core_b, stderr_fd);
    flush_host_out(state, stdout_b);
}

fn flush_core_out(
    state: &mut McpForwarderState,
    core_b: BorrowedFd<'_>,
    stderr_fd: Option<BorrowedFd<'_>>,
) {
    while !state.is_core_disconnected() {
        let Some(slice) = state.core_out.peek_front() else {
            break;
        };
        match rustix::io::write(core_b, slice) {
            Ok(0) => {
                let synth = state.on_core_disconnect();
                emit_disconnect_diag(stderr_fd, synth);
                break;
            }
            Ok(n) => state.core_out.advance(n),
            Err(rustix::io::Errno::INTR) => continue,
            Err(err) if is_would_block(err) => break,
            Err(_) => {
                let synth = state.on_core_disconnect();
                emit_disconnect_diag(stderr_fd, synth);
                break;
            }
        }
    }
}

fn flush_host_out(state: &mut McpForwarderState, stdout_b: BorrowedFd<'_>) {
    while let Some(slice) = state.host_out.peek_front() {
        match rustix::io::write(stdout_b, slice) {
            Ok(0) => {
                state.mark_stdout_closed();
                break;
            }
            Ok(n) => state.host_out.advance(n),
            Err(rustix::io::Errno::INTR) => continue,
            Err(err) if is_would_block(err) => break,
            Err(_) => {
                state.mark_stdout_closed();
                break;
            }
        }
    }
}

fn emit_disconnect_diag(stderr_fd: Option<BorrowedFd<'_>>, synthesized: usize) {
    let Some(fd) = stderr_fd else {
        return;
    };
    let line =
        format!("rsvu mcp-stdio: event=core_disconnected synthesized_errors={synthesized}\n");
    let _ = write_diag_nonblocking_safe(fd, line.as_bytes(), DIAG_WRITE_TIMEOUT);
}

#[allow(unreachable_patterns)]
fn is_would_block(err: rustix::io::Errno) -> bool {
    err == rustix::io::Errno::AGAIN || err == rustix::io::Errno::WOULDBLOCK
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::Shutdown;
    use std::os::unix::net::UnixStream;

    #[test]
    fn poll_bridge_drains_final_core_response_under_host_out_backpressure_before_disconnect()
    -> Result<(), Box<dyn std::error::Error>> {
        let (stdin_w, stdin_r) = UnixStream::pair()?;
        let (stdout_r, stdout_w) = UnixStream::pair()?;
        let (core_client, mut core_server) = UnixStream::pair()?;

        let cfg = ForwarderConfig {
            outbound_soft_bytes: 256,
            outbound_max_frames: 2,
            ..ForwarderConfig::default()
        };

        let bridge = std::thread::spawn(move || {
            run_poll_bridge(&stdin_r, &stdout_w, None, &core_client, &[], cfg)
        });

        // Host sends two requests; core replies with large padding on id=1 to trip backpressure,
        // sends final response for id=2, and immediately closes the socket.
        let mut sw = stdin_w;
        sw.write_all(b"{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"ping\"}\n")?;
        sw.write_all(b"{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"ping\"}\n")?;
        sw.flush()?;

        let mut core_reader = BufReader::new(core_server.try_clone()?);
        let mut req_line = String::new();
        let _ = core_reader.read_line(&mut req_line)?;
        let _ = core_reader.read_line(&mut req_line)?;

        let pad = "x".repeat(300);
        writeln!(
            core_server,
            "{{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{{\"pad\":\"{pad}\"}}}}"
        )?;
        writeln!(
            core_server,
            "{{\"jsonrpc\":\"2.0\",\"id\":2,\"result\":{{\"ok\":true}}}}"
        )?;
        core_server.flush()?;
        let _ = core_server.shutdown(Shutdown::Both);
        drop(core_server);
        drop(sw);

        let mut out = String::new();
        let mut sr = stdout_r;
        sr.read_to_string(&mut out)?;
        let summary = bridge.join().map_err(|_| "bridge join")??;

        let lines: Vec<serde_json::Value> = out
            .lines()
            .map(serde_json::from_str)
            .collect::<Result<Vec<_>, _>>()?;
        assert_eq!(
            lines.len(),
            2,
            "expected both real responses, got {lines:?}"
        );
        assert_eq!(lines[0]["id"], 1);
        assert_eq!(lines[1]["id"], 2);
        assert_eq!(summary.disconnect_errors_synthesized, 0);
        Ok(())
    }
}
