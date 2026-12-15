//! Early-dispatched, zero-Tokio `rsvu mcp-stdio` thin forwarder entrypoint (`DRS-201`).

use std::ffi::OsString;
use std::io;
use std::os::fd::AsFd;
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use rsvu_core::SessionId;
use rsvu_ipc::mcp::{ForwarderConfig, run_poll_bridge, write_diag_nonblocking_safe};
use rsvu_ipc::{IpcClient, RequestContext, RuntimePaths};

const DEFAULT_CONNECT_TIMEOUT_MS: u64 = 2_000;
const DIAG_WRITE_TIMEOUT: Duration = Duration::from_millis(500);

pub(crate) fn run_mcp_stdio(flags: &[OsString]) -> ExitCode {
    match run_mcp_stdio_inner(flags) {
        Ok(()) => ExitCode::SUCCESS,
        Err(tag) => {
            emit_diag(&format!("rsvu mcp-stdio: error={tag}\n"));
            ExitCode::from(1)
        }
    }
}

fn run_mcp_stdio_inner(flags: &[OsString]) -> Result<(), &'static str> {
    let parsed = parse_flags(flags)?;

    let ctx = RequestContext {
        cwd: parsed.cwd,
        host: parsed.host,
        session_id: parsed.session_id,
    };
    ctx.validate().map_err(|_| "invalid_context")?;

    let socket_path = match (parsed.socket_path, parsed.runtime_dir) {
        (Some(sock), _) => sock,
        (None, Some(rt)) => {
            RuntimePaths::resolve(Some(&rt))
                .map_err(|_| "invalid_runtime_dir")?
                .socket_path
        }
        (None, None) => {
            RuntimePaths::resolve(None)
                .map_err(|_| "runtime_dir_unavailable")?
                .socket_path
        }
    };

    let timeout = Duration::from_millis(parsed.connect_timeout_ms.max(50));
    let client = IpcClient::connect(&socket_path, timeout).map_err(|_| "ipc_connect_failed")?;
    let (core_stream, initial_core_bytes) = client
        .into_mcp_stream(ctx)
        .map_err(|_| "attach_mcp_session_failed")?;

    let mut cfg = ForwarderConfig::default();
    if let Some(q_bytes) = parsed.max_queue_bytes {
        let clamped = q_bytes.max(4096);
        cfg.outbound_soft_bytes = clamped;
        cfg.outbound_hard_bytes = clamped.saturating_mul(2);
    }

    let stdin = io::stdin();
    let stdout = io::stdout();
    let stderr = io::stderr();
    run_poll_bridge(
        &stdin,
        &stdout,
        Some(stderr.as_fd()),
        &core_stream,
        &initial_core_bytes,
        cfg,
    )
    .map_err(|_| "poll_bridge_failed")?;

    Ok(())
}

struct McpCliArgs {
    cwd: PathBuf,
    host: String,
    session_id: SessionId,
    socket_path: Option<PathBuf>,
    runtime_dir: Option<PathBuf>,
    connect_timeout_ms: u64,
    max_queue_bytes: Option<usize>,
}

fn parse_flags(args: &[OsString]) -> Result<McpCliArgs, &'static str> {
    let mut cwd: Option<PathBuf> = None;
    let mut host: Option<String> = None;
    let mut session: Option<String> = None;
    let mut socket_path: Option<PathBuf> = None;
    let mut runtime_dir: Option<PathBuf> = None;
    let mut connect_timeout_ms = DEFAULT_CONNECT_TIMEOUT_MS;
    let mut max_queue_bytes: Option<usize> = None;

    let mut i = 0_usize;
    while i < args.len() {
        let Some(flag) = args[i].to_str() else {
            return Err("non_utf8_flag");
        };
        let next = args.get(i + 1).ok_or("missing_flag_value")?;
        match flag {
            "--cwd" => {
                let p = PathBuf::from(next);
                if !p.is_absolute() {
                    return Err("cwd_must_be_absolute");
                }
                cwd = Some(p);
            }
            "--host" => {
                let s = next.to_str().ok_or("non_utf8_host")?;
                host = Some(s.to_owned());
            }
            "--session" => {
                let s = next.to_str().ok_or("non_utf8_session")?;
                session = Some(s.to_owned());
            }
            "--socket" => {
                socket_path = Some(PathBuf::from(next));
            }
            "--runtime-dir" => {
                runtime_dir = Some(PathBuf::from(next));
            }
            "--connect-timeout-ms" => {
                let s = next.to_str().ok_or("invalid_timeout_ms")?;
                connect_timeout_ms = s.parse::<u64>().map_err(|_| "invalid_timeout_ms")?;
            }
            "--max-queue-bytes" => {
                let s = next.to_str().ok_or("invalid_max_queue_bytes")?;
                max_queue_bytes = Some(s.parse::<usize>().map_err(|_| "invalid_max_queue_bytes")?);
            }
            _ => {
                return Err("unknown_flag");
            }
        }
        i += 2;
    }

    let cwd = cwd.ok_or("missing_required_cwd")?;
    let host = host
        .filter(|h| !h.trim().is_empty())
        .ok_or("missing_required_host")?;
    let raw_session = session.ok_or("missing_required_session")?;
    let session_id = SessionId::parse(&raw_session).map_err(|_| "invalid_session_id")?;

    Ok(McpCliArgs {
        cwd,
        host,
        session_id,
        socket_path,
        runtime_dir,
        connect_timeout_ms,
        max_queue_bytes,
    })
}

fn emit_diag(line: &str) {
    let stderr = io::stderr();
    let _ = write_diag_nonblocking_safe(stderr.as_fd(), line.as_bytes(), DIAG_WRITE_TIMEOUT);
}
