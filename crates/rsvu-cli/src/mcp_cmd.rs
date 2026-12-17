//! Early-dispatched, zero-Tokio `rsvu mcp-stdio` thin forwarder entrypoint (`DRS-201`/`DRS-202`).

use std::ffi::OsString;
use std::io;
use std::os::fd::AsFd;
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rsvu_core::{RsvuError, SessionId};
use rsvu_ipc::mcp::{
    ForwarderConfig, SocketCoreReconnector, SpawnUpgradeConfig, run_poll_bridge_with_reconnect,
    write_diag_nonblocking_safe,
};
use rsvu_ipc::{
    IPC_PROTOCOL_VERSION, IpcClient, MIN_COMPAT_PROTOCOL_VERSION, RequestContext, RuntimePaths,
    UpgradePolicy, connect_or_upgrade_daemon, verify_server_policy_info,
};

const DEFAULT_CONNECT_TIMEOUT_MS: u64 = 2_000;
const DEFAULT_RECONNECT_TIMEOUT_MS: u64 = 500;
const DIAG_WRITE_TIMEOUT: Duration = Duration::from_millis(500);

pub(crate) fn run_mcp_stdio(flags: &[OsString]) -> ExitCode {
    match run_mcp_stdio_inner(flags) {
        Ok(()) => ExitCode::SUCCESS,
        Err(McpRunError::AlreadyDiagnosed) => ExitCode::from(1),
        Err(McpRunError::StaticTag(tag)) => {
            emit_diag(&format!("rsvu mcp-stdio: error={tag}\n"));
            ExitCode::from(1)
        }
    }
}

enum McpRunError {
    AlreadyDiagnosed,
    StaticTag(&'static str),
}

fn run_mcp_stdio_inner(flags: &[OsString]) -> Result<(), McpRunError> {
    let parsed = parse_flags(flags).map_err(McpRunError::StaticTag)?;

    let (socket_path, spawn_upgrade) = match (&parsed.socket_path, &parsed.runtime_dir) {
        (Some(sock), rt_opt) => {
            let spawn = if let Some(ref db_path) = parsed.spawn_db {
                let paths = RuntimePaths::resolve(rt_opt.as_deref())
                    .map_err(|_| McpRunError::StaticTag("invalid_runtime_dir"))?;
                Some(build_spawn_config(
                    paths,
                    db_path,
                    &parsed.client_version,
                    parsed.min_protocol,
                    parsed.max_protocol,
                    parsed.require_migrated_policy,
                    parsed.auto_discover_sources,
                    parsed.home_dir.as_deref(),
                    parsed.external_poll_ms,
                    &parsed.watch_overrides,
                ))
            } else {
                None
            };
            (sock.clone(), spawn)
        }
        (None, rt_opt) => {
            let paths = RuntimePaths::resolve(rt_opt.as_deref())
                .map_err(|_| McpRunError::StaticTag("runtime_dir_unavailable"))?;
            let sock = paths.socket_path.clone();
            let spawn = parsed.spawn_db.as_ref().map(|db_path| {
                build_spawn_config(
                    paths,
                    db_path,
                    &parsed.client_version,
                    parsed.min_protocol,
                    parsed.max_protocol,
                    parsed.require_migrated_policy,
                    parsed.auto_discover_sources,
                    parsed.home_dir.as_deref(),
                    parsed.external_poll_ms,
                    &parsed.watch_overrides,
                )
            });
            (sock, spawn)
        }
    };

    let ctx = RequestContext {
        cwd: parsed.cwd,
        host: parsed.host,
        session_id: parsed.session_id,
    };
    ctx.validate()
        .map_err(|_| McpRunError::StaticTag("invalid_context"))?;

    let timeout = Duration::from_millis(parsed.connect_timeout_ms.max(50));
    let reconnect_timeout = Duration::from_millis(parsed.reconnect_timeout_ms.max(50));

    let client = if let Some(ref spawn_cfg) = spawn_upgrade {
        let policy = UpgradePolicy {
            client_version: parsed.client_version.clone(),
            min_protocol: parsed.min_protocol,
            max_protocol: parsed.max_protocol,
            connect_timeout: timeout,
            expected_db_path: parsed.spawn_db.clone(),
            require_migrated_policy: parsed.require_migrated_policy,
            ..UpgradePolicy::default()
        };
        connect_or_upgrade_daemon(
            &spawn_cfg.runtime_paths,
            &spawn_cfg.daemon_bin,
            &spawn_cfg.daemon_args,
            &policy,
        )
        .map_err(|_| McpRunError::StaticTag("ipc_connect_failed"))?
    } else {
        let mut c = IpcClient::connect(&socket_path, timeout)
            .map_err(|_| McpRunError::StaticTag("ipc_connect_failed"))?;
        verify_server_policy_info(
            &mut c,
            parsed.spawn_db.as_deref(),
            parsed.require_migrated_policy,
        )
        .map_err(|_| McpRunError::StaticTag("policy_or_db_mismatch"))?;
        c
    };

    let (core_stream, initial_core_bytes) = client
        .into_mcp_stream_with_hello(
            ctx.clone(),
            &parsed.client_version,
            parsed.min_protocol,
            parsed.max_protocol,
        )
        .map_err(|e| match e {
            RsvuError::ProtocolMismatch { .. } => McpRunError::StaticTag("protocol_mismatch"),
            _ => McpRunError::StaticTag("attach_mcp_session_failed"),
        })?;

    let mut cfg = ForwarderConfig::default();
    if let Some(q_bytes) = parsed.max_queue_bytes {
        let clamped = q_bytes.max(4096);
        cfg.outbound_soft_bytes = clamped;
        cfg.outbound_hard_bytes = clamped.saturating_mul(2);
    }

    let mut reconnector = SocketCoreReconnector {
        socket_path,
        ctx,
        client_version: parsed.client_version,
        min_protocol: parsed.min_protocol,
        max_protocol: parsed.max_protocol,
        reconnect_timeout,
        spawn_upgrade,
        expected_db_path: parsed.spawn_db,
        require_migrated_policy: parsed.require_migrated_policy,
    };

    let stdin = io::stdin();
    let stdout = io::stdout();
    let stderr = io::stderr();
    match run_poll_bridge_with_reconnect(
        &stdin,
        &stdout,
        Some(stderr.as_fd()),
        core_stream,
        &initial_core_bytes,
        cfg,
        &mut reconnector,
    ) {
        Ok(_) => Ok(()),
        Err(RsvuError::ProtocolMismatch { .. }) => Err(McpRunError::AlreadyDiagnosed),
        Err(_) => Err(McpRunError::StaticTag("poll_bridge_failed")),
    }
}

#[allow(clippy::too_many_arguments)]
fn build_spawn_config(
    paths: RuntimePaths,
    db_path: &std::path::Path,
    client_version: &str,
    min_protocol: u32,
    max_protocol: u32,
    require_migrated_policy: bool,
    auto_discover_sources: bool,
    home_dir: Option<&std::path::Path>,
    external_poll_ms: Option<u64>,
    watch_overrides: &[(&'static str, PathBuf)],
) -> SpawnUpgradeConfig {
    let exe = std::env::current_exe().unwrap_or_else(|_| PathBuf::from("rsvu"));
    let mut daemon_args = vec![
        "daemon".to_owned(),
        "--runtime-dir".to_owned(),
        paths.runtime_dir.to_string_lossy().into_owned(),
        "--db".to_owned(),
        db_path.to_string_lossy().into_owned(),
        "--server-version".to_owned(),
        client_version.to_owned(),
        "--protocol-range".to_owned(),
        format!("{min_protocol}:{max_protocol}"),
    ];
    if require_migrated_policy {
        daemon_args.push("--require-migrated-policy".to_owned());
    }
    if auto_discover_sources {
        daemon_args.push("--auto-discover-sources".to_owned());
    }
    if let Some(home) = home_dir {
        daemon_args.push("--home-dir".to_owned());
        daemon_args.push(home.to_string_lossy().into_owned());
    }
    if let Some(poll_ms) = external_poll_ms {
        daemon_args.push("--external-poll-ms".to_owned());
        daemon_args.push(poll_ms.to_string());
    }
    for (flag, path) in watch_overrides {
        daemon_args.push((*flag).to_owned());
        daemon_args.push(path.to_string_lossy().into_owned());
    }
    SpawnUpgradeConfig {
        runtime_paths: paths,
        daemon_bin: exe,
        daemon_args,
    }
}

struct McpCliArgs {
    cwd: PathBuf,
    host: String,
    session_id: SessionId,
    socket_path: Option<PathBuf>,
    runtime_dir: Option<PathBuf>,
    spawn_db: Option<PathBuf>,
    connect_timeout_ms: u64,
    reconnect_timeout_ms: u64,
    max_queue_bytes: Option<usize>,
    client_version: String,
    min_protocol: u32,
    max_protocol: u32,
    require_migrated_policy: bool,
    auto_discover_sources: bool,
    home_dir: Option<PathBuf>,
    external_poll_ms: Option<u64>,
    watch_overrides: Vec<(&'static str, PathBuf)>,
}

fn parse_flags(args: &[OsString]) -> Result<McpCliArgs, &'static str> {
    let mut cwd: Option<PathBuf> = None;
    let mut cwd_from_host_process = false;
    let mut host: Option<String> = None;
    let mut session: Option<String> = None;
    let mut session_auto = false;
    let mut socket_path: Option<PathBuf> = None;
    let mut runtime_dir: Option<PathBuf> = None;
    let mut spawn_db: Option<PathBuf> = None;
    let mut connect_timeout_ms = DEFAULT_CONNECT_TIMEOUT_MS;
    let mut reconnect_timeout_ms = DEFAULT_RECONNECT_TIMEOUT_MS;
    let mut max_queue_bytes: Option<usize> = None;
    let mut client_version = env!("CARGO_PKG_VERSION").to_owned();
    let mut min_protocol = MIN_COMPAT_PROTOCOL_VERSION;
    let mut max_protocol = IPC_PROTOCOL_VERSION;
    let mut require_migrated_policy = false;
    let mut auto_discover_sources = false;
    let mut home_dir: Option<PathBuf> = None;
    let mut external_poll_ms: Option<u64> = None;
    let mut watch_overrides: Vec<(&'static str, PathBuf)> = Vec::new();
    const WATCH_FLAGS: [&str; 5] = [
        "--watch-codex-dir",
        "--watch-claude-dir",
        "--watch-cursor-dir",
        "--watch-cursor-db",
        "--watch-opencode-db",
    ];

    let mut i = 0_usize;
    while i < args.len() {
        let Some(flag) = args[i].to_str() else {
            return Err("non_utf8_flag");
        };
        match flag {
            "--require-migrated-policy" => {
                require_migrated_policy = true;
                i += 1;
                continue;
            }
            "--auto-discover-sources" => {
                auto_discover_sources = true;
                i += 1;
                continue;
            }
            "--cwd-from-host-process" => {
                cwd_from_host_process = true;
                i += 1;
                continue;
            }
            "--session-auto" => {
                session_auto = true;
                i += 1;
                continue;
            }
            _ => {}
        }
        let next = args.get(i + 1).ok_or("missing_flag_value")?;
        match flag {
            "--cwd" => {
                let p = PathBuf::from(next);
                if !p.is_absolute() {
                    return Err("cwd_must_be_absolute");
                }
                cwd = Some(p);
            }
            "--home-dir" => {
                let p = PathBuf::from(next);
                if !p.is_absolute() {
                    return Err("home_dir_must_be_absolute");
                }
                home_dir = Some(p);
            }
            "--external-poll-ms" => {
                let s = next.to_str().ok_or("invalid_external_poll_ms")?;
                external_poll_ms = Some(s.parse::<u64>().map_err(|_| "invalid_external_poll_ms")?);
            }
            "--watch-codex-dir"
            | "--watch-claude-dir"
            | "--watch-cursor-dir"
            | "--watch-cursor-db"
            | "--watch-opencode-db" => {
                let p = PathBuf::from(next);
                if !p.is_absolute() {
                    return Err("watch_path_must_be_absolute");
                }
                let static_flag = WATCH_FLAGS
                    .iter()
                    .copied()
                    .find(|&f| f == flag)
                    .ok_or("unknown_flag")?;
                watch_overrides.push((static_flag, p));
            }
            "--host" => {
                let s = next.to_str().ok_or("non_utf8_host")?;
                host = Some(s.to_owned());
            }
            "--session" => {
                let s = next.to_str().ok_or("non_utf8_session")?;
                session = Some(s.to_owned());
            }
            "--socket" => socket_path = Some(PathBuf::from(next)),
            "--runtime-dir" => runtime_dir = Some(PathBuf::from(next)),
            "--spawn-db" => spawn_db = Some(PathBuf::from(next)),
            "--connect-timeout-ms" => {
                let s = next.to_str().ok_or("invalid_timeout_ms")?;
                connect_timeout_ms = s.parse::<u64>().map_err(|_| "invalid_timeout_ms")?;
            }
            "--reconnect-timeout-ms" => {
                let s = next.to_str().ok_or("invalid_reconnect_timeout_ms")?;
                reconnect_timeout_ms = s
                    .parse::<u64>()
                    .map_err(|_| "invalid_reconnect_timeout_ms")?;
            }
            "--max-queue-bytes" => {
                let s = next.to_str().ok_or("invalid_max_queue_bytes")?;
                max_queue_bytes = Some(s.parse::<usize>().map_err(|_| "invalid_max_queue_bytes")?);
            }
            "--client-version" => {
                let s = next.to_str().ok_or("invalid_client_version")?;
                if s.is_empty() || s.len() > 32 {
                    return Err("invalid_client_version");
                }
                client_version = s.to_owned();
            }
            "--protocol-range" => {
                let s = next.to_str().ok_or("invalid_protocol_range")?;
                let (min_s, max_s) = s.split_once(':').ok_or("invalid_protocol_range")?;
                min_protocol = min_s.parse::<u32>().map_err(|_| "invalid_protocol_range")?;
                max_protocol = max_s.parse::<u32>().map_err(|_| "invalid_protocol_range")?;
                if min_protocol == 0 || max_protocol < min_protocol {
                    return Err("invalid_protocol_range");
                }
            }
            _ => return Err("unknown_flag"),
        }
        i += 2;
    }

    let cwd = match cwd {
        Some(p) => p,
        None if cwd_from_host_process => {
            let cur = std::env::current_dir().map_err(|_| "host_process_cwd_unavailable")?;
            if !cur.is_absolute() {
                return Err("cwd_must_be_absolute");
            }
            cur
        }
        None => return Err("missing_required_cwd"),
    };
    let host = host
        .filter(|h| !h.trim().is_empty())
        .ok_or("missing_required_host")?;
    let raw_session = match session {
        Some(s) => s,
        None if session_auto => {
            let ms = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0_u128, |d| d.as_millis());
            let clean_host: String = host
                .chars()
                .map(|c| {
                    if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                        c
                    } else {
                        '-'
                    }
                })
                .collect();
            format!("mcp-{clean_host}-{}-{ms}", std::process::id())
        }
        None => return Err("missing_required_session"),
    };
    let session_id = SessionId::parse(&raw_session).map_err(|_| "invalid_session_id")?;

    Ok(McpCliArgs {
        cwd,
        host,
        session_id,
        socket_path,
        runtime_dir,
        spawn_db,
        connect_timeout_ms,
        reconnect_timeout_ms,
        max_queue_bytes,
        client_version,
        min_protocol,
        max_protocol,
        require_migrated_policy,
        auto_discover_sources,
        home_dir,
        external_poll_ms,
        watch_overrides,
    })
}

fn emit_diag(line: &str) {
    let stderr = io::stderr();
    let _ = write_diag_nonblocking_safe(stderr.as_fd(), line.as_bytes(), DIAG_WRITE_TIMEOUT);
}
