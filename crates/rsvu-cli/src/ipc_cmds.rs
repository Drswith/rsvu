//! Shared Unix socket IPC paths for `rsvu hook-prompt`, `search`, and `query-project` with
//! bounded fail-open degradation (`DRS-202`).

use std::ffi::OsString;
use std::io::{self, Write};
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::{Duration, Instant};

use rsvu_core::{ProjectVersion, RsvuError, SessionId, resolve_scope};
use rsvu_experience::{AuditSnapshot, HookPromptResponse};
use rsvu_ipc::{
    IpcClient, IpcErrorCode, IpcRequest, IpcResponse, RequestContext, RuntimePaths,
    SearchScopeMode, is_ipc_timeout,
};

use crate::query_cmds::{
    has_flag, parse_path_flag, parse_str_flag, parse_usize_flag, write_json_stdout,
};

const DEFAULT_HOOK_TIMEOUT_MS: usize = 150;
const DEFAULT_CLI_IPC_TIMEOUT_MS: usize = 3_000;

#[derive(Debug, serde::Serialize)]
pub(crate) struct HookPromptIpcAuditLog {
    pub repo_id: Option<String>,
    pub worktree_id: Option<String>,
    pub project_version: ProjectVersion,
    pub cache_hit: bool,
    pub items_returned: usize,
    pub conflicts_returned: usize,
    pub context_chars: usize,
    pub elapsed_us: u64,
    pub degraded_reason: Option<String>,
    pub audit: AuditSnapshot,
}

pub(crate) fn run_hook_prompt_ipc(
    flags: &[OsString],
    audit_path: Option<PathBuf>,
    started: Instant,
) -> ExitCode {
    let write_degraded = |reason: &str| {
        if let Some(ref p) = audit_path {
            let log = HookPromptIpcAuditLog {
                repo_id: None,
                worktree_id: None,
                project_version: ProjectVersion::initial(),
                cache_hit: false,
                items_returned: 0,
                conflicts_returned: 0,
                context_chars: 0,
                elapsed_us: u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX),
                degraded_reason: Some(reason.to_owned()),
                audit: AuditSnapshot::default(),
            };
            if let Ok(encoded) = serde_json::to_vec_pretty(&log) {
                let _ = std::fs::write(p, encoded);
            }
        }
    };

    let Some(cwd) = parse_path_flag(flags, "--cwd") else {
        write_degraded("missing_cwd_flag");
        return ExitCode::SUCCESS;
    };
    if !cwd.is_absolute() || resolve_scope(&cwd).is_err() {
        write_degraded("invalid_cwd_scope");
        return ExitCode::SUCCESS;
    }
    let Some(host) = parse_str_flag(flags, "--host").filter(|s| !s.trim().is_empty()) else {
        write_degraded("missing_host_flag");
        return ExitCode::SUCCESS;
    };
    let Some(sess_raw) = parse_str_flag(flags, "--session") else {
        write_degraded("missing_session_flag");
        return ExitCode::SUCCESS;
    };
    let Ok(session_id) = SessionId::parse(&sess_raw) else {
        write_degraded("invalid_session_id");
        return ExitCode::SUCCESS;
    };

    let Ok(socket_path) = resolve_socket_path(flags) else {
        write_degraded("invalid_runtime_paths");
        return ExitCode::SUCCESS;
    };
    if !socket_path.exists() {
        write_degraded("daemon_unavailable");
        return ExitCode::SUCCESS;
    }

    let timeout_ms = parse_usize_flag(flags, "--timeout-ms")
        .unwrap_or(DEFAULT_HOOK_TIMEOUT_MS)
        .max(10);
    let budget = Duration::from_millis(u64::try_from(timeout_ms).unwrap_or(u64::MAX));
    let deadline = started + budget;
    if Instant::now() >= deadline {
        write_degraded("ipc_timeout");
        return ExitCode::SUCCESS;
    }

    let mut client = match IpcClient::connect_until(&socket_path, deadline) {
        Ok(c) => c,
        Err(err) => {
            write_degraded(map_connect_or_call_degraded_reason(&err));
            return ExitCode::SUCCESS;
        }
    };

    let rem_hello = deadline.saturating_duration_since(Instant::now());
    if client.set_io_timeout(rem_hello).is_err() {
        write_degraded("ipc_timeout");
        return ExitCode::SUCCESS;
    }
    if let Err(err) = client.hello() {
        write_degraded(map_connect_or_call_degraded_reason(&err));
        return ExitCode::SUCCESS;
    }

    let rem_call = deadline.saturating_duration_since(Instant::now());
    if client.set_io_timeout(rem_call).is_err() {
        write_degraded("ipc_timeout");
        return ExitCode::SUCCESS;
    }

    let prompt = parse_str_flag(flags, "--prompt").unwrap_or_default();
    let max_items = parse_usize_flag(flags, "--max-items").unwrap_or(5);
    let max_context_chars = parse_usize_flag(flags, "--max-chars").unwrap_or(1200);
    let include_global_rules = has_flag(flags, "--include-global");

    let req = IpcRequest::HookPrompt {
        ctx: RequestContext {
            cwd,
            host,
            session_id,
        },
        prompt,
        max_items,
        max_context_chars,
        include_global_rules,
        scope_mode: SearchScopeMode::CurrentProject,
    };

    match client.call(req) {
        Ok(IpcResponse::HookPrompt { data, audit }) => {
            let Ok(resp) = serde_json::from_value::<HookPromptResponse>(data) else {
                write_degraded("invalid_daemon_response");
                return ExitCode::SUCCESS;
            };
            let decoded_audit = audit
                .and_then(|v| serde_json::from_value::<AuditSnapshot>(v).ok())
                .unwrap_or_default();
            if !resp.formatted_context.is_empty() {
                let mut out = io::stdout().lock();
                let _ = write!(out, "{}", resp.formatted_context);
            }
            if let Some(p) = audit_path {
                let log = HookPromptIpcAuditLog {
                    repo_id: resp.repo_id.map(|r| r.as_str().to_owned()),
                    worktree_id: resp.worktree_id.map(|w| w.as_str().to_owned()),
                    project_version: resp.project_version,
                    cache_hit: resp.cache_hit,
                    items_returned: resp.items.len(),
                    conflicts_returned: resp.unanchored_conflicts.len(),
                    context_chars: resp.formatted_context.chars().count(),
                    elapsed_us: u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX),
                    degraded_reason: resp.degraded_reason,
                    audit: decoded_audit,
                };
                if let Ok(encoded) = serde_json::to_vec_pretty(&log) {
                    let _ = std::fs::write(p, encoded);
                }
            }
            ExitCode::SUCCESS
        }
        Ok(IpcResponse::Error(err)) => {
            write_degraded(map_ipc_error_code_tag(err.code));
            ExitCode::SUCCESS
        }
        Ok(_) => {
            write_degraded("invalid_daemon_response");
            ExitCode::SUCCESS
        }
        Err(err) => {
            write_degraded(map_connect_or_call_degraded_reason(&err));
            ExitCode::SUCCESS
        }
    }
}

pub(crate) fn run_search_ipc(flags: &[OsString]) -> Result<(), RsvuError> {
    let (ctx, include_global_rules) = parse_ipc_identity(flags)?;
    let query = parse_str_flag(flags, "--query")
        .or_else(|| parse_str_flag(flags, "--prompt"))
        .ok_or_else(|| RsvuError::InvalidDomainValue {
            field: "--query",
            reason: "missing required --query <TEXT> argument".to_owned(),
        })?;
    let limit = parse_usize_flag(flags, "--limit").unwrap_or(5).max(1);
    let (mut client, deadline) = connect_and_hello(flags)?;
    client.set_io_timeout(deadline.saturating_duration_since(Instant::now()))?;
    match client.call(IpcRequest::Search {
        ctx,
        query,
        limit,
        include_global_rules,
        scope_mode: SearchScopeMode::CurrentProject,
    })? {
        IpcResponse::Search { data, .. } => write_json_stdout(&data),
        IpcResponse::Error(err) => Err(map_ipc_error_to_rsvu(err.code)),
        _ => Err(RsvuError::Storage {
            category: "ipc_unexpected_response",
            detail: "expected Search response".to_owned(),
        }),
    }
}

pub(crate) fn run_query_project_ipc(flags: &[OsString]) -> Result<(), RsvuError> {
    let (ctx, include_global_rules) = parse_ipc_identity(flags)?;
    let prompt = parse_str_flag(flags, "--prompt").unwrap_or_default();
    let mode = match parse_str_flag(flags, "--mode").as_deref() {
        None | Some("active") => "search".to_owned(),
        Some("hook") => "hook".to_owned(),
        Some(other) => {
            return Err(RsvuError::InvalidDomainValue {
                field: "--mode",
                reason: format!("unknown mode '{other}', expected hook|active"),
            });
        }
    };
    let max_items = parse_usize_flag(flags, "--max-items").unwrap_or(5);
    let max_context_chars = parse_usize_flag(flags, "--max-chars").unwrap_or(1200);
    let (mut client, deadline) = connect_and_hello(flags)?;
    client.set_io_timeout(deadline.saturating_duration_since(Instant::now()))?;
    match client.call(IpcRequest::QueryProject {
        ctx,
        prompt,
        mode,
        max_items,
        max_context_chars,
        include_global_rules,
    })? {
        IpcResponse::HookPrompt { data, .. } => write_json_stdout(&data),
        IpcResponse::Error(err) => Err(map_ipc_error_to_rsvu(err.code)),
        _ => Err(RsvuError::Storage {
            category: "ipc_unexpected_response",
            detail: "expected QueryProject response".to_owned(),
        }),
    }
}

fn connect_and_hello(flags: &[OsString]) -> Result<(IpcClient, Instant), RsvuError> {
    let socket_path = resolve_socket_path(flags)?;
    let timeout_ms = parse_usize_flag(flags, "--timeout-ms")
        .unwrap_or(DEFAULT_CLI_IPC_TIMEOUT_MS)
        .max(10);
    let timeout = Duration::from_millis(u64::try_from(timeout_ms).unwrap_or(u64::MAX));
    let deadline = Instant::now() + timeout;
    let mut client = IpcClient::connect_until(&socket_path, deadline)?;
    client.set_io_timeout(deadline.saturating_duration_since(Instant::now()))?;
    let _ = client.hello()?;
    Ok((client, deadline))
}

fn parse_ipc_identity(flags: &[OsString]) -> Result<(RequestContext, bool), RsvuError> {
    let cwd = parse_path_flag(flags, "--cwd").ok_or_else(|| RsvuError::InvalidDomainValue {
        field: "--cwd",
        reason: "missing required --cwd <DIR> argument".to_owned(),
    })?;
    if !cwd.is_absolute() {
        return Err(RsvuError::InvalidDomainValue {
            field: "--cwd",
            reason: "--cwd must be an absolute path".to_owned(),
        });
    }
    let _ = resolve_scope(&cwd)?;
    let host = parse_str_flag(flags, "--host")
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| RsvuError::InvalidDomainValue {
            field: "--host",
            reason: "missing required --host <HOST> argument".to_owned(),
        })?;
    let sess_raw =
        parse_str_flag(flags, "--session").ok_or_else(|| RsvuError::InvalidDomainValue {
            field: "--session",
            reason: "missing required --session <ID> argument".to_owned(),
        })?;
    let session_id = SessionId::parse(&sess_raw)?;
    let include_global_rules = has_flag(flags, "--include-global");
    Ok((
        RequestContext {
            cwd,
            host,
            session_id,
        },
        include_global_rules,
    ))
}

fn resolve_socket_path(flags: &[OsString]) -> Result<PathBuf, RsvuError> {
    if let Some(sock) = parse_path_flag(flags, "--socket") {
        return Ok(sock);
    }
    let rt_override = parse_path_flag(flags, "--runtime-dir");
    Ok(RuntimePaths::resolve(rt_override.as_deref())?.socket_path)
}

fn map_ipc_error_code_tag(code: IpcErrorCode) -> &'static str {
    match code {
        IpcErrorCode::Draining => "daemon_draining",
        IpcErrorCode::Busy | IpcErrorCode::QueueFull => "daemon_busy",
        IpcErrorCode::ProtocolMismatch => "protocol_mismatch",
        IpcErrorCode::MissingContext => "invalid_context",
        IpcErrorCode::UnauthorizedCrossProject => "unauthorized_cross_project",
        IpcErrorCode::Cancelled => "cancelled",
        IpcErrorCode::PayloadTooLarge | IpcErrorCode::InvalidRequest | IpcErrorCode::Internal => {
            "daemon_error"
        }
    }
}

fn map_connect_or_call_degraded_reason(err: &RsvuError) -> &'static str {
    if is_ipc_timeout(err) {
        return "ipc_timeout";
    }
    match err {
        RsvuError::ProtocolMismatch { .. } => "protocol_mismatch",
        RsvuError::Storage {
            category: "daemon_draining",
            ..
        } => "daemon_draining",
        _ => "daemon_unavailable",
    }
}

fn map_ipc_error_to_rsvu(code: IpcErrorCode) -> RsvuError {
    match code {
        IpcErrorCode::Draining => RsvuError::Storage {
            category: "daemon_draining",
            detail: "daemon is draining for upgrade".to_owned(),
        },
        IpcErrorCode::Busy | IpcErrorCode::QueueFull => RsvuError::SqliteBusy,
        IpcErrorCode::Cancelled => RsvuError::Cancelled,
        IpcErrorCode::ProtocolMismatch => RsvuError::ProtocolMismatch {
            client_version: env!("CARGO_PKG_VERSION").to_owned(),
            server_version: "incompatible".to_owned(),
        },
        IpcErrorCode::MissingContext => RsvuError::InvalidDomainValue {
            field: "request_context",
            reason: "invalid request context".to_owned(),
        },
        other => RsvuError::Storage {
            category: "daemon_ipc_error",
            detail: map_ipc_error_code_tag(other).to_owned(),
        },
    }
}
