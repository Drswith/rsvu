//! Shared fail-open hook query, bounded stdin, scope guard, and sanitized audit helper (`DRS-206`).

use std::ffi::OsString;
use std::io::{self, Read, Write};
use std::path::PathBuf;
use std::time::{Duration, Instant};

use serde_json::Value;

use rsvu_core::{ProjectVersion, SessionId, resolve_scope};
use rsvu_experience::{
    AuditSnapshot, HookFunnelStats, HookPromptResponse, ProjectExperienceEngine,
    ProjectQueryRequest, QueryMode,
};
use rsvu_ipc::{IpcClient, IpcRequest, IpcResponse, RequestContext, SearchScopeMode};
use rsvu_storage::open_readonly_query_connection;

use crate::ipc_cmds::{
    HookPromptIpcAuditLog, map_connect_or_call_degraded_reason, map_ipc_error_code_tag,
    resolve_socket_path,
};
use crate::query_cmds::{has_flag, parse_path_flag, parse_str_flag, parse_usize_flag};

const MAX_HOOK_STDIN_BYTES: u64 = 256 * 1024;
const DEFAULT_HOOK_TIMEOUT_MS: usize = 150;

pub(crate) fn read_stdin_json_bounded() -> Option<Value> {
    let mut buf = Vec::new();
    let mut take = io::stdin().take(MAX_HOOK_STDIN_BYTES + 1);
    take.read_to_end(&mut buf).ok()?;
    if u64::try_from(buf.len()).unwrap_or(u64::MAX) > MAX_HOOK_STDIN_BYTES {
        return None;
    }
    serde_json::from_slice(&buf).ok()
}

pub(crate) fn write_json_stdout_line(val: &Value) {
    if let Ok(line) = serde_json::to_string(val) {
        let mut out = io::stdout().lock();
        let _ = writeln!(out, "{line}");
        let _ = out.flush();
    }
}

pub(crate) fn execute_hook_query_fail_open(
    flags: &[OsString],
    host: &str,
    cwd: PathBuf,
    session_id: SessionId,
    prompt: String,
    started: Instant,
    audit_path: &Option<PathBuf>,
) -> Option<String> {
    if !cwd.is_absolute() || resolve_scope(&cwd).is_err() {
        write_degraded_audit(audit_path, started, "invalid_cwd_scope");
        return None;
    }
    if prompt.trim().is_empty() {
        write_degraded_audit(audit_path, started, "empty_query");
        return None;
    }

    let max_items = parse_usize_flag(flags, "--max-items").unwrap_or(5).max(1);
    let max_context_chars = parse_usize_flag(flags, "--max-chars")
        .unwrap_or(1200)
        .max(64);
    let include_global_rules = has_flag(flags, "--include-global");
    let has_ipc_flag = parse_path_flag(flags, "--socket").is_some()
        || parse_path_flag(flags, "--runtime-dir").is_some();

    if let Some(db_path) = parse_path_flag(flags, "--db").filter(|_| !has_ipc_flag) {
        if !db_path.is_file() {
            write_degraded_audit(audit_path, started, "db_not_initialized");
            return None;
        }
        let Ok(conn) = open_readonly_query_connection(&db_path, 4096, 50) else {
            write_degraded_audit(audit_path, started, "readonly_open_failed");
            return None;
        };
        let engine = ProjectExperienceEngine::new();
        let req = ProjectQueryRequest {
            cwd,
            host: host.to_owned(),
            session_id,
            prompt,
            mode: QueryMode::HookPrompt,
            max_items,
            max_context_chars,
            include_global_rules,
        };
        let resp = engine.execute_hook_prompt_readonly_fail_open(&conn, &req);
        write_ok_audit(audit_path, started, &resp, Some(engine.audit_snapshot()));
        return (!resp.formatted_context.is_empty()).then_some(resp.formatted_context);
    }

    let Ok(socket_path) = resolve_socket_path(flags) else {
        write_degraded_audit(audit_path, started, "invalid_runtime_paths");
        return None;
    };
    if !socket_path.exists() {
        write_degraded_audit(audit_path, started, "daemon_unavailable");
        return None;
    }

    let timeout_ms = parse_usize_flag(flags, "--timeout-ms")
        .unwrap_or(DEFAULT_HOOK_TIMEOUT_MS)
        .max(10);
    let deadline = started + Duration::from_millis(u64::try_from(timeout_ms).unwrap_or(u64::MAX));
    if Instant::now() >= deadline {
        write_degraded_audit(audit_path, started, "ipc_timeout");
        return None;
    }

    let mut client = match IpcClient::connect_until(&socket_path, deadline) {
        Ok(c) => c,
        Err(err) => {
            write_degraded_audit(
                audit_path,
                started,
                map_connect_or_call_degraded_reason(&err),
            );
            return None;
        }
    };
    if let Err(err) = client.hello() {
        write_degraded_audit(
            audit_path,
            started,
            map_connect_or_call_degraded_reason(&err),
        );
        return None;
    }

    let req = IpcRequest::HookPrompt {
        ctx: RequestContext {
            cwd,
            host: host.to_owned(),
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
                write_degraded_audit(audit_path, started, "invalid_daemon_response");
                return None;
            };
            let decoded_audit = audit.and_then(|v| serde_json::from_value::<AuditSnapshot>(v).ok());
            write_ok_audit(audit_path, started, &resp, decoded_audit);
            (!resp.formatted_context.is_empty()).then_some(resp.formatted_context)
        }
        Ok(IpcResponse::Error(err)) => {
            write_degraded_audit(audit_path, started, map_ipc_error_code_tag(err.code));
            None
        }
        Ok(_) => {
            write_degraded_audit(audit_path, started, "invalid_daemon_response");
            None
        }
        Err(err) => {
            write_degraded_audit(
                audit_path,
                started,
                map_connect_or_call_degraded_reason(&err),
            );
            None
        }
    }
}

pub(crate) fn extract_str_from_obj(payload: &Value, keys: &[&str]) -> Option<String> {
    keys.iter().find_map(|k| {
        payload
            .get(*k)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
    })
}

pub(crate) fn extract_explicit_cwd(
    payload: &Value,
    flags: &[OsString],
    keys: &[&str],
) -> Option<PathBuf> {
    if let Some(s) = extract_str_from_obj(payload, keys) {
        return Some(PathBuf::from(s));
    }
    if let Some(s) = payload
        .get("workspace_roots")
        .and_then(Value::as_array)
        .and_then(|arr| arr.first())
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
    {
        return Some(PathBuf::from(s));
    }
    parse_path_flag(flags, "--cwd")
}

pub(crate) fn extract_tool_query_terms(
    payload: &Value,
    tool_keys: &[&str],
    input_obj_keys: &[&str],
) -> String {
    let mut parts: Vec<String> = Vec::new();
    if let Some(tool) = extract_str_from_obj(payload, tool_keys) {
        parts.push(tool);
    }
    let input = input_obj_keys
        .iter()
        .find_map(|k| payload.get(*k))
        .unwrap_or(payload);
    for key in [
        "filePath",
        "file_path",
        "path",
        "target_file",
        "command",
        "cmd",
    ] {
        if let Some(val) = input
            .get(key)
            .or_else(|| payload.get(key))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            parts.push(val.to_owned());
        }
    }
    parts.join(" ")
}

pub(crate) fn extract_session_from_payload_or_flags(
    payload: &Value,
    flags: &[OsString],
    keys: &[&str],
) -> Option<SessionId> {
    let raw = extract_str_from_obj(payload, keys).or_else(|| parse_str_flag(flags, "--session"))?;
    SessionId::parse(&raw).ok()
}

pub(crate) fn write_degraded_audit(audit_path: &Option<PathBuf>, started: Instant, reason: &str) {
    let Some(p) = audit_path else {
        return;
    };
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
        funnel: HookFunnelStats::default(),
        audit: None,
    };
    if let Ok(encoded) = serde_json::to_vec_pretty(&log) {
        let _ = std::fs::write(p, encoded);
    }
}

fn write_ok_audit(
    audit_path: &Option<PathBuf>,
    started: Instant,
    resp: &HookPromptResponse,
    audit: Option<AuditSnapshot>,
) {
    let Some(p) = audit_path else {
        return;
    };
    let log = HookPromptIpcAuditLog {
        repo_id: resp.repo_id.as_ref().map(|r| r.as_str().to_owned()),
        worktree_id: resp.worktree_id.as_ref().map(|w| w.as_str().to_owned()),
        project_version: resp.project_version,
        cache_hit: resp.cache_hit,
        items_returned: resp.items.len(),
        conflicts_returned: resp.unanchored_conflicts.len(),
        context_chars: resp.formatted_context.chars().count(),
        elapsed_us: u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX),
        degraded_reason: resp.degraded_reason.clone(),
        funnel: resp.funnel,
        audit,
    };
    if let Ok(encoded) = serde_json::to_vec_pretty(&log) {
        let _ = std::fs::write(p, encoded);
    }
}
