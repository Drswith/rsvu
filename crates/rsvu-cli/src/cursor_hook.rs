//! Cursor IDE prompt & tool hook adapter with bounded timeout and guaranteed fail-open (`DRS-205`).

use std::ffi::OsString;
use std::io::{self, Read, Write};
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::{Duration, Instant};

use serde_json::{Value, json};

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
const DEFAULT_CURSOR_HOOK_TIMEOUT_MS: usize = 150;

#[derive(Clone, Copy, PartialEq, Eq)]
enum HookKind {
    BeforeSubmitPrompt,
    ToolGate,
    PostNoop,
}

pub(crate) fn run_hook_cursor(flags: &[OsString]) -> ExitCode {
    let started = Instant::now();
    let audit_path = parse_path_flag(flags, "--audit-json");
    let flag_event = parse_str_flag(flags, "--event");
    let fallback_kind = classify_event(flag_event.as_deref());

    let Some(payload) = read_stdin_json_bounded() else {
        write_hook_json(fallback_kind, None);
        write_degraded_audit(&audit_path, started, "malformed_or_oversized_stdin");
        return ExitCode::SUCCESS;
    };

    let event_name = flag_event
        .as_deref()
        .or_else(|| payload.get("hook_event_name").and_then(Value::as_str))
        .or_else(|| payload.get("hookEventName").and_then(Value::as_str));
    let kind = classify_event(event_name);
    if kind == HookKind::PostNoop {
        write_hook_json(kind, None);
        return ExitCode::SUCCESS;
    }

    let Some(cwd) = extract_cwd(&payload, flags) else {
        write_hook_json(kind, None);
        write_degraded_audit(&audit_path, started, "missing_cwd");
        return ExitCode::SUCCESS;
    };
    if !cwd.is_absolute() || resolve_scope(&cwd).is_err() {
        write_hook_json(kind, None);
        write_degraded_audit(&audit_path, started, "invalid_cwd_scope");
        return ExitCode::SUCCESS;
    }

    let Some(sess_raw) = payload
        .get("conversation_id")
        .or_else(|| payload.get("session_id"))
        .and_then(Value::as_str)
        .map(str::to_owned)
        .or_else(|| parse_str_flag(flags, "--session"))
    else {
        write_hook_json(kind, None);
        write_degraded_audit(&audit_path, started, "missing_session_id");
        return ExitCode::SUCCESS;
    };
    let Ok(session_id) = SessionId::parse(&sess_raw) else {
        write_hook_json(kind, None);
        write_degraded_audit(&audit_path, started, "invalid_session_id");
        return ExitCode::SUCCESS;
    };

    let prompt = extract_query_text(kind, &payload);
    if prompt.trim().is_empty() {
        write_hook_json(kind, None);
        write_degraded_audit(&audit_path, started, "empty_query");
        return ExitCode::SUCCESS;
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
            write_hook_json(kind, None);
            write_degraded_audit(&audit_path, started, "db_not_initialized");
            return ExitCode::SUCCESS;
        }
        let Ok(conn) = open_readonly_query_connection(&db_path, 4096, 50) else {
            write_hook_json(kind, None);
            write_degraded_audit(&audit_path, started, "readonly_open_failed");
            return ExitCode::SUCCESS;
        };
        let engine = ProjectExperienceEngine::new();
        let req = ProjectQueryRequest {
            cwd,
            host: "cursor".to_owned(),
            session_id,
            prompt,
            mode: QueryMode::HookPrompt,
            max_items,
            max_context_chars,
            include_global_rules,
        };
        let resp = engine.execute_hook_prompt_readonly_fail_open(&conn, &req);
        let ctx_opt =
            (!resp.formatted_context.is_empty()).then_some(resp.formatted_context.clone());
        write_hook_json(kind, ctx_opt.as_deref());
        write_ok_audit(&audit_path, started, &resp, Some(engine.audit_snapshot()));
        return ExitCode::SUCCESS;
    }

    let Ok(socket_path) = resolve_socket_path(flags) else {
        write_hook_json(kind, None);
        write_degraded_audit(&audit_path, started, "invalid_runtime_paths");
        return ExitCode::SUCCESS;
    };
    if !socket_path.exists() {
        write_hook_json(kind, None);
        write_degraded_audit(&audit_path, started, "daemon_unavailable");
        return ExitCode::SUCCESS;
    }

    let timeout_ms = parse_usize_flag(flags, "--timeout-ms")
        .unwrap_or(DEFAULT_CURSOR_HOOK_TIMEOUT_MS)
        .max(10);
    let deadline = started + Duration::from_millis(u64::try_from(timeout_ms).unwrap_or(u64::MAX));
    if Instant::now() >= deadline {
        write_hook_json(kind, None);
        write_degraded_audit(&audit_path, started, "ipc_timeout");
        return ExitCode::SUCCESS;
    }

    let mut client = match IpcClient::connect_until(&socket_path, deadline) {
        Ok(c) => c,
        Err(err) => {
            write_hook_json(kind, None);
            write_degraded_audit(
                &audit_path,
                started,
                map_connect_or_call_degraded_reason(&err),
            );
            return ExitCode::SUCCESS;
        }
    };
    if let Err(err) = client.hello() {
        write_hook_json(kind, None);
        write_degraded_audit(
            &audit_path,
            started,
            map_connect_or_call_degraded_reason(&err),
        );
        return ExitCode::SUCCESS;
    }

    let req = IpcRequest::HookPrompt {
        ctx: RequestContext {
            cwd,
            host: "cursor".to_owned(),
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
                write_hook_json(kind, None);
                write_degraded_audit(&audit_path, started, "invalid_daemon_response");
                return ExitCode::SUCCESS;
            };
            let decoded_audit = audit.and_then(|v| serde_json::from_value::<AuditSnapshot>(v).ok());
            let ctx_opt =
                (!resp.formatted_context.is_empty()).then_some(resp.formatted_context.clone());
            write_hook_json(kind, ctx_opt.as_deref());
            write_ok_audit(&audit_path, started, &resp, decoded_audit);
            ExitCode::SUCCESS
        }
        Ok(IpcResponse::Error(err)) => {
            write_hook_json(kind, None);
            write_degraded_audit(&audit_path, started, map_ipc_error_code_tag(err.code));
            ExitCode::SUCCESS
        }
        Ok(_) => {
            write_hook_json(kind, None);
            write_degraded_audit(&audit_path, started, "invalid_daemon_response");
            ExitCode::SUCCESS
        }
        Err(err) => {
            write_hook_json(kind, None);
            write_degraded_audit(
                &audit_path,
                started,
                map_connect_or_call_degraded_reason(&err),
            );
            ExitCode::SUCCESS
        }
    }
}

fn read_stdin_json_bounded() -> Option<Value> {
    let mut buf = Vec::new();
    let mut take = io::stdin().take(MAX_HOOK_STDIN_BYTES + 1);
    take.read_to_end(&mut buf).ok()?;
    if u64::try_from(buf.len()).unwrap_or(u64::MAX) > MAX_HOOK_STDIN_BYTES {
        return None;
    }
    serde_json::from_slice(&buf).ok()
}

fn classify_event(name: Option<&str>) -> HookKind {
    match name.map(str::trim) {
        Some("preToolUse") | Some("beforeShellExecution") => HookKind::ToolGate,
        Some(
            "sessionStart"
            | "postToolUse"
            | "postToolUseFailure"
            | "afterFileEdit"
            | "afterShellExecution"
            | "preCompact"
            | "sessionEnd",
        ) => HookKind::PostNoop,
        _ => HookKind::BeforeSubmitPrompt,
    }
}

fn extract_cwd(payload: &Value, flags: &[OsString]) -> Option<PathBuf> {
    if let Some(s) = payload
        .get("cwd")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
    {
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

fn extract_query_text(kind: HookKind, payload: &Value) -> String {
    if kind == HookKind::BeforeSubmitPrompt {
        return payload
            .get("prompt")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned();
    }
    let mut parts: Vec<String> = Vec::new();
    if let Some(tool) = payload
        .get("tool_name")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    {
        parts.push(tool.to_owned());
    }
    let input = payload.get("tool_input").unwrap_or(payload);
    for key in ["file_path", "path", "target_file", "command", "cmd"] {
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

fn write_hook_json(kind: HookKind, additional_context: Option<&str>) {
    let mut obj = serde_json::Map::new();
    obj.insert("continue".to_owned(), Value::Bool(true));
    if kind == HookKind::ToolGate {
        obj.insert("permission".to_owned(), json!("allow"));
    }
    if let Some(ctx) = additional_context.filter(|s| !s.is_empty()) {
        obj.insert(
            "additional_context".to_owned(),
            Value::String(ctx.to_owned()),
        );
    }
    if let Ok(line) = serde_json::to_string(&Value::Object(obj)) {
        let mut out = io::stdout().lock();
        let _ = writeln!(out, "{line}");
        let _ = out.flush();
    }
}

fn write_degraded_audit(audit_path: &Option<PathBuf>, started: Instant, reason: &str) {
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
