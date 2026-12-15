//! OpenCode lifecycle & tool hook adapter (`chat.message`, `tool.execute.before`, no-op post) (`DRS-206`).

use std::ffi::OsString;
use std::process::ExitCode;
use std::time::Instant;

use serde_json::{Value, json};

use crate::hook_shared::{
    execute_hook_query_fail_open, extract_explicit_cwd, extract_session_from_payload_or_flags,
    extract_str_from_obj, extract_tool_query_terms, read_stdin_json_bounded, write_degraded_audit,
    write_json_stdout_line,
};
use crate::query_cmds::{parse_path_flag, parse_str_flag};

#[derive(Clone, Copy, PartialEq, Eq)]
enum OpencodeHookKind {
    PromptSubmit,
    ToolGate,
    PostNoop,
}

pub(crate) fn run_hook_opencode(flags: &[OsString]) -> ExitCode {
    let started = Instant::now();
    let audit_path = parse_path_flag(flags, "--audit-json");
    let flag_event = parse_str_flag(flags, "--event");

    let Some(payload) = read_stdin_json_bounded() else {
        write_opencode_json(classify_opencode_event(flag_event.as_deref()), None);
        write_degraded_audit(&audit_path, started, "malformed_or_oversized_stdin");
        return ExitCode::SUCCESS;
    };

    let event_name = flag_event.as_deref().or_else(|| {
        payload
            .get("event")
            .or_else(|| payload.get("hook_event_name"))
            .or_else(|| payload.get("hook"))
            .and_then(Value::as_str)
    });
    let kind = classify_opencode_event(event_name);
    if kind == OpencodeHookKind::PostNoop {
        write_opencode_json(kind, None);
        return ExitCode::SUCCESS;
    }

    let props = payload.get("properties").unwrap_or(&payload);
    let Some(cwd) = extract_explicit_cwd(props, flags, &["directory", "cwd", "worktree"])
        .or_else(|| extract_explicit_cwd(&payload, flags, &["directory", "cwd", "worktree"]))
    else {
        write_opencode_json(kind, None);
        write_degraded_audit(&audit_path, started, "missing_cwd");
        return ExitCode::SUCCESS;
    };

    let Some(session_id) = extract_session_from_payload_or_flags(
        props,
        flags,
        &["sessionID", "sessionId", "session_id", "conversation_id"],
    )
    .or_else(|| {
        extract_session_from_payload_or_flags(
            &payload,
            flags,
            &["sessionID", "sessionId", "session_id", "conversation_id"],
        )
    }) else {
        write_opencode_json(kind, None);
        write_degraded_audit(&audit_path, started, "missing_or_invalid_session_id");
        return ExitCode::SUCCESS;
    };

    let query = match kind {
        OpencodeHookKind::PromptSubmit => extract_opencode_prompt(props, &payload),
        OpencodeHookKind::ToolGate => extract_tool_query_terms(
            props,
            &["tool", "tool_name", "name"],
            &["args", "input", "tool_input"],
        ),
        OpencodeHookKind::PostNoop => String::new(),
    };

    let ctx_opt = execute_hook_query_fail_open(
        flags,
        "opencode",
        cwd,
        session_id,
        query,
        started,
        &audit_path,
    );
    write_opencode_json(kind, ctx_opt.as_deref());
    ExitCode::SUCCESS
}

fn classify_opencode_event(name: Option<&str>) -> OpencodeHookKind {
    match name.map(str::trim) {
        Some("tool.execute.before" | "pre_tool_use" | "preToolUse") => OpencodeHookKind::ToolGate,
        Some("tool.execute.after" | "post_tool_use" | "session.idle" | "session.compacted") => {
            OpencodeHookKind::PostNoop
        }
        _ => OpencodeHookKind::PromptSubmit,
    }
}

fn extract_opencode_prompt(props: &Value, payload: &Value) -> String {
    if let Some(s) = extract_str_from_obj(props, &["prompt", "text", "content"])
        .or_else(|| extract_str_from_obj(payload, &["prompt", "text", "content"]))
    {
        return s;
    }
    if let Some(parts) = props
        .get("parts")
        .or_else(|| payload.get("parts"))
        .and_then(Value::as_array)
    {
        let joined: Vec<&str> = parts
            .iter()
            .filter_map(|p| p.get("text").and_then(Value::as_str))
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .collect();
        if !joined.is_empty() {
            return joined.join("\n");
        }
    }
    extract_str_from_obj(props.get("message").unwrap_or(&Value::Null), &["text"])
        .unwrap_or_default()
}

fn write_opencode_json(kind: OpencodeHookKind, additional_context: Option<&str>) {
    let ctx = additional_context.filter(|s| !s.trim().is_empty());
    let val = match kind {
        OpencodeHookKind::PromptSubmit => match ctx {
            Some(c) => json!({ "system": [c] }),
            None => json!({}),
        },
        OpencodeHookKind::ToolGate => match ctx {
            Some(c) => json!({ "allow": true, "additionalContext": c }),
            None => json!({ "allow": true }),
        },
        OpencodeHookKind::PostNoop => json!({}),
    };
    write_json_stdout_line(&val);
}
