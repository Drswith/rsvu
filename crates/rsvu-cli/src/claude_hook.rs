//! Claude Code & Codex CLI lifecycle hook adapter (`UserPromptSubmit`, `PreToolUse`, no-op post hooks) (`DRS-206`/`DRS-209`).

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
enum ClaudeHookKind {
    UserPromptSubmit,
    PreToolUse,
    PostNoop,
}

pub(crate) fn run_hook_claude(flags: &[OsString]) -> ExitCode {
    run_hook_json_for_host(flags, "claude-code")
}

pub(crate) fn run_hook_codex(flags: &[OsString]) -> ExitCode {
    run_hook_json_for_host(flags, "codex")
}

pub(crate) fn run_hook_grok(flags: &[OsString]) -> ExitCode {
    run_hook_json_for_host(flags, "grok")
}

fn run_hook_json_for_host(flags: &[OsString], host: &str) -> ExitCode {
    let started = Instant::now();
    let audit_path = parse_path_flag(flags, "--audit-json");
    let flag_event = parse_str_flag(flags, "--event");

    let Some(payload) = read_stdin_json_bounded() else {
        write_claude_json(classify_claude_event(flag_event.as_deref()), None);
        write_degraded_audit(&audit_path, started, "malformed_or_oversized_stdin");
        return ExitCode::SUCCESS;
    };

    let event_name = flag_event.as_deref().or_else(|| {
        payload
            .get("hook_event_name")
            .or_else(|| payload.get("hookEventName"))
            .and_then(Value::as_str)
    });
    let kind = classify_claude_event(event_name);
    if kind == ClaudeHookKind::PostNoop {
        write_claude_json(kind, None);
        return ExitCode::SUCCESS;
    }

    let Some(cwd) = extract_explicit_cwd(&payload, flags, &["cwd", "projectPath"]) else {
        write_claude_json(kind, None);
        write_degraded_audit(&audit_path, started, "missing_cwd");
        return ExitCode::SUCCESS;
    };
    let Some(session_id) = extract_session_from_payload_or_flags(
        &payload,
        flags,
        &["session_id", "sessionId", "conversation_id"],
    ) else {
        write_claude_json(kind, None);
        write_degraded_audit(&audit_path, started, "missing_or_invalid_session_id");
        return ExitCode::SUCCESS;
    };

    let query = match kind {
        ClaudeHookKind::UserPromptSubmit => {
            extract_str_from_obj(&payload, &["prompt", "user_prompt", "text"]).unwrap_or_default()
        }
        ClaudeHookKind::PreToolUse => {
            extract_tool_query_terms(&payload, &["tool_name", "toolName"], &["tool_input"])
        }
        ClaudeHookKind::PostNoop => String::new(),
    };

    let ctx_opt =
        execute_hook_query_fail_open(flags, host, cwd, session_id, query, started, &audit_path);
    write_claude_json(kind, ctx_opt.as_deref());
    ExitCode::SUCCESS
}

fn classify_claude_event(name: Option<&str>) -> ClaudeHookKind {
    match name.map(str::trim) {
        Some("PreToolUse" | "preToolUse") => ClaudeHookKind::PreToolUse,
        Some(
            "SessionStart" | "sessionStart" | "PreCompact" | "preCompact" | "PostToolUse"
            | "postToolUse" | "PostToolUseFailure" | "postToolUseFailure" | "Stop" | "Notification"
            | "SubagentStop" | "SessionEnd" | "sessionEnd",
        ) => ClaudeHookKind::PostNoop,
        _ => ClaudeHookKind::UserPromptSubmit,
    }
}

fn write_claude_json(kind: ClaudeHookKind, additional_context: Option<&str>) {
    let Some(ctx) = additional_context.filter(|s| !s.trim().is_empty()) else {
        write_json_stdout_line(&json!({}));
        return;
    };
    let val = match kind {
        ClaudeHookKind::UserPromptSubmit => json!({
            "hookSpecificOutput": {
                "hookEventName": "UserPromptSubmit",
                "additionalContext": ctx,
            }
        }),
        ClaudeHookKind::PreToolUse => json!({
            "hookSpecificOutput": {
                "hookEventName": "PreToolUse",
                "additionalContext": ctx,
            }
        }),
        ClaudeHookKind::PostNoop => json!({}),
    };
    write_json_stdout_line(&val);
}
