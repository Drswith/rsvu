//! Pure safe Claude Code JSONL parser and streaming ingestion entrypoints (`DRS-206`).

use serde_json::{Value, json};
use std::path::Path;

use rsvu_core::{ResolvedScope, RsvuError, SourceId};
use rsvu_storage::StoragePool;

use crate::codex_batch::{DefaultCommitHook, IngestCommitHook, JsonlDialect};
use crate::codex_jsonl::{FileIngestOutcome, IngestOptions};
use crate::codex_parser::{ParsedCodexEvent, extract_exit_code, parse_timestamp_value};
use crate::jsonl_stream::ingest_jsonl_file_with_dialect;
use crate::{ExclusionPolicy, Redactor};

/// Normalized upstream host identifier for Claude Code sessions.
pub const CLAUDE_CODE_HOST: &str = "claude-code";
/// Claude Code JSONL parser version; incrementing triggers automatic source reconciliation.
pub const CLAUDE_CODE_PARSER_VERSION: u32 = 1;

/// Incrementally ingests or reconciles a Claude Code JSONL transcript file with custom options.
///
/// # Examples
/// ```no_run
/// use std::path::Path;
/// use rsvu_core::{SourceId, resolve_scope};
/// use rsvu_ingest::{
///     ExclusionPolicy, IngestOptions, Redactor, ingest_claude_code_jsonl_file_with_options,
/// };
/// use rsvu_storage::{MemoryBudget, StoragePool};
/// # fn run() -> Result<(), rsvu_core::RsvuError> {
/// let pool = StoragePool::open(Path::new("/tmp/rsvu.db"), MemoryBudget::default())?;
/// let scope = resolve_scope(Path::new("/tmp/repo"))?;
/// let _out = ingest_claude_code_jsonl_file_with_options(
///     &pool,
///     Path::new("/tmp/claude.jsonl"),
///     &SourceId::parse("cc-src")?,
///     &scope,
///     &ExclusionPolicy::with_standard_defaults(),
///     &Redactor::new_default()?,
///     1_765_500_000,
///     &IngestOptions::default(),
/// )?;
/// # Ok(())
/// # }
/// ```
#[allow(clippy::too_many_arguments)]
pub fn ingest_claude_code_jsonl_file_with_options(
    pool: &StoragePool,
    jsonl_path: &Path,
    source_id: &SourceId,
    default_scope: &ResolvedScope,
    exclusion: &ExclusionPolicy,
    redactor: &Redactor,
    now_unix: i64,
    opts: &IngestOptions,
) -> Result<FileIngestOutcome, RsvuError> {
    let mut hook = DefaultCommitHook;
    ingest_claude_code_jsonl_file_with_hook(
        pool,
        jsonl_path,
        source_id,
        default_scope,
        exclusion,
        redactor,
        now_unix,
        opts,
        &mut hook,
    )
}

/// Incrementally ingests or reconciles a Claude Code JSONL file with an atomic commit hook.
#[allow(clippy::too_many_arguments)]
pub fn ingest_claude_code_jsonl_file_with_hook(
    pool: &StoragePool,
    jsonl_path: &Path,
    source_id: &SourceId,
    default_scope: &ResolvedScope,
    exclusion: &ExclusionPolicy,
    redactor: &Redactor,
    now_unix: i64,
    opts: &IngestOptions,
    hook: &mut dyn IngestCommitHook,
) -> Result<FileIngestOutcome, RsvuError> {
    let dialect = JsonlDialect {
        host: CLAUDE_CODE_HOST,
        parser_version: CLAUDE_CODE_PARSER_VERSION,
        parse_line: parse_claude_code_line,
    };
    ingest_jsonl_file_with_dialect(
        pool,
        dialect,
        jsonl_path,
        source_id,
        default_scope,
        exclusion,
        redactor,
        now_unix,
        opts,
        hook,
    )
}

pub(crate) fn parse_claude_code_line(
    trimmed_json: &[u8],
    line_offset: u64,
    _default_now: i64,
) -> Result<Vec<ParsedCodexEvent>, RsvuError> {
    let val: Value = serde_json::from_slice(trimmed_json).map_err(|_| RsvuError::Storage {
        category: "jsonl_parse",
        detail: format!("malformed Claude Code JSONL record at byte offset {line_offset}"),
    })?;
    let Some(obj) = val.as_object() else {
        return Ok(vec![ParsedCodexEvent::Ignored]);
    };

    let rec_type = obj.get("type").and_then(Value::as_str).unwrap_or("");
    if matches!(rec_type, "summary" | "file-history-snapshot" | "progress") {
        return Ok(vec![ParsedCodexEvent::Ignored]);
    }

    let session_id = first_non_empty(obj, &["sessionId", "session_id"]);
    let cwd = first_non_empty(obj, &["cwd", "projectPath", "workspacePath"]);
    if obj.get("isMeta").and_then(Value::as_bool) == Some(true) {
        if session_id.is_some() || cwd.is_some() {
            return Ok(vec![ParsedCodexEvent::TurnContext { session_id, cwd }]);
        }
        return Ok(vec![ParsedCodexEvent::Ignored]);
    }

    if !matches!(rec_type, "user" | "assistant" | "system" | "") {
        return Ok(vec![ParsedCodexEvent::Ignored]);
    }

    let timestamp = obj.get("timestamp").and_then(parse_cc_timestamp);
    let base_uuid = first_non_empty(obj, &["uuid", "id"]);
    let msg_obj = obj.get("message").and_then(Value::as_object);
    let role = normalize_cc_role(
        msg_obj
            .and_then(|m| m.get("role"))
            .and_then(Value::as_str)
            .or_else(|| obj.get("role").and_then(Value::as_str))
            .or(Some(rec_type)),
    );
    let content_val = msg_obj
        .and_then(|m| m.get("content"))
        .or_else(|| obj.get("content"));

    let mut out = Vec::new();
    match content_val {
        Some(Value::String(text)) => {
            if !text.trim().is_empty() {
                out.push(ParsedCodexEvent::Message {
                    session_id,
                    message_id: base_uuid,
                    turn_seq: None,
                    role,
                    cwd,
                    timestamp,
                    content: text.clone(),
                    inline_action: None,
                });
            }
        }
        Some(Value::Array(blocks)) => {
            let mut text_parts = Vec::new();
            let mut tool_calls = Vec::new();
            let mut tool_outputs = Vec::new();
            let tool_use_result = obj.get("toolUseResult");

            for (idx, block) in blocks.iter().enumerate() {
                let Some(bm) = block.as_object() else {
                    continue;
                };
                match bm.get("type").and_then(Value::as_str).unwrap_or("") {
                    "text" => {
                        if let Some(t) = bm
                            .get("text")
                            .and_then(Value::as_str)
                            .filter(|s| !s.trim().is_empty())
                        {
                            text_parts.push(t);
                        }
                    }
                    "tool_use" => {
                        if let Some(ev) = parse_cc_tool_use(
                            bm,
                            idx,
                            line_offset,
                            timestamp,
                            session_id.clone(),
                            cwd.clone(),
                        ) {
                            tool_calls.push(ev);
                        }
                    }
                    "tool_result" => {
                        if let Some(ev) = parse_cc_tool_result(
                            bm,
                            tool_use_result,
                            idx,
                            line_offset,
                            timestamp,
                            session_id.clone(),
                            cwd.clone(),
                        ) {
                            tool_outputs.push(ev);
                        }
                    }
                    _ => {}
                }
            }

            // Run non-mutating tool scope checks before tool outputs so excluded calls block same-line results too.
            let (checks, mut_calls): (Vec<_>, Vec<_>) = tool_calls
                .into_iter()
                .partition(|ev| matches!(ev, ParsedCodexEvent::ToolCallScopeCheck { .. }));
            out.extend(checks);
            out.extend(tool_outputs);
            if !text_parts.is_empty() {
                out.push(ParsedCodexEvent::Message {
                    session_id,
                    message_id: base_uuid,
                    turn_seq: None,
                    role,
                    cwd,
                    timestamp,
                    content: text_parts.join("\n"),
                    inline_action: None,
                });
            }
            out.extend(mut_calls);
        }
        _ => {}
    }

    if out.is_empty() {
        Ok(vec![ParsedCodexEvent::Ignored])
    } else {
        Ok(out)
    }
}

fn parse_cc_tool_use(
    bm: &serde_json::Map<String, Value>,
    idx: usize,
    line_offset: u64,
    timestamp: Option<i64>,
    session_id: Option<String>,
    cwd: Option<String>,
) -> Option<ParsedCodexEvent> {
    let raw_name = bm.get("name").and_then(Value::as_str).unwrap_or("tool");
    let norm = raw_name.trim().to_ascii_lowercase();
    let input = bm.get("input").and_then(Value::as_object);

    let is_cmd = matches!(
        norm.as_str(),
        "bash" | "run_command" | "run_terminal_cmd" | "shell" | "command"
    );
    let is_edit = matches!(
        norm.as_str(),
        "edit" | "write" | "multiedit" | "notebookedit" | "str_replace" | "patch" | "apply_patch"
    );

    let call_id = bm
        .get("id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map_or_else(|| format!("cc-call-{line_offset}-{idx}"), str::to_owned);
    let command = input
        .and_then(|m| m.get("command").or_else(|| m.get("cmd")))
        .and_then(Value::as_str);
    let path = input
        .and_then(|m| {
            m.get("file_path")
                .or_else(|| m.get("notebook_path"))
                .or_else(|| m.get("path"))
                .or_else(|| m.get("directory"))
        })
        .and_then(Value::as_str);

    if !is_cmd && !is_edit {
        let raw_input_cmd = command
            .map(str::to_owned)
            .or_else(|| bm.get("input").map(|v| v.to_string()));
        return Some(ParsedCodexEvent::ToolCallScopeCheck {
            session_id,
            cwd,
            call_id,
            rel_path: path.map(str::to_owned),
            command: raw_input_cmd,
        });
    }

    let mapped_name = if is_cmd { "bash" } else { "edit_file" }.to_owned();
    let arguments = json!({
        "command": command,
        "path": path,
    })
    .to_string();

    Some(ParsedCodexEvent::FunctionCall {
        session_id,
        cwd,
        call_id,
        name: mapped_name,
        arguments,
        timestamp,
    })
}

fn parse_cc_tool_result(
    bm: &serde_json::Map<String, Value>,
    tool_use_result: Option<&Value>,
    idx: usize,
    line_offset: u64,
    timestamp: Option<i64>,
    session_id: Option<String>,
    cwd: Option<String>,
) -> Option<ParsedCodexEvent> {
    let call_id = bm
        .get("tool_use_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map_or_else(|| format!("cc-call-{line_offset}-{idx}"), str::to_owned);
    let id = format!("cc-out-{call_id}-{idx}");
    let output = extract_cc_tool_result_text(bm.get("content"));
    if output.trim().is_empty() && tool_use_result.is_none() {
        return None;
    }
    let is_error = bm.get("is_error").and_then(Value::as_bool).unwrap_or(false);
    let exit_code = tool_use_result
        .and_then(|tr| tr.get("exitCode").or_else(|| tr.get("exit_code")))
        .and_then(Value::as_i64)
        .and_then(|n| i32::try_from(n).ok())
        .or_else(|| {
            tool_use_result
                .and_then(|tr| tr.get("interrupted"))
                .and_then(Value::as_bool)
                .filter(|&b| b)
                .map(|_| 130)
        })
        .or_else(|| extract_exit_code(&output))
        .or(if is_error { Some(1) } else { Some(0) });

    Some(ParsedCodexEvent::FunctionCallOutput {
        session_id,
        cwd,
        id,
        call_id,
        output,
        exit_code,
        timestamp,
    })
}

fn extract_cc_tool_result_text(val: Option<&Value>) -> String {
    match val {
        Some(Value::String(s)) => s.clone(),
        Some(Value::Array(items)) => items
            .iter()
            .filter_map(|it| it.get("text").and_then(Value::as_str))
            .collect::<Vec<_>>()
            .join("\n"),
        _ => String::new(),
    }
}

fn normalize_cc_role(raw: Option<&str>) -> String {
    match raw.map(str::trim).unwrap_or("user") {
        "user" | "human" => "user".to_owned(),
        "assistant" | "model" => "assistant".to_owned(),
        "system" => "system".to_owned(),
        _ => "user".to_owned(),
    }
}

fn parse_cc_timestamp(v: &Value) -> Option<i64> {
    parse_timestamp_value(v).map(|t| if t > 10_000_000_000 { t / 1000 } else { t })
}

fn first_non_empty(obj: &serde_json::Map<String, Value>, keys: &[&str]) -> Option<String> {
    keys.iter().find_map(|k| {
        obj.get(*k)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
    })
}
