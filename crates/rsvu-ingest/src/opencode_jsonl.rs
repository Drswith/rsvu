//! Pure safe OpenCode JSONL stream parser and incremental ingestion entrypoints (`DRS-206`).

use serde_json::{Value, json};
use std::path::Path;

use rsvu_core::{ResolvedScope, RsvuError, SourceId};
use rsvu_storage::StoragePool;

use crate::codex_batch::{DefaultCommitHook, IngestCommitHook, JsonlDialect};
use crate::codex_jsonl::{FileIngestOutcome, IngestOptions};
use crate::codex_parser::{ParsedCodexEvent, parse_timestamp_value};
use crate::jsonl_stream::ingest_jsonl_file_with_dialect;
use crate::opencode_parser::{OPENCODE_HOST, normalize_unix_seconds};
use crate::{ExclusionPolicy, Redactor};

/// OpenCode JSONL parser version; incrementing triggers automatic source reconciliation.
pub const OPENCODE_JSONL_PARSER_VERSION: u32 = 1;

/// Incrementally ingests or reconciles an OpenCode JSONL stream file with custom options.
///
/// # Examples
/// ```no_run
/// use std::path::Path;
/// use rsvu_core::{SourceId, resolve_scope};
/// use rsvu_ingest::{
///     ExclusionPolicy, IngestOptions, Redactor, ingest_opencode_jsonl_file_with_options,
/// };
/// use rsvu_storage::{MemoryBudget, StoragePool};
/// # fn run() -> Result<(), rsvu_core::RsvuError> {
/// let pool = StoragePool::open(Path::new("/tmp/rsvu.db"), MemoryBudget::default())?;
/// let scope = resolve_scope(Path::new("/tmp/repo"))?;
/// let _out = ingest_opencode_jsonl_file_with_options(
///     &pool,
///     Path::new("/tmp/opencode.jsonl"),
///     &SourceId::parse("oc-src")?,
///     &scope,
///     &ExclusionPolicy::with_standard_defaults(),
///     &Redactor::new_default()?,
///     1_765_600_000,
///     &IngestOptions::default(),
/// )?;
/// # Ok(())
/// # }
/// ```
#[allow(clippy::too_many_arguments)]
pub fn ingest_opencode_jsonl_file_with_options(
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
    ingest_opencode_jsonl_file_with_hook(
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

/// Incrementally ingests or reconciles an OpenCode JSONL stream file with an atomic commit hook.
#[allow(clippy::too_many_arguments)]
pub fn ingest_opencode_jsonl_file_with_hook(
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
        host: OPENCODE_HOST,
        parser_version: OPENCODE_JSONL_PARSER_VERSION,
        parse_line: parse_opencode_jsonl_line,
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

pub(crate) fn parse_opencode_jsonl_line(
    trimmed_json: &[u8],
    line_offset: u64,
    _default_now: i64,
) -> Result<Vec<ParsedCodexEvent>, RsvuError> {
    let val: Value = serde_json::from_slice(trimmed_json).map_err(|_| RsvuError::Storage {
        category: "jsonl_parse",
        detail: format!("malformed OpenCode JSONL record at byte offset {line_offset}"),
    })?;
    let Some(obj) = val.as_object() else {
        return Ok(vec![ParsedCodexEvent::Ignored]);
    };

    let rec_type = obj.get("type").and_then(Value::as_str).unwrap_or("");
    if matches!(
        rec_type,
        "step_start" | "step_finish" | "step-start" | "step-finish" | "reasoning"
    ) {
        return Ok(vec![ParsedCodexEvent::Ignored]);
    }

    let session_id = first_str(obj, &["sessionID", "sessionId", "session_id"]);
    let cwd = first_str(obj, &["directory", "cwd", "worktree", "workspacePath"]).or_else(|| {
        obj.get("path")
            .and_then(Value::as_object)
            .and_then(|p| first_str(p, &["cwd", "root"]))
    });
    let timestamp = extract_oc_ts(obj);
    let base_id = first_str(obj, &["id", "messageID", "message_id"]);

    if rec_type == "session_meta" || rec_type == "session.meta" {
        if let Some(sid) = session_id {
            return Ok(vec![ParsedCodexEvent::SessionMeta {
                session_id: sid,
                cwd,
                timestamp: timestamp.unwrap_or(0),
            }]);
        }
        return Ok(vec![ParsedCodexEvent::Ignored]);
    }

    let mut out = Vec::new();
    let role = normalize_oc_role(obj.get("role").and_then(Value::as_str));

    if let Some(parts) = obj.get("parts").and_then(Value::as_array) {
        let mut texts = Vec::new();
        for (idx, p) in parts.iter().enumerate() {
            let Some(pm) = p.as_object() else {
                continue;
            };
            match pm.get("type").and_then(Value::as_str).unwrap_or("") {
                "text" => {
                    if let Some(t) = pm
                        .get("text")
                        .and_then(Value::as_str)
                        .filter(|s| !s.trim().is_empty())
                    {
                        texts.push(t);
                    }
                }
                "tool" => {
                    emit_oc_tool_events(
                        pm,
                        idx,
                        line_offset,
                        timestamp,
                        &session_id,
                        &cwd,
                        &mut out,
                    );
                }
                _ => {}
            }
        }
        if !texts.is_empty() {
            out.insert(
                0,
                ParsedCodexEvent::Message {
                    session_id,
                    message_id: base_id,
                    turn_seq: None,
                    role,
                    cwd,
                    timestamp,
                    content: texts.join("\n"),
                    inline_action: None,
                },
            );
        }
    } else if let Some(part_obj) = obj.get("part").and_then(Value::as_object) {
        let ptype = part_obj
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or(rec_type);
        match ptype {
            "text" => {
                if let Some(t) = part_obj
                    .get("text")
                    .and_then(Value::as_str)
                    .filter(|s| !s.trim().is_empty())
                {
                    out.push(ParsedCodexEvent::Message {
                        session_id,
                        message_id: first_str(part_obj, &["id"]).or(base_id),
                        turn_seq: None,
                        role,
                        cwd,
                        timestamp,
                        content: t.to_owned(),
                        inline_action: None,
                    });
                }
            }
            "tool" => {
                emit_oc_tool_events(
                    part_obj,
                    0,
                    line_offset,
                    timestamp,
                    &session_id,
                    &cwd,
                    &mut out,
                );
            }
            _ => {}
        }
    } else if let Some(text) = obj
        .get("text")
        .or_else(|| obj.get("content"))
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
    {
        out.push(ParsedCodexEvent::Message {
            session_id,
            message_id: base_id,
            turn_seq: None,
            role,
            cwd,
            timestamp,
            content: text.to_owned(),
            inline_action: None,
        });
    }

    if out.is_empty() {
        Ok(vec![ParsedCodexEvent::Ignored])
    } else {
        Ok(out)
    }
}

#[allow(clippy::too_many_arguments)]
fn emit_oc_tool_events(
    pm: &serde_json::Map<String, Value>,
    idx: usize,
    line_offset: u64,
    timestamp: Option<i64>,
    session_id: &Option<String>,
    cwd: &Option<String>,
    out: &mut Vec<ParsedCodexEvent>,
) {
    let tool = pm
        .get("tool")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    let call_id = first_str(pm, &["callID", "callId", "id"])
        .unwrap_or_else(|| format!("oc-call-{line_offset}-{idx}"));
    let state = pm.get("state").and_then(Value::as_object);
    let input = state
        .and_then(|s| s.get("input"))
        .and_then(Value::as_object);
    let cmd = input
        .and_then(|m| m.get("command").or_else(|| m.get("cmd")))
        .and_then(Value::as_str);
    let path = input
        .and_then(|m| {
            m.get("filePath")
                .or_else(|| m.get("file_path"))
                .or_else(|| m.get("path"))
                .or_else(|| m.get("directory"))
        })
        .and_then(Value::as_str);

    let is_cmd = matches!(tool.as_str(), "bash" | "shell" | "command" | "run_command");
    let is_edit = matches!(
        tool.as_str(),
        "edit" | "write" | "multiedit" | "patch" | "apply_patch"
    );
    if is_cmd || is_edit {
        out.push(ParsedCodexEvent::FunctionCall {
            session_id: session_id.clone(),
            cwd: cwd.clone(),
            call_id: call_id.clone(),
            name: if is_cmd { "bash" } else { "edit_file" }.to_owned(),
            arguments: json!({ "command": cmd, "path": path }).to_string(),
            timestamp,
        });
    } else {
        let raw_cmd = cmd
            .map(str::to_owned)
            .or_else(|| state.and_then(|s| s.get("input")).map(|v| v.to_string()));
        out.push(ParsedCodexEvent::ToolCallScopeCheck {
            session_id: session_id.clone(),
            cwd: cwd.clone(),
            call_id: call_id.clone(),
            rel_path: path.map(str::to_owned),
            command: raw_cmd,
        });
    }

    if let Some(output) = state
        .and_then(|s| s.get("output").or_else(|| s.get("error")))
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
    {
        let status = state
            .and_then(|s| s.get("status"))
            .and_then(Value::as_str)
            .unwrap_or("");
        let exit_code = state
            .and_then(|s| s.get("metadata"))
            .and_then(|m| m.get("exit").or_else(|| m.get("exitCode")))
            .and_then(Value::as_i64)
            .and_then(|n| i32::try_from(n).ok())
            .or(match status {
                "error" => Some(1),
                "completed" if is_cmd => Some(0),
                _ => None,
            });
        out.push(ParsedCodexEvent::FunctionCallOutput {
            session_id: session_id.clone(),
            cwd: cwd.clone(),
            id: format!("oc-out-{call_id}-{idx}"),
            call_id,
            output: output.to_owned(),
            exit_code,
            timestamp,
        });
    }
}

fn normalize_oc_role(raw: Option<&str>) -> String {
    match raw.map(str::trim).unwrap_or("user") {
        "user" | "human" => "user".to_owned(),
        "system" => "system".to_owned(),
        _ => "assistant".to_owned(),
    }
}

fn extract_oc_ts(obj: &serde_json::Map<String, Value>) -> Option<i64> {
    obj.get("timestamp")
        .or_else(|| obj.get("time").and_then(|t| t.get("created")))
        .or_else(|| obj.get("time_created"))
        .and_then(parse_timestamp_value)
        .map(normalize_unix_seconds)
}

fn first_str(obj: &serde_json::Map<String, Value>, keys: &[&str]) -> Option<String> {
    keys.iter().find_map(|k| {
        obj.get(*k)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
    })
}
