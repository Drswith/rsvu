//! Pure safe OpenCode SQLite schema parser and fail-closed redaction staging (`DRS-206`).

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use serde_json::Value;

use rsvu_core::{ByteOffset, SessionId};

use crate::cursor_parser::{ParsedCursorAction, cursor_evidence_offset, decode_workspace_path};

/// Normalized upstream host identifier for OpenCode sessions.
pub const OPENCODE_HOST: &str = "opencode";

/// Parsed OpenCode `project` table record mapping `project_id -> worktree`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpencodeProjectMeta {
    /// OpenCode project identifier.
    pub project_id: String,
    /// Optional git worktree root directory recorded in `project.worktree`.
    pub worktree: Option<PathBuf>,
}

/// Parsed OpenCode `session` table metadata (`directory` may mutate on session moves).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpencodeSessionMeta {
    /// OpenCode session identifier (`session.id`).
    pub session_id: String,
    /// Associated project identifier (`session.project_id`).
    pub project_id: Option<String>,
    /// Working directory recorded on the session row (`session.directory`).
    pub directory: Option<PathBuf>,
    /// Creation timestamp (seconds).
    pub time_created: Option<i64>,
}

/// Parsed OpenCode `message` table metadata (`role`, `path.cwd` / `path.root`, timestamp).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpencodeMessageMeta {
    /// OpenCode message identifier (`message.id`).
    pub message_id: String,
    /// Parent session identifier (`message.session_id`).
    pub session_id: String,
    /// Normalized speaker role (`"user"` | `"assistant"` | `"system"`).
    pub role: String,
    /// Optional per-message working directory (`data.path.cwd` or `data.path.root`).
    pub workdir: Option<PathBuf>,
    /// Message creation timestamp (seconds).
    pub created_at: Option<i64>,
}

/// Consistent metadata snapshot pre-loaded from OpenCode's `project`, `session`, and `message` tables.
#[derive(Debug, Clone, Default)]
pub struct OpencodeMetaSnapshot {
    /// Map keyed by `project.id`.
    pub projects: BTreeMap<String, OpencodeProjectMeta>,
    /// Map keyed by `session.id`.
    pub sessions: BTreeMap<String, OpencodeSessionMeta>,
    /// Map keyed by `message.id`.
    pub messages: BTreeMap<String, OpencodeMessageMeta>,
}

impl OpencodeMetaSnapshot {
    /// Resolves the authoritative workspace directory for a session (`session.directory` then `project.worktree`).
    #[must_use]
    pub fn effective_session_workdir(&self, session_id: &str) -> Option<&Path> {
        let sess = self.sessions.get(session_id)?;
        if let Some(ref dir) = sess.directory {
            return Some(dir.as_path());
        }
        sess.project_id
            .as_deref()
            .and_then(|pid| self.projects.get(pid))
            .and_then(|p| p.worktree.as_deref())
    }

    /// Resolves the authoritative workspace directory for a part (`message.workdir` then session scope).
    #[must_use]
    pub fn resolve_part_workdir(&self, message_id: &str, session_id: &str) -> Option<&Path> {
        if let Some(msg) = self.messages.get(message_id)
            && let Some(ref cwd) = msg.workdir
        {
            return Some(cwd.as_path());
        }
        self.effective_session_workdir(session_id)
    }
}

/// Parsed OpenCode `part` table row ready for exclusion checks and redaction staging.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedOpencodePart {
    /// OpenCode part primary key (`part.id`).
    pub part_id: String,
    /// Parent message identifier (`part.message_id`).
    pub message_id: String,
    /// Validated session identifier (`part.session_id`).
    pub session_id: SessionId,
    /// Normalized message role (`"user"`, `"assistant"`, `"tool"`, `"system"`).
    pub role: String,
    /// Part creation timestamp in Unix seconds.
    pub created_at: i64,
    /// Raw unredacted text or compact action representation prior to redaction.
    pub raw_text: String,
    /// Optional workdir hint embedded on the part/message.
    pub workdir_hint: Option<PathBuf>,
    /// Extracted coding actions (commands/edits) from `"tool"` or `"patch"` parts.
    pub actions: Vec<ParsedCursorAction>,
}

/// Computes a deterministic 53-bit positive non-zero `ByteOffset` from an OpenCode `part.id`.
#[must_use]
pub fn opencode_evidence_offset(part_id: &str) -> ByteOffset {
    cursor_evidence_offset(&format!("opencode:{part_id}"))
}

/// Parses raw `message.data` JSON into normalized role and per-message workdir metadata.
#[must_use]
pub(crate) fn parse_opencode_message_meta(
    message_id: String,
    session_id: String,
    time_created_raw: Option<i64>,
    data_json: &str,
) -> OpencodeMessageMeta {
    let parsed = serde_json::from_str::<Value>(data_json).ok();
    let obj = parsed.as_ref().and_then(Value::as_object);
    let role = match obj
        .and_then(|m| m.get("role"))
        .and_then(Value::as_str)
        .map(|s| s.trim().to_ascii_lowercase())
        .as_deref()
    {
        Some("user" | "human") => "user".to_owned(),
        Some("system") => "system".to_owned(),
        _ => "assistant".to_owned(),
    };
    let workdir = obj
        .and_then(|m| m.get("path"))
        .and_then(Value::as_object)
        .and_then(|p| {
            p.get("cwd")
                .or_else(|| p.get("root"))
                .and_then(Value::as_str)
        })
        .and_then(decode_workspace_path);
    let created_at = obj
        .and_then(|m| m.get("time"))
        .and_then(|t| t.get("created"))
        .and_then(Value::as_i64)
        .or(time_created_raw)
        .map(normalize_unix_seconds);

    OpencodeMessageMeta {
        message_id,
        session_id,
        role,
        workdir,
        created_at,
    }
}

/// Parses an OpenCode `part` table row (`id`, `message_id`, `session_id`, `time_created`, `data`).
#[must_use]
pub fn parse_opencode_part_json(
    part_id: &str,
    message_id: &str,
    session_id_raw: &str,
    time_created_raw: Option<i64>,
    data_json: &str,
    meta: &OpencodeMetaSnapshot,
    now_unix: i64,
) -> Option<ParsedOpencodePart> {
    let session_id = SessionId::parse(session_id_raw).ok()?;
    let val: Value = serde_json::from_str(data_json).ok()?;
    let obj = val.as_object()?;
    let part_type = obj.get("type").and_then(Value::as_str).unwrap_or("");

    let msg_meta = meta.messages.get(message_id);
    let workdir_hint = meta
        .resolve_part_workdir(message_id, session_id.as_str())
        .map(Path::to_path_buf);
    let created_at = msg_meta
        .and_then(|m| m.created_at)
        .or_else(|| time_created_raw.map(normalize_unix_seconds))
        .unwrap_or(now_unix);

    match part_type {
        "text" => {
            if obj.get("ignored").and_then(Value::as_bool) == Some(true) {
                return None;
            }
            let raw_text = obj
                .get("text")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())?
                .to_owned();
            let role = msg_meta.map_or_else(|| "assistant".to_owned(), |m| m.role.clone());
            Some(ParsedOpencodePart {
                part_id: part_id.to_owned(),
                message_id: message_id.to_owned(),
                session_id,
                role,
                created_at,
                raw_text,
                workdir_hint,
                actions: Vec::new(),
            })
        }
        "tool" => parse_opencode_tool_part(
            part_id,
            message_id,
            session_id,
            created_at,
            workdir_hint,
            obj,
        ),
        "patch" => parse_opencode_patch_part(
            part_id,
            message_id,
            session_id,
            created_at,
            workdir_hint,
            obj,
        ),
        _ => None,
    }
}

fn parse_opencode_tool_part(
    part_id: &str,
    message_id: &str,
    session_id: SessionId,
    created_at: i64,
    workdir_hint: Option<PathBuf>,
    obj: &serde_json::Map<String, Value>,
) -> Option<ParsedOpencodePart> {
    let tool = obj
        .get("tool")
        .and_then(Value::as_str)
        .unwrap_or("tool")
        .trim()
        .to_ascii_lowercase();
    let call_id = obj
        .get("callID")
        .or_else(|| obj.get("callId"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map_or_else(|| part_id.to_owned(), str::to_owned);
    let state = obj.get("state").and_then(Value::as_object);
    let status = state
        .and_then(|s| s.get("status"))
        .and_then(Value::as_str)
        .unwrap_or("");
    let input = state
        .and_then(|s| s.get("input"))
        .and_then(Value::as_object);
    let metadata = state
        .and_then(|s| s.get("metadata"))
        .and_then(Value::as_object);

    let command = input
        .and_then(|m| m.get("command").or_else(|| m.get("cmd")))
        .and_then(Value::as_str)
        .map(str::to_owned);
    let file_path = input
        .and_then(|m| {
            m.get("filePath")
                .or_else(|| m.get("file_path"))
                .or_else(|| m.get("path"))
        })
        .and_then(Value::as_str)
        .map(str::to_owned);

    let is_cmd =
        matches!(tool.as_str(), "bash" | "shell" | "command" | "run_command") || command.is_some();
    let is_edit = matches!(
        tool.as_str(),
        "edit" | "write" | "multiedit" | "patch" | "apply_patch" | "str_replace"
    );

    let output = state
        .and_then(|s| s.get("output").or_else(|| s.get("error")))
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_owned();
    let title = state
        .and_then(|s| s.get("title"))
        .and_then(Value::as_str)
        .unwrap_or("");

    let mut actions = Vec::new();
    if is_cmd || is_edit {
        let exit_code = metadata
            .and_then(|m| m.get("exit").or_else(|| m.get("exitCode")))
            .and_then(Value::as_i64)
            .and_then(|n| i32::try_from(n).ok())
            .or(match status {
                "error" => Some(1),
                "completed" if is_cmd => Some(0),
                _ => None,
            });
        actions.push(ParsedCursorAction {
            action_id: call_id,
            action_kind: if is_cmd { "command" } else { "edit" }.to_owned(),
            rel_path: file_path.clone(),
            command_name: command.clone(),
            exit_code,
            reverted: false,
        });
    }

    let summary_head = command
        .or(file_path)
        .or_else(|| (!title.is_empty()).then(|| title.to_owned()))
        .unwrap_or_else(|| tool.clone());
    let raw_text = if output.is_empty() {
        format!("[{tool}] {summary_head}")
    } else {
        format!("[{tool}] {summary_head}\n{output}")
    };
    if raw_text.trim().is_empty() && actions.is_empty() {
        return None;
    }

    Some(ParsedOpencodePart {
        part_id: part_id.to_owned(),
        message_id: message_id.to_owned(),
        session_id,
        role: "tool".to_owned(),
        created_at,
        raw_text,
        workdir_hint,
        actions,
    })
}

fn parse_opencode_patch_part(
    part_id: &str,
    message_id: &str,
    session_id: SessionId,
    created_at: i64,
    workdir_hint: Option<PathBuf>,
    obj: &serde_json::Map<String, Value>,
) -> Option<ParsedOpencodePart> {
    let files: Vec<String> = obj
        .get("files")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default();
    if files.is_empty() {
        return None;
    }
    let actions = files
        .iter()
        .enumerate()
        .map(|(i, f)| ParsedCursorAction {
            action_id: format!("{part_id}-patch-{i}"),
            action_kind: "edit".to_owned(),
            rel_path: Some(f.clone()),
            command_name: None,
            exit_code: None,
            reverted: false,
        })
        .collect();
    Some(ParsedOpencodePart {
        part_id: part_id.to_owned(),
        message_id: message_id.to_owned(),
        session_id,
        role: "tool".to_owned(),
        created_at,
        raw_text: format!("[patch] {}", files.join(", ")),
        workdir_hint,
        actions,
    })
}

pub(crate) const fn normalize_unix_seconds(raw: i64) -> i64 {
    if raw > 10_000_000_000 {
        raw / 1000
    } else {
        raw
    }
}
