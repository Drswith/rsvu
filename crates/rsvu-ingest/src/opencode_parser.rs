//! Pure safe OpenCode SQLite schema parser with session-ownership and exclusion metadata (`DRS-206`).

use std::path::{Path, PathBuf};

use serde_json::Value;

use rsvu_core::{ByteOffset, MessageId, SessionId};

use crate::cursor_parser::{ParsedCursorAction, cursor_evidence_offset, decode_workspace_path};
use crate::opencode_v2::extract_opencode_tool_output_text;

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
    /// Additional input paths/commands from non-action tool parts (e.g. `read`/`glob`/`grep`) checked against exclusions.
    pub check_paths: Vec<String>,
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
    parse_opencode_message_meta_with_type(message_id, session_id, None, time_created_raw, data_json)
}

pub(crate) fn parse_opencode_message_meta_with_type(
    message_id: String,
    session_id: String,
    msg_type: Option<&str>,
    time_created_raw: Option<i64>,
    data_json: &str,
) -> OpencodeMessageMeta {
    let parsed = serde_json::from_str::<Value>(data_json).ok();
    let obj = parsed.as_ref().and_then(Value::as_object);
    let raw_role = msg_type
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| {
            obj.and_then(|m| m.get("role").or_else(|| m.get("type")))
                .and_then(Value::as_str)
        })
        .map(|s| s.trim().to_ascii_lowercase());
    let role = match raw_role.as_deref() {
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

/// Parses an OpenCode `part` table row (`id`, `message_id`, `session_id`, `time_created`, `data`),
/// rejecting `msg_meta` if its `session_id` does not match `session_id_raw`.
///
/// # Examples
/// ```
/// use std::path::Path;
/// use rsvu_ingest::parse_opencode_part_json;
///
/// let parsed = parse_opencode_part_json(
///     "prt-1",
///     "msg-1",
///     "sess-1",
///     Some(1_765_600_000),
///     r#"{"type":"text","text":"Use WAL mode"}"#,
///     None,
///     Some(Path::new("/tmp/repo")),
///     1_765_600_000,
/// );
/// assert!(parsed.is_some());
/// ```
#[allow(clippy::too_many_arguments)]
#[must_use]
pub fn parse_opencode_part_json(
    part_id: &str,
    message_id: &str,
    session_id_raw: &str,
    time_created_raw: Option<i64>,
    data_json: &str,
    msg_meta: Option<&OpencodeMessageMeta>,
    session_workdir: Option<&Path>,
    now_unix: i64,
) -> Option<ParsedOpencodePart> {
    let session_id = SessionId::parse(session_id_raw).ok()?;
    parse_opencode_part_json_inner(
        part_id,
        message_id,
        session_id,
        time_created_raw,
        data_json,
        msg_meta,
        session_workdir,
        now_unix,
        None,
        None,
    )
}

/// Parses an OpenCode v1 `part` or v2 `session_part` JSON payload using typed identifiers and
/// optional schema column hints (`part_type_hint`, `call_id_hint`).
#[allow(clippy::too_many_arguments)]
#[must_use]
pub fn parse_opencode_part_json_with_hints(
    part_id: &MessageId,
    message_id: &MessageId,
    session_id: &SessionId,
    time_created_raw: Option<i64>,
    data_json: &str,
    msg_meta: Option<&OpencodeMessageMeta>,
    session_workdir: Option<&Path>,
    now_unix: i64,
    part_type_hint: Option<&str>,
    call_id_hint: Option<&str>,
) -> Option<ParsedOpencodePart> {
    parse_opencode_part_json_inner(
        part_id.as_str(),
        message_id.as_str(),
        session_id.clone(),
        time_created_raw,
        data_json,
        msg_meta,
        session_workdir,
        now_unix,
        part_type_hint,
        call_id_hint,
    )
}

#[allow(clippy::too_many_arguments)]
fn parse_opencode_part_json_inner(
    part_id: &str,
    message_id: &str,
    session_id: SessionId,
    time_created_raw: Option<i64>,
    data_json: &str,
    msg_meta: Option<&OpencodeMessageMeta>,
    session_workdir: Option<&Path>,
    now_unix: i64,
    part_type_hint: Option<&str>,
    call_id_hint: Option<&str>,
) -> Option<ParsedOpencodePart> {
    let val: Value = serde_json::from_str(data_json).ok()?;
    let obj = val.as_object()?;
    let part_type = obj
        .get("type")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| part_type_hint.map(str::trim).filter(|s| !s.is_empty()))
        .unwrap_or("");

    // P1-2: Never trust message metadata whose session_id disagrees with this part's session_id.
    let owned_msg =
        msg_meta.filter(|m| m.session_id == session_id.as_str() && m.message_id == message_id);
    let workdir_hint = owned_msg
        .and_then(|m| m.workdir.as_deref())
        .or(session_workdir)
        .map(Path::to_path_buf);
    let created_at = owned_msg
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
            let role = owned_msg.map_or_else(|| "assistant".to_owned(), |m| m.role.clone());
            Some(ParsedOpencodePart {
                part_id: part_id.to_owned(),
                message_id: message_id.to_owned(),
                session_id,
                role,
                created_at,
                raw_text,
                workdir_hint,
                check_paths: Vec::new(),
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
            call_id_hint,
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
    call_id_hint: Option<&str>,
) -> Option<ParsedOpencodePart> {
    let tool = obj
        .get("tool")
        .or_else(|| obj.get("name"))
        .and_then(Value::as_str)
        .unwrap_or("tool")
        .trim()
        .to_ascii_lowercase();
    let call_id = obj
        .get("callID")
        .or_else(|| obj.get("callId"))
        .or_else(|| obj.get("id"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| call_id_hint.map(str::trim).filter(|s| !s.is_empty()))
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
                .or_else(|| m.get("directory"))
        })
        .and_then(Value::as_str)
        .map(str::to_owned);

    let mut check_paths = Vec::new();
    if let Some(ref p) = file_path {
        check_paths.push(p.clone());
    }
    if let Some(raw_in) = state.and_then(|s| s.get("input")) {
        check_paths.push(raw_in.to_string());
    }

    let is_cmd = matches!(
        tool.as_str(),
        "bash" | "shell" | "command" | "run_command" | "execute"
    ) || command.is_some();
    let is_edit = matches!(
        tool.as_str(),
        "edit" | "write" | "multiedit" | "patch" | "apply_patch" | "str_replace"
    );

    let output = state
        .map(extract_opencode_tool_output_text)
        .unwrap_or_default();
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
        check_paths,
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
        check_paths: files,
        actions,
    })
}

/// Normalizes OpenCode Unix millisecond or second timestamps into seconds.
#[must_use]
pub const fn normalize_unix_seconds(raw: i64) -> i64 {
    if raw > 10_000_000_000 {
        raw / 1000
    } else {
        raw
    }
}
