//! Pure safe JSON & key parser for Cursor `cursorDiskKV` conversation and action records (`DRS-205`).

use std::path::{Path, PathBuf};

use serde_json::Value;
use sha2::{Digest, Sha256};

use rsvu_core::{ByteOffset, MessageId, SessionId};

/// Canonical upstream host identifier for Cursor history sources.
pub const CURSOR_HOST: &str = "cursor";

/// Metadata extracted from a Cursor `composerData:<composerId>` entry.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CursorComposerMeta {
    /// Workspace or repository directory path recorded by Cursor, if any.
    pub workspace_path: Option<PathBuf>,
    /// Optional composer creation timestamp in Unix seconds.
    pub created_at: Option<i64>,
    /// Ordered bubble identifiers listed inside composer conversation headers.
    pub bubble_order: Vec<String>,
}

/// Sanitized pre-stage edit or shell action parsed from a Cursor bubble payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedCursorAction {
    /// Stable per-session action identifier.
    pub action_id: String,
    /// Action category (`"edit"` or `"command"`).
    pub action_kind: String,
    /// Optional target file path associated with an edit action.
    pub rel_path: Option<String>,
    /// Optional command string executed by a shell tool call.
    pub command_name: Option<String>,
    /// Optional process exit code if recorded.
    pub exit_code: Option<i32>,
    /// Whether the edit/tool invocation was reverted, rejected, or cancelled.
    pub reverted: bool,
}

/// Normalized message and embedded actions extracted from a Cursor `bubbleId:` row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedCursorBubble {
    /// Conversation / composer session identifier.
    pub session_id: SessionId,
    /// Bubble message identifier within the session.
    pub message_id: MessageId,
    /// Normalized speaker role (`"user"`, `"assistant"`, `"tool"`, or `"system"`).
    pub role: String,
    /// Unredacted message body prior to pre-ingestion exclusion and redaction.
    pub raw_text: String,
    /// Event timestamp normalized to Unix seconds.
    pub created_at: i64,
    /// Optional explicit turn sequence if present in payload.
    pub turn_seq_hint: Option<u32>,
    /// Optional per-bubble working directory override.
    pub workdir_hint: Option<PathBuf>,
    /// Parsed edit/shell coding actions attached to this bubble.
    pub actions: Vec<ParsedCursorAction>,
}

/// Computes a deterministic 53-bit positive non-zero `ByteOffset` from a Cursor SQLite primary key.
#[must_use]
pub fn cursor_evidence_offset(pk: &str) -> ByteOffset {
    let digest = Sha256::digest(pk.as_bytes());
    let mut buf = [0_u8; 8];
    buf.copy_from_slice(&digest[..8]);
    let masked = u64::from_le_bytes(buf) & 0x001F_FFFF_FFFF_FFFF;
    ByteOffset::new(if masked == 0 { 1 } else { masked })
}

/// Parses `bubbleId:<composerId>:<bubbleId>` into `(SessionId, MessageId)`.
#[must_use]
pub fn parse_cursor_bubble_pk(pk: &str) -> Option<(SessionId, MessageId)> {
    let rest = pk.strip_prefix("bubbleId:")?;
    let (composer_id, bubble_id) = rest.split_once(':')?;
    let sid = SessionId::parse(composer_id).ok()?;
    let mid = MessageId::parse(bubble_id).ok()?;
    Some((sid, mid))
}

/// Parses `composerData:<composerId>` into the trimmed `<composerId>`.
#[must_use]
pub fn parse_cursor_composer_pk(pk: &str) -> Option<String> {
    let composer_id = pk.strip_prefix("composerData:")?.trim();
    (!composer_id.is_empty()).then(|| composer_id.to_owned())
}

/// Parses a `composerData:<composerId>` JSON value into [`CursorComposerMeta`].
#[must_use]
pub fn parse_cursor_composer_json(payload: &str) -> Option<CursorComposerMeta> {
    let val: Value = serde_json::from_str(payload).ok()?;
    let obj = val.as_object()?;
    let workspace_path = extract_workdir_from_obj(obj);
    let created_at = obj
        .get("createdAt")
        .or_else(|| obj.get("timestamp"))
        .and_then(normalize_unix_timestamp);

    let mut bubble_order = Vec::new();
    for field in ["fullConversationHeadersOnly", "conversation"] {
        if let Some(arr) = obj.get(field).and_then(Value::as_array) {
            for item in arr {
                if let Some(id) = item
                    .as_str()
                    .or_else(|| item.get("bubbleId").and_then(Value::as_str))
                    .or_else(|| item.get("id").and_then(Value::as_str))
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    bubble_order.push(id.to_owned());
                }
            }
            if !bubble_order.is_empty() {
                break;
            }
        }
    }

    Some(CursorComposerMeta {
        workspace_path,
        created_at,
        bubble_order,
    })
}

/// Parses a `bubbleId:<composerId>:<bubbleId>` row into [`ParsedCursorBubble`].
#[must_use]
pub fn parse_cursor_bubble_json(
    pk: &str,
    payload: &str,
    composer_meta: Option<&CursorComposerMeta>,
    now_unix: i64,
) -> Option<ParsedCursorBubble> {
    let (session_id, message_id) = parse_cursor_bubble_pk(pk)?;
    let val: Value = serde_json::from_str(payload).ok()?;
    let obj = val.as_object()?;

    let role = normalize_role(obj.get("type").or_else(|| obj.get("role")));
    let mut raw_text =
        first_non_empty_text(obj, &["text", "rawText", "richText", "content"]).unwrap_or_default();

    let actions = extract_bubble_actions(obj, message_id.as_str());
    if raw_text.trim().is_empty() && actions.is_empty() {
        return None;
    }
    if raw_text.trim().is_empty() && !actions.is_empty() {
        raw_text = actions
            .iter()
            .filter_map(|a| a.command_name.as_deref().or(a.rel_path.as_deref()))
            .collect::<Vec<_>>()
            .join(" ");
    }

    let created_at = obj
        .get("createdAt")
        .or_else(|| obj.get("timestamp"))
        .and_then(normalize_unix_timestamp)
        .or_else(|| composer_meta.and_then(|m| m.created_at))
        .unwrap_or(now_unix);

    let turn_seq_hint = obj
        .get("turnSeq")
        .or_else(|| obj.get("turn_seq"))
        .and_then(Value::as_u64)
        .and_then(|n| u32::try_from(n).ok());

    let workdir_hint = extract_workdir_from_obj(obj);

    Some(ParsedCursorBubble {
        session_id,
        message_id,
        role,
        raw_text,
        created_at,
        turn_seq_hint,
        workdir_hint,
        actions,
    })
}

fn normalize_role(val: Option<&Value>) -> String {
    match val {
        Some(Value::Number(n)) if n.as_i64() == Some(1) => "user".to_owned(),
        Some(Value::Number(n)) if n.as_i64() == Some(2) => "assistant".to_owned(),
        Some(Value::String(s)) => match s.trim().to_ascii_lowercase().as_str() {
            "user" | "human" => "user".to_owned(),
            "assistant" | "ai" | "model" => "assistant".to_owned(),
            "tool" => "tool".to_owned(),
            "system" => "system".to_owned(),
            _ => "assistant".to_owned(),
        },
        _ => "assistant".to_owned(),
    }
}

fn first_non_empty_text(obj: &serde_json::Map<String, Value>, keys: &[&str]) -> Option<String> {
    for &k in keys {
        if let Some(v) = obj.get(k) {
            if let Some(s) = v.as_str().filter(|s| !s.trim().is_empty()) {
                return Some(s.to_owned());
            }
            if let Some(arr) = v.as_array() {
                let joined: Vec<&str> = arr
                    .iter()
                    .filter_map(|it| it.get("text").and_then(Value::as_str))
                    .collect();
                if !joined.is_empty() {
                    return Some(joined.join("\n"));
                }
            }
        }
    }
    None
}

fn normalize_unix_timestamp(val: &Value) -> Option<i64> {
    let raw = val.as_i64().or_else(|| val.as_str()?.trim().parse().ok())?;
    if raw > 10_000_000_000 {
        Some(raw / 1000)
    } else {
        Some(raw)
    }
}

fn extract_workdir_from_obj(obj: &serde_json::Map<String, Value>) -> Option<PathBuf> {
    for key in [
        "workspacePath",
        "workspace_path",
        "cwd",
        "projectPath",
        "workspaceUri",
        "workspace_uri",
        "folderUri",
    ] {
        if let Some(raw) = obj
            .get(key)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            && let Some(path) = decode_workspace_path(raw)
        {
            return Some(path);
        }
    }
    None
}

/// Decodes a `file://` URI or plain filesystem path into a [`PathBuf`].
#[must_use]
pub(crate) fn decode_workspace_path(raw: &str) -> Option<PathBuf> {
    let stripped = if let Some(rest) = raw.strip_prefix("file://") {
        let idx = rest.find('/')?;
        &rest[idx..]
    } else {
        raw
    };
    let decoded = percent_decode_utf8(stripped);
    let p = PathBuf::from(decoded.trim());
    (!p.as_os_str().is_empty()).then_some(p)
}

fn percent_decode_utf8(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0_usize;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(hi), Some(lo)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2]))
        {
            out.push((hi << 4) | lo);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

const fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn extract_bubble_actions(
    obj: &serde_json::Map<String, Value>,
    bubble_id: &str,
) -> Vec<ParsedCursorAction> {
    let mut actions = Vec::new();
    let mut seq = 0_usize;
    if let Some(tf) = obj.get("toolFormerData").and_then(Value::as_object)
        && let Some(act) = parse_tool_object(tf, bubble_id, seq)
    {
        actions.push(act);
        seq += 1;
    }
    for array_key in ["toolResults", "actions", "codeBlocks"] {
        if let Some(items) = obj.get(array_key).and_then(Value::as_array) {
            for item in items {
                if let Some(m) = item.as_object()
                    && let Some(act) = parse_tool_object(m, bubble_id, seq)
                {
                    actions.push(act);
                    seq += 1;
                }
            }
        }
    }
    actions
}

fn parse_tool_object(
    obj: &serde_json::Map<String, Value>,
    bubble_id: &str,
    idx: usize,
) -> Option<ParsedCursorAction> {
    let name = obj
        .get("name")
        .or_else(|| obj.get("tool"))
        .or_else(|| obj.get("kind"))
        .and_then(Value::as_str)
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase();

    let params_val = obj
        .get("rawArgs")
        .or_else(|| obj.get("params"))
        .or_else(|| obj.get("args"))
        .and_then(|v| {
            v.as_object()
                .cloned()
                .or_else(|| v.as_str().and_then(|s| serde_json::from_str(s).ok()))
        });
    let p_obj = params_val.as_ref().unwrap_or(obj);

    let path_str = [
        "target_file",
        "file_path",
        "relativeWorkspacePath",
        "path",
        "uri",
    ]
    .iter()
    .find_map(|k| {
        p_obj
            .get(*k)
            .or_else(|| obj.get(*k))
            .and_then(Value::as_str)
            .and_then(decode_workspace_path)
            .map(|p| p.to_string_lossy().into_owned())
    });

    let cmd_str = ["command", "cmd"]
        .iter()
        .find_map(|k| {
            p_obj
                .get(*k)
                .or_else(|| obj.get(*k))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
        })
        .map(str::to_owned);

    let is_edit = matches!(
        name.as_str(),
        "edit_file" | "write_file" | "search_replace" | "apply_patch" | "str_replace" | "edit"
    ) || (cmd_str.is_none() && path_str.is_some());
    let is_cmd = matches!(
        name.as_str(),
        "run_terminal_cmd" | "run_command" | "bash" | "shell" | "command"
    ) || cmd_str.is_some();

    if !is_edit && !is_cmd {
        return None;
    }

    let status_reverted = obj.get("status").and_then(Value::as_str).is_some_and(|s| {
        matches!(
            s.to_ascii_lowercase().as_str(),
            "reverted" | "rejected" | "cancelled"
        )
    });
    let reverted = obj
        .get("reverted")
        .and_then(Value::as_bool)
        .unwrap_or(false)
        || status_reverted;

    let exit_code = obj
        .get("exitCode")
        .or_else(|| obj.get("exit_code"))
        .or_else(|| obj.get("result").and_then(|r| r.get("exitCode")))
        .and_then(Value::as_i64)
        .and_then(|v| i32::try_from(v).ok());

    let action_id = obj
        .get("toolCallId")
        .or_else(|| obj.get("id"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map_or_else(|| format!("{bubble_id}-act-{idx}"), str::to_owned);

    Some(ParsedCursorAction {
        action_id,
        action_kind: if is_cmd { "command" } else { "edit" }.to_owned(),
        rel_path: path_str,
        command_name: cmd_str,
        exit_code,
        reverted,
    })
}

/// Normalizes an action file path relative to `workdir` when possible.
#[must_use]
pub(crate) fn normalize_rel_path(raw: &str, workdir: &Path) -> String {
    let p = Path::new(raw);
    if let Ok(stripped) = p.strip_prefix(workdir) {
        return stripped.to_string_lossy().into_owned();
    }
    raw.to_owned()
}
