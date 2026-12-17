//! OpenCode v1/v2 SQLite schema auto-detection, schema-aware metadata streaming,
//! and v2 user/tool JSON parsing (`DRS-212`).

use std::path::Path;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use rsvu_core::{MessageId, RsvuError, SessionId};
use rsvu_storage::{
    ExternalOpenConfig, ExternalRow, ExternalSyncDeferReason, ExternalSyncOutcome,
    ExternalTableReadQuery, SqlKeyValue, StoragePool, probe_external_schema_short_tx,
    stream_external_rows_short_tx, stream_external_table_pages,
};

use crate::cursor_parser::decode_workspace_path;
use crate::opencode_adapter::{
    stream_opencode_messages_short_tx, stream_opencode_session_parts_short_tx,
    stream_opencode_sessions_short_tx,
};
use crate::opencode_parser::{
    OpencodeMessageMeta, OpencodeSessionMeta, ParsedOpencodePart, normalize_unix_seconds,
    parse_opencode_message_meta_with_type,
};
use crate::opencode_v2_page::{OpencodeV2PageCursor, read_opencode_v2_next_page};

const OPENCODE_INSPECT_TABLES: &[&str] = &[
    "project",
    "session",
    "message",
    "part",
    "session_v2",
    "session_message",
    "session_part",
    "worktree",
];

/// Detected OpenCode external SQLite schema generation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum OpencodeSchemaVersion {
    /// Legacy OpenCode v1 schema (`project` / `session` / `message` / `part`).
    V1,
    /// OpenCode v2.5+ schema (`project` / `session_v2` / `session_message` / `session_part`).
    V2,
}

/// Detected OpenCode SQLite schema version and optional column availability flags.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpencodeDetectedSchema {
    /// Active table family selected for ingestion.
    pub version: OpencodeSchemaVersion,
    /// Whether `session_v2` includes the optional `path` fallback column.
    pub session_has_path_col: bool,
    /// Whether `session_message` includes a `type` column.
    pub message_has_type_col: bool,
    /// Whether `session_message` includes a `seq` ordering column.
    pub message_has_seq_col: bool,
    /// Whether `session_part` includes a `type` column.
    pub part_has_type_col: bool,
    /// Whether `session_part` includes a `call_id` column.
    pub part_has_call_id_col: bool,
}

/// Probes an external OpenCode SQLite database in one short read-only transaction and
/// selects [`OpencodeSchemaVersion::V1`] or [`OpencodeSchemaVersion::V2`].
pub fn detect_opencode_schema_short_tx(
    pool: &StoragePool,
    ext_db_path: &Path,
    cfg: &ExternalOpenConfig,
) -> Result<Result<OpencodeDetectedSchema, ExternalSyncDeferReason>, RsvuError> {
    let probe =
        match probe_external_schema_short_tx(pool, ext_db_path, cfg, OPENCODE_INSPECT_TABLES)? {
            Ok(p) => p,
            Err(reason) => return Ok(Err(reason)),
        };

    let has_v2 = probe.tables.contains("session_v2")
        && probe.tables.contains("session_message")
        && probe.tables.contains("session_part");
    let has_v1 = probe.tables.contains("session")
        && probe.tables.contains("message")
        && probe.tables.contains("part");

    let version = match (has_v2, has_v1) {
        (true, false) => OpencodeSchemaVersion::V2,
        (false, true) => OpencodeSchemaVersion::V1,
        (true, true) => {
            let v2_non_empty = ["session_v2", "session_message", "session_part"]
                .iter()
                .any(|t| probe.non_empty_tables.contains(*t));
            let v1_non_empty = ["session", "part"]
                .iter()
                .any(|t| probe.non_empty_tables.contains(*t));
            if v2_non_empty || !v1_non_empty {
                OpencodeSchemaVersion::V2
            } else {
                OpencodeSchemaVersion::V1
            }
        }
        (false, false) => {
            return Err(RsvuError::Storage {
                category: "opencode_schema",
                detail: "external SQLite DB matches neither OpenCode v1 nor v2 schema".to_owned(),
            });
        }
    };

    let has_col = |tbl: &str, col: &str| {
        probe
            .table_columns
            .get(tbl)
            .is_some_and(|cols| cols.iter().any(|c| c == col))
    };

    Ok(Ok(OpencodeDetectedSchema {
        version,
        session_has_path_col: has_col("session_v2", "path"),
        message_has_type_col: has_col("session_message", "type"),
        message_has_seq_col: has_col("session_message", "seq"),
        part_has_type_col: has_col("session_part", "type"),
        part_has_call_id_col: has_col("session_part", "call_id"),
    }))
}

/// Streams bounded pages of `session` (v1) or `session_v2` (v2) metadata rows.
pub fn stream_opencode_sessions_for_schema_short_tx<F>(
    pool: &StoragePool,
    ext_db_path: &Path,
    cfg: &ExternalOpenConfig,
    schema: &OpencodeDetectedSchema,
    mut on_page: F,
) -> Result<ExternalSyncOutcome, RsvuError>
where
    F: FnMut(Vec<OpencodeSessionMeta>) -> Result<(), RsvuError>,
{
    if schema.version == OpencodeSchemaVersion::V1 {
        return stream_opencode_sessions_short_tx(pool, ext_db_path, cfg, on_page);
    }
    let payload_cols: &[&str] = if schema.session_has_path_col {
        &["project_id", "directory", "time_created", "path"]
    } else {
        &["project_id", "directory", "time_created"]
    };
    stream_external_table_pages(
        pool,
        ext_db_path,
        &ExternalTableReadQuery {
            table: "session_v2",
            pk_col: "id",
            payload_cols,
            eq_filter: None,
        },
        cfg,
        |rows| {
            let mut page = Vec::with_capacity(rows.len());
            for row in rows {
                let SqlKeyValue::Text(sid) = row.pk else {
                    continue;
                };
                let project_id = row
                    .fields
                    .first()
                    .and_then(|v| v.as_deref())
                    .filter(|s| !s.trim().is_empty())
                    .map(str::to_owned);
                let directory = row
                    .fields
                    .get(1)
                    .and_then(|v| v.as_deref())
                    .and_then(decode_workspace_path)
                    .or_else(|| {
                        row.fields
                            .get(3)
                            .and_then(|v| v.as_deref())
                            .and_then(decode_workspace_path)
                    });
                let time_created = row
                    .fields
                    .get(2)
                    .and_then(|v| v.as_deref())
                    .and_then(|s| s.parse::<i64>().ok())
                    .map(normalize_unix_seconds);
                page.push(OpencodeSessionMeta {
                    session_id: sid,
                    project_id,
                    directory,
                    time_created,
                });
            }
            on_page(page)
        },
    )
}

/// Streams bounded pages of `message` (v1) or `session_message` (v2) metadata rows.
pub fn stream_opencode_messages_for_schema_short_tx<F>(
    pool: &StoragePool,
    ext_db_path: &Path,
    cfg: &ExternalOpenConfig,
    schema: &OpencodeDetectedSchema,
    mut on_page: F,
) -> Result<ExternalSyncOutcome, RsvuError>
where
    F: FnMut(Vec<OpencodeMessageMeta>) -> Result<(), RsvuError>,
{
    if schema.version == OpencodeSchemaVersion::V1 {
        return stream_opencode_messages_short_tx(pool, ext_db_path, cfg, on_page);
    }
    let has_type = schema.message_has_type_col;
    let payload_cols: &[&str] = if has_type {
        &["session_id", "type", "time_created", "data"]
    } else {
        &["session_id", "time_created", "data"]
    };
    stream_external_table_pages(
        pool,
        ext_db_path,
        &ExternalTableReadQuery {
            table: "session_message",
            pk_col: "id",
            payload_cols,
            eq_filter: None,
        },
        cfg,
        |rows| {
            let mut page = Vec::with_capacity(rows.len());
            for row in rows {
                let SqlKeyValue::Text(mid) = row.pk else {
                    continue;
                };
                let Some(sid) = row
                    .fields
                    .first()
                    .and_then(|v| v.as_deref())
                    .filter(|s| !s.trim().is_empty())
                else {
                    continue;
                };
                let Ok(msg_id) = MessageId::parse(&mid) else {
                    continue;
                };
                let Ok(sess_id) = SessionId::parse(sid) else {
                    continue;
                };
                let (msg_type, time_idx, data_idx) = if has_type {
                    (
                        row.fields.get(1).and_then(|v| v.as_deref()),
                        2_usize,
                        3_usize,
                    )
                } else {
                    (None, 1_usize, 2_usize)
                };
                let time_raw = row
                    .fields
                    .get(time_idx)
                    .and_then(|v| v.as_deref())
                    .and_then(|s| s.parse::<i64>().ok());
                let data = row
                    .fields
                    .get(data_idx)
                    .and_then(|v| v.as_deref())
                    .unwrap_or("{}");
                page.push(parse_opencode_v2_message_meta(
                    &msg_id, &sess_id, msg_type, time_raw, data,
                ));
            }
            on_page(page)
        },
    )
}

/// Streams bounded pages of parts & user messages for one OpenCode session under v1 or v2.
pub fn stream_opencode_session_parts_for_schema_short_tx<F>(
    pool: &StoragePool,
    ext_db_path: &Path,
    cfg: &ExternalOpenConfig,
    schema: &OpencodeDetectedSchema,
    session_id: &SessionId,
    on_page: F,
) -> Result<ExternalSyncOutcome, RsvuError>
where
    F: FnMut(Vec<ExternalRow>) -> Result<(), RsvuError>,
{
    if schema.version == OpencodeSchemaVersion::V1 {
        return stream_opencode_session_parts_short_tx(
            pool,
            ext_db_path,
            cfg,
            session_id.as_str(),
            on_page,
        );
    }
    let mut cursor = OpencodeV2PageCursor::for_session(session_id.clone());
    stream_external_rows_short_tx(
        pool,
        ext_db_path,
        cfg,
        |conn, max_rows, max_bytes| {
            read_opencode_v2_next_page(conn, schema, &mut cursor, max_rows, max_bytes)
        },
        on_page,
    )
}

/// Parses OpenCode v2 `session_message` metadata (`type`, `time_created`, `data`) into [`OpencodeMessageMeta`].
#[must_use]
pub fn parse_opencode_v2_message_meta(
    message_id: &MessageId,
    session_id: &SessionId,
    msg_type: Option<&str>,
    time_created_raw: Option<i64>,
    data_json: &str,
) -> OpencodeMessageMeta {
    parse_opencode_message_meta_with_type(
        message_id.as_str().to_owned(),
        session_id.as_str().to_owned(),
        msg_type,
        time_created_raw,
        data_json,
    )
}

/// Parses an OpenCode v2 `session_message` row (`type = 'user'`) into a [`ParsedOpencodePart`],
/// capturing attached `files` paths in `check_paths` for fail-closed exclusion checks.
#[allow(clippy::too_many_arguments)]
#[must_use]
pub fn parse_opencode_v2_user_message_json(
    part_id: &MessageId,
    message_id: &MessageId,
    session_id: &SessionId,
    time_created_raw: Option<i64>,
    data_json: &str,
    msg_meta: Option<&OpencodeMessageMeta>,
    session_workdir: Option<&Path>,
    now_unix: i64,
) -> Option<ParsedOpencodePart> {
    let val: Value = serde_json::from_str(data_json).ok()?;
    let obj = val.as_object()?;
    let owned_msg = msg_meta
        .filter(|m| m.session_id == session_id.as_str() && m.message_id == message_id.as_str());
    let raw_text = obj
        .get("text")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())?
        .to_owned();
    let workdir_hint = owned_msg
        .and_then(|m| m.workdir.as_deref())
        .or(session_workdir)
        .map(Path::to_path_buf);
    let created_at = owned_msg
        .and_then(|m| m.created_at)
        .or_else(|| time_created_raw.map(normalize_unix_seconds))
        .unwrap_or(now_unix);
    let mut check_paths = Vec::new();
    if let Some(files) = obj.get("files").and_then(Value::as_array) {
        for item in files {
            match item {
                Value::String(s) => push_normalized_check_path(&mut check_paths, s),
                Value::Object(map) => {
                    for key in ["path", "filePath", "file_path", "url"] {
                        if let Some(p) = map.get(key).and_then(Value::as_str) {
                            push_normalized_check_path(&mut check_paths, p);
                        }
                    }
                }
                _ => {}
            }
        }
    }
    Some(ParsedOpencodePart {
        part_id: part_id.as_str().to_owned(),
        message_id: message_id.as_str().to_owned(),
        session_id: session_id.clone(),
        role: "user".to_owned(),
        created_at,
        raw_text,
        workdir_hint,
        check_paths,
        actions: Vec::new(),
    })
}

fn push_normalized_check_path(check_paths: &mut Vec<String>, raw: &str) {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return;
    }
    if trimmed
        .as_bytes()
        .get(..7)
        .is_some_and(|p| p.eq_ignore_ascii_case(b"file://"))
    {
        let base = trimmed.split(['?', '#']).next().unwrap_or(trimmed);
        let decoded_opt = base
            .get(7..)
            .and_then(|rest| decode_workspace_path(&format!("file://{rest}")));
        if let Some(decoded) = decoded_opt {
            check_paths.push(decoded.to_string_lossy().into_owned());
        } else {
            check_paths.push(trimmed.to_owned());
        }
        return;
    }
    check_paths.push(trimmed.to_owned());
    if !trimmed.contains("://")
        && let Some(decoded) = decode_workspace_path(trimmed)
    {
        let decoded_str = decoded.to_string_lossy().into_owned();
        if decoded_str != trimmed {
            check_paths.push(decoded_str);
        }
    }
}

pub(crate) fn extract_opencode_tool_output_text(state: &serde_json::Map<String, Value>) -> String {
    if let Some(s) = state.get("output").and_then(Value::as_str) {
        let trimmed = s.trim();
        if !trimmed.is_empty() {
            return trimmed.to_owned();
        }
    }
    if let Some(content) = state.get("content") {
        match content {
            Value::String(s) => {
                let trimmed = s.trim();
                if !trimmed.is_empty() {
                    return trimmed.to_owned();
                }
            }
            Value::Array(items) => {
                let chunks: Vec<&str> = items
                    .iter()
                    .filter_map(|item| item.as_object()?.get("text")?.as_str())
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .collect();
                if !chunks.is_empty() {
                    return chunks.join("\n");
                }
            }
            _ => {}
        }
    }
    match state.get("error") {
        Some(Value::String(s)) => s.trim().to_owned(),
        Some(Value::Object(err)) => err
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_owned(),
        _ => String::new(),
    }
}
