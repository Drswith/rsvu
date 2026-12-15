//! MCP tool catalog schema definitions and bounded JSON argument parsers (`DRS-205`).

use std::path::PathBuf;

use serde_json::{Value, json};

use rsvu_core::{SessionId, SourceId};
use rsvu_experience::QueryMode;
use rsvu_ipc::SearchScopeMode;

pub(crate) struct ParsedReadEvidenceArgs {
    pub host: String,
    pub source_id: String,
    pub session_id: SessionId,
    pub evidence_offset: u64,
    pub context_before: usize,
    pub context_after: usize,
    pub max_chars: usize,
    pub allow_cross_project: bool,
}

pub(crate) fn tools_list_payload() -> Value {
    json!({
        "tools": [
            {
                "name": "rsvu_search",
                "description": "Search project-scoped rsvu engineering experience and historical decisions.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "query": { "type": "string" },
                        "limit": { "type": "integer", "minimum": 1, "maximum": 50 },
                        "include_global_rules": { "type": "boolean" },
                        "allow_cross_project": { "type": "boolean" },
                        "target_cwds": { "type": "array", "items": { "type": "string" } }
                    },
                    "required": ["query"]
                }
            },
            {
                "name": "rsvu_project_context",
                "description": "Retrieve ranked project decisions, unanchored conflicts, and bounded context reminders.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "prompt": { "type": "string" },
                        "mode": { "type": "string", "enum": ["active", "hook"] },
                        "max_items": { "type": "integer", "minimum": 1, "maximum": 20 },
                        "max_context_chars": { "type": "integer", "minimum": 64, "maximum": 16000 },
                        "include_global_rules": { "type": "boolean" },
                        "allow_cross_project": { "type": "boolean" },
                        "target_cwds": { "type": "array", "items": { "type": "string" } }
                    },
                    "required": ["prompt"]
                }
            },
            {
                "name": "rsvu_read_evidence",
                "description": "Read redacted original session messages and coding actions around a cited evidence offset.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "host": { "type": "string" },
                        "source_id": { "type": "string" },
                        "session_id": { "type": "string" },
                        "evidence_offset": { "type": "integer", "minimum": 0 },
                        "context_before": { "type": "integer", "minimum": 0, "maximum": 10 },
                        "context_after": { "type": "integer", "minimum": 0, "maximum": 10 },
                        "max_chars": { "type": "integer", "minimum": 128, "maximum": 32000 },
                        "allow_cross_project": { "type": "boolean" }
                    },
                    "required": ["host", "source_id", "session_id", "evidence_offset"]
                }
            },
            {
                "name": "rsvu_hook_prompt",
                "description": "Evaluate project-scoped prompt recall rules within bounded context length.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "prompt": { "type": "string" },
                        "max_items": { "type": "integer", "minimum": 1, "maximum": 20 },
                        "max_context_chars": { "type": "integer", "minimum": 64, "maximum": 16000 },
                        "include_global_rules": { "type": "boolean" }
                    },
                    "required": ["prompt"]
                }
            }
        ]
    })
}

pub(crate) fn parse_optional_usize_range(
    args: &serde_json::Map<String, Value>,
    key: &str,
    min: usize,
    max: usize,
    default: usize,
) -> Result<usize, &'static str> {
    let Some(val) = args.get(key) else {
        return Ok(default);
    };
    let Some(num) = val.as_u64() else {
        return Err("tool parameter must be a non-negative integer within schema range");
    };
    let Ok(parsed) = usize::try_from(num) else {
        return Err("tool parameter integer out of range");
    };
    if parsed < min || parsed > max {
        return Err("tool parameter integer outside advertised schema bounds");
    }
    Ok(parsed)
}

pub(crate) fn parse_optional_bool(
    args: &serde_json::Map<String, Value>,
    key: &str,
    default: bool,
) -> Result<bool, &'static str> {
    let Some(val) = args.get(key) else {
        return Ok(default);
    };
    val.as_bool()
        .ok_or("tool boolean parameter must be true or false")
}

pub(crate) fn parse_query_mode(
    args: &serde_json::Map<String, Value>,
) -> Result<QueryMode, &'static str> {
    let Some(val) = args.get("mode") else {
        return Ok(QueryMode::ActiveQuery);
    };
    match val.as_str() {
        Some("active") => Ok(QueryMode::ActiveQuery),
        Some("hook") => Ok(QueryMode::HookPrompt),
        _ => Err("rsvu_project_context mode must be 'active' or 'hook'"),
    }
}

pub(crate) fn parse_scope_mode(
    args: &serde_json::Map<String, Value>,
) -> Result<SearchScopeMode, &'static str> {
    let allow_cross_project = parse_optional_bool(args, "allow_cross_project", false)?;
    let has_targets = args.contains_key("target_cwds");
    let target_cwds = match args.get("target_cwds") {
        None => Vec::new(),
        Some(Value::Array(items)) => {
            let mut cwds = Vec::with_capacity(items.len());
            for it in items {
                let Some(s) = it.as_str() else {
                    return Err("target_cwds items must be directory path strings");
                };
                cwds.push(PathBuf::from(s));
            }
            cwds
        }
        Some(_) => return Err("target_cwds must be an array of directory path strings"),
    };

    if allow_cross_project || has_targets {
        Ok(SearchScopeMode::CrossProject {
            allow_cross_project,
            target_cwds,
        })
    } else {
        Ok(SearchScopeMode::CurrentProject)
    }
}

pub(crate) fn parse_read_evidence_args(
    args: &serde_json::Map<String, Value>,
) -> Result<ParsedReadEvidenceArgs, &'static str> {
    let host = args
        .get("host")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or("rsvu_read_evidence requires non-empty string arguments.host")?
        .to_owned();
    let sid_raw = args
        .get("source_id")
        .and_then(Value::as_str)
        .ok_or("rsvu_read_evidence requires string arguments.source_id")?;
    let source_id = SourceId::parse(sid_raw)
        .map_err(|_| "rsvu_read_evidence arguments.source_id must be non-empty")?
        .as_str()
        .to_owned();
    let sess_raw = args
        .get("session_id")
        .and_then(Value::as_str)
        .ok_or("rsvu_read_evidence requires string arguments.session_id")?;
    let session_id = SessionId::parse(sess_raw)
        .map_err(|_| "rsvu_read_evidence arguments.session_id must be non-empty")?;
    let evidence_offset = args
        .get("evidence_offset")
        .and_then(Value::as_u64)
        .ok_or("rsvu_read_evidence requires non-negative integer arguments.evidence_offset")?;
    if i64::try_from(evidence_offset).is_err() {
        return Err("rsvu_read_evidence arguments.evidence_offset exceeds signed 64-bit bounds");
    }

    let context_before = parse_optional_usize_range(args, "context_before", 0, 10, 2)?;
    let context_after = parse_optional_usize_range(args, "context_after", 0, 10, 2)?;
    let max_chars = parse_optional_usize_range(args, "max_chars", 128, 32_000, 4000)?;
    let allow_cross_project = parse_optional_bool(args, "allow_cross_project", false)?;

    Ok(ParsedReadEvidenceArgs {
        host,
        source_id,
        session_id,
        evidence_offset,
        context_before,
        context_after,
        max_chars,
        allow_cross_project,
    })
}
