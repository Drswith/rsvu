//! MCP tool catalog schema definitions and bounded JSON argument parsers (`DRS-205` / `DRS-289`).

use std::path::PathBuf;

use serde_json::{Value, json};

use rsvu_core::{SessionId, SourceId};
use rsvu_experience::QueryMode;
use rsvu_ipc::{NoteWriteIpcRequest, RecallIpcRequest, RequestContext, SearchScopeMode};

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
            },
            {
                "name": "rsvu_note",
                "description": "Persist a redacted user-confirmed engineering note (`text`), or promote/reject an existing observed decision (`promote_decision_id` + `state`: `confirmed` | `rejected`).",
                "inputSchema": {
                    "type": "object",
                    "additionalProperties": false,
                    "properties": {
                        "text": { "type": "string", "maxLength": 16384 },
                        "title": { "type": "string", "maxLength": 256 },
                        "topic_key": { "type": "string", "maxLength": 256 },
                        "scope_kind": { "type": "string", "enum": ["repo", "worktree", "global"] },
                        "polarity": { "type": "string", "enum": ["adopt", "abandon"] },
                        "state": { "type": "string", "enum": ["confirmed", "rejected"] },
                        "promote_decision_id": { "type": "string", "maxLength": 256 }
                    }
                }
            },
            {
                "name": "rsvu_recall",
                "description": "Unified two-tier project recall combining active confirmed/observed decisions with FTS5 transcript search.",
                "inputSchema": {
                    "type": "object",
                    "additionalProperties": false,
                    "properties": {
                        "query": { "type": "string" },
                        "limit": { "type": "integer", "minimum": 1, "maximum": 50 },
                        "offset": { "type": "integer", "minimum": 0, "maximum": 500 },
                        "harness": { "type": "string" },
                        "include_global_rules": { "type": "boolean" },
                        "allow_cross_project": { "type": "boolean" }
                    }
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

pub(crate) const MAX_MCP_NOTE_TEXT_BYTES: usize = 16 * 1024;
pub(crate) const MAX_MCP_NOTE_META_BYTES: usize = 256;

fn reject_unknown_mcp_fields(
    args: &serde_json::Map<String, Value>,
    allowed: &[&str],
    err_msg: &'static str,
) -> Result<(), &'static str> {
    for key in args.keys() {
        if !allowed.contains(&key.as_str()) {
            return Err(err_msg);
        }
    }
    Ok(())
}

pub(crate) fn parse_mcp_note_args(
    ctx: &RequestContext,
    args: &serde_json::Map<String, Value>,
) -> Result<NoteWriteIpcRequest, &'static str> {
    reject_unknown_mcp_fields(
        args,
        &[
            "text",
            "title",
            "topic_key",
            "scope_kind",
            "polarity",
            "state",
            "promote_decision_id",
        ],
        "rsvu_note received unknown argument (supported: text, title, topic_key, scope_kind, polarity, state, promote_decision_id)",
    )?;
    let promote_target = match args.get("promote_decision_id") {
        None => None,
        Some(Value::String(s)) => {
            let trimmed = s.trim();
            if trimmed.is_empty() || trimmed.len() > MAX_MCP_NOTE_META_BYTES {
                return Err("rsvu_note promote_decision_id must be 1..=256 bytes");
            }
            Some(trimmed.to_owned())
        }
        Some(_) => return Err("rsvu_note promote_decision_id must be a string"),
    };
    let text = match args.get("text") {
        None if promote_target.is_some() => String::new(),
        None => return Err("rsvu_note requires non-empty string arguments.text"),
        Some(Value::String(s)) => {
            let trimmed = s.trim();
            if trimmed.is_empty() && promote_target.is_none() {
                return Err("rsvu_note requires non-empty string arguments.text");
            }
            if trimmed.len() > MAX_MCP_NOTE_TEXT_BYTES {
                return Err("rsvu_note text exceeds 16384-byte maximum");
            }
            trimmed.to_owned()
        }
        Some(_) => return Err("rsvu_note text must be a string"),
    };
    let scope_kind = match args.get("scope_kind") {
        None => "repo",
        Some(v) => match v.as_str() {
            Some(s @ ("repo" | "worktree" | "global")) => s,
            _ => return Err("rsvu_note scope_kind must be 'repo', 'worktree', or 'global'"),
        },
    };
    let polarity = match args.get("polarity") {
        None => None,
        Some(v) => match v.as_str() {
            Some(p @ ("adopt" | "abandon")) => Some(p.to_owned()),
            _ => return Err("rsvu_note polarity must be 'adopt' or 'abandon'"),
        },
    };
    let state = match args.get("state") {
        None => None,
        Some(v) => match v.as_str() {
            Some(st @ ("confirmed" | "rejected")) => Some(st.to_owned()),
            _ => return Err("rsvu_note state must be 'confirmed' or 'rejected'"),
        },
    };
    let title = match args.get("title") {
        None => None,
        Some(Value::String(s)) if s.len() <= MAX_MCP_NOTE_META_BYTES => Some(s.clone()),
        Some(Value::String(_)) => return Err("rsvu_note title exceeds 256-byte maximum"),
        Some(_) => return Err("rsvu_note title must be a string"),
    };
    let topic_key = match args.get("topic_key") {
        None => None,
        Some(Value::String(s)) if s.len() <= MAX_MCP_NOTE_META_BYTES => Some(s.clone()),
        Some(Value::String(_)) => return Err("rsvu_note topic_key exceeds 256-byte maximum"),
        Some(_) => return Err("rsvu_note topic_key must be a string"),
    };
    Ok(NoteWriteIpcRequest {
        ctx: ctx.clone(),
        scope_kind: scope_kind.to_owned(),
        title,
        text,
        topic_key,
        polarity,
        state,
        promote_target,
        created_at: None,
    })
}

pub(crate) fn parse_mcp_recall_args(
    ctx: &RequestContext,
    args: &serde_json::Map<String, Value>,
) -> Result<RecallIpcRequest, &'static str> {
    reject_unknown_mcp_fields(
        args,
        &[
            "query",
            "limit",
            "offset",
            "harness",
            "include_global_rules",
            "allow_cross_project",
        ],
        "rsvu_recall received unknown argument",
    )?;
    let query = match args.get("query") {
        None => String::new(),
        Some(Value::String(s)) => s.clone(),
        Some(_) => return Err("rsvu_recall query must be a string"),
    };
    let limit = parse_optional_usize_range(args, "limit", 1, 50, 10)?;
    let offset = parse_optional_usize_range(args, "offset", 0, 500, 0)?;
    let include_global_rules = parse_optional_bool(args, "include_global_rules", true)?;
    let allow_cross_project = parse_optional_bool(args, "allow_cross_project", false)?;
    let harness_filter = match args.get("harness") {
        None => None,
        Some(Value::String(s)) => Some(s.clone()),
        Some(_) => return Err("rsvu_recall harness must be a string"),
    };
    Ok(RecallIpcRequest {
        ctx: ctx.clone(),
        query,
        limit,
        offset,
        include_global_rules,
        allow_cross_project,
        harness_filter,
        since_unix: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rsvu_core::SessionId;

    #[test]
    fn mcp_catalog_exposes_structured_note_and_recall_tools_with_strict_validation()
    -> Result<(), Box<dyn std::error::Error>> {
        let catalog = tools_list_payload();
        let tools_arr = catalog["tools"].as_array().ok_or("tools array")?;
        assert_eq!(tools_arr.len(), 6, "MCP tool count must remain strictly 6");
        let names: Vec<&str> = tools_arr
            .iter()
            .filter_map(|t| t["name"].as_str())
            .collect();
        for tool in [
            "rsvu_search",
            "rsvu_project_context",
            "rsvu_read_evidence",
            "rsvu_hook_prompt",
            "rsvu_note",
            "rsvu_recall",
        ] {
            assert!(names.contains(&tool), "missing MCP tool {tool}");
        }

        let ctx = RequestContext {
            cwd: PathBuf::from("/tmp"),
            host: "codex".to_owned(),
            session_id: SessionId::parse("mcp-unit")?,
        };
        let mut ok_note = serde_json::Map::new();
        ok_note.insert(
            "text".into(),
            json!("Always validate payer UID before refund"),
        );
        ok_note.insert("topic_key".into(), json!("path:src/pay/refund.rs"));
        ok_note.insert("scope_kind".into(), json!("repo"));
        ok_note.insert("polarity".into(), json!("abandon"));
        let parsed_note = parse_mcp_note_args(&ctx, &ok_note)?;
        assert_eq!(parsed_note.scope_kind, "repo");
        assert_eq!(parsed_note.polarity.as_deref(), Some("abandon"));

        let mut ok_prom = serde_json::Map::new();
        ok_prom.insert("promote_decision_id".into(), json!("dec-12345678"));
        ok_prom.insert("state".into(), json!("rejected"));
        let parsed_prom = parse_mcp_note_args(&ctx, &ok_prom)?;
        assert_eq!(parsed_prom.promote_target.as_deref(), Some("dec-12345678"));
        assert_eq!(parsed_prom.state.as_deref(), Some("rejected"));

        let mut bad_note = serde_json::Map::new();
        bad_note.insert("text".into(), json!("   "));
        assert!(parse_mcp_note_args(&ctx, &bad_note).is_err());

        let mut ok_recall = serde_json::Map::new();
        ok_recall.insert("query".into(), json!("refund UID"));
        ok_recall.insert("limit".into(), json!(5));
        let parsed_recall = parse_mcp_recall_args(&ctx, &ok_recall)?;
        assert_eq!(parsed_recall.limit, 5);
        assert!(!parsed_recall.allow_cross_project);
        Ok(())
    }
}
