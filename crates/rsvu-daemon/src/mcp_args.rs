//! Strict argument parsers for MCP `rsvu_note` and `rsvu_recall` tools (`DRS-228` / `DRS-289`).

use serde_json::Value;

use rsvu_ipc::{NoteWriteIpcRequest, RecallIpcRequest, RequestContext};

use crate::mcp_schemas::{parse_optional_bool, parse_optional_usize_range};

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
