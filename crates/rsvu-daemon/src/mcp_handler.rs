//! Scoped, cancellable MCP JSON-RPC request execution on the daemon read pool (`DRS-201`).

use std::sync::atomic::Ordering;
use std::time::Instant;

use serde_json::{Value, json};

use rsvu_experience::QueryMode;
use rsvu_ipc::mcp::{
    JSONRPC_INTERNAL_ERROR, JSONRPC_INVALID_PARAMS, JSONRPC_METHOD_NOT_FOUND,
    JSONRPC_REQUEST_CANCELLED, JsonRpcId, synthesize_jsonrpc_error_line,
    synthesize_jsonrpc_result_line,
};
use rsvu_ipc::{IpcError, IpcErrorCode, IpcResponse, RequestContext, SearchScopeMode};

use crate::config::SanitizedLogRecord;
use crate::handler::HandlerState;
use crate::handler_evidence::ReadEvidenceArgs;
use crate::handler_helpers::error_tag;
use crate::inflight::InFlightEntry;
use crate::mcp_schemas::{
    parse_mcp_note_args, parse_mcp_recall_args, parse_optional_bool, parse_optional_usize_range,
    parse_query_mode, parse_read_evidence_args, parse_scope_mode, tools_list_payload,
};

const JSONRPC_PAYLOAD_TOO_LARGE: i64 = -32002;
const MCP_PROTOCOL_VERSION: &str = "2025-06-18";

pub(crate) fn handle_mcp_request(
    handler: &HandlerState,
    ctx: &RequestContext,
    id: &JsonRpcId,
    method: &str,
    params: Option<Value>,
    entry: &InFlightEntry,
) -> Vec<u8> {
    let started = Instant::now();
    let mut err_tag: Option<&'static str> = None;

    let raw = match method {
        "initialize" => {
            let mcp_ver = handler
                .config
                .test_mcp_protocol_version
                .as_deref()
                .unwrap_or(MCP_PROTOCOL_VERSION);
            synthesize_jsonrpc_result_line(
                id,
                json!({
                    "protocolVersion": mcp_ver,
                    "capabilities": {
                        "tools": { "listChanged": false }
                    },
                    "serverInfo": {
                        "name": "rsvu",
                        "version": handler.config.server_version
                    }
                }),
            )
        }
        "ping" => synthesize_jsonrpc_result_line(id, json!({})),
        "tools/list" => synthesize_jsonrpc_result_line(id, tools_list_payload()),
        "tools/call" => {
            let (bytes, tag) = handle_tools_call(handler, ctx, id, params, entry);
            err_tag = tag;
            bytes
        }
        _ => {
            err_tag = Some("method_not_found");
            synthesize_jsonrpc_error_line(id, JSONRPC_METHOD_NOT_FOUND, "unsupported MCP method")
        }
    };

    let final_bytes = if raw.len() > handler.config.max_response_bytes {
        handler
            .metrics
            .requests_rejected
            .fetch_add(1, Ordering::Relaxed);
        err_tag = Some("payload_too_large");
        synthesize_jsonrpc_error_line(
            id,
            JSONRPC_PAYLOAD_TOO_LARGE,
            "MCP response exceeds configured max_response_bytes",
        )
    } else {
        raw
    };

    handler.logs.record(SanitizedLogRecord {
        event: "mcp_request",
        count: u64::try_from(final_bytes.len()).unwrap_or(u64::MAX),
        elapsed_us: u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX),
        error_code: err_tag,
    });

    final_bytes
}

fn handle_tools_call(
    handler: &HandlerState,
    ctx: &RequestContext,
    id: &JsonRpcId,
    params: Option<Value>,
    entry: &InFlightEntry,
) -> (Vec<u8>, Option<&'static str>) {
    let Some(params_val) = params else {
        return (
            synthesize_jsonrpc_error_line(id, JSONRPC_INVALID_PARAMS, "tools/call requires params"),
            Some("invalid_params"),
        );
    };
    let Some(tool_name) = params_val.get("name").and_then(Value::as_str) else {
        return (
            synthesize_jsonrpc_error_line(
                id,
                JSONRPC_INVALID_PARAMS,
                "tools/call requires string tool name",
            ),
            Some("invalid_params"),
        );
    };
    let raw_args = params_val.get("arguments");
    let args = match raw_args {
        None => serde_json::Map::new(),
        Some(Value::Object(map)) => map.clone(),
        Some(_) => {
            return (
                synthesize_jsonrpc_error_line(
                    id,
                    JSONRPC_INVALID_PARAMS,
                    "tools/call arguments must be an object",
                ),
                Some("invalid_params"),
            );
        }
    };

    match tool_name {
        "rsvu_search" => {
            let Some(query) = args.get("query").and_then(Value::as_str) else {
                return (
                    synthesize_jsonrpc_error_line(
                        id,
                        JSONRPC_INVALID_PARAMS,
                        "rsvu_search requires string arguments.query",
                    ),
                    Some("invalid_params"),
                );
            };
            let limit = match parse_optional_usize_range(&args, "limit", 1, 50, 10) {
                Ok(v) => v,
                Err(msg) => {
                    return (
                        synthesize_jsonrpc_error_line(id, JSONRPC_INVALID_PARAMS, msg),
                        Some("invalid_params"),
                    );
                }
            };
            let include_global_rules =
                match parse_optional_bool(&args, "include_global_rules", false) {
                    Ok(v) => v,
                    Err(msg) => {
                        return (
                            synthesize_jsonrpc_error_line(id, JSONRPC_INVALID_PARAMS, msg),
                            Some("invalid_params"),
                        );
                    }
                };
            let scope_mode = match parse_scope_mode(&args) {
                Ok(v) => v,
                Err(msg) => {
                    return (
                        synthesize_jsonrpc_error_line(id, JSONRPC_INVALID_PARAMS, msg),
                        Some("invalid_params"),
                    );
                }
            };
            let resp = handler.handle_search(
                ctx.clone(),
                query.to_owned(),
                limit,
                include_global_rules,
                scope_mode,
                entry,
            );
            map_ipc_to_mcp_tool(id, resp)
        }
        "rsvu_project_context" => {
            let Some(prompt) = args.get("prompt").and_then(Value::as_str) else {
                return (
                    synthesize_jsonrpc_error_line(
                        id,
                        JSONRPC_INVALID_PARAMS,
                        "rsvu_project_context requires string arguments.prompt",
                    ),
                    Some("invalid_params"),
                );
            };
            let qm = match parse_query_mode(&args) {
                Ok(v) => v,
                Err(msg) => {
                    return (
                        synthesize_jsonrpc_error_line(id, JSONRPC_INVALID_PARAMS, msg),
                        Some("invalid_params"),
                    );
                }
            };
            let max_items = match parse_optional_usize_range(&args, "max_items", 1, 20, 5) {
                Ok(v) => v,
                Err(msg) => {
                    return (
                        synthesize_jsonrpc_error_line(id, JSONRPC_INVALID_PARAMS, msg),
                        Some("invalid_params"),
                    );
                }
            };
            let max_context_chars =
                match parse_optional_usize_range(&args, "max_context_chars", 64, 16_000, 2000) {
                    Ok(v) => v,
                    Err(msg) => {
                        return (
                            synthesize_jsonrpc_error_line(id, JSONRPC_INVALID_PARAMS, msg),
                            Some("invalid_params"),
                        );
                    }
                };
            let include_global_rules =
                match parse_optional_bool(&args, "include_global_rules", true) {
                    Ok(v) => v,
                    Err(msg) => {
                        return (
                            synthesize_jsonrpc_error_line(id, JSONRPC_INVALID_PARAMS, msg),
                            Some("invalid_params"),
                        );
                    }
                };
            let scope_mode = match parse_scope_mode(&args) {
                Ok(v) => v,
                Err(msg) => {
                    return (
                        synthesize_jsonrpc_error_line(id, JSONRPC_INVALID_PARAMS, msg),
                        Some("invalid_params"),
                    );
                }
            };
            let resp = handler.handle_query(
                ctx.clone(),
                prompt.to_owned(),
                qm,
                max_items,
                max_context_chars,
                include_global_rules,
                scope_mode,
                entry,
            );
            map_ipc_to_mcp_tool(id, resp)
        }
        "rsvu_read_evidence" => {
            let parsed = match parse_read_evidence_args(&args) {
                Ok(v) => v,
                Err(msg) => {
                    return (
                        synthesize_jsonrpc_error_line(id, JSONRPC_INVALID_PARAMS, msg),
                        Some("invalid_params"),
                    );
                }
            };
            let resp = handler.handle_read_evidence(
                ReadEvidenceArgs {
                    ctx: ctx.clone(),
                    host: parsed.host,
                    source_id: parsed.source_id,
                    session_id: parsed.session_id,
                    evidence_offset: parsed.evidence_offset,
                    context_before: parsed.context_before,
                    context_after: parsed.context_after,
                    max_chars: parsed.max_chars,
                    allow_cross_project: parsed.allow_cross_project,
                },
                entry,
            );
            map_ipc_to_mcp_tool(id, resp)
        }
        "rsvu_hook_prompt" => {
            let Some(prompt) = args.get("prompt").and_then(Value::as_str) else {
                return (
                    synthesize_jsonrpc_error_line(
                        id,
                        JSONRPC_INVALID_PARAMS,
                        "rsvu_hook_prompt requires string arguments.prompt",
                    ),
                    Some("invalid_params"),
                );
            };
            let max_items = match parse_optional_usize_range(&args, "max_items", 1, 20, 5) {
                Ok(v) => v,
                Err(msg) => {
                    return (
                        synthesize_jsonrpc_error_line(id, JSONRPC_INVALID_PARAMS, msg),
                        Some("invalid_params"),
                    );
                }
            };
            let max_context_chars =
                match parse_optional_usize_range(&args, "max_context_chars", 64, 16_000, 2000) {
                    Ok(v) => v,
                    Err(msg) => {
                        return (
                            synthesize_jsonrpc_error_line(id, JSONRPC_INVALID_PARAMS, msg),
                            Some("invalid_params"),
                        );
                    }
                };
            let include_global_rules =
                match parse_optional_bool(&args, "include_global_rules", true) {
                    Ok(v) => v,
                    Err(msg) => {
                        return (
                            synthesize_jsonrpc_error_line(id, JSONRPC_INVALID_PARAMS, msg),
                            Some("invalid_params"),
                        );
                    }
                };
            let resp = handler.handle_query(
                ctx.clone(),
                prompt.to_owned(),
                QueryMode::HookPrompt,
                max_items,
                max_context_chars,
                include_global_rules,
                SearchScopeMode::CurrentProject,
                entry,
            );
            map_ipc_to_mcp_tool(id, resp)
        }
        "rsvu_note" => match parse_mcp_note_args(ctx, &args) {
            Ok(req) => {
                let probe_min_ack = build_minimal_note_ack_line(id, "note-dec-0000000000000000");
                if probe_min_ack.len() > handler.config.max_response_bytes {
                    return (
                        synthesize_jsonrpc_error_line(
                            id,
                            JSONRPC_PAYLOAD_TOO_LARGE,
                            "rsvu_note acknowledgement exceeds configured max_response_bytes",
                        ),
                        Some("payload_too_large"),
                    );
                }
                let resp = handler.handle_note_write_cancellable(req, Some(&entry.cancel));
                map_note_write_to_mcp_bounded(id, resp, handler.config.max_response_bytes)
            }
            Err(msg) => (
                synthesize_jsonrpc_error_line(id, JSONRPC_INVALID_PARAMS, msg),
                Some("invalid_params"),
            ),
        },
        "rsvu_recall" => match parse_mcp_recall_args(ctx, &args) {
            Ok(req) => map_ipc_to_mcp_tool(id, handler.handle_recall(req, entry)),
            Err(msg) => (
                synthesize_jsonrpc_error_line(id, JSONRPC_INVALID_PARAMS, msg),
                Some("invalid_params"),
            ),
        },
        _ => (
            synthesize_jsonrpc_error_line(id, JSONRPC_INVALID_PARAMS, "unknown rsvu MCP tool"),
            Some("invalid_params"),
        ),
    }
}

fn map_ipc_to_mcp_tool(id: &JsonRpcId, resp: IpcResponse) -> (Vec<u8>, Option<&'static str>) {
    match resp {
        IpcResponse::Search { data, .. }
        | IpcResponse::HookPrompt { data, .. }
        | IpcResponse::Evidence { data }
        | IpcResponse::NoteWrite { data }
        | IpcResponse::Recall { data, .. } => {
            let text = serde_json::to_string(&data).unwrap_or_else(|_| "{}".to_owned());
            let result = json!({
                "content": [{ "type": "text", "text": text }],
                "structuredContent": data,
                "isError": false
            });
            (synthesize_jsonrpc_result_line(id, result), None)
        }
        IpcResponse::Error(IpcError {
            code: IpcErrorCode::Cancelled,
            ..
        }) => (
            synthesize_jsonrpc_error_line(id, JSONRPC_REQUEST_CANCELLED, "request cancelled"),
            Some("cancelled"),
        ),
        IpcResponse::Error(err) => {
            let tag = error_tag(err.code);
            let result = json!({
                "content": [{ "type": "text", "text": err.message }],
                "structuredContent": {
                    "error_code": tag,
                    "message": err.message
                },
                "isError": true
            });
            (synthesize_jsonrpc_result_line(id, result), Some(tag))
        }
        _ => (
            synthesize_jsonrpc_error_line(
                id,
                JSONRPC_INTERNAL_ERROR,
                "unexpected internal response variant",
            ),
            Some("internal"),
        ),
    }
}

fn build_minimal_note_ack_line(id: &JsonRpcId, decision_id: &str) -> Vec<u8> {
    let min_ack = json!({
        "decision_id": decision_id,
        "summary_omitted_for_response_budget": true
    });
    let txt = serde_json::to_string(&min_ack).unwrap_or_else(|_| "{}".to_owned());
    let result = json!({
        "content": [{ "type": "text", "text": txt }],
        "structuredContent": min_ack,
        "isError": false
    });
    synthesize_jsonrpc_result_line(id, result)
}

fn map_note_write_to_mcp_bounded(
    id: &JsonRpcId,
    resp: IpcResponse,
    max_response_bytes: usize,
) -> (Vec<u8>, Option<&'static str>) {
    if let IpcResponse::NoteWrite { ref data } = resp {
        let (full_line, tag) =
            map_ipc_to_mcp_tool(id, IpcResponse::NoteWrite { data: data.clone() });
        if full_line.len() <= max_response_bytes {
            return (full_line, tag);
        }
        let ack = json!({
            "decision_id": data.get("decision_id").cloned().unwrap_or(Value::Null),
            "scope_kind": data.get("scope_kind").cloned().unwrap_or(Value::Null),
            "repo_id": data.get("repo_id").cloned().unwrap_or(Value::Null),
            "worktree_id": data.get("worktree_id").cloned().unwrap_or(Value::Null),
            "topic_key": data.get("topic_key").cloned().unwrap_or(Value::Null),
            "created_at": data.get("created_at").cloned().unwrap_or(Value::Null),
            "redacted": data.get("redacted").cloned().unwrap_or(Value::Bool(false)),
            "summary_omitted_for_response_budget": true,
        });
        let ack_txt = serde_json::to_string(&ack).unwrap_or_else(|_| "{}".to_owned());
        let compact_line = synthesize_jsonrpc_result_line(
            id,
            json!({
                "content": [{ "type": "text", "text": ack_txt }],
                "structuredContent": ack,
                "isError": false
            }),
        );
        if compact_line.len() <= max_response_bytes {
            return (compact_line, None);
        }
        let did = data
            .get("decision_id")
            .and_then(Value::as_str)
            .unwrap_or("note-dec-0000000000000000");
        return (build_minimal_note_ack_line(id, did), None);
    }
    map_ipc_to_mcp_tool(id, resp)
}
