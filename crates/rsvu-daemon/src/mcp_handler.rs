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
use crate::handler_helpers::error_tag;
use crate::inflight::InFlightEntry;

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
        "initialize" => synthesize_jsonrpc_result_line(
            id,
            json!({
                "protocolVersion": MCP_PROTOCOL_VERSION,
                "capabilities": {
                    "tools": { "listChanged": false }
                },
                "serverInfo": {
                    "name": "rsvu",
                    "version": env!("CARGO_PKG_VERSION")
                }
            }),
        ),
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
    let args = params_val
        .get("arguments")
        .cloned()
        .unwrap_or_else(|| json!({}));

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
            let limit = args
                .get("limit")
                .and_then(Value::as_u64)
                .and_then(|n| usize::try_from(n).ok())
                .unwrap_or(10);
            let include_global_rules = args
                .get("include_global_rules")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let resp = handler.handle_search(
                ctx.clone(),
                query.to_owned(),
                limit,
                include_global_rules,
                SearchScopeMode::CurrentProject,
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
            let max_items = args
                .get("max_items")
                .and_then(Value::as_u64)
                .and_then(|n| usize::try_from(n).ok())
                .unwrap_or(5);
            let max_context_chars = args
                .get("max_context_chars")
                .and_then(Value::as_u64)
                .and_then(|n| usize::try_from(n).ok())
                .unwrap_or(2000);
            let include_global_rules = args
                .get("include_global_rules")
                .and_then(Value::as_bool)
                .unwrap_or(true);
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
        _ => (
            synthesize_jsonrpc_error_line(id, JSONRPC_INVALID_PARAMS, "unknown rsvu MCP tool"),
            Some("invalid_params"),
        ),
    }
}

fn map_ipc_to_mcp_tool(id: &JsonRpcId, resp: IpcResponse) -> (Vec<u8>, Option<&'static str>) {
    match resp {
        IpcResponse::Search { data, .. } | IpcResponse::HookPrompt { data } => {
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

fn tools_list_payload() -> Value {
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
                        "include_global_rules": { "type": "boolean" }
                    },
                    "required": ["query"]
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
