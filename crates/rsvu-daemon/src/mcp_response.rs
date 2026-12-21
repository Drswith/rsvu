//! MCP JSON-RPC response framing, payload bounding, and auto-extracted authority de-escalation (`DRS-289`).

use serde_json::{Value, json};

use rsvu_experience::is_user_confirmed_host;
use rsvu_ipc::mcp::{
    JSONRPC_INTERNAL_ERROR, JSONRPC_REQUEST_CANCELLED, JsonRpcId, synthesize_jsonrpc_error_line,
    synthesize_jsonrpc_result_line,
};
use rsvu_ipc::{IpcError, IpcErrorCode, IpcResponse};

use crate::handler_helpers::error_tag;

pub(crate) fn map_ipc_to_mcp_tool(
    id: &JsonRpcId,
    resp: IpcResponse,
) -> (Vec<u8>, Option<&'static str>) {
    match resp {
        IpcResponse::Search { mut data, .. }
        | IpcResponse::HookPrompt { mut data, .. }
        | IpcResponse::Evidence { mut data }
        | IpcResponse::Recall { mut data, .. } => {
            normalize_mcp_auto_confirmation_json(&mut data);
            let text = serde_json::to_string(&data).unwrap_or_else(|_| "{}".to_owned());
            let result = json!({
                "content": [{ "type": "text", "text": text }],
                "structuredContent": data,
                "isError": false
            });
            (synthesize_jsonrpc_result_line(id, result), None)
        }
        IpcResponse::NoteWrite { data } => {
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

/// Ensures MCP JSON payloads never label auto-extracted session decisions as `"confirmed"` / `"Confirmed"`.
fn normalize_mcp_auto_confirmation_json(root: &mut Value) {
    let Some(obj) = root.as_object_mut() else {
        return;
    };
    let root_host_confirmed = obj
        .get("host")
        .and_then(Value::as_str)
        .is_some_and(is_user_confirmed_host);

    for key in ["hits", "items"] {
        if let Some(arr) = obj.get_mut(key).and_then(Value::as_array_mut) {
            for entry in arr {
                deescalate_decision_entry(entry, false);
            }
        }
    }
    if let Some(arr) = obj
        .get_mut("linked_decisions")
        .and_then(Value::as_array_mut)
    {
        for entry in arr {
            deescalate_decision_entry(entry, root_host_confirmed);
        }
    }
    if let Some(arr) = obj
        .get_mut("unanchored_conflicts")
        .and_then(Value::as_array_mut)
    {
        for pair in arr {
            if let Some(p_obj) = pair.as_object_mut() {
                if let Some(sa) = p_obj.get_mut("side_a") {
                    deescalate_decision_entry(sa, false);
                }
                if let Some(sb) = p_obj.get_mut("side_b") {
                    deescalate_decision_entry(sb, false);
                }
            }
        }
    }
}

fn deescalate_decision_entry(entry: &mut Value, fallback_user_confirmed: bool) {
    let Some(map) = entry.as_object_mut() else {
        return;
    };
    let user_confirmed = map
        .get("user_confirmed")
        .and_then(Value::as_bool)
        .unwrap_or(false)
        || map
            .get("host")
            .and_then(Value::as_str)
            .is_some_and(is_user_confirmed_host)
        || map
            .get("decision_id")
            .and_then(Value::as_str)
            .is_some_and(|id| id.starts_with("note-"))
        || map
            .get("evidence")
            .and_then(Value::as_array)
            .is_some_and(|evs| {
                evs.iter().any(|ev| {
                    ev.get("host")
                        .and_then(Value::as_str)
                        .is_some_and(is_user_confirmed_host)
                })
            })
        || fallback_user_confirmed;

    if user_confirmed {
        return;
    }
    if map.get("confirmation_state").and_then(Value::as_str) == Some("confirmed") {
        map.insert(
            "confirmation_state".to_owned(),
            Value::String("observed".to_owned()),
        );
    }
    if map.get("confirmation").and_then(Value::as_str) == Some("Confirmed") {
        map.insert(
            "confirmation".to_owned(),
            Value::String("Observed".to_owned()),
        );
    }
}

pub(crate) fn build_minimal_note_ack_line(id: &JsonRpcId, decision_id: &str) -> Vec<u8> {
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

pub(crate) fn map_note_write_to_mcp_bounded(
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mcp_json_deescalates_auto_extracted_decisions_and_preserves_user_notes() {
        let payload = json!({
            "hits": [
                {
                    "decision_id": "dec-auto-1",
                    "confirmation_state": "confirmed",
                    "host": "codex",
                    "evidence": [{"host": "codex"}]
                },
                {
                    "decision_id": "note-dec-1",
                    "confirmation_state": "confirmed",
                    "host": "rsvu-note",
                    "evidence": [{"host": "rsvu-note"}]
                }
            ],
            "items": [
                {
                    "decision_id": "dec-auto-2",
                    "confirmation": "Confirmed",
                    "user_confirmed": false,
                    "evidence": [{"host": "cursor"}]
                },
                {
                    "decision_id": "note-ov-prom-1",
                    "confirmation": "Confirmed",
                    "user_confirmed": true,
                    "evidence": [{"host": "rsvu-note"}]
                }
            ]
        });
        let (line, err) =
            map_ipc_to_mcp_tool(&JsonRpcId::Int(7), IpcResponse::Evidence { data: payload });
        assert!(err.is_none());
        let parsed: Value = serde_json::from_slice(&line).unwrap_or(Value::Null);
        let sc = &parsed["result"]["structuredContent"];
        assert_eq!(sc["hits"][0]["confirmation_state"], "observed");
        assert_eq!(sc["hits"][1]["confirmation_state"], "confirmed");
        assert_eq!(sc["items"][0]["confirmation"], "Observed");
        assert_eq!(sc["items"][1]["confirmation"], "Confirmed");
    }
}
