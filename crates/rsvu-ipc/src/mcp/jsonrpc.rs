//! JSON-RPC 2.0 / MCP 2025-06-18 line-frame parsing and error synthesis (`DRS-201`).

use serde_json::{Map, Value};

/// Standard JSON-RPC parse error code (`-32700`).
pub const JSONRPC_PARSE_ERROR: i64 = -32700;
/// Standard JSON-RPC invalid request code (`-32600`).
pub const JSONRPC_INVALID_REQUEST: i64 = -32600;
/// Standard JSON-RPC method not found code (`-32601`).
pub const JSONRPC_METHOD_NOT_FOUND: i64 = -32601;
/// Standard JSON-RPC invalid params code (`-32602`).
pub const JSONRPC_INVALID_PARAMS: i64 = -32602;
/// Standard JSON-RPC internal error code (`-32603`).
pub const JSONRPC_INTERNAL_ERROR: i64 = -32603;
/// Application-defined JSON-RPC error code emitted on core daemon disconnect.
pub const JSONRPC_CORE_DISCONNECTED: i64 = -32001;
/// Application-defined JSON-RPC error code emitted for cancelled in-flight calls.
pub const JSONRPC_REQUEST_CANCELLED: i64 = -32800;
/// Application-defined JSON-RPC error code emitted on incompatible protocol/capability reconnect.
pub const JSONRPC_PROTOCOL_INCOMPATIBLE: i64 = -32004;
/// Application-defined JSON-RPC error code emitted while daemon is draining for upgrade.
pub const JSONRPC_DAEMON_DRAINING: i64 = -32005;

/// Lossless JSON-RPC request identifier preserving string vs signed vs unsigned number types.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum JsonRpcId {
    /// String ID (`"req-1"`).
    String(String),
    /// Signed 64-bit integer ID (`42`, `-1`).
    Int(i64),
    /// Unsigned 64-bit integer ID exceeding `i64::MAX`.
    Uint(u64),
}

impl JsonRpcId {
    /// Parses a non-null JSON-RPC ID value (`string` or integer `number`).
    pub fn from_value(val: &Value) -> Option<Self> {
        match val {
            Value::String(s) => Some(Self::String(s.clone())),
            Value::Number(n) => {
                if let Some(i) = n.as_i64() {
                    Some(Self::Int(i))
                } else {
                    n.as_u64().map(Self::Uint)
                }
            }
            _ => None,
        }
    }

    /// Converts this identifier back into an exact `serde_json::Value`.
    pub fn to_value(&self) -> Value {
        match self {
            Self::String(s) => Value::String(s.clone()),
            Self::Int(i) => Value::Number((*i).into()),
            Self::Uint(u) => Value::Number((*u).into()),
        }
    }
}

/// Direction of an MCP JSON-RPC frame relative to the thin forwarder.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Direction {
    /// Frame arriving from the stdio host destined for the core daemon.
    HostToCore,
    /// Frame arriving from the core daemon destined for the stdio host.
    CoreToHost,
}

/// Classification of one NDJSON line in the MCP JSON-RPC stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JsonRpcFrameKind {
    /// JSON-RPC request carrying a non-null `id` and `method`.
    Request {
        /// Request ID.
        id: JsonRpcId,
        /// Method name.
        method: String,
    },
    /// MCP `notifications/cancelled` notification carrying optional `params.requestId`.
    CancelNotification {
        /// Target request ID to cancel, if present and valid.
        request_id: Option<JsonRpcId>,
    },
    /// Any other JSON-RPC notification (has `method`, no `id`).
    Notification {
        /// Notification method name.
        method: String,
    },
    /// JSON-RPC success or error response carrying a non-null `id`.
    Response {
        /// Response ID matching the original request on the opposite channel.
        id: JsonRpcId,
    },
    /// Malformed JSON or invalid JSON-RPC structure.
    Invalid {
        /// JSON-RPC error code (`-32700` or `-32600`).
        code: i64,
        /// Fixed static error tag (never includes raw user text).
        reason: &'static str,
    },
}

/// Parsed classification plus optional extracted `params` object/value for daemon handlers.
#[derive(Debug, Clone, PartialEq)]
pub struct ParsedJsonRpcFrame {
    /// Frame category.
    pub kind: JsonRpcFrameKind,
    /// Parsed `params` field when the frame is a `Request`.
    pub params: Option<Value>,
}

/// Parses and classifies one NDJSON line (stripping an optional trailing `\r`).
pub fn parse_jsonrpc_frame(line: &[u8]) -> ParsedJsonRpcFrame {
    let trimmed = strip_trailing_cr(line);
    let Ok(text) = std::str::from_utf8(trimmed) else {
        return ParsedJsonRpcFrame {
            kind: JsonRpcFrameKind::Invalid {
                code: JSONRPC_PARSE_ERROR,
                reason: "invalid_utf8",
            },
            params: None,
        };
    };
    let val: Value = match serde_json::from_str(text) {
        Ok(v) => v,
        Err(_) => {
            return ParsedJsonRpcFrame {
                kind: JsonRpcFrameKind::Invalid {
                    code: JSONRPC_PARSE_ERROR,
                    reason: "json_parse_error",
                },
                params: None,
            };
        }
    };
    let Some(obj) = val.as_object() else {
        return ParsedJsonRpcFrame {
            kind: JsonRpcFrameKind::Invalid {
                code: JSONRPC_INVALID_REQUEST,
                reason: "jsonrpc_must_be_object",
            },
            params: None,
        };
    };
    classify_object(obj)
}

/// Classifies one NDJSON line without returning the parsed `params` (zero `Value` tree allocation).
pub fn classify_jsonrpc_line(line: &[u8]) -> JsonRpcFrameKind {
    super::classify::classify_jsonrpc_line_streaming(line)
}

fn classify_object(obj: &Map<String, Value>) -> ParsedJsonRpcFrame {
    if let Some(method_val) = obj.get("method") {
        let Some(method) = method_val.as_str() else {
            return ParsedJsonRpcFrame {
                kind: JsonRpcFrameKind::Invalid {
                    code: JSONRPC_INVALID_REQUEST,
                    reason: "method_must_be_string",
                },
                params: None,
            };
        };
        if let Some(id_val) = obj.get("id") {
            let Some(id) = JsonRpcId::from_value(id_val) else {
                return ParsedJsonRpcFrame {
                    kind: JsonRpcFrameKind::Invalid {
                        code: JSONRPC_INVALID_REQUEST,
                        reason: "invalid_request_id",
                    },
                    params: None,
                };
            };
            return ParsedJsonRpcFrame {
                kind: JsonRpcFrameKind::Request {
                    id,
                    method: method.to_owned(),
                },
                params: obj.get("params").cloned(),
            };
        }
        if method == "notifications/cancelled" {
            let request_id = obj
                .get("params")
                .and_then(|p| p.get("requestId"))
                .and_then(JsonRpcId::from_value);
            return ParsedJsonRpcFrame {
                kind: JsonRpcFrameKind::CancelNotification { request_id },
                params: None,
            };
        }
        return ParsedJsonRpcFrame {
            kind: JsonRpcFrameKind::Notification {
                method: method.to_owned(),
            },
            params: None,
        };
    }

    let has_outcome = obj.contains_key("result") || obj.contains_key("error");
    if has_outcome && let Some(id_val) = obj.get("id") {
        if let Some(id) = JsonRpcId::from_value(id_val) {
            return ParsedJsonRpcFrame {
                kind: JsonRpcFrameKind::Response { id },
                params: None,
            };
        }
        return ParsedJsonRpcFrame {
            kind: JsonRpcFrameKind::Invalid {
                code: JSONRPC_INVALID_REQUEST,
                reason: "invalid_response_id",
            },
            params: None,
        };
    }

    ParsedJsonRpcFrame {
        kind: JsonRpcFrameKind::Invalid {
            code: JSONRPC_INVALID_REQUEST,
            reason: "unrecognized_jsonrpc_frame",
        },
        params: None,
    }
}

/// Synthesizes a single NDJSON error frame with exact matching `id` when the core disconnects.
pub fn synthesize_disconnect_error_line(id: &JsonRpcId) -> Vec<u8> {
    let payload = serde_json::json!({
        "jsonrpc": "2.0",
        "id": id.to_value(),
        "error": {
            "code": JSONRPC_CORE_DISCONNECTED,
            "message": "rsvu core service disconnected",
            "data": {
                "reason": "core_disconnected",
                "retryable": false
            }
        }
    });
    encode_ndjson_fallback(&payload)
}

/// Synthesizes a single NDJSON protocol error frame with `"id": null`.
pub fn synthesize_protocol_error_line(code: i64, message: &str) -> Vec<u8> {
    let payload = serde_json::json!({
        "jsonrpc": "2.0",
        "id": Value::Null,
        "error": {
            "code": code,
            "message": message
        }
    });
    encode_ndjson_fallback(&payload)
}

/// Synthesizes a single NDJSON JSON-RPC error response with exact `id`.
pub fn synthesize_jsonrpc_error_line(id: &JsonRpcId, code: i64, message: &str) -> Vec<u8> {
    let payload = serde_json::json!({
        "jsonrpc": "2.0",
        "id": id.to_value(),
        "error": {
            "code": code,
            "message": message
        }
    });
    encode_ndjson_fallback(&payload)
}

/// Synthesizes a single NDJSON JSON-RPC error response indicating fatal protocol or
/// capability incompatibility requiring a client restart.
pub fn synthesize_incompatible_error_line(id: &JsonRpcId, reason_tag: &str) -> Vec<u8> {
    let payload = serde_json::json!({
        "jsonrpc": "2.0",
        "id": id.to_value(),
        "error": {
            "code": JSONRPC_PROTOCOL_INCOMPATIBLE,
            "message": "rsvu MCP session cannot resume cleanly; restart client",
            "data": {
                "reason": reason_tag,
                "action": "restart_client",
                "retryable": false
            }
        }
    });
    encode_ndjson_fallback(&payload)
}

/// Synthesizes a single NDJSON JSON-RPC success response with exact `id`.
pub fn synthesize_jsonrpc_result_line(id: &JsonRpcId, result: Value) -> Vec<u8> {
    let payload = serde_json::json!({
        "jsonrpc": "2.0",
        "id": id.to_value(),
        "result": result
    });
    encode_ndjson_fallback(&payload)
}

fn strip_trailing_cr(line: &[u8]) -> &[u8] {
    line.strip_suffix(b"\r").unwrap_or(line)
}

fn encode_ndjson_fallback(val: &Value) -> Vec<u8> {
    match serde_json::to_vec(val) {
        Ok(mut bytes) => {
            bytes.push(b'\n');
            bytes
        }
        Err(_) => {
            b"{\"jsonrpc\":\"2.0\",\"id\":null,\"error\":{\"code\":-32603,\"message\":\"encode_error\"}}\n".to_vec()
        }
    }
}
