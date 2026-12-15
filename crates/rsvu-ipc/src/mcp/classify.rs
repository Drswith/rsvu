//! Zero-tree streaming JSON-RPC line classifier for the thin MCP forwarder (`DRS-205`).

use std::fmt;

use serde::Deserializer;
use serde::de::{DeserializeSeed, IgnoredAny, MapAccess, SeqAccess, Visitor};

use super::jsonrpc::{JSONRPC_INVALID_REQUEST, JSONRPC_PARSE_ERROR, JsonRpcFrameKind, JsonRpcId};

pub(crate) fn classify_jsonrpc_line_streaming(line: &[u8]) -> JsonRpcFrameKind {
    let trimmed = line.strip_suffix(b"\r").unwrap_or(line);
    let Ok(text) = std::str::from_utf8(trimmed) else {
        return JsonRpcFrameKind::Invalid {
            code: JSONRPC_PARSE_ERROR,
            reason: "invalid_utf8",
        };
    };

    let mut de = serde_json::Deserializer::from_str(text);
    let parsed = de.deserialize_any(TopFrameVisitor).and_then(|v| {
        de.end()?;
        Ok(v)
    });
    let Ok(preview) = parsed else {
        return JsonRpcFrameKind::Invalid {
            code: JSONRPC_PARSE_ERROR,
            reason: "json_parse_error",
        };
    };
    let Some(obj) = preview else {
        return JsonRpcFrameKind::Invalid {
            code: JSONRPC_INVALID_REQUEST,
            reason: "jsonrpc_must_be_object",
        };
    };

    if let Some(method_res) = obj.method {
        let Ok(method) = method_res else {
            return JsonRpcFrameKind::Invalid {
                code: JSONRPC_INVALID_REQUEST,
                reason: "method_must_be_string",
            };
        };
        if let Some(id_res) = obj.id {
            return match id_res {
                Ok(id) => JsonRpcFrameKind::Request { id, method },
                Err(()) => JsonRpcFrameKind::Invalid {
                    code: JSONRPC_INVALID_REQUEST,
                    reason: "invalid_request_id",
                },
            };
        }
        if method == "notifications/cancelled" {
            return JsonRpcFrameKind::CancelNotification {
                request_id: obj.cancel_request_id,
            };
        }
        return JsonRpcFrameKind::Notification { method };
    }

    if obj.has_outcome
        && let Some(id_res) = obj.id
    {
        return match id_res {
            Ok(id) => JsonRpcFrameKind::Response { id },
            Err(()) => JsonRpcFrameKind::Invalid {
                code: JSONRPC_INVALID_REQUEST,
                reason: "invalid_response_id",
            },
        };
    }

    JsonRpcFrameKind::Invalid {
        code: JSONRPC_INVALID_REQUEST,
        reason: "unrecognized_jsonrpc_frame",
    }
}

#[derive(Default)]
struct FramePreview {
    method: Option<Result<String, ()>>,
    id: Option<Result<JsonRpcId, ()>>,
    has_outcome: bool,
    cancel_request_id: Option<JsonRpcId>,
}

enum TopKey {
    Method,
    Id,
    Params,
    Result,
    Error,
    Other,
}

impl<'de> serde::Deserialize<'de> for TopKey {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct KeyVisitor;
        impl Visitor<'_> for KeyVisitor {
            type Value = TopKey;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("JSON object key")
            }
            fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<Self::Value, E> {
                Ok(match v {
                    "method" => TopKey::Method,
                    "id" => TopKey::Id,
                    "params" => TopKey::Params,
                    "result" => TopKey::Result,
                    "error" => TopKey::Error,
                    _ => TopKey::Other,
                })
            }
        }
        deserializer.deserialize_str(KeyVisitor)
    }
}

struct TopFrameVisitor;

impl<'de> Visitor<'de> for TopFrameVisitor {
    type Value = Option<FramePreview>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("top-level JSON-RPC value")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let mut out = FramePreview::default();
        while let Some(key) = map.next_key::<TopKey>()? {
            match key {
                TopKey::Method => {
                    out.method = Some(map.next_value_seed(MethodSeed)?);
                }
                TopKey::Id => {
                    out.id = Some(map.next_value_seed(IdSeed)?);
                }
                TopKey::Params => {
                    out.cancel_request_id = map.next_value_seed(CancelParamsSeed)?;
                }
                TopKey::Result | TopKey::Error => {
                    let _ = map.next_value::<IgnoredAny>()?;
                    out.has_outcome = true;
                }
                TopKey::Other => {
                    let _ = map.next_value::<IgnoredAny>()?;
                }
            }
        }
        Ok(Some(out))
    }

    fn visit_bool<E: serde::de::Error>(self, _: bool) -> Result<Self::Value, E> {
        Ok(None)
    }
    fn visit_i64<E: serde::de::Error>(self, _: i64) -> Result<Self::Value, E> {
        Ok(None)
    }
    fn visit_u64<E: serde::de::Error>(self, _: u64) -> Result<Self::Value, E> {
        Ok(None)
    }
    fn visit_f64<E: serde::de::Error>(self, _: f64) -> Result<Self::Value, E> {
        Ok(None)
    }
    fn visit_str<E: serde::de::Error>(self, _: &str) -> Result<Self::Value, E> {
        Ok(None)
    }
    fn visit_unit<E: serde::de::Error>(self) -> Result<Self::Value, E> {
        Ok(None)
    }
    fn visit_none<E: serde::de::Error>(self) -> Result<Self::Value, E> {
        Ok(None)
    }
    fn visit_some<D: Deserializer<'de>>(self, de: D) -> Result<Self::Value, D::Error> {
        let _ = de.deserialize_ignored_any(IgnoredAny)?;
        Ok(None)
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        while seq.next_element::<IgnoredAny>()?.is_some() {}
        Ok(None)
    }
}

struct MethodSeed;

impl<'de> DeserializeSeed<'de> for MethodSeed {
    type Value = Result<String, ()>;
    fn deserialize<D: Deserializer<'de>>(self, de: D) -> Result<Self::Value, D::Error> {
        de.deserialize_any(MethodVisitor)
    }
}

struct MethodVisitor;

impl<'de> Visitor<'de> for MethodVisitor {
    type Value = Result<String, ()>;
    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("method field")
    }
    fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<Self::Value, E> {
        Ok(Ok(v.to_owned()))
    }
    fn visit_bool<E: serde::de::Error>(self, _: bool) -> Result<Self::Value, E> {
        Ok(Err(()))
    }
    fn visit_i64<E: serde::de::Error>(self, _: i64) -> Result<Self::Value, E> {
        Ok(Err(()))
    }
    fn visit_u64<E: serde::de::Error>(self, _: u64) -> Result<Self::Value, E> {
        Ok(Err(()))
    }
    fn visit_f64<E: serde::de::Error>(self, _: f64) -> Result<Self::Value, E> {
        Ok(Err(()))
    }
    fn visit_unit<E: serde::de::Error>(self) -> Result<Self::Value, E> {
        Ok(Err(()))
    }
    fn visit_none<E: serde::de::Error>(self) -> Result<Self::Value, E> {
        Ok(Err(()))
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        while seq.next_element::<IgnoredAny>()?.is_some() {}
        Ok(Err(()))
    }
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        while map.next_entry::<IgnoredAny, IgnoredAny>()?.is_some() {}
        Ok(Err(()))
    }
}

struct IdSeed;

impl<'de> DeserializeSeed<'de> for IdSeed {
    type Value = Result<JsonRpcId, ()>;
    fn deserialize<D: Deserializer<'de>>(self, de: D) -> Result<Self::Value, D::Error> {
        de.deserialize_any(IdVisitor)
    }
}

struct IdVisitor;

impl<'de> Visitor<'de> for IdVisitor {
    type Value = Result<JsonRpcId, ()>;
    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("JSON-RPC id")
    }
    fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<Self::Value, E> {
        Ok(Ok(JsonRpcId::String(v.to_owned())))
    }
    fn visit_i64<E: serde::de::Error>(self, v: i64) -> Result<Self::Value, E> {
        Ok(Ok(JsonRpcId::Int(v)))
    }
    fn visit_u64<E: serde::de::Error>(self, v: u64) -> Result<Self::Value, E> {
        if let Ok(i) = i64::try_from(v) {
            Ok(Ok(JsonRpcId::Int(i)))
        } else {
            Ok(Ok(JsonRpcId::Uint(v)))
        }
    }
    fn visit_bool<E: serde::de::Error>(self, _: bool) -> Result<Self::Value, E> {
        Ok(Err(()))
    }
    fn visit_f64<E: serde::de::Error>(self, _: f64) -> Result<Self::Value, E> {
        Ok(Err(()))
    }
    fn visit_unit<E: serde::de::Error>(self) -> Result<Self::Value, E> {
        Ok(Err(()))
    }
    fn visit_none<E: serde::de::Error>(self) -> Result<Self::Value, E> {
        Ok(Err(()))
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        while seq.next_element::<IgnoredAny>()?.is_some() {}
        Ok(Err(()))
    }
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        while map.next_entry::<IgnoredAny, IgnoredAny>()?.is_some() {}
        Ok(Err(()))
    }
}

struct CancelParamsSeed;

impl<'de> DeserializeSeed<'de> for CancelParamsSeed {
    type Value = Option<JsonRpcId>;
    fn deserialize<D: Deserializer<'de>>(self, de: D) -> Result<Self::Value, D::Error> {
        de.deserialize_any(CancelParamsVisitor)
    }
}

enum ParamsKey {
    RequestId,
    Other,
}

impl<'de> serde::Deserialize<'de> for ParamsKey {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct PKeyVisitor;
        impl Visitor<'_> for PKeyVisitor {
            type Value = ParamsKey;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("params object key")
            }
            fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<Self::Value, E> {
                Ok(if v == "requestId" {
                    ParamsKey::RequestId
                } else {
                    ParamsKey::Other
                })
            }
        }
        deserializer.deserialize_str(PKeyVisitor)
    }
}

struct CancelParamsVisitor;

impl<'de> Visitor<'de> for CancelParamsVisitor {
    type Value = Option<JsonRpcId>;
    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("params value")
    }
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let mut req_id = None;
        while let Some(k) = map.next_key::<ParamsKey>()? {
            match k {
                ParamsKey::RequestId => {
                    req_id = map.next_value_seed(IdSeed)?.ok();
                }
                ParamsKey::Other => {
                    let _ = map.next_value::<IgnoredAny>()?;
                }
            }
        }
        Ok(req_id)
    }
    fn visit_bool<E: serde::de::Error>(self, _: bool) -> Result<Self::Value, E> {
        Ok(None)
    }
    fn visit_i64<E: serde::de::Error>(self, _: i64) -> Result<Self::Value, E> {
        Ok(None)
    }
    fn visit_u64<E: serde::de::Error>(self, _: u64) -> Result<Self::Value, E> {
        Ok(None)
    }
    fn visit_f64<E: serde::de::Error>(self, _: f64) -> Result<Self::Value, E> {
        Ok(None)
    }
    fn visit_str<E: serde::de::Error>(self, _: &str) -> Result<Self::Value, E> {
        Ok(None)
    }
    fn visit_unit<E: serde::de::Error>(self) -> Result<Self::Value, E> {
        Ok(None)
    }
    fn visit_none<E: serde::de::Error>(self) -> Result<Self::Value, E> {
        Ok(None)
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        while seq.next_element::<IgnoredAny>()?.is_some() {}
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mcp::jsonrpc::parse_jsonrpc_frame;

    #[test]
    fn streaming_classifier_matches_full_parser_across_frames() {
        let samples: &[&[u8]] = &[
            br#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"rsvu_search","arguments":{"query":"x"}}}"#,
            br#"{"jsonrpc":"2.0","id":"req-9","result":{"content":[{"type":"text","text":"abc"}],"structuredContent":{"hits":[1,2,3]},"isError":false}}"#,
            br#"{"jsonrpc":"2.0","id":18446744073709551615,"error":{"code":-32601,"message":"nope"}}"#,
            br#"{"jsonrpc":"2.0","params":{"reason":"user","requestId":"r-7"},"method":"notifications/cancelled"}"#,
            br#"{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":42}}"#,
            br#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#,
            br#"{"jsonrpc":"2.0","id":1,"method":123}"#,
            br#"{"jsonrpc":"2.0","id":null,"method":"ping"}"#,
            br#"{"jsonrpc":"2.0","id":true,"result":{}}"#,
            br#"{"jsonrpc":"2.0"}"#,
            br#"[1, 2, 3]"#,
            br#"{"jsonrpc":"2.0", invalid"#,
            b"\xff\xfe",
        ];
        for s in samples {
            assert_eq!(
                classify_jsonrpc_line_streaming(s),
                parse_jsonrpc_frame(s).kind,
                "mismatch on {}",
                String::from_utf8_lossy(s)
            );
        }
    }
}
