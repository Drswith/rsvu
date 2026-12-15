//! Pure safe streaming parser for nested and flat Codex JSONL records with RFC3339 support.

use serde::Deserialize;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};

use rsvu_core::RsvuError;

/// Decoded semantic record produced by parsing one complete Codex JSONL line.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ParsedCodexEvent {
    SessionMeta {
        session_id: String,
        cwd: Option<String>,
        timestamp: i64,
    },
    Message {
        session_id: Option<String>,
        message_id: Option<String>,
        turn_seq: Option<u32>,
        role: String,
        cwd: Option<String>,
        timestamp: Option<i64>,
        content: String,
        inline_action: Option<InlineAction>,
    },
    FunctionCall {
        session_id: Option<String>,
        cwd: Option<String>,
        call_id: String,
        name: String,
        arguments: String,
        timestamp: Option<i64>,
    },
    FunctionCallOutput {
        session_id: Option<String>,
        cwd: Option<String>,
        id: String,
        call_id: String,
        output: String,
        exit_code: Option<i32>,
        timestamp: Option<i64>,
    },
    TurnContext {
        session_id: Option<String>,
        cwd: Option<String>,
    },
    Ignored,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct InlineAction {
    pub id: Option<String>,
    pub kind: String,
    pub rel_path: Option<String>,
    pub command: Option<String>,
    pub exit_code: Option<i32>,
    pub reverted: bool,
}

/// Ultra-minimal header so unknown `type` events bypass all other field schemas cleanly.
#[derive(Debug, Deserialize)]
struct TypeHeader {
    #[serde(default)]
    r#type: Option<String>,
}

#[derive(Debug, Deserialize)]
struct TypedEventEnvelope {
    #[serde(default)]
    timestamp: Option<Value>,
    #[serde(default)]
    payload: Option<Value>,
    #[serde(default)]
    session_id: Option<String>,
    #[serde(default)]
    turn_seq: Option<u32>,
    #[serde(default)]
    cwd: Option<String>,
}

#[derive(Debug, Deserialize)]
struct FlatEnvelope {
    #[serde(default)]
    timestamp: Option<Value>,
    #[serde(default)]
    session_id: Option<String>,
    #[serde(default)]
    id: Option<String>,
    #[serde(default)]
    turn_seq: Option<u32>,
    #[serde(default)]
    role: Option<String>,
    #[serde(default)]
    cwd: Option<String>,
    #[serde(default)]
    content: Option<Value>,
    #[serde(default)]
    action: Option<RawFlatAction>,
}

#[derive(Debug, Deserialize)]
struct RawFlatAction {
    id: Option<String>,
    kind: String,
    rel_path: Option<String>,
    command: Option<String>,
    exit_code: Option<i32>,
    #[serde(default)]
    reverted: bool,
}

pub(crate) fn parse_codex_line(
    trimmed_json: &[u8],
    line_offset: u64,
    default_now: i64,
) -> Result<ParsedCodexEvent, RsvuError> {
    let header: TypeHeader =
        serde_json::from_slice(trimmed_json).map_err(|_| RsvuError::Storage {
            category: "jsonl_parse",
            detail: format!("malformed JSONL record at byte offset {line_offset}"),
        })?;

    match header.r#type.as_deref() {
        Some("session_meta") => {
            let ev: TypedEventEnvelope =
                serde_json::from_slice(trimmed_json).map_err(|_| RsvuError::Storage {
                    category: "jsonl_parse",
                    detail: format!("malformed session_meta at byte offset {line_offset}"),
                })?;
            let top_ts = ev.timestamp.as_ref().and_then(parse_timestamp_value);
            let pl = ev.payload.as_ref().and_then(Value::as_object);
            let session_id = pl
                .and_then(|m| m.get("session_id").or_else(|| m.get("id")))
                .and_then(Value::as_str)
                .filter(|s| !s.trim().is_empty())
                .unwrap_or("codex-default")
                .to_owned();
            let cwd = pl
                .and_then(|m| m.get("cwd"))
                .and_then(Value::as_str)
                .map(str::to_owned);
            let ts = pl
                .and_then(|m| m.get("timestamp"))
                .and_then(parse_timestamp_value)
                .or(top_ts)
                .unwrap_or(default_now);
            Ok(ParsedCodexEvent::SessionMeta {
                session_id,
                cwd,
                timestamp: ts,
            })
        }
        Some("response_item") => {
            let ev: TypedEventEnvelope =
                serde_json::from_slice(trimmed_json).map_err(|_| RsvuError::Storage {
                    category: "jsonl_parse",
                    detail: format!("malformed response_item at byte offset {line_offset}"),
                })?;
            let top_ts = ev.timestamp.as_ref().and_then(parse_timestamp_value);
            let Some(pl) = ev.payload.as_ref().and_then(Value::as_object) else {
                return Ok(ParsedCodexEvent::Ignored);
            };
            let resolved_session_id =
                ev.session_id.filter(|s| !s.trim().is_empty()).or_else(|| {
                    pl.get("session_id")
                        .and_then(Value::as_str)
                        .filter(|s| !s.trim().is_empty())
                        .map(str::to_owned)
                });
            let resolved_cwd = ev.cwd.filter(|s| !s.trim().is_empty()).or_else(|| {
                pl.get("cwd")
                    .and_then(Value::as_str)
                    .filter(|s| !s.trim().is_empty())
                    .map(str::to_owned)
            });
            match pl.get("type").and_then(Value::as_str) {
                Some("message") => {
                    let role = pl
                        .get("role")
                        .and_then(Value::as_str)
                        .unwrap_or("user")
                        .to_owned();
                    let message_id = pl
                        .get("id")
                        .and_then(Value::as_str)
                        .filter(|s| !s.trim().is_empty())
                        .map(str::to_owned);
                    let content = pl
                        .get("content")
                        .map(extract_content_text)
                        .unwrap_or_default();
                    Ok(ParsedCodexEvent::Message {
                        session_id: resolved_session_id,
                        message_id,
                        turn_seq: ev.turn_seq,
                        role,
                        cwd: resolved_cwd,
                        timestamp: top_ts,
                        content,
                        inline_action: None,
                    })
                }
                Some("function_call") => {
                    let call_id = pl
                        .get("call_id")
                        .or_else(|| pl.get("id"))
                        .and_then(Value::as_str)
                        .filter(|s| !s.trim().is_empty())
                        .map_or_else(|| format!("call-off-{line_offset}"), str::to_owned);
                    let name = pl
                        .get("name")
                        .and_then(Value::as_str)
                        .unwrap_or("tool")
                        .to_owned();
                    let arguments = pl
                        .get("arguments")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_owned();
                    Ok(ParsedCodexEvent::FunctionCall {
                        session_id: resolved_session_id,
                        cwd: resolved_cwd,
                        call_id,
                        name,
                        arguments,
                        timestamp: top_ts,
                    })
                }
                Some("function_call_output") => {
                    let raw_call_id = pl
                        .get("call_id")
                        .and_then(Value::as_str)
                        .filter(|s| !s.trim().is_empty());
                    let id = pl
                        .get("id")
                        .and_then(Value::as_str)
                        .filter(|s| !s.trim().is_empty())
                        .map_or_else(
                            || match raw_call_id {
                                Some(cid) => format!("out-{cid}-off-{line_offset}"),
                                None => format!("out-off-{line_offset}"),
                            },
                            str::to_owned,
                        );
                    let call_id = raw_call_id
                        .map_or_else(|| format!("call-off-{line_offset}"), str::to_owned);
                    let output = pl
                        .get("output")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_owned();
                    let exit_code = extract_exit_code(&output);
                    Ok(ParsedCodexEvent::FunctionCallOutput {
                        session_id: resolved_session_id,
                        cwd: resolved_cwd,
                        id,
                        call_id,
                        output,
                        exit_code,
                        timestamp: top_ts,
                    })
                }
                _ => Ok(ParsedCodexEvent::Ignored),
            }
        }
        Some("turn_context") => {
            let val: Value =
                serde_json::from_slice(trimmed_json).map_err(|_| RsvuError::Storage {
                    category: "jsonl_parse",
                    detail: format!("malformed turn_context at byte offset {line_offset}"),
                })?;
            let pl = val.get("payload").and_then(Value::as_object);
            let session_id = val
                .get("session_id")
                .and_then(Value::as_str)
                .filter(|s| !s.trim().is_empty())
                .map(str::to_owned)
                .or_else(|| {
                    pl.and_then(|m| m.get("session_id"))
                        .and_then(Value::as_str)
                        .filter(|s| !s.trim().is_empty())
                        .map(str::to_owned)
                });
            let cwd = val
                .get("cwd")
                .and_then(Value::as_str)
                .filter(|s| !s.trim().is_empty())
                .map(str::to_owned)
                .or_else(|| {
                    pl.and_then(|m| m.get("cwd"))
                        .and_then(Value::as_str)
                        .filter(|s| !s.trim().is_empty())
                        .map(str::to_owned)
                });
            if session_id.is_none() && cwd.is_none() {
                Ok(ParsedCodexEvent::Ignored)
            } else {
                Ok(ParsedCodexEvent::TurnContext { session_id, cwd })
            }
        }
        Some(_) => Ok(ParsedCodexEvent::Ignored),
        None => {
            let env: FlatEnvelope =
                serde_json::from_slice(trimmed_json).map_err(|_| RsvuError::Storage {
                    category: "jsonl_parse",
                    detail: format!("malformed flat JSONL record at byte offset {line_offset}"),
                })?;
            if env.content.is_none() && env.action.is_none() {
                return Ok(ParsedCodexEvent::Ignored);
            }
            let flat_ts = env.timestamp.as_ref().and_then(parse_timestamp_value);
            let content = env
                .content
                .as_ref()
                .map(extract_content_text)
                .unwrap_or_default();
            let inline_action = env.action.map(|a| InlineAction {
                id: a.id,
                kind: a.kind,
                rel_path: a.rel_path,
                command: a.command,
                exit_code: a.exit_code,
                reverted: a.reverted,
            });
            Ok(ParsedCodexEvent::Message {
                session_id: env.session_id.filter(|s| !s.trim().is_empty()),
                message_id: env.id.filter(|s| !s.trim().is_empty()),
                turn_seq: env.turn_seq,
                role: env.role.unwrap_or_else(|| "user".to_owned()),
                cwd: env.cwd.filter(|s| !s.trim().is_empty()),
                timestamp: flat_ts,
                content,
                inline_action,
            })
        }
    }
}

pub(crate) fn extract_action_details(
    tool_name: &str,
    raw_arguments: &str,
) -> (String, Option<String>, Option<String>) {
    let parsed = serde_json::from_str::<Value>(raw_arguments).ok();
    let obj = parsed.as_ref().and_then(Value::as_object);
    let command = obj
        .and_then(|m| m.get("cmd").or_else(|| m.get("command")))
        .and_then(Value::as_str)
        .map(str::to_owned);
    let rel_path = obj
        .and_then(|m| m.get("path").or_else(|| m.get("file_path")))
        .and_then(Value::as_str)
        .map(str::to_owned);

    let kind = if tool_name.contains("edit") || tool_name.contains("patch") || rel_path.is_some() {
        "edit".to_owned()
    } else {
        "command".to_owned()
    };
    (kind, rel_path, command)
}

pub(crate) fn remap_cwd_path(raw_cwd: &str, remap: Option<&(PathBuf, PathBuf)>) -> PathBuf {
    let path = Path::new(raw_cwd);
    if let Some((from_prefix, to_prefix)) = remap
        && let Ok(rel) = path.strip_prefix(from_prefix)
    {
        return to_prefix.join(rel);
    }
    path.to_path_buf()
}

pub(crate) fn build_compact_summary(text: &str, max_chars: usize) -> String {
    let mut out = String::new();
    for (idx, ch) in text.chars().enumerate() {
        if idx >= max_chars {
            out.push_str("...");
            break;
        }
        out.push(if ch == '\n' || ch == '\r' { ' ' } else { ch });
    }
    out
}

pub(crate) fn hash_message_fields(role: &str, turn_seq: u32, redacted: &str) -> String {
    let mut h = Sha256::new();
    h.update(role.as_bytes());
    h.update(b"\x1f");
    h.update(turn_seq.to_le_bytes());
    h.update(b"\x1f");
    h.update(redacted.as_bytes());
    hex_digest(h)
}

pub(crate) fn hex_digest(hasher: Sha256) -> String {
    const LUT: &[u8; 16] = b"0123456789abcdef";
    let digest = hasher.finalize();
    let mut out = String::with_capacity(64);
    for &b in &digest {
        out.push(char::from(LUT[usize::from(b >> 4)]));
        out.push(char::from(LUT[usize::from(b & 0x0f)]));
    }
    out
}

fn extract_content_text(val: &Value) -> String {
    match val {
        Value::String(s) => s.clone(),
        Value::Array(items) => {
            let mut joined = String::new();
            for item in items {
                if let Some(txt) = item.get("text").and_then(Value::as_str) {
                    if !joined.is_empty() {
                        joined.push('\n');
                    }
                    joined.push_str(txt);
                }
            }
            joined
        }
        _ => String::new(),
    }
}

fn extract_exit_code(output: &str) -> Option<i32> {
    let prefix = "Process exited with code ";
    let line = output.lines().next()?;
    let rest = line.strip_prefix(prefix)?;
    let num_str: String = rest
        .chars()
        .take_while(|c| c.is_ascii_digit() || *c == '-')
        .collect();
    num_str.parse::<i32>().ok()
}

fn parse_timestamp_value(v: &Value) -> Option<i64> {
    if let Some(sec) = v.as_i64() {
        return Some(sec);
    }
    let s = v.as_str()?.trim();
    parse_rfc3339_unix_seconds(s)
}

fn parse_rfc3339_unix_seconds(s: &str) -> Option<i64> {
    let b = s.as_bytes();
    if b.len() < 20 || b[4] != b'-' || b[7] != b'-' || (b[10] != b'T' && b[10] != b't') {
        return None;
    }
    let year: i64 = s.get(0..4)?.parse().ok()?;
    let month: u32 = s.get(5..7)?.parse().ok()?;
    let day: u32 = s.get(8..10)?.parse().ok()?;
    if b[13] != b':' || b[16] != b':' {
        return None;
    }
    let hour: i64 = s.get(11..13)?.parse().ok()?;
    let min: i64 = s.get(14..16)?.parse().ok()?;
    let sec: i64 = s.get(17..19)?.parse().ok()?;
    if !(1..=12).contains(&month)
        || !(1..=31).contains(&day)
        || !(0..=23).contains(&hour)
        || !(0..=59).contains(&min)
        || !(0..=60).contains(&sec)
    {
        return None;
    }

    let rest = s.get(19..)?;
    let tz_part = if let Some(after_dot) = rest.strip_prefix('.') {
        let frac_len = after_dot.bytes().take_while(u8::is_ascii_digit).count();
        after_dot.get(frac_len..)?
    } else {
        rest
    };

    let offset_secs: i64 = if tz_part == "Z" || tz_part == "z" {
        0
    } else if tz_part.len() == 6 && (tz_part.starts_with('+') || tz_part.starts_with('-')) {
        let sign = if tz_part.starts_with('+') { 1 } else { -1 };
        let tz_h: i64 = tz_part.get(1..3)?.parse().ok()?;
        let tz_m: i64 = tz_part.get(4..6)?.parse().ok()?;
        sign * (tz_h * 3600 + tz_m * 60)
    } else {
        return None;
    };

    let days = days_from_civil(year, i64::from(month), i64::from(day));
    Some(days * 86_400 + hour * 3600 + min * 60 + sec - offset_secs)
}

/// Howard Hinnant's civil-to-days algorithm (epoch 1970-01-01).
fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = y - i64::from(m <= 2);
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400);
    let doy = (153 * (m + if m > 2 { -3 } else { 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}
