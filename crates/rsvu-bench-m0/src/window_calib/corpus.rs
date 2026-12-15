//! Corpus parsing, topic extraction, and deterministic tool output truncation for calibration.

use std::path::Path;

use crate::error::BenchError;

/// Extracted event anchored to a source turn sequence.
#[derive(Clone, Debug)]
pub struct TurnItem {
    /// 1-based user turn sequence across base + appends.
    pub turn_seq: usize,
    /// Message role (`user`, `assistant`, or `tool`).
    pub role: String,
    /// Extracted normalized text.
    pub text: String,
    /// True if item is tool call / output.
    pub is_tool: bool,
    /// Raw byte size of the JSONL item.
    pub raw_bytes: usize,
}

/// Extract typed topic keys (`rule:`, `cfg:`, `sym:`, `path:`, `cmd:`, `err:`) from text.
pub fn extract_topic_keys(text: &str) -> Vec<String> {
    let prefixes = ["rule:", "cfg:", "sym:", "path:", "cmd:", "err:"];
    let mut keys = Vec::new();
    for tok in text.split(|c: char| {
        c.is_whitespace()
            || matches!(
                c,
                ',' | ';' | '(' | ')' | '（' | '）' | '"' | '\'' | '`' | '。' | '，' | '；' | '：'
            )
    }) {
        let trimmed = tok.trim_end_matches('.');
        if prefixes.iter().any(|p| trimmed.starts_with(p)) && !keys.iter().any(|k| k == trimmed) {
            keys.push(trimmed.to_owned());
        }
    }
    keys
}

/// Deterministic head(50%) + tail(50%) truncation preserving first error/exit line when `limit` is set.
pub fn truncate_tool_output(raw: &str, limit: Option<usize>) -> String {
    let Some(cap) = limit else {
        return raw.to_owned();
    };
    if raw.len() <= cap || cap < 256 {
        let safe = floor_char_boundary(raw, cap);
        return raw.get(..safe).unwrap_or(raw).to_owned();
    }
    let summary = raw
        .lines()
        .find(|l| {
            let low = l.to_ascii_lowercase();
            low.contains("error") || low.contains("failed") || low.contains("exited with code")
        })
        .unwrap_or("");
    let reserve = summary.len().min(cap / 5);
    let body_cap = cap.saturating_sub(reserve + 32);
    let half = body_cap / 2;
    let head = floor_char_boundary(raw, half);
    let tail_start = ceil_char_boundary(raw, raw.len().saturating_sub(half));
    format!(
        "{}\n...[truncated]...\n{}\n{}",
        &raw[..head],
        summary,
        &raw[tail_start..]
    )
}

fn floor_char_boundary(s: &str, mut idx: usize) -> usize {
    idx = idx.min(s.len());
    while idx > 0 && !s.is_char_boundary(idx) {
        idx -= 1;
    }
    idx
}

fn ceil_char_boundary(s: &str, mut idx: usize) -> usize {
    idx = idx.min(s.len());
    while idx < s.len() && !s.is_char_boundary(idx) {
        idx += 1;
    }
    idx
}

/// Load ordered `TurnItem` stream from a Codex rollout JSONL file starting after `init_turn`.
pub fn load_turn_items(
    path: &Path,
    init_turn: usize,
) -> Result<(Vec<TurnItem>, usize), BenchError> {
    let raw = std::fs::read_to_string(path).map_err(|e| BenchError::Io {
        path: path.display().to_string(),
        source: e,
    })?;
    let mut items = Vec::new();
    let mut turn = init_turn;
    for (idx, line) in raw.lines().enumerate() {
        if line.trim().is_empty() {
            continue;
        }
        let val: serde_json::Value =
            serde_json::from_str(line).map_err(|e| BenchError::JsonParse {
                path: path.display().to_string(),
                line: idx + 1,
                source: e,
            })?;
        if val.get("type").and_then(|v| v.as_str()) != Some("response_item") {
            continue;
        }
        let Some(pl) = val.get("payload") else {
            continue;
        };
        match pl.get("type").and_then(|v| v.as_str()) {
            Some("message") => {
                let role = pl.get("role").and_then(|v| v.as_str()).unwrap_or("");
                if role == "user" {
                    turn += 1;
                }
                let mut text = String::new();
                if let Some(arr) = pl.get("content").and_then(|v| v.as_array()) {
                    for c in arr {
                        if let Some(t) = c.get("text").and_then(|v| v.as_str()) {
                            text.push_str(t);
                        }
                    }
                }
                items.push(TurnItem {
                    turn_seq: turn,
                    role: role.to_owned(),
                    text,
                    is_tool: false,
                    raw_bytes: line.len(),
                });
            }
            Some("function_call") => {
                let name = pl.get("name").and_then(|v| v.as_str()).unwrap_or("");
                let args = pl.get("arguments").and_then(|v| v.as_str()).unwrap_or("");
                items.push(TurnItem {
                    turn_seq: turn,
                    role: "tool".to_owned(),
                    text: format!("{name} {args}"),
                    is_tool: true,
                    raw_bytes: line.len(),
                });
            }
            Some("function_call_output") => {
                let out = pl.get("output").and_then(|v| v.as_str()).unwrap_or("");
                items.push(TurnItem {
                    turn_seq: turn,
                    role: "tool".to_owned(),
                    text: out.to_owned(),
                    is_tool: true,
                    raw_bytes: line.len(),
                });
            }
            _ => {}
        }
    }
    Ok((items, turn))
}
