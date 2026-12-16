//! Safe tool call/output extraction and bounded UTF-8 storage helpers for Codex JSONL (`DRS-222`).

use serde_json::{Map, Value};

use crate::codex_parser::ParsedCodexEvent;

/// Maximum raw UTF-8 bytes retained per ingested tool output message body (`64 KiB`).
pub(crate) const MAX_STORED_TOOL_OUTPUT_BYTES: usize = 64 * 1024;

const TRUNC_MARKER: &str = "\n[...truncated...]\n";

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

/// Bounds stored tool output to `<= max_bytes` using 50% head + 50% tail on UTF-8 char boundaries.
pub(crate) fn bound_tool_output_utf8(raw: &str, max_bytes: usize) -> String {
    if raw.len() <= max_bytes {
        return raw.to_owned();
    }
    if max_bytes <= TRUNC_MARKER.len() + 2 {
        return raw[..floor_char_boundary(raw, max_bytes)].to_owned();
    }
    let avail = max_bytes - TRUNC_MARKER.len();
    let head_budget = avail / 2;
    let tail_budget = avail - head_budget;
    let head_end = floor_char_boundary(raw, head_budget);
    let tail_start = ceil_char_boundary(raw, raw.len().saturating_sub(tail_budget));
    if head_end >= tail_start {
        return raw[..floor_char_boundary(raw, max_bytes)].to_owned();
    }
    let mut out = String::with_capacity(head_end + TRUNC_MARKER.len() + (raw.len() - tail_start));
    out.push_str(&raw[..head_end]);
    out.push_str(TRUNC_MARKER);
    out.push_str(&raw[tail_start..]);
    out
}

pub(crate) fn parse_tool_call_event(
    pl: &Map<String, Value>,
    session_id: Option<String>,
    cwd: Option<String>,
    line_offset: u64,
    timestamp: Option<i64>,
    is_custom: bool,
) -> ParsedCodexEvent {
    let call_id = pl
        .get("call_id")
        .or_else(|| pl.get("id"))
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .map_or_else(|| format!("call-off-{line_offset}"), str::to_owned);
    let name = pl
        .get("name")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .unwrap_or("tool")
        .to_owned();
    let raw_val = if is_custom {
        pl.get("input").or_else(|| pl.get("arguments"))
    } else {
        pl.get("arguments").or_else(|| pl.get("input"))
    };
    let arguments = match raw_val {
        Some(Value::String(s)) => s.clone(),
        Some(v) if !v.is_null() => serde_json::to_string(v).unwrap_or_default(),
        _ => String::new(),
    };
    ParsedCodexEvent::FunctionCall {
        session_id,
        cwd,
        call_id,
        name,
        arguments,
        timestamp,
    }
}

pub(crate) fn parse_tool_output_event(
    pl: &Map<String, Value>,
    session_id: Option<String>,
    cwd: Option<String>,
    line_offset: u64,
    timestamp: Option<i64>,
) -> ParsedCodexEvent {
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
    let call_id = raw_call_id.map_or_else(|| format!("call-off-{line_offset}"), str::to_owned);
    let (output, meta_exit) = extract_tool_output_and_exit(pl.get("output"));
    let exit_code = meta_exit.or_else(|| extract_exit_code(&output));
    ParsedCodexEvent::FunctionCallOutput {
        session_id,
        cwd,
        id,
        call_id,
        output,
        exit_code,
        timestamp,
    }
}

fn extract_tool_output_and_exit(raw: Option<&Value>) -> (String, Option<i32>) {
    match raw {
        Some(Value::String(s)) => {
            if s.trim_start().starts_with('{')
                && let Ok(Value::Object(obj)) = serde_json::from_str::<Value>(s)
                && let Some(inner_out) = obj.get("output").and_then(Value::as_str)
            {
                let meta_exit = obj
                    .get("metadata")
                    .and_then(Value::as_object)
                    .and_then(|m| m.get("exit_code"))
                    .and_then(Value::as_i64)
                    .and_then(|code| i32::try_from(code).ok());
                return (inner_out.to_owned(), meta_exit);
            }
            (s.clone(), None)
        }
        Some(Value::Array(items)) => {
            let mut joined = String::new();
            for item in items {
                // Skip non-text items such as base64 `input_image` attachments cleanly.
                if let Some(txt) = item.get("text").and_then(Value::as_str) {
                    if !joined.is_empty() {
                        joined.push('\n');
                    }
                    joined.push_str(txt);
                }
            }
            (joined, None)
        }
        _ => (String::new(), None),
    }
}

pub(crate) fn extract_action_details(
    tool_name: &str,
    raw_arguments: &str,
) -> (String, Option<String>, Option<String>) {
    if let Ok(Value::Object(obj)) = serde_json::from_str::<Value>(raw_arguments) {
        return details_from_json_map(tool_name, &obj);
    }
    if let Some(patch_path) = extract_patch_target_path(raw_arguments) {
        return ("edit".to_owned(), Some(patch_path), None);
    }
    if let Some(json_slice) = find_embedded_call_json(raw_arguments, "exec_command(")
        && let Ok(Value::Object(obj)) = serde_json::from_str::<Value>(json_slice)
    {
        return details_from_json_map(tool_name, &obj);
    }
    let kind = if tool_name.contains("edit") || tool_name.contains("patch") {
        "edit".to_owned()
    } else {
        "command".to_owned()
    };
    (kind, None, None)
}

fn details_from_json_map(
    tool_name: &str,
    obj: &Map<String, Value>,
) -> (String, Option<String>, Option<String>) {
    let command = obj
        .get("cmd")
        .or_else(|| obj.get("command"))
        .and_then(Value::as_str)
        .map(str::to_owned);
    let rel_path = obj
        .get("path")
        .or_else(|| obj.get("file_path"))
        .and_then(Value::as_str)
        .map(str::to_owned);
    let kind = if tool_name.contains("edit") || tool_name.contains("patch") || rel_path.is_some() {
        "edit".to_owned()
    } else {
        "command".to_owned()
    };
    (kind, rel_path, command)
}

fn extract_patch_target_path(raw: &str) -> Option<String> {
    for line in raw.lines() {
        let trimmed = line.trim();
        for prefix in ["*** Update File: ", "*** Add File: ", "*** Delete File: "] {
            if let Some(rest) = trimmed.strip_prefix(prefix) {
                let path = rest.trim();
                if !path.is_empty() {
                    return Some(path.to_owned());
                }
            }
        }
    }
    None
}

fn find_embedded_call_json<'a>(raw: &'a str, marker: &str) -> Option<&'a str> {
    let idx = raw.find(marker)?;
    let after = raw.get(idx + marker.len()..)?.trim_start();
    if !after.starts_with('{') {
        return None;
    }
    let mut depth = 0_usize;
    let mut in_string = false;
    let mut escaped = false;
    for (byte_i, ch) in after.char_indices() {
        if in_string {
            if escaped {
                escaped = false;
            } else if ch == '\\' {
                escaped = true;
            } else if ch == '"' {
                in_string = false;
            }
            continue;
        }
        match ch {
            '"' => in_string = true,
            '{' => depth = depth.saturating_add(1),
            '}' => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    return after.get(..=byte_i);
                }
            }
            _ => {}
        }
    }
    None
}

pub(crate) fn extract_exit_code(output: &str) -> Option<i32> {
    for line in output.lines().take(3) {
        let trimmed = line.trim();
        let lower = trimmed.to_ascii_lowercase();
        let rest_opt = if lower.starts_with("process exited with code ") {
            trimmed.get("Process exited with code ".len()..)
        } else if lower.starts_with("exit code:") {
            trimmed.get("Exit code:".len()..).map(str::trim_start)
        } else {
            None
        };
        if let Some(rest) = rest_opt {
            let num_str: String = rest
                .chars()
                .take_while(|c| c.is_ascii_digit() || *c == '-')
                .collect();
            if let Ok(code) = num_str.parse::<i32>() {
                return Some(code);
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn action_details_handle_custom_exec_wrapper_and_patch() {
        let exec_input = "// check target\ntext(await tools.exec_command({\"cmd\":\"cargo test -p core\",\"workdir\":\"/tmp/w\"}))";
        let (kind, rel, cmd) = extract_action_details("exec", exec_input);
        assert_eq!(kind, "command");
        assert_eq!(rel, None);
        assert_eq!(cmd.as_deref(), Some("cargo test -p core"));

        let patch_input = "*** Begin Patch\n*** Update File: src/lib.rs\n@@ -1 +1 @@\n-old\n+new\n*** End Patch\n";
        let (pkind, prel, pcmd) = extract_action_details("apply_patch", patch_input);
        assert_eq!(pkind, "edit");
        assert_eq!(prel.as_deref(), Some("src/lib.rs"));
        assert_eq!(pcmd, None);
    }

    proptest! {
        #[test]
        fn bound_tool_output_never_panics_and_respects_utf8_byte_cap(
            s in "(\\PC){0,256}",
            cap in 0_usize..300,
        ) {
            let bounded = bound_tool_output_utf8(&s, cap);
            prop_assert!(bounded.len() <= cap);
            prop_assert!(std::str::from_utf8(bounded.as_bytes()).is_ok());
            if s.len() <= cap {
                prop_assert_eq!(bounded, s);
            }
        }
    }
}
