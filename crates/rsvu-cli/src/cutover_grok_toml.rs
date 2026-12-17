//! Lossless Grok Build `config.toml` status-line inspection and rewriting.

use crate::cutover_toml::{
    brace_bracket_delta, inspect_codex_toml_mcp, parse_header_segments, parse_section_header,
    split_assignment, strip_toml_comment, transform_codex_toml_to_rsvu,
};
use crate::cutover_transform::is_legacy_deja_command;

pub(crate) fn inspect_grok_toml_mcp_and_status(content: &str) -> (usize, usize, usize) {
    let (legacy_mcp, rsvu_mcp) = inspect_codex_toml_mcp(content);
    let legacy_status = inspect_grok_toml_status_line(content);
    (legacy_mcp, rsvu_mcp, legacy_status)
}

#[must_use]
pub(crate) fn inspect_grok_toml_status_line(content: &str) -> usize {
    scan_grok_toml_status_line(content).0.min(1)
}

#[must_use]
pub(crate) fn transform_grok_toml_to_rsvu(
    content: &str,
    rsvu_bin: &str,
    mcp_args: &[String],
) -> String {
    let (_, stripped) = scan_grok_toml_status_line(content);
    transform_codex_toml_to_rsvu(&stripped, rsvu_bin, mcp_args)
}

fn scan_grok_toml_status_line(content: &str) -> (usize, String) {
    let mut legacy_hits = 0_usize;
    let mut out_lines: Vec<String> = Vec::new();
    let mut current_section: Option<Vec<String>> = None;
    let mut in_status_line_section = false;
    let mut status_line_buf: Vec<String> = Vec::new();
    let mut status_line_is_deja = false;
    let mut pending_inline_buf: Vec<String> = Vec::new();
    let mut pending_inline_code: Vec<String> = Vec::new();
    let mut pending_inline_balance: i32 = 0;

    let flush_section = |out: &mut Vec<String>, buf: &mut Vec<String>, is_deja: bool| -> usize {
        if is_deja {
            buf.clear();
            1
        } else {
            out.append(buf);
            0
        }
    };

    for raw_line in content.lines() {
        let code = strip_toml_comment(raw_line).trim();
        if pending_inline_balance > 0 {
            pending_inline_buf.push(raw_line.to_owned());
            pending_inline_code.push(code.to_owned());
            pending_inline_balance += brace_bracket_delta(code);
            if pending_inline_balance <= 0 {
                let joined = pending_inline_code.join(" ");
                if inline_table_has_legacy_deja_command(&joined) {
                    legacy_hits += 1;
                    pending_inline_buf.clear();
                } else {
                    out_lines.append(&mut pending_inline_buf);
                }
                pending_inline_code.clear();
            }
            continue;
        }
        if !code.is_empty()
            && let Some(hdr) = parse_section_header(code)
        {
            if in_status_line_section {
                legacy_hits +=
                    flush_section(&mut out_lines, &mut status_line_buf, status_line_is_deja);
            }
            let segs = parse_header_segments(&hdr);
            in_status_line_section = segs.len() == 2 && segs[0] == "ui" && segs[1] == "status_line";
            status_line_is_deja = false;
            current_section = Some(segs);
            if in_status_line_section {
                status_line_buf.push(raw_line.to_owned());
                continue;
            }
        }

        if in_status_line_section {
            if let Some((key, rhs)) = split_assignment(code) {
                let key_segs = parse_header_segments(&key);
                if key_segs == ["command"]
                    && toml_unquote_string(rhs).is_some_and(|cmd| is_legacy_deja_command(&cmd))
                {
                    status_line_is_deja = true;
                }
            }
            status_line_buf.push(raw_line.to_owned());
            continue;
        }

        if let Some((key, rhs)) = split_assignment(code) {
            let key_segs = parse_header_segments(&key);
            if is_status_line_command_key(current_section.as_deref(), &key_segs)
                && toml_unquote_string(rhs).is_some_and(|cmd| is_legacy_deja_command(&cmd))
            {
                legacy_hits += 1;
                continue;
            }
            if is_status_line_table_key(current_section.as_deref(), &key_segs)
                && rhs.trim_start().starts_with('{')
            {
                let delta = brace_bracket_delta(rhs);
                if delta > 0 {
                    pending_inline_buf.push(raw_line.to_owned());
                    pending_inline_code.push(rhs.to_owned());
                    pending_inline_balance = delta;
                    continue;
                }
                if inline_table_has_legacy_deja_command(rhs) {
                    legacy_hits += 1;
                    continue;
                }
            }
        }

        out_lines.push(raw_line.to_owned());
    }

    if pending_inline_balance > 0 {
        let joined = pending_inline_code.join(" ");
        if inline_table_has_legacy_deja_command(&joined) {
            legacy_hits += 1;
        } else {
            out_lines.append(&mut pending_inline_buf);
        }
    }
    if in_status_line_section {
        legacy_hits += flush_section(&mut out_lines, &mut status_line_buf, status_line_is_deja);
    }

    let rendered = if out_lines.is_empty() {
        String::new()
    } else {
        let mut s = out_lines.join("\n");
        s.push('\n');
        s
    };
    (legacy_hits, rendered)
}

fn is_status_line_command_key(current_section: Option<&[String]>, key_segs: &[String]) -> bool {
    match current_section {
        Some([a, b]) if a == "ui" && b == "status_line" => key_segs == ["command"],
        Some([a]) if a == "ui" => key_segs == ["status_line", "command"],
        None => key_segs == ["ui", "status_line", "command"],
        _ => false,
    }
}

fn is_status_line_table_key(current_section: Option<&[String]>, key_segs: &[String]) -> bool {
    match current_section {
        Some([a]) if a == "ui" => key_segs == ["status_line"],
        None => key_segs == ["ui", "status_line"],
        _ => false,
    }
}

fn inline_table_has_legacy_deja_command(rhs: &str) -> bool {
    let trimmed = rhs.trim();
    let Some(rest) = trimmed.strip_prefix('{') else {
        return false;
    };
    let inner = rest.strip_suffix('}').unwrap_or(rest);
    for part in split_inline_table_entries(inner) {
        if let Some((key, val)) = split_assignment(part.trim())
            && parse_header_segments(&key) == ["command"]
            && toml_unquote_string(val).is_some_and(|cmd| is_legacy_deja_command(&cmd))
        {
            return true;
        }
    }
    false
}

fn split_inline_table_entries(inner: &str) -> Vec<&str> {
    let mut out = Vec::new();
    let mut start = 0_usize;
    let mut depth = 0_i32;
    let mut in_single = false;
    let mut in_double = false;
    let mut escaped = false;
    for (idx, ch) in inner.char_indices() {
        if in_double {
            if escaped {
                escaped = false;
            } else if ch == '\\' {
                escaped = true;
            } else if ch == '"' {
                in_double = false;
            }
        } else if in_single {
            if ch == '\'' {
                in_single = false;
            }
        } else if ch == '"' {
            in_double = true;
        } else if ch == '\'' {
            in_single = true;
        } else if ch == '{' || ch == '[' {
            depth += 1;
        } else if ch == '}' || ch == ']' {
            depth -= 1;
        } else if ch == ',' && depth == 0 {
            out.push(&inner[start..idx]);
            start = idx + 1;
        }
    }
    out.push(&inner[start..]);
    out
}

fn toml_unquote_string(rhs: &str) -> Option<String> {
    let trimmed = rhs.trim();
    if trimmed.starts_with('"') && trimmed.ends_with('"') && trimmed.len() >= 2 {
        return serde_json::from_str::<String>(trimmed).ok();
    }
    if trimmed.starts_with('\'') && trimmed.ends_with('\'') && trimmed.len() >= 2 {
        return Some(trimmed[1..trimmed.len() - 1].to_owned());
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn grok_toml_strips_deja_statusline_and_preserves_custom_statusline() {
        let legacy = "[mcp_servers.deja]\ncommand = \"/Users/x/.config/deja/bin/deja-hook\"\nargs = [\"mcp\"]\n\n[ui.status_line]\ntype = \"command\"\ncommand = \"/Users/x/.config/deja/bin/deja-hook statusline\"\n";
        assert_eq!(inspect_grok_toml_status_line(legacy), 1);
        let rewritten = transform_grok_toml_to_rsvu(legacy, "/opt/rsvu", &["mcp-stdio".to_owned()]);
        assert!(!rewritten.contains("statusline"));
        assert!(!rewritten.contains("deja"));
        assert!(rewritten.contains("[mcp_servers.rsvu]"));

        let custom =
            "[ui.status_line]\ntype = \"command\"\ncommand = \"/usr/local/bin/my-status\"\n";
        assert_eq!(inspect_grok_toml_status_line(custom), 0);
        let kept = transform_grok_toml_to_rsvu(custom, "/opt/rsvu", &["mcp-stdio".to_owned()]);
        assert!(kept.contains("/usr/local/bin/my-status"));
        assert!(kept.contains("[mcp_servers.rsvu]"));

        let inline_legacy = "[ui]\nstatus_line = { type = \"command\", command = \"/usr/local/bin/deja-hook statusline\" }\n";
        assert_eq!(inspect_grok_toml_status_line(inline_legacy), 1);
        let inline_rewritten =
            transform_grok_toml_to_rsvu(inline_legacy, "/opt/rsvu", &["mcp-stdio".to_owned()]);
        assert!(!inline_rewritten.contains("deja-hook"));
        assert!(!inline_rewritten.contains("status_line"));

        let root_inline = "ui.status_line = { type = \"command\", command = \"/usr/local/bin/deja-hook statusline\" }\n";
        assert_eq!(inspect_grok_toml_status_line(root_inline), 1);
        assert!(!transform_grok_toml_to_rsvu(root_inline, "/opt/rsvu", &[]).contains("deja-hook"));

        let inline_custom =
            "[ui]\nstatus_line = { type = \"command\", command = \"/usr/local/bin/my-status\" }\n";
        assert_eq!(inspect_grok_toml_status_line(inline_custom), 0);
        assert!(
            transform_grok_toml_to_rsvu(inline_custom, "/opt/rsvu", &[])
                .contains("/usr/local/bin/my-status")
        );
    }
}
