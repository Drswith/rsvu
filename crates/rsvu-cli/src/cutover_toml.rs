//! Lossless section-preserving TOML parser and rewriter for Codex `config.toml` (`DRS-209`).

/// Counts legacy `deja` and `rsvu` MCP server blocks/assignments in Codex `config.toml`.
#[must_use]
pub(crate) fn inspect_codex_toml_mcp(content: &str) -> (usize, usize) {
    let mut legacy_count = 0_usize;
    let mut rsvu_count = 0_usize;
    let mut current_section: Option<Vec<String>> = None;

    for raw_line in content.lines() {
        let code = strip_toml_comment(raw_line).trim();
        if code.is_empty() {
            continue;
        }
        if let Some(hdr) = parse_section_header(code) {
            let segs = parse_header_segments(&hdr);
            if segments_match(&segs, &["mcp_servers", "deja"]) {
                legacy_count += 1;
            } else if segments_match(&segs, &["mcp_servers", "rsvu"]) {
                rsvu_count += 1;
            }
            current_section = Some(segs);
            continue;
        }
        if let Some(key) = parse_assignment_key(code) {
            let key_segs = parse_header_segments(&key);
            if current_section
                .as_deref()
                .is_some_and(|s| s == ["mcp_servers"])
            {
                if segments_match(&key_segs, &["deja"]) {
                    legacy_count += 1;
                } else if segments_match(&key_segs, &["rsvu"]) {
                    rsvu_count += 1;
                }
            } else if current_section.is_none() {
                if segments_match(&key_segs, &["mcp_servers", "deja"]) {
                    legacy_count += 1;
                } else if segments_match(&key_segs, &["mcp_servers", "rsvu"]) {
                    rsvu_count += 1;
                }
            }
        }
    }

    (legacy_count, rsvu_count)
}

/// Rewrites Codex `config.toml`, removing all `mcp_servers.deja*` / prior `mcp_servers.rsvu*`
/// definitions while preserving every unrelated comment, table, and key verbatim, and appends
/// `[mcp_servers.rsvu]`.
#[must_use]
pub(crate) fn transform_codex_toml_to_rsvu(
    content: &str,
    rsvu_bin: &str,
    args: &[String],
) -> String {
    let mut out_lines: Vec<String> = Vec::new();
    let mut current_section: Option<Vec<String>> = None;
    let mut skip_section = false;
    let mut skip_value_balance: i32 = 0;

    for raw_line in content.lines() {
        if skip_value_balance > 0 {
            skip_value_balance += brace_bracket_delta(strip_toml_comment(raw_line));
            continue;
        }

        let code = strip_toml_comment(raw_line).trim();
        if !code.is_empty()
            && let Some(hdr) = parse_section_header(code)
        {
            let segs = parse_header_segments(&hdr);
            skip_section = segments_match(&segs, &["mcp_servers", "deja"])
                || segments_match(&segs, &["mcp_servers", "rsvu"]);
            current_section = Some(segs);
            if skip_section {
                continue;
            }
        }

        if skip_section {
            continue;
        }

        if let Some((key, rhs)) = split_assignment(code) {
            let key_segs = parse_header_segments(&key);
            let is_managed = match current_section.as_deref() {
                Some([s]) if s == "mcp_servers" => {
                    segments_match(&key_segs, &["deja"]) || segments_match(&key_segs, &["rsvu"])
                }
                None => {
                    segments_match(&key_segs, &["mcp_servers", "deja"])
                        || segments_match(&key_segs, &["mcp_servers", "rsvu"])
                }
                _ => false,
            };
            if is_managed {
                let delta = brace_bracket_delta(rhs);
                if delta > 0 {
                    skip_value_balance = delta;
                }
                continue;
            }
        }

        out_lines.push(raw_line.to_owned());
    }

    while out_lines.last().is_some_and(|l| l.trim().is_empty()) {
        out_lines.pop();
    }

    if !out_lines.is_empty() {
        out_lines.push(String::new());
    }
    out_lines.push("[mcp_servers.rsvu]".to_owned());
    out_lines.push(format!("command = {}", toml_quote_string(rsvu_bin)));
    let quoted_args: Vec<String> = args.iter().map(|a| toml_quote_string(a)).collect();
    out_lines.push(format!("args = [{}]", quoted_args.join(", ")));

    let mut result = out_lines.join("\n");
    result.push('\n');
    result
}

pub(crate) fn segments_match(segs: &[String], prefix: &[&str]) -> bool {
    segs.len() >= prefix.len()
        && segs
            .iter()
            .zip(prefix.iter())
            .all(|(a, b)| a.as_str() == *b)
}

pub(crate) fn parse_header_segments(raw: &str) -> Vec<String> {
    let mut parts = Vec::new();
    for seg in split_dotted_segments(raw) {
        let trimmed = seg.trim();
        let unquoted = if (trimmed.starts_with('"') && trimmed.ends_with('"') && trimmed.len() >= 2)
            || (trimmed.starts_with('\'') && trimmed.ends_with('\'') && trimmed.len() >= 2)
        {
            &trimmed[1..trimmed.len() - 1]
        } else {
            trimmed
        };
        parts.push(unquoted.to_owned());
    }
    parts
}

fn split_dotted_segments(s: &str) -> Vec<&str> {
    let mut out = Vec::new();
    let mut start = 0_usize;
    let mut in_single = false;
    let mut in_double = false;
    let mut escaped = false;
    for (idx, ch) in s.char_indices() {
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
        } else if ch == '.' {
            out.push(&s[start..idx]);
            start = idx + 1;
        }
    }
    out.push(&s[start..]);
    out
}

pub(crate) fn parse_section_header(code: &str) -> Option<String> {
    if !code.starts_with('[') || !code.ends_with(']') {
        return None;
    }
    let inner = code.trim_start_matches('[').trim_end_matches(']').trim();
    if inner.is_empty() {
        return None;
    }
    Some(inner.to_owned())
}

fn parse_assignment_key(code: &str) -> Option<String> {
    split_assignment(code).map(|(k, _)| k)
}

pub(crate) fn split_assignment(code: &str) -> Option<(String, &str)> {
    let mut in_single = false;
    let mut in_double = false;
    let mut escaped = false;
    for (idx, ch) in code.char_indices() {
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
        } else if ch == '=' {
            let lhs = code[..idx].trim();
            if lhs.is_empty() {
                return None;
            }
            let rhs = code[idx + 1..].trim();
            return Some((lhs.to_owned(), rhs));
        }
    }
    None
}

pub(crate) fn strip_toml_comment(line: &str) -> &str {
    let mut in_single = false;
    let mut in_double = false;
    let mut escaped = false;
    for (idx, ch) in line.char_indices() {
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
        } else if ch == '#' {
            return &line[..idx];
        }
    }
    line
}

pub(crate) fn brace_bracket_delta(code: &str) -> i32 {
    let mut delta = 0_i32;
    let mut in_single = false;
    let mut in_double = false;
    let mut escaped = false;
    for ch in code.chars() {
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
            delta += 1;
        } else if ch == '}' || ch == ']' {
            delta -= 1;
        }
    }
    delta
}

fn toml_quote_string(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len() + 2);
    out.push('"');
    for ch in raw.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

pub(crate) fn split_shell_tokens(cmd: &str) -> Vec<String> {
    let mut tokens = Vec::new();
    let mut cur = String::new();
    let mut in_single = false;
    let mut in_double = false;
    let mut escaped = false;
    for ch in cmd.chars() {
        if escaped {
            cur.push(ch);
            escaped = false;
            continue;
        }
        if in_single {
            if ch == '\'' {
                in_single = false;
            } else {
                cur.push(ch);
            }
            continue;
        }
        if in_double {
            if ch == '\\' {
                escaped = true;
            } else if ch == '"' {
                in_double = false;
            } else {
                cur.push(ch);
            }
            continue;
        }
        match ch {
            '\\' => escaped = true,
            '\'' => in_single = true,
            '"' => in_double = true,
            c if c.is_whitespace() => {
                if !cur.is_empty() {
                    tokens.push(std::mem::take(&mut cur));
                }
            }
            c => cur.push(c),
        }
    }
    if !cur.is_empty() {
        tokens.push(cur);
    }
    tokens
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn codex_toml_preserves_other_sections_and_removes_deja_subtables() {
        let input = r#"model = "gpt-5"

[mcp_servers.other]
command = "/usr/local/bin/other"
args = ["--stdio"]

[mcp_servers.deja]
command = "/Users/example/.config/deja/bin/deja-hook"
args = ["mcp"]

[mcp_servers.deja.tools.deja]
approval_mode = "approve"

[features]
codex_hooks = true
"#;
        let (leg, rsv) = inspect_codex_toml_mcp(input);
        assert_eq!(leg, 2);
        assert_eq!(rsv, 0);

        let args = vec![
            "mcp-stdio".to_owned(),
            "--host".to_owned(),
            "codex".to_owned(),
        ];
        let out = transform_codex_toml_to_rsvu(input, "/usr/local/bin/rsvu", &args);
        assert!(out.contains("[mcp_servers.other]"));
        assert!(out.contains("codex_hooks = true"));
        assert!(!out.contains("mcp_servers.deja"));
        assert!(out.contains("[mcp_servers.rsvu]"));

        let (leg2, rsv2) = inspect_codex_toml_mcp(&out);
        assert_eq!(leg2, 0);
        assert_eq!(rsv2, 1);

        // Idempotent second pass.
        let out2 = transform_codex_toml_to_rsvu(&out, "/usr/local/bin/rsvu", &args);
        assert_eq!(out, out2);

        // Quoted dotted server name `[mcp_servers."deja.other"]` must NEVER be removed.
        let quoted = concat!(
            "[mcp_servers.\"deja.other\"]\n",
            "command = \"/usr/bin/true\"\n\n",
            "[mcp_servers.deja]\n",
            "command = \"/usr/bin/deja\"\n",
        );
        assert_eq!(inspect_codex_toml_mcp(quoted), (1, 0));
        let q_out = transform_codex_toml_to_rsvu(quoted, "/usr/local/bin/rsvu", &args);
        assert!(q_out.contains("[mcp_servers.\"deja.other\"]"));
        assert!(!q_out.contains("[mcp_servers.deja]"));
    }
}
