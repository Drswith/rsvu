//! Grok Build (`~/.grok` / `GROK_HOME`) inspection and lossless cutover rendering.

use serde_json::{Map, Value, json};
use std::path::Path;

use rsvu_core::RsvuError;

use crate::cutover_hooks::{
    build_hook_command, count_nested_hooks, encode_json_pretty, extract_optional_object,
    json_nested_event_has_rsvu, parse_json_doc, parse_optional_json_map, read_optional_utf8,
    transform_nested_hooks,
};
use crate::cutover_toml::{
    brace_bracket_delta, inspect_codex_toml_mcp, parse_header_segments, parse_section_header,
    split_assignment, strip_toml_comment, transform_codex_toml_to_rsvu,
};
use crate::cutover_transform::{CutoverTargetConfig, is_legacy_deja_command, is_rsvu_command};

const GROK_PRE_TOOL_MATCHER: &str =
    "Bash|Read|Edit|Write|MultiEdit|NotebookEdit|Task|Agent|ExitPlanMode";

pub(crate) fn inspect_grok_client<R, E>(
    read_rel: &mut R,
    exists_rel: &mut E,
) -> Result<(usize, usize, usize, usize, bool), RsvuError>
where
    R: FnMut(&str) -> Result<Option<String>, RsvuError>,
    E: FnMut(&str) -> bool,
{
    let mut legacy_mcp = 0_usize;
    let mut legacy_hook = 0_usize;
    let mut rsvu_mcp = 0_usize;
    let mut rsvu_hook = 0_usize;
    let mut prompt_hook_present = false;

    if let Some(toml_txt) = read_rel("config.toml")? {
        let (l, r) = inspect_codex_toml_mcp(&toml_txt);
        legacy_mcp += l;
        rsvu_mcp += r;
        legacy_hook += inspect_grok_toml_status_line(&toml_txt);
    }
    if let Some(settings_txt) = read_rel("user-settings.json")? {
        let val = parse_json_doc("user-settings.json", &settings_txt)?;
        let (l, r) = count_grok_user_settings_mcp(&val);
        legacy_mcp += l;
        rsvu_mcp += r;
    }
    if exists_rel("hooks/deja.json") {
        let mut deja_hooks = 0_usize;
        if let Some(deja_txt) = read_rel("hooks/deja.json")? {
            let val = parse_json_doc("hooks/deja.json", &deja_txt)?;
            let (l, r) = count_nested_hooks(&val);
            deja_hooks = l;
            rsvu_hook += r;
        }
        legacy_hook += deja_hooks.max(1);
    }
    if let Some(rsvu_txt) = read_rel("hooks/rsvu.json")? {
        let val = parse_json_doc("hooks/rsvu.json", &rsvu_txt)?;
        let (l, r) = count_nested_hooks(&val);
        legacy_hook += l;
        rsvu_hook += r;
        prompt_hook_present = json_nested_event_has_rsvu(
            &val,
            "UserPromptSubmit",
            "hook-grok",
            &["UserPromptSubmit", "userPromptSubmit"],
        );
    }

    Ok((
        legacy_mcp,
        legacy_hook,
        rsvu_mcp,
        rsvu_hook,
        prompt_hook_present,
    ))
}

pub(crate) fn render_grok_cutover(
    client_dir: &Path,
    target: &CutoverTargetConfig,
    bin_str: &str,
    mcp_args: &[String],
) -> Result<Vec<(&'static str, Option<String>)>, RsvuError> {
    let old_toml = read_optional_utf8(&client_dir.join("config.toml"))?.unwrap_or_default();
    let new_toml = transform_grok_toml_to_rsvu(&old_toml, bin_str, mcp_args);

    let old_user_settings = read_optional_utf8(&client_dir.join("user-settings.json"))?;
    let new_user_settings =
        transform_grok_user_settings_mcp(old_user_settings.as_deref(), bin_str, mcp_args)?;

    let old_rsvu_hooks = read_optional_utf8(&client_dir.join("hooks/rsvu.json"))?;
    let new_rsvu_hooks = render_grok_hooks_json(old_rsvu_hooks.as_deref(), target)?;

    Ok(vec![
        ("config.toml", Some(new_toml)),
        ("user-settings.json", Some(new_user_settings)),
        ("hooks/deja.json", None),
        ("hooks/rsvu.json", Some(new_rsvu_hooks)),
    ])
}

#[must_use]
pub(crate) fn inspect_grok_toml_status_line(content: &str) -> usize {
    let mut current_section: Option<Vec<String>> = None;
    for raw_line in content.lines() {
        let code = strip_toml_comment(raw_line).trim();
        if code.is_empty() {
            continue;
        }
        if let Some(hdr) = parse_section_header(code) {
            current_section = Some(parse_header_segments(&hdr));
            continue;
        }
        if let Some((key, rhs)) = split_assignment(code) {
            let key_segs = parse_header_segments(&key);
            if is_status_line_command_key(current_section.as_deref(), &key_segs)
                && toml_unquote_string(rhs).is_some_and(|cmd| is_legacy_deja_command(&cmd))
            {
                return 1;
            }
        }
    }
    0
}

#[must_use]
pub(crate) fn transform_grok_toml_to_rsvu(
    content: &str,
    rsvu_bin: &str,
    mcp_args: &[String],
) -> String {
    let stripped = strip_legacy_deja_status_line(content);
    transform_codex_toml_to_rsvu(&stripped, rsvu_bin, mcp_args)
}

fn strip_legacy_deja_status_line(content: &str) -> String {
    let mut out_lines: Vec<String> = Vec::new();
    let mut current_section: Option<Vec<String>> = None;
    let mut in_status_line_section = false;
    let mut status_line_buf: Vec<String> = Vec::new();
    let mut status_line_is_deja = false;
    let mut skip_value_balance: i32 = 0;

    let flush_status_line = |out: &mut Vec<String>, buf: &mut Vec<String>, is_deja: bool| {
        if !is_deja {
            out.append(buf);
        } else {
            buf.clear();
        }
    };

    for raw_line in content.lines() {
        if skip_value_balance > 0 {
            skip_value_balance += brace_bracket_delta(strip_toml_comment(raw_line));
            continue;
        }
        let code = strip_toml_comment(raw_line).trim();
        if !code.is_empty()
            && let Some(hdr) = parse_section_header(code)
        {
            if in_status_line_section {
                flush_status_line(&mut out_lines, &mut status_line_buf, status_line_is_deja);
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
                let delta = brace_bracket_delta(rhs);
                if delta > 0 {
                    skip_value_balance = delta;
                }
                continue;
            }
        }

        out_lines.push(raw_line.to_owned());
    }

    if in_status_line_section {
        flush_status_line(&mut out_lines, &mut status_line_buf, status_line_is_deja);
    }

    if out_lines.is_empty() {
        String::new()
    } else {
        let mut s = out_lines.join("\n");
        s.push('\n');
        s
    }
}

fn is_status_line_command_key(current_section: Option<&[String]>, key_segs: &[String]) -> bool {
    match current_section {
        Some([a, b]) if a == "ui" && b == "status_line" => key_segs == ["command"],
        Some([a]) if a == "ui" => key_segs == ["status_line", "command"],
        None => key_segs == ["ui", "status_line", "command"],
        _ => false,
    }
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

pub(crate) fn count_grok_user_settings_mcp(val: &Value) -> (usize, usize) {
    let Some(servers) = val
        .get("mcp")
        .and_then(|m| m.get("servers"))
        .and_then(Value::as_array)
    else {
        return (0, 0);
    };
    let mut legacy = 0_usize;
    let mut rsvu = 0_usize;
    for entry in servers {
        if let Some(enabled) = entry.get("enabled").and_then(Value::as_bool)
            && !enabled
        {
            continue;
        }
        let id_str = entry.get("id").and_then(Value::as_str);
        let label_str = entry.get("label").and_then(Value::as_str);
        let cmd_str = entry.get("command").and_then(Value::as_str);
        let cmd_is_rsvu = cmd_str.is_some_and(is_rsvu_command);
        let cmd_is_legacy = cmd_str.is_some_and(is_legacy_deja_command);
        if id_str == Some("rsvu") || label_str == Some("rsvu") || cmd_is_rsvu {
            rsvu += 1;
        } else if id_str == Some("deja") || label_str == Some("deja") || cmd_is_legacy {
            legacy += 1;
        }
    }
    (legacy, rsvu)
}

pub(crate) fn transform_grok_user_settings_mcp(
    raw: Option<&str>,
    rsvu_bin: &str,
    mcp_args: &[String],
) -> Result<String, RsvuError> {
    let mut root = parse_optional_json_map(raw, "user-settings.json")?;
    let mut mcp_obj = extract_optional_object(&mut root, "mcp")?;
    let existing_servers = match mcp_obj.remove("servers") {
        Some(Value::Array(arr)) => arr,
        Some(_) => {
            return Err(RsvuError::InvalidDomainValue {
                field: "servers",
                reason: "'mcp.servers' field must be a JSON array".to_owned(),
            });
        }
        None => Vec::new(),
    };

    let mut kept_servers: Vec<Value> = existing_servers
        .into_iter()
        .filter(|entry| !is_managed_grok_server_entry(entry))
        .collect();
    kept_servers.push(json!({
        "args": mcp_args,
        "command": rsvu_bin,
        "enabled": true,
        "id": "rsvu",
        "label": "rsvu",
        "transport": "stdio",
    }));

    mcp_obj.insert("servers".to_owned(), Value::Array(kept_servers));
    root.insert("mcp".to_owned(), Value::Object(mcp_obj));
    encode_json_pretty(&Value::Object(root))
}

fn is_managed_grok_server_entry(entry: &Value) -> bool {
    let id_str = entry.get("id").and_then(Value::as_str);
    let label_str = entry.get("label").and_then(Value::as_str);
    let cmd_str = entry.get("command").and_then(Value::as_str);
    matches!(id_str, Some("deja" | "rsvu"))
        || matches!(label_str, Some("deja" | "rsvu"))
        || cmd_str.is_some_and(is_legacy_deja_command)
        || cmd_str.is_some_and(is_rsvu_command)
}

pub(crate) fn render_grok_hooks_json(
    existing_rsvu: Option<&str>,
    target: &CutoverTargetConfig,
) -> Result<String, RsvuError> {
    let with_prompt =
        transform_nested_hooks(existing_rsvu, target, "hook-grok", "UserPromptSubmit")?;
    let mut val = parse_json_doc("hooks/rsvu.json", &with_prompt)?;
    if !json_nested_event_has_rsvu(
        &val,
        "PreToolUse",
        "hook-grok",
        &["PreToolUse", "preToolUse"],
    ) {
        let root_obj = val
            .as_object_mut()
            .ok_or_else(|| RsvuError::InvalidDomainValue {
                field: "hooks/rsvu.json",
                reason: "root must be a JSON object".to_owned(),
            })?;
        let hooks_val = root_obj
            .entry("hooks".to_owned())
            .or_insert_with(|| Value::Object(Map::new()));
        let hooks_obj = hooks_val
            .as_object_mut()
            .ok_or_else(|| RsvuError::InvalidDomainValue {
                field: "hooks",
                reason: "'hooks' must be a JSON object".to_owned(),
            })?;
        let pre_val = hooks_obj
            .entry("PreToolUse".to_owned())
            .or_insert_with(|| Value::Array(Vec::new()));
        let pre_arr = pre_val
            .as_array_mut()
            .ok_or_else(|| RsvuError::InvalidDomainValue {
                field: "PreToolUse",
                reason: "'PreToolUse' must be a JSON array".to_owned(),
            })?;
        pre_arr.push(json!({
            "matcher": GROK_PRE_TOOL_MATCHER,
            "hooks": [{
                "type": "command",
                "command": build_hook_command(target, "hook-grok", "PreToolUse"),
                "timeout": 5,
            }],
        }));
    }
    encode_json_pretty(&val)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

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
    }

    #[test]
    fn grok_user_settings_preserves_other_servers_and_is_idempotent()
    -> Result<(), Box<dyn std::error::Error>> {
        let raw = serde_json::to_string_pretty(&json!({
            "theme": "dark",
            "mcp": {
                "timeoutMs": 5000,
                "servers": [
                    { "id": "keep-me", "command": "/usr/local/bin/keep", "enabled": true },
                    { "id": "deja", "label": "deja", "command": "/Users/x/.local/bin/deja", "args": ["mcp"], "enabled": true, "transport": "stdio" }
                ]
            }
        }))?;
        let once =
            transform_grok_user_settings_mcp(Some(&raw), "/opt/rsvu", &["mcp-stdio".to_owned()])?;
        let twice =
            transform_grok_user_settings_mcp(Some(&once), "/opt/rsvu", &["mcp-stdio".to_owned()])?;
        assert_eq!(once, twice);
        let val: Value = serde_json::from_str(&once)?;
        assert_eq!(val["theme"], "dark");
        assert_eq!(val["mcp"]["timeoutMs"], 5000);
        let servers = val["mcp"]["servers"].as_array().ok_or("servers")?;
        assert_eq!(servers.len(), 2);
        assert_eq!(servers[0]["id"], "keep-me");
        assert_eq!(servers[1]["id"], "rsvu");
        assert_eq!(count_grok_user_settings_mcp(&val), (0, 1));
        Ok(())
    }

    #[test]
    fn grok_hooks_json_contains_prompt_and_pretooluse_and_is_idempotent()
    -> Result<(), Box<dyn std::error::Error>> {
        let target = CutoverTargetConfig {
            rsvu_bin: PathBuf::from("/opt/rsvu"),
            runtime_dir: PathBuf::from("/tmp/rt"),
            db_path: PathBuf::from("/tmp/rsvu.db"),
            project_cwd: None,
            discovery_home: None,
            source_overrides: Vec::new(),
        };
        let once = render_grok_hooks_json(None, &target)?;
        let twice = render_grok_hooks_json(Some(&once), &target)?;
        assert_eq!(once, twice);
        let val: Value = serde_json::from_str(&once)?;
        assert!(json_nested_event_has_rsvu(
            &val,
            "UserPromptSubmit",
            "hook-grok",
            &["UserPromptSubmit"]
        ));
        assert!(json_nested_event_has_rsvu(
            &val,
            "PreToolUse",
            "hook-grok",
            &["PreToolUse"]
        ));
        Ok(())
    }
}
