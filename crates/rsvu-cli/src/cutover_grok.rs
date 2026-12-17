//! Grok Build (`~/.grok` / `GROK_HOME`) inspection and lossless cutover rendering.

use serde_json::{Map, Value, json};
use std::path::Path;

use rsvu_core::RsvuError;

use crate::cutover_grok_toml::{inspect_grok_toml_mcp_and_status, transform_grok_toml_to_rsvu};
use crate::cutover_hooks::{
    build_hook_command, count_nested_hooks, encode_json_pretty, extract_optional_object,
    json_nested_event_has_rsvu, parse_json_doc, parse_optional_json_map, read_optional_utf8,
    transform_nested_hooks,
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
        let (l, r, status_hits) = inspect_grok_toml_mcp_and_status(&toml_txt);
        legacy_mcp += l;
        rsvu_mcp += r;
        legacy_hook += status_hits;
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
