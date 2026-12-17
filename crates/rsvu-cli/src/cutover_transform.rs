//! Client-specific configuration inspectors and lossless transformers (`DRS-209`).

use serde::Serialize;
use serde_json::{Value, json};
use std::fs;
use std::path::{Path, PathBuf};

use rsvu_core::RsvuError;

use crate::cutover_hooks::{
    count_flat_cursor_hooks, count_nested_hooks, encode_json_pretty, extract_optional_object,
    json_flat_event_has_rsvu, json_nested_event_has_rsvu, parse_json_doc, parse_optional_json_map,
    read_optional_utf8, transform_flat_cursor_hooks, transform_nested_hooks,
};
use crate::cutover_toml::{
    inspect_codex_toml_mcp, split_shell_tokens, transform_codex_toml_to_rsvu,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ClientKind {
    Codex,
    Cursor,
    ClaudeCode,
    Opencode,
    Grok,
}

impl ClientKind {
    pub(crate) fn parse(raw: &str) -> Result<Self, RsvuError> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "codex" => Ok(Self::Codex),
            "cursor" => Ok(Self::Cursor),
            "claude" | "claude-code" => Ok(Self::ClaudeCode),
            "opencode" => Ok(Self::Opencode),
            "grok" | "grok-build" => Ok(Self::Grok),
            other => Err(RsvuError::InvalidDomainValue {
                field: "--client",
                reason: format!(
                    "unknown client '{other}', expected codex|cursor|claude-code|opencode|grok"
                ),
            }),
        }
    }

    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Codex => "codex",
            Self::Cursor => "cursor",
            Self::ClaudeCode => "claude-code",
            Self::Opencode => "opencode",
            Self::Grok => "grok",
        }
    }

    pub(crate) const fn all() -> [Self; 5] {
        [
            Self::Codex,
            Self::Cursor,
            Self::ClaudeCode,
            Self::Opencode,
            Self::Grok,
        ]
    }

    pub(crate) const fn isolation_role(self) -> &'static str {
        match self {
            Self::Codex => "rsvu_client_codex",
            Self::Cursor => "rsvu_client_cursor",
            Self::ClaudeCode => "rsvu_client_claude_code",
            Self::Opencode => "rsvu_client_opencode",
            Self::Grok => "rsvu_client_grok",
        }
    }

    pub(crate) fn managed_relative_files(self) -> &'static [&'static str] {
        match self {
            Self::Codex => &["config.toml", "hooks.json"],
            Self::Cursor => &["mcp.json", "hooks.json"],
            Self::ClaudeCode => &["settings.json"],
            Self::Opencode => &["opencode.json", "plugins/deja.js"],
            Self::Grok => &[
                "config.toml",
                "user-settings.json",
                "hooks/deja.json",
                "hooks/rsvu.json",
            ],
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct CutoverTargetConfig {
    pub rsvu_bin: PathBuf,
    pub runtime_dir: PathBuf,
    pub db_path: PathBuf,
    pub project_cwd: Option<PathBuf>,
    pub discovery_home: Option<PathBuf>,
    pub source_overrides: Vec<(&'static str, PathBuf)>,
}

#[derive(Debug, Clone, Serialize)]
pub(crate) struct SingleHookAudit {
    pub client: String,
    pub legacy_mcp_entries: usize,
    pub legacy_hook_entries: usize,
    pub rsvu_mcp_entries: usize,
    pub rsvu_hook_entries: usize,
    pub legacy_active: bool,
    pub rsvu_active: bool,
    pub rsvu_prompt_hook_active: bool,
    pub dual_active: bool,
}

pub(crate) fn inspect_client_dir(
    client: ClientKind,
    client_dir: &Path,
) -> Result<SingleHookAudit, RsvuError> {
    inspect_client_with_reader(
        client,
        |rel| read_optional_utf8(&client_dir.join(rel)),
        |rel| fs::symlink_metadata(client_dir.join(rel)).is_ok(),
    )
}

pub(crate) fn inspect_rendered_cutover(
    client: ClientKind,
    client_dir: &Path,
    updates: &[(&'static str, Option<String>)],
) -> Result<SingleHookAudit, RsvuError> {
    let staged = |rel: &str| -> Option<&Option<String>> {
        updates
            .iter()
            .rev()
            .find(|(k, _)| *k == rel)
            .map(|(_, v)| v)
    };
    inspect_client_with_reader(
        client,
        |rel| match staged(rel) {
            Some(Some(content)) => Ok(Some(content.clone())),
            Some(None) => Ok(None),
            None => read_optional_utf8(&client_dir.join(rel)),
        },
        |rel| match staged(rel) {
            Some(Some(_)) => true,
            Some(None) => false,
            None => fs::symlink_metadata(client_dir.join(rel)).is_ok(),
        },
    )
}

fn inspect_client_with_reader<R, E>(
    client: ClientKind,
    mut read_rel: R,
    mut exists_rel: E,
) -> Result<SingleHookAudit, RsvuError>
where
    R: FnMut(&str) -> Result<Option<String>, RsvuError>,
    E: FnMut(&str) -> bool,
{
    let mut legacy_mcp = 0_usize;
    let mut legacy_hook = 0_usize;
    let mut rsvu_mcp = 0_usize;
    let mut rsvu_hook = 0_usize;
    let mut prompt_hook_present = false;

    match client {
        ClientKind::Codex => {
            if let Some(toml_txt) = read_rel("config.toml")? {
                let (l, r) = inspect_codex_toml_mcp(&toml_txt);
                legacy_mcp += l;
                rsvu_mcp += r;
            }
            if let Some(hooks_txt) = read_rel("hooks.json")? {
                let val = parse_json_doc("hooks.json", &hooks_txt)?;
                let (l, r) = count_nested_hooks(&val);
                legacy_hook += l;
                rsvu_hook += r;
                prompt_hook_present = json_nested_event_has_rsvu(
                    &val,
                    "UserPromptSubmit",
                    "hook-codex",
                    &["UserPromptSubmit", "userPromptSubmit"],
                );
            }
        }
        ClientKind::Cursor => {
            if let Some(mcp_txt) = read_rel("mcp.json")? {
                let val = parse_json_doc("mcp.json", &mcp_txt)?;
                let (l, r) = count_object_mcp_servers(&val, "mcpServers");
                legacy_mcp += l;
                rsvu_mcp += r;
            }
            if let Some(hooks_txt) = read_rel("hooks.json")? {
                let val = parse_json_doc("hooks.json", &hooks_txt)?;
                let (l, r) = count_flat_cursor_hooks(&val);
                legacy_hook += l;
                rsvu_hook += r;
                prompt_hook_present = json_flat_event_has_rsvu(
                    &val,
                    "beforeSubmitPrompt",
                    "hook-cursor",
                    &["beforeSubmitPrompt"],
                );
            }
        }
        ClientKind::ClaudeCode => {
            if let Some(settings_txt) = read_rel("settings.json")? {
                let val = parse_json_doc("settings.json", &settings_txt)?;
                let (l, r) = count_nested_hooks(&val);
                legacy_hook += l;
                rsvu_hook += r;
                prompt_hook_present = json_nested_event_has_rsvu(
                    &val,
                    "UserPromptSubmit",
                    "hook-claude",
                    &["UserPromptSubmit", "userPromptSubmit"],
                );
                let (lm, rm) = count_object_mcp_servers(&val, "mcpServers");
                legacy_mcp += lm;
                rsvu_mcp += rm;
            }
        }
        ClientKind::Opencode => {
            if let Some(oc_txt) = read_rel("opencode.json")? {
                let val = parse_json_doc("opencode.json", &oc_txt)?;
                let (l, r) = count_object_mcp_servers(&val, "mcp");
                legacy_mcp += l;
                rsvu_mcp += r;
            }
            if exists_rel("plugins/deja.js") {
                legacy_hook += 1;
            }
            prompt_hook_present = rsvu_mcp > 0;
        }
        ClientKind::Grok => {
            let (lm, lh, rm, rh, prompt_ok) =
                crate::cutover_grok::inspect_grok_client(&mut read_rel, &mut exists_rel)?;
            legacy_mcp += lm;
            legacy_hook += lh;
            rsvu_mcp += rm;
            rsvu_hook += rh;
            prompt_hook_present = prompt_ok;
        }
    }

    let legacy_active = legacy_mcp + legacy_hook > 0;
    let rsvu_active = rsvu_mcp + rsvu_hook > 0;
    let rsvu_prompt_hook_active = match client {
        ClientKind::Codex | ClientKind::Cursor | ClientKind::Grok => {
            prompt_hook_present && rsvu_mcp > 0
        }
        ClientKind::ClaudeCode | ClientKind::Opencode => prompt_hook_present,
    };
    Ok(SingleHookAudit {
        client: client.as_str().to_owned(),
        legacy_mcp_entries: legacy_mcp,
        legacy_hook_entries: legacy_hook,
        rsvu_mcp_entries: rsvu_mcp,
        rsvu_hook_entries: rsvu_hook,
        legacy_active,
        rsvu_active,
        rsvu_prompt_hook_active,
        dual_active: legacy_active && rsvu_active,
    })
}

pub(crate) fn render_client_cutover(
    client: ClientKind,
    client_dir: &Path,
    target: &CutoverTargetConfig,
) -> Result<Vec<(&'static str, Option<String>)>, RsvuError> {
    let bin_str = target.rsvu_bin.to_string_lossy().into_owned();
    let mcp_args = build_mcp_args(target, client.as_str());

    match client {
        ClientKind::Codex => {
            let old_toml = read_optional_utf8(&client_dir.join("config.toml"))?.unwrap_or_default();
            let new_toml = transform_codex_toml_to_rsvu(&old_toml, &bin_str, &mcp_args);
            let old_hooks = read_optional_utf8(&client_dir.join("hooks.json"))?;
            let new_hooks = transform_nested_hooks(
                old_hooks.as_deref(),
                target,
                "hook-codex",
                "UserPromptSubmit",
            )?;
            Ok(vec![
                ("config.toml", Some(new_toml)),
                ("hooks.json", Some(new_hooks)),
            ])
        }
        ClientKind::Cursor => {
            let old_mcp = read_optional_utf8(&client_dir.join("mcp.json"))?;
            let new_mcp = transform_json_mcp_object(
                old_mcp.as_deref(),
                "mcpServers",
                json!({
                    "command": bin_str,
                    "args": mcp_args,
                }),
            )?;
            let old_hooks = read_optional_utf8(&client_dir.join("hooks.json"))?;
            let new_hooks = transform_flat_cursor_hooks(old_hooks.as_deref(), target)?;
            Ok(vec![
                ("mcp.json", Some(new_mcp)),
                ("hooks.json", Some(new_hooks)),
            ])
        }
        ClientKind::ClaudeCode => {
            let old_settings = read_optional_utf8(&client_dir.join("settings.json"))?;
            let hooks_rewritten = transform_nested_hooks(
                old_settings.as_deref(),
                target,
                "hook-claude",
                "UserPromptSubmit",
            )?;
            let new_settings =
                rewrite_optional_mcp_servers_deja(&hooks_rewritten, &bin_str, &mcp_args)?;
            Ok(vec![("settings.json", Some(new_settings))])
        }
        ClientKind::Opencode => {
            let mut full_cmd = Vec::with_capacity(1 + mcp_args.len());
            full_cmd.push(bin_str);
            full_cmd.extend(mcp_args);
            let old_oc = read_optional_utf8(&client_dir.join("opencode.json"))?;
            let new_oc = transform_json_mcp_object(
                old_oc.as_deref(),
                "mcp",
                json!({
                    "type": "local",
                    "command": full_cmd,
                }),
            )?;
            Ok(vec![
                ("opencode.json", Some(new_oc)),
                ("plugins/deja.js", None),
            ])
        }
        ClientKind::Grok => {
            crate::cutover_grok::render_grok_cutover(client_dir, target, &bin_str, &mcp_args)
        }
    }
}

fn build_mcp_args(target: &CutoverTargetConfig, host: &str) -> Vec<String> {
    let mut args = vec![
        "mcp-stdio".to_owned(),
        "--host".to_owned(),
        host.to_owned(),
        "--runtime-dir".to_owned(),
        target.runtime_dir.to_string_lossy().into_owned(),
        "--spawn-db".to_owned(),
        target.db_path.to_string_lossy().into_owned(),
        "--require-migrated-policy".to_owned(),
        "--auto-discover-sources".to_owned(),
        "--session-auto".to_owned(),
    ];
    if let Some(ref home) = target.discovery_home {
        args.push("--home-dir".to_owned());
        args.push(home.to_string_lossy().into_owned());
    }
    for (flag, path) in &target.source_overrides {
        args.push((*flag).to_owned());
        args.push(path.to_string_lossy().into_owned());
    }
    if let Some(ref cwd) = target.project_cwd {
        args.push("--cwd".to_owned());
        args.push(cwd.to_string_lossy().into_owned());
    } else {
        args.push("--cwd-from-host-process".to_owned());
    }
    args
}

fn transform_json_mcp_object(
    raw: Option<&str>,
    section_key: &'static str,
    rsvu_entry: Value,
) -> Result<String, RsvuError> {
    let mut root = parse_optional_json_map(raw, section_key)?;
    let mut servers = extract_optional_object(&mut root, section_key)?;
    servers.remove("deja");
    servers.insert("rsvu".to_owned(), rsvu_entry);
    root.insert(section_key.to_owned(), Value::Object(servers));
    encode_json_pretty(&Value::Object(root))
}

fn rewrite_optional_mcp_servers_deja(
    raw_settings: &str,
    rsvu_bin: &str,
    mcp_args: &[String],
) -> Result<String, RsvuError> {
    let mut root = parse_optional_json_map(Some(raw_settings), "settings.json")?;
    let Some(Value::Object(mut servers)) = root.remove("mcpServers") else {
        return Ok(raw_settings.to_owned());
    };
    let had_deja = servers.remove("deja").is_some();
    if !had_deja {
        root.insert("mcpServers".to_owned(), Value::Object(servers));
        return encode_json_pretty(&Value::Object(root));
    }
    servers.insert(
        "rsvu".to_owned(),
        json!({
            "command": rsvu_bin,
            "args": mcp_args,
        }),
    );
    root.insert("mcpServers".to_owned(), Value::Object(servers));
    encode_json_pretty(&Value::Object(root))
}

fn count_object_mcp_servers(val: &Value, key: &str) -> (usize, usize) {
    let Some(obj) = val.get(key).and_then(Value::as_object) else {
        return (0, 0);
    };
    let mut legacy = 0_usize;
    let mut rsvu = 0_usize;
    for (name, cfg) in obj {
        if let Some(enabled) = cfg.get("enabled").and_then(Value::as_bool)
            && !enabled
        {
            continue;
        }
        let cmd_is_rsvu = mcp_entry_uses_bin(cfg, is_rsvu_command);
        let cmd_is_legacy = mcp_entry_uses_bin(cfg, is_legacy_deja_command);
        if name == "deja" || cmd_is_legacy {
            legacy += 1;
        } else if name == "rsvu" || cmd_is_rsvu {
            rsvu += 1;
        }
    }
    (legacy, rsvu)
}

fn mcp_entry_uses_bin(cfg: &Value, pred: fn(&str) -> bool) -> bool {
    match cfg.get("command") {
        Some(Value::String(s)) => pred(s),
        Some(Value::Array(arr)) => arr.first().and_then(Value::as_str).is_some_and(pred),
        _ => false,
    }
}

pub(crate) fn is_legacy_deja_command(cmd: &str) -> bool {
    if is_rsvu_command(cmd) {
        return false;
    }
    command_tokens_match_bin(cmd, &["deja", "deja-hook"])
}

pub(crate) fn is_rsvu_command(cmd: &str) -> bool {
    command_tokens_match_bin(cmd, &["rsvu"])
}

fn command_tokens_match_bin(cmd: &str, targets: &[&str]) -> bool {
    command_tokens_match_bin_depth(cmd, targets, 0)
}

fn command_tokens_match_bin_depth(cmd: &str, targets: &[&str], depth: usize) -> bool {
    if depth > 4 {
        return false;
    }
    for tok in split_shell_tokens(cmd) {
        let cleaned = tok.trim_matches(|c| c == '"' || c == '\'');
        for seg in cleaned.split([';', '|', '&']) {
            let trimmed = seg.trim();
            if trimmed.is_empty() {
                continue;
            }
            if trimmed.chars().any(char::is_whitespace)
                && command_tokens_match_bin_depth(trimmed, targets, depth + 1)
            {
                return true;
            }
            if let Some(base) = Path::new(trimmed).file_name().and_then(|s| s.to_str())
                && targets.contains(&base)
            {
                return true;
            }
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wrapped_bash_deja_hook_detected_while_unrelated_hooks_preserved() {
        let wrapped = r#"/bin/bash -o pipefail -c '/Users/example/.config/deja/bin/deja-hook hook-prompt | /usr/bin/jq -c '"'"'if .systemMessage then . else . end'"'"''"#;
        assert!(is_legacy_deja_command(wrapped));
        assert!(!is_rsvu_command(wrapped));

        let thirdparty = r#": thirdparty-agent-hook-form=2; if [ -n "${THIRDPARTY_PANE_KEY-}" ]; then /bin/sh "${HOME-}/.thirdparty/agent-hooks/codex-hook.sh"; fi"#;
        assert!(!is_legacy_deja_command(thirdparty));
        assert!(!is_rsvu_command(thirdparty));
    }
}
