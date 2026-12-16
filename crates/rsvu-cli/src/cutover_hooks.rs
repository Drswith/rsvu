//! Hook JSON audit and rewrite helpers for Codex, Claude Code, and Cursor (`DRS-209`).

use serde_json::{Map, Value, json};
use std::path::Path;
use std::{fs, io};

use rsvu_core::RsvuError;

use crate::cutover_transform::{CutoverTargetConfig, is_legacy_deja_command, is_rsvu_command};

pub(crate) fn build_hook_command(
    target: &CutoverTargetConfig,
    subcmd: &str,
    event: &str,
) -> String {
    let bin = shell_single_quote(&target.rsvu_bin.to_string_lossy());
    let rt = shell_single_quote(&target.runtime_dir.to_string_lossy());
    let ev = shell_single_quote(event);
    format!("{bin} {subcmd} --runtime-dir {rt} --event {ev}")
}

pub(crate) fn transform_nested_hooks(
    raw: Option<&str>,
    target: &CutoverTargetConfig,
    hook_subcmd: &str,
    default_event: &str,
) -> Result<String, RsvuError> {
    let mut root = parse_optional_json_map(raw, "hooks_json")?;
    let mut hooks_map = extract_optional_object(&mut root, "hooks")?;

    for (event_name, val) in &mut hooks_map {
        let Some(groups) = val.as_array_mut() else {
            continue;
        };
        let mut injected_for_event = false;
        let mut rewritten_groups = Vec::with_capacity(groups.len());
        for mut group in groups.drain(..) {
            let Some(group_obj) = group.as_object_mut() else {
                rewritten_groups.push(group);
                continue;
            };
            let Some(inner_arr) = group_obj.get_mut("hooks").and_then(Value::as_array_mut) else {
                rewritten_groups.push(group);
                continue;
            };
            let mut kept_entries = Vec::with_capacity(inner_arr.len());
            for mut entry in inner_arr.drain(..) {
                let cmd_opt = entry
                    .get("command")
                    .and_then(Value::as_str)
                    .map(str::to_owned);
                if let Some(cmd) = cmd_opt
                    && (is_legacy_deja_command(&cmd) || is_rsvu_command(&cmd))
                {
                    if !injected_for_event {
                        if let Some(obj) = entry.as_object_mut() {
                            obj.insert(
                                "command".to_owned(),
                                Value::String(build_hook_command(target, hook_subcmd, event_name)),
                            );
                        }
                        kept_entries.push(entry);
                        injected_for_event = true;
                    }
                    continue;
                }
                kept_entries.push(entry);
            }
            if !kept_entries.is_empty() {
                *inner_arr = kept_entries;
                rewritten_groups.push(group);
            }
        }
        *groups = rewritten_groups;
    }

    if !event_nested_has_rsvu(&hooks_map, default_event) {
        let arr = hooks_map
            .entry(default_event.to_owned())
            .or_insert_with(|| Value::Array(Vec::new()));
        if let Some(list) = arr.as_array_mut() {
            list.push(json!({
                "hooks": [{
                    "type": "command",
                    "command": build_hook_command(target, hook_subcmd, default_event),
                    "timeout": 5
                }]
            }));
        }
    }

    root.insert("hooks".to_owned(), Value::Object(hooks_map));
    encode_json_pretty(&Value::Object(root))
}

pub(crate) fn transform_flat_cursor_hooks(
    raw: Option<&str>,
    target: &CutoverTargetConfig,
) -> Result<String, RsvuError> {
    let mut root = match raw {
        Some(txt) if !txt.trim().is_empty() => parse_optional_json_map(Some(txt), "hooks.json")?,
        _ => {
            let mut map = Map::new();
            map.insert("version".to_owned(), json!(1));
            map
        }
    };
    let mut hooks_map = extract_optional_object(&mut root, "hooks")?;

    for (event_name, val) in &mut hooks_map {
        let Some(entries) = val.as_array_mut() else {
            continue;
        };
        let mut injected_for_event = false;
        let mut kept = Vec::with_capacity(entries.len());
        for mut entry in entries.drain(..) {
            let cmd_opt = entry
                .get("command")
                .and_then(Value::as_str)
                .map(str::to_owned);
            if let Some(cmd) = cmd_opt
                && (is_legacy_deja_command(&cmd) || is_rsvu_command(&cmd))
            {
                if !injected_for_event {
                    if let Some(obj) = entry.as_object_mut() {
                        obj.insert(
                            "command".to_owned(),
                            Value::String(build_hook_command(target, "hook-cursor", event_name)),
                        );
                    }
                    kept.push(entry);
                    injected_for_event = true;
                }
                continue;
            }
            kept.push(entry);
        }
        *entries = kept;
    }

    if !event_flat_has_rsvu(&hooks_map, "beforeSubmitPrompt") {
        let arr = hooks_map
            .entry("beforeSubmitPrompt".to_owned())
            .or_insert_with(|| Value::Array(Vec::new()));
        if let Some(list) = arr.as_array_mut() {
            list.push(json!({
                "command": build_hook_command(target, "hook-cursor", "beforeSubmitPrompt"),
            }));
        }
    }

    root.insert("hooks".to_owned(), Value::Object(hooks_map));
    encode_json_pretty(&Value::Object(root))
}

pub(crate) fn json_nested_event_has_rsvu(val: &Value, event_name: &str) -> bool {
    val.get("hooks")
        .and_then(Value::as_object)
        .is_some_and(|m| event_nested_has_rsvu(m, event_name))
}

pub(crate) fn json_flat_event_has_rsvu(val: &Value, event_name: &str) -> bool {
    val.get("hooks")
        .and_then(Value::as_object)
        .is_some_and(|m| event_flat_has_rsvu(m, event_name))
}

pub(crate) fn count_nested_hooks(val: &Value) -> (usize, usize) {
    let Some(hooks_obj) = val.get("hooks").and_then(Value::as_object) else {
        return (0, 0);
    };
    count_nested_hooks_map(hooks_obj)
}

fn event_nested_has_rsvu(hooks_obj: &Map<String, Value>, event_name: &str) -> bool {
    let Some(groups) = hooks_obj.get(event_name).and_then(Value::as_array) else {
        return false;
    };
    groups.iter().any(|group| {
        group
            .get("hooks")
            .and_then(Value::as_array)
            .is_some_and(|inner| {
                inner.iter().any(|item| {
                    item.get("command")
                        .and_then(Value::as_str)
                        .is_some_and(is_rsvu_command)
                })
            })
    })
}

fn event_flat_has_rsvu(hooks_obj: &Map<String, Value>, event_name: &str) -> bool {
    let Some(entries) = hooks_obj.get(event_name).and_then(Value::as_array) else {
        return false;
    };
    entries.iter().any(|item| {
        item.get("command")
            .and_then(Value::as_str)
            .is_some_and(is_rsvu_command)
    })
}

fn count_nested_hooks_map(hooks_obj: &Map<String, Value>) -> (usize, usize) {
    let mut legacy = 0_usize;
    let mut rsvu = 0_usize;
    for groups in hooks_obj.values() {
        let Some(arr) = groups.as_array() else {
            continue;
        };
        for group in arr {
            let Some(inner) = group.get("hooks").and_then(Value::as_array) else {
                continue;
            };
            for item in inner {
                if let Some(cmd) = item.get("command").and_then(Value::as_str) {
                    if is_legacy_deja_command(cmd) {
                        legacy += 1;
                    } else if is_rsvu_command(cmd) {
                        rsvu += 1;
                    }
                }
            }
        }
    }
    (legacy, rsvu)
}

pub(crate) fn count_flat_cursor_hooks(val: &Value) -> (usize, usize) {
    let Some(hooks_obj) = val.get("hooks").and_then(Value::as_object) else {
        return (0, 0);
    };
    count_flat_cursor_hooks_map(hooks_obj)
}

fn count_flat_cursor_hooks_map(hooks_obj: &Map<String, Value>) -> (usize, usize) {
    let mut legacy = 0_usize;
    let mut rsvu = 0_usize;
    for entries in hooks_obj.values() {
        let Some(arr) = entries.as_array() else {
            continue;
        };
        for item in arr {
            if let Some(cmd) = item.get("command").and_then(Value::as_str) {
                if is_legacy_deja_command(cmd) {
                    legacy += 1;
                } else if is_rsvu_command(cmd) {
                    rsvu += 1;
                }
            }
        }
    }
    (legacy, rsvu)
}

pub(crate) fn parse_optional_json_map(
    raw: Option<&str>,
    label: &'static str,
) -> Result<Map<String, Value>, RsvuError> {
    match raw {
        Some(txt) if !txt.trim().is_empty() => match parse_json_doc(label, txt)? {
            Value::Object(map) => Ok(map),
            _ => Err(RsvuError::InvalidDomainValue {
                field: label,
                reason: "root JSON config must be an object".to_owned(),
            }),
        },
        _ => Ok(Map::new()),
    }
}

pub(crate) fn extract_optional_object(
    root: &mut Map<String, Value>,
    key: &'static str,
) -> Result<Map<String, Value>, RsvuError> {
    match root.remove(key) {
        Some(Value::Object(map)) => Ok(map),
        Some(_) => Err(RsvuError::InvalidDomainValue {
            field: key,
            reason: format!("'{key}' field must be a JSON object"),
        }),
        None => Ok(Map::new()),
    }
}

pub(crate) fn read_optional_utf8(path: &Path) -> Result<Option<String>, RsvuError> {
    match fs::symlink_metadata(path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return Err(RsvuError::InvalidDomainValue {
                    field: "client_config_path",
                    reason: "refusing symlinked client configuration file".to_owned(),
                });
            }
            let bytes = fs::read(path).map_err(|e| RsvuError::Storage {
                category: "client_config_read",
                detail: e.kind().to_string(),
            })?;
            let txt = String::from_utf8(bytes).map_err(|_| RsvuError::InvalidDomainValue {
                field: "client_config_path",
                reason: "client config must be valid UTF-8".to_owned(),
            })?;
            Ok(Some(txt))
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(RsvuError::Storage {
            category: "client_config_stat",
            detail: e.kind().to_string(),
        }),
    }
}

pub(crate) fn parse_json_doc(label: &'static str, txt: &str) -> Result<Value, RsvuError> {
    serde_json::from_str(txt).map_err(|e| RsvuError::InvalidDomainValue {
        field: label,
        reason: format!("invalid JSON: {e}"),
    })
}

pub(crate) fn encode_json_pretty(val: &Value) -> Result<String, RsvuError> {
    let mut s = serde_json::to_string_pretty(val).map_err(|e| RsvuError::Storage {
        category: "json_encode",
        detail: e.to_string(),
    })?;
    s.push('\n');
    Ok(s)
}

fn shell_single_quote(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len() + 2);
    out.push('\'');
    for ch in raw.chars() {
        if ch == '\'' {
            out.push_str("'\\''");
        } else {
            out.push(ch);
        }
    }
    out.push('\'');
    out
}
