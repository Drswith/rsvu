//! `DRS-210` prompt-hook enforcement (`rsvu_prompt_hook_active`), sequential four-client
//! rollout isolation, and SHA-256 verified rollback.
#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use serde_json::{Value, json};

fn rsvu_bin() -> &'static str {
    env!("CARGO_BIN_EXE_rsvu")
}

fn run_ok(args: &[&str]) -> Result<Value, Box<dyn std::error::Error>> {
    let out = Command::new(rsvu_bin()).args(args).output()?;
    assert!(
        out.status.success(),
        "rsvu {args:?} failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    Ok(serde_json::from_slice(&out.stdout)?)
}

fn run_fail(args: &[&str]) -> Result<std::process::Output, Box<dyn std::error::Error>> {
    let out = Command::new(rsvu_bin()).args(args).output()?;
    assert!(!out.status.success(), "expected failure for rsvu {args:?}");
    Ok(out)
}

fn snap(dir: &Path, rels: &[&str]) -> Result<BTreeMap<String, Vec<u8>>, std::io::Error> {
    let mut m = BTreeMap::new();
    for rel in rels {
        let p = dir.join(rel);
        if p.exists() {
            m.insert((*rel).to_owned(), fs::read(p)?);
        }
    }
    Ok(m)
}

#[test]
fn sequential_rollout_enforces_prompt_hook_and_preserves_untouched_clients()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let base = tmp.path();
    let (leg_cfg, leg_data, leg_idx, rsvu_dir) = (
        base.join("lc"),
        base.join("ld"),
        base.join("li"),
        base.join("rsvu"),
    );
    for d in [&leg_cfg, &leg_data, &leg_idx, &rsvu_dir] {
        fs::create_dir_all(d)?;
    }
    fs::write(leg_cfg.join("config.toml"), "exclude_projects = []\n")?;
    let db = rsvu_dir.join("rsvu.db");
    let rt = rsvu_dir.join("rt");
    fs::create_dir_all(&rt)?;
    let (db_s, rt_s, lc_s, ld_s, li_s) = (
        db.to_string_lossy().into_owned(),
        rt.to_string_lossy().into_owned(),
        leg_cfg.to_string_lossy().into_owned(),
        leg_data.to_string_lossy().into_owned(),
        leg_idx.to_string_lossy().into_owned(),
    );
    run_ok(&["init-db", "--db", &db_s])?;
    run_ok(&[
        "migrate-legacy-policy",
        "--db",
        &db_s,
        "--legacy-config-dir",
        &lc_s,
        "--legacy-index-dir",
        &li_s,
    ])?;

    // Missing UserPromptSubmit with only SessionStart + MCP must fail check-single-hook --expect-mode rsvu.
    let half = base.join("half_codex");
    fs::create_dir_all(&half)?;
    fs::write(
        half.join("config.toml"),
        format!(
            "[mcp_servers.rsvu]\ncommand = \"{}\"\nargs = [\"mcp-stdio\"]\n",
            rsvu_bin()
        ),
    )?;
    fs::write(half.join("hooks.json"), json!({"hooks":{"SessionStart":[{"hooks":[{"type":"command","command":format!("'{}' hook-codex --event SessionStart", rsvu_bin())}]}]}}).to_string())?;
    let half_fail = run_fail(&[
        "cutover",
        "check-single-hook",
        "--client",
        "codex",
        "--client-dir",
        &half.to_string_lossy(),
        "--expect-mode",
        "rsvu",
    ])?;
    assert_eq!(
        serde_json::from_slice::<Value>(&half_fail.stdout)?["rsvu_prompt_hook_active"].as_bool(),
        Some(false)
    );

    let dirs: BTreeMap<&str, (PathBuf, Vec<&str>)> = BTreeMap::from([
        (
            "codex",
            (base.join("c_codex"), vec!["config.toml", "hooks.json"]),
        ),
        (
            "cursor",
            (base.join("c_cursor"), vec!["mcp.json", "hooks.json"]),
        ),
        (
            "claude-code",
            (base.join("c_claude"), vec!["settings.json"]),
        ),
        (
            "opencode",
            (
                base.join("c_opencode"),
                vec!["opencode.json", "plugins/deja.js"],
            ),
        ),
    ]);
    for (d, _) in dirs.values() {
        fs::create_dir_all(d)?;
    }
    fs::create_dir_all(dirs["opencode"].0.join("plugins"))?;
    fs::write(
        dirs["codex"].0.join("config.toml"),
        "[mcp_servers.deja]\ncommand = \"/Users/example/.config/deja/bin/deja-hook\"\nargs = [\"mcp\"]\n",
    )?;
    fs::write(dirs["codex"].0.join("hooks.json"), json!({"hooks":{"UserPromptSubmit":[{"hooks":[{"type":"command","command":"/Users/example/.config/deja/bin/deja-hook hook-prompt"}]}]}}).to_string())?;
    fs::write(
        dirs["cursor"].0.join("mcp.json"),
        json!({"mcpServers":{"deja":{"command":"/Users/example/.local/bin/deja","args":["mcp"]}}})
            .to_string(),
    )?;
    fs::write(dirs["cursor"].0.join("hooks.json"), json!({"version":1,"hooks":{"beforeSubmitPrompt":[{"command":"/Users/example/.config/deja/bin/deja-hook hook-prompt"}]}}).to_string())?;
    fs::write(dirs["claude-code"].0.join("settings.json"), json!({"hooks":{"UserPromptSubmit":[{"hooks":[{"type":"command","command":"/Users/example/.config/deja/bin/deja-hook hook-prompt"}]}]}}).to_string())?;
    fs::write(
        dirs["opencode"].0.join("opencode.json"),
        json!({"mcp":{"deja":{"type":"local","command":["/Users/example/.local/bin/deja","mcp"]}}})
            .to_string(),
    )?;
    fs::write(
        dirs["opencode"].0.join("plugins/deja.js"),
        "// legacy plugin\n",
    )?;

    let mut orig = BTreeMap::new();
    for (k, (d, r)) in &dirs {
        orig.insert(*k, snap(d, r)?);
    }
    let order = ["codex", "cursor", "claude-code", "opencode"];
    for (idx, client) in order.iter().enumerate() {
        let dir_s = dirs[*client].0.to_string_lossy().into_owned();
        let bak_s = base.join("bak").join(client).to_string_lossy().into_owned();
        run_ok(&[
            "cutover",
            "backup",
            "--client",
            client,
            "--client-dir",
            &dir_s,
            "--backup-dir",
            &bak_s,
        ])?;
        run_ok(&[
            "cutover",
            "apply",
            "--client",
            client,
            "--client-dir",
            &dir_s,
            "--backup-dir",
            &bak_s,
            "--db",
            &db_s,
            "--runtime-dir",
            &rt_s,
            "--rsvu-bin",
            rsvu_bin(),
            "--legacy-config-dir",
            &lc_s,
            "--legacy-data-dir",
            &ld_s,
            "--legacy-index-dir",
            &li_s,
        ])?;
        let chk = run_ok(&[
            "cutover",
            "check-single-hook",
            "--client",
            client,
            "--client-dir",
            &dir_s,
            "--expect-mode",
            "rsvu",
        ])?;
        assert_eq!(chk["rsvu_prompt_hook_active"].as_bool(), Some(true));
        for untouched in &order[idx + 1..] {
            assert_eq!(
                snap(&dirs[*untouched].0, &dirs[*untouched].1)?,
                orig[*untouched]
            );
        }
    }
    for client in order {
        let (d, r) = &dirs[client];
        let dir_s = d.to_string_lossy().into_owned();
        let bak_s = base.join("bak").join(client).to_string_lossy().into_owned();
        run_ok(&[
            "cutover",
            "rollback",
            "--client",
            client,
            "--client-dir",
            &dir_s,
            "--backup-dir",
            &bak_s,
        ])?;
        assert_eq!(snap(d, r)?, orig[client]);
    }

    // Fail-closed: malformed non-array UserPromptSubmit must reject apply BEFORE mutating files.
    let cc_bad_dir = base.join("cc_malformed");
    let cc_bak_bad = base.join("bak_malformed");
    fs::create_dir_all(&cc_bad_dir)?;
    let malformed_settings = serde_json::to_string_pretty(&json!({
        "hooks": {
            "UserPromptSubmit": "not-an-array",
            "SessionStart": [{"hooks": [{"type": "command", "command": "/usr/local/bin/deja hook-prompt"}]}]
        }
    }))?;
    fs::write(cc_bad_dir.join("settings.json"), &malformed_settings)?;
    run_ok(&[
        "cutover",
        "backup",
        "--client",
        "claude-code",
        "--client-dir",
        &cc_bad_dir.to_string_lossy(),
        "--backup-dir",
        &cc_bak_bad.to_string_lossy(),
    ])?;
    let fail_apply = Command::new(rsvu_bin())
        .args([
            "cutover",
            "apply",
            "--client",
            "claude-code",
            "--client-dir",
            &cc_bad_dir.to_string_lossy(),
            "--backup-dir",
            &cc_bak_bad.to_string_lossy(),
            "--db",
            &db_s,
            "--runtime-dir",
            &rt_s,
            "--rsvu-bin",
            rsvu_bin(),
            "--legacy-config-dir",
            &lc_s,
            "--legacy-data-dir",
            &ld_s,
            "--legacy-index-dir",
            &li_s,
        ])
        .output()?;
    assert!(!fail_apply.status.success());
    assert_eq!(
        fs::read_to_string(cc_bad_dir.join("settings.json"))?,
        malformed_settings
    );

    // Fail-closed: inactive subcommand or --event SessionStart inside UserPromptSubmit must fail check-single-hook.
    for bad_cmd in [
        format!(
            "'{}' hook-claude --runtime-dir '{}' --event SessionStart",
            rsvu_bin(),
            rt_s
        ),
        format!("'{}' hook-claude --event=PreToolUse", rsvu_bin()),
        format!("'{}' hook-cursor --event UserPromptSubmit", rsvu_bin()),
        format!(
            "/bin/sh -c \"'{}' hook-claude --event SessionStart\"",
            rsvu_bin()
        ),
    ] {
        let cc_inactive = base.join("cc_inactive");
        fs::create_dir_all(&cc_inactive)?;
        fs::write(
            cc_inactive.join("settings.json"),
            serde_json::to_string_pretty(&json!({
                "hooks": {
                    "UserPromptSubmit": [{"hooks": [{"type": "command", "command": bad_cmd}]}]
                }
            }))?,
        )?;
        let chk_bad = run_ok(&[
            "cutover",
            "check-single-hook",
            "--client",
            "claude-code",
            "--client-dir",
            &cc_inactive.to_string_lossy(),
        ])?;
        assert_eq!(chk_bad["rsvu_prompt_hook_active"].as_bool(), Some(false));
        let expect_fail = Command::new(rsvu_bin())
            .args([
                "cutover",
                "check-single-hook",
                "--client",
                "claude-code",
                "--client-dir",
                &cc_inactive.to_string_lossy(),
                "--expect-mode",
                "rsvu",
            ])
            .output()?;
        assert!(!expect_fail.status.success());
    }
    Ok(())
}
