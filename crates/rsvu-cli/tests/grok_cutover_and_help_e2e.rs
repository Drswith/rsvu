//! End-to-end tests for Grok Build (`--client grok` / `grok-build`) cutover,
//! Cursor/Grok dual-brand coexistence, `GROK_HOME` resolution, and zero-side-effect
//! `--help` / `-h` interception on `rsvu`, `setup`, `doctor`, and `cutover`.

use serde_json::{Value, json};
use std::fs;
use std::path::PathBuf;
use std::process::Command;

fn rsvu_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_rsvu"))
}

fn run_json(args: &[&str], envs: &[(&str, &str)]) -> Result<Value, Box<dyn std::error::Error>> {
    let mut cmd = Command::new(rsvu_bin());
    cmd.args(args);
    for (k, v) in envs {
        cmd.env(k, v);
    }
    let out = cmd.output()?;
    assert!(
        out.status.success(),
        "rsvu {:?} failed rc={:?}\nstdout={}\nstderr={}",
        args,
        out.status.code(),
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    Ok(serde_json::from_slice(&out.stdout)?)
}

#[test]
fn help_flags_exit_zero_with_zero_filesystem_side_effects() -> Result<(), Box<dyn std::error::Error>>
{
    let tmp = tempfile::tempdir()?;
    let sandbox_home = tmp.path().join("untouched-home");
    let sentinel_dir = sandbox_home.join(".codex");
    fs::create_dir_all(&sentinel_dir)?;
    let sentinel_cfg = sentinel_dir.join("config.toml");
    let orig_bytes = b"[mcp_servers.deja]\ncommand = \"/usr/local/bin/deja\"\n";
    fs::write(&sentinel_cfg, orig_bytes)?;
    let home_s = sandbox_home.to_string_lossy().into_owned();

    let cases: &[(&[&str], &str)] = &[
        (&["--help"], "usage: rsvu"),
        (&["-h"], "usage: rsvu"),
        (&["help"], "usage: rsvu"),
        (&["setup", "--help"], "usage: rsvu setup"),
        (&["setup", "-h"], "usage: rsvu setup"),
        (
            &["setup", "--home-dir", &home_s, "--help"],
            "usage: rsvu setup",
        ),
        (&["doctor", "--help"], "usage: rsvu doctor"),
        (&["doctor", "-h"], "usage: rsvu doctor"),
        (
            &["doctor", "--home-dir", &home_s, "--help"],
            "usage: rsvu doctor",
        ),
        (&["cutover", "--help"], "usage: rsvu cutover"),
        (&["cutover", "-h"], "usage: rsvu cutover"),
        (&["cutover", "apply", "--help"], "usage: rsvu cutover"),
    ];

    for (args, expected_prefix) in cases {
        let out = Command::new(rsvu_bin()).args(*args).output()?;
        assert!(
            out.status.success(),
            "help call {:?} failed rc={:?} stderr={}",
            args,
            out.status.code(),
            String::from_utf8_lossy(&out.stderr)
        );
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert!(
            stdout.contains(expected_prefix),
            "help call {:?} missing '{expected_prefix}' in stdout={stdout}",
            args
        );
    }

    assert_eq!(fs::read(&sentinel_cfg)?, orig_bytes);
    assert!(!sandbox_home.join("Library").exists());
    assert!(!sandbox_home.join(".local").exists());
    assert!(!sandbox_home.join(".cache").exists());
    Ok(())
}

#[test]
fn grok_cutover_supports_alias_custom_statusline_and_dual_brand_coexistence()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let base = tmp.path();
    let home = base.join("dual-brand-home");
    let custom_grok = base.join("custom-grok-home");
    let cursor_dir = home.join(".cursor");
    let grok_dir = home.join(".grok");
    fs::create_dir_all(&cursor_dir)?;
    fs::create_dir_all(grok_dir.join("hooks"))?;
    fs::create_dir_all(custom_grok.join("hooks"))?;

    let orig_cursor_mcp = serde_json::to_vec_pretty(&json!({
        "mcpServers": { "deja": { "command": "/usr/local/bin/deja", "args": ["mcp"] } }
    }))?;
    let orig_cursor_hooks = serde_json::to_vec_pretty(&json!({
        "version": 1,
        "hooks": { "beforeSubmitPrompt": [{ "command": "/usr/local/bin/deja-hook hook-prompt" }] }
    }))?;
    fs::write(cursor_dir.join("mcp.json"), &orig_cursor_mcp)?;
    fs::write(cursor_dir.join("hooks.json"), &orig_cursor_hooks)?;

    // Seed custom non-deja statusline in `.grok/config.toml` so we verify preservation.
    let orig_grok_toml = concat!(
        "[mcp_servers.deja]\n",
        "command = \"/usr/local/bin/deja-hook\"\n",
        "args = [\"mcp\"]\n\n",
        "[ui.status_line]\n",
        "type = \"command\"\n",
        "command = \"/usr/local/bin/custom-statusline\"\n",
    );
    let orig_grok_settings = serde_json::to_vec_pretty(&json!({
        "mcp": {
            "servers": [
                { "id": "extra-srv", "command": "/usr/bin/true", "enabled": true },
                { "id": "deja", "label": "deja", "command": "/usr/local/bin/deja", "args": ["mcp"], "enabled": true }
            ]
        }
    }))?;
    let orig_grok_deja_hooks = serde_json::to_vec_pretty(&json!({
        "hooks": {
            "PreToolUse": [{ "matcher": "Bash", "hooks": [{ "type": "command", "command": "/usr/local/bin/deja-hook hook-tool" }] }],
            "UserPromptSubmit": [{ "hooks": [{ "type": "command", "command": "/usr/local/bin/deja-hook hook-prompt" }] }]
        }
    }))?;
    let orig_codeisland = b"{\"hooks\":{\"Stop\":[]}}\n";
    fs::write(grok_dir.join("config.toml"), orig_grok_toml)?;
    fs::write(grok_dir.join("user-settings.json"), &orig_grok_settings)?;
    fs::write(grok_dir.join("hooks/deja.json"), &orig_grok_deja_hooks)?;
    fs::write(grok_dir.join("hooks/codeisland.json"), orig_codeisland)?;

    // Initialize DB + migrated privacy policy for standalone `rsvu cutover`.
    let db_dir = base.join("rsvu-data");
    fs::create_dir_all(&db_dir)?;
    let db = db_dir.join("rsvu.db");
    let rt = base.join("rt");
    let empty_cfg = base.join("empty-cfg");
    let empty_idx = base.join("empty-idx");
    fs::create_dir_all(&rt)?;
    fs::create_dir_all(&empty_cfg)?;
    fs::create_dir_all(&empty_idx)?;
    let db_s = db.to_string_lossy().into_owned();
    let rt_s = rt.to_string_lossy().into_owned();
    let bin_s = rsvu_bin().to_string_lossy().into_owned();
    let empty_cfg_s = empty_cfg.to_string_lossy().into_owned();
    let empty_idx_s = empty_idx.to_string_lossy().into_owned();

    run_json(&["init-db", "--db", &db_s], &[])?;
    run_json(
        &[
            "migrate-legacy-policy",
            "--db",
            &db_s,
            "--legacy-config-dir",
            &empty_cfg_s,
            "--legacy-index-dir",
            &empty_idx_s,
        ],
        &[],
    )?;

    // Standalone `rsvu cutover` using `grok-build` alias on `grok_dir`.
    let grok_s = grok_dir.to_string_lossy().into_owned();
    let grok_bak = base.join("bak/grok");
    let grok_bak_s = grok_bak.to_string_lossy().into_owned();

    let pre = run_json(
        &[
            "cutover",
            "check-single-hook",
            "--client",
            "grok-build",
            "--client-dir",
            &grok_s,
        ],
        &[],
    )?;
    assert_eq!(pre["client"], "grok");
    assert_eq!(pre["legacy_active"], true);
    assert_eq!(pre["rsvu_active"], false);

    let bak = run_json(
        &[
            "cutover",
            "backup",
            "--client",
            "grok-build",
            "--client-dir",
            &grok_s,
            "--backup-dir",
            &grok_bak_s,
        ],
        &[],
    )?;
    assert_eq!(bak["client"], "grok");
    assert_eq!(bak["files_backed_up"], 3);
    assert_eq!(bak["files_absent"], 1);

    let app = run_json(
        &[
            "cutover",
            "apply",
            "--client",
            "grok-build",
            "--client-dir",
            &grok_s,
            "--backup-dir",
            &grok_bak_s,
            "--db",
            &db_s,
            "--runtime-dir",
            &rt_s,
            "--rsvu-bin",
            &bin_s,
        ],
        &[],
    )?;
    assert_eq!(app["audit"]["rsvu_active"], true);
    assert_eq!(app["audit"]["rsvu_prompt_hook_active"], true);
    assert_eq!(app["audit"]["legacy_active"], false);
    assert_eq!(app["audit"]["dual_active"], false);

    let rendered_toml = fs::read_to_string(grok_dir.join("config.toml"))?;
    assert!(rendered_toml.contains("/usr/local/bin/custom-statusline"));
    assert!(rendered_toml.contains("[mcp_servers.rsvu]"));
    assert!(!rendered_toml.contains("[mcp_servers.deja]"));
    assert!(!grok_dir.join("hooks/deja.json").exists());
    assert!(grok_dir.join("hooks/rsvu.json").is_file());
    assert_eq!(
        fs::read(grok_dir.join("hooks/codeisland.json"))?,
        orig_codeisland
    );

    // Coexistence check: `rsvu setup --clients cursor,grok` keeps Cursor & Grok independently managed.
    let home_s = home.to_string_lossy().into_owned();
    let setup_dual = run_json(
        &[
            "setup",
            "--clients",
            "cursor,grok",
            "--skip-sync",
            "--home-dir",
            &home_s,
            "--json",
        ],
        &[],
    )?;
    let clients = setup_dual["clients"].as_array().ok_or("clients")?;
    assert_eq!(clients.len(), 2);
    assert_eq!(clients[0]["client"], "cursor");
    assert_eq!(clients[1]["client"], "grok");

    // Rollback standalone grok backup cleanly.
    let rb = run_json(
        &[
            "cutover",
            "rollback",
            "--client",
            "grok",
            "--client-dir",
            &grok_s,
            "--backup-dir",
            &grok_bak_s,
        ],
        &[],
    )?;
    assert_eq!(rb["all_sha256_matched"], true);
    assert_eq!(
        fs::read_to_string(grok_dir.join("config.toml"))?,
        orig_grok_toml
    );
    assert_eq!(
        fs::read(grok_dir.join("user-settings.json"))?,
        orig_grok_settings
    );
    assert_eq!(
        fs::read(grok_dir.join("hooks/deja.json"))?,
        orig_grok_deja_hooks
    );
    assert!(!grok_dir.join("hooks/rsvu.json").exists());

    // `GROK_HOME` env override check via `rsvu doctor --json` (isolated from host env vars).
    fs::write(custom_grok.join("config.toml"), orig_grok_toml)?;
    let custom_grok_s = custom_grok.to_string_lossy().into_owned();
    let empty_data = base.join("empty-data");
    fs::create_dir_all(&empty_data)?;
    let empty_data_s = empty_data.to_string_lossy().into_owned();
    let mut doc_cmd = Command::new(rsvu_bin());
    doc_cmd
        .args([
            "doctor",
            "--db",
            &db_s,
            "--runtime-dir",
            &rt_s,
            "--legacy-config-dir",
            &empty_cfg_s,
            "--legacy-data-dir",
            &empty_data_s,
            "--legacy-index-dir",
            &empty_idx_s,
            "--json",
        ])
        .env("HOME", &home_s)
        .env("GROK_HOME", &custom_grok_s)
        .env_remove("CODEX_HOME")
        .env_remove("XDG_CONFIG_HOME")
        .env_remove("XDG_DATA_HOME")
        .env_remove("XDG_CACHE_HOME");
    let doc_out = doc_cmd.output()?;
    assert!(
        doc_out.status.success(),
        "doctor GROK_HOME failed rc={:?}\nstdout={}\nstderr={}",
        doc_out.status.code(),
        String::from_utf8_lossy(&doc_out.stdout),
        String::from_utf8_lossy(&doc_out.stderr)
    );
    let doc: Value = serde_json::from_slice(&doc_out.stdout)?;
    let doc_clients = doc["clients"].as_array().ok_or("clients")?;
    let grok_entry = doc_clients
        .iter()
        .find(|c| c["client"] == "grok")
        .ok_or("grok in doctor clients")?;
    assert_eq!(grok_entry["client_dir"], custom_grok_s);
    assert_eq!(grok_entry["status"], "legacy_only");
    Ok(())
}
