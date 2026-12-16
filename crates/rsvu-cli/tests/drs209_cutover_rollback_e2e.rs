//! End-to-end tests for `DRS-209`: backup permissions, pre-flight gates, four-client lossless
//! cutover, dual-hook fail-closed guard, and SHA-256 verified rollback.
#![forbid(unsafe_code)]

use std::fs;
use std::path::Path;
use std::process::Command;

use serde_json::{Value, json};

fn rsvu_bin() -> &'static str {
    env!("CARGO_BIN_EXE_rsvu")
}

fn run_ok(args: &[&str]) -> Result<Value, Box<dyn std::error::Error>> {
    let out = Command::new(rsvu_bin()).args(args).output()?;
    assert!(
        out.status.success(),
        "rsvu {args:?} failed: stderr={}",
        String::from_utf8_lossy(&out.stderr)
    );
    Ok(serde_json::from_slice(&out.stdout)?)
}

fn run_fail(args: &[&str]) -> Result<std::process::Output, Box<dyn std::error::Error>> {
    let out = Command::new(rsvu_bin()).args(args).output()?;
    assert!(!out.status.success(), "expected failure for rsvu {args:?}");
    Ok(out)
}

fn backup_client(
    client: &str,
    client_dir: &Path,
    bak_dir: &Path,
) -> Result<Value, Box<dyn std::error::Error>> {
    run_ok(&[
        "cutover",
        "backup",
        "--client",
        client,
        "--client-dir",
        &client_dir.to_string_lossy(),
        "--backup-dir",
        &bak_dir.to_string_lossy(),
    ])
}

#[allow(clippy::too_many_arguments)]
fn apply_args<'a>(
    client: &'a str,
    client_dir: &'a str,
    bak_dir: &'a str,
    db: &'a str,
    rt: &'a str,
    leg_cfg: &'a str,
    leg_data: &'a str,
    leg_idx: &'a str,
) -> [&'a str; 20] {
    [
        "cutover",
        "apply",
        "--client",
        client,
        "--client-dir",
        client_dir,
        "--backup-dir",
        bak_dir,
        "--db",
        db,
        "--runtime-dir",
        rt,
        "--rsvu-bin",
        rsvu_bin(),
        "--legacy-config-dir",
        leg_cfg,
        "--legacy-data-dir",
        leg_data,
        "--legacy-index-dir",
        leg_idx,
    ]
}

#[test]
fn cutover_backup_four_clients_dual_guard_and_verified_rollback()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let base = tmp.path();
    let leg_cfg = base.join("leg_cfg");
    let leg_data = base.join("leg_data");
    let leg_idx = base.join("leg_idx");
    let rsvu_dir = base.join("rsvu_state");
    for d in [&leg_cfg, &leg_data, &leg_idx, &rsvu_dir] {
        fs::create_dir_all(d)?;
    }
    fs::write(leg_cfg.join("config.toml"), "exclude_projects = []\n")?;

    let db_unmigrated = rsvu_dir.join("unmigrated.db");
    run_ok(&["init-db", "--db", &db_unmigrated.to_string_lossy()])?;

    let db_path = rsvu_dir.join("rsvu.db");
    let rt_dir = rsvu_dir.join("rt");
    fs::create_dir_all(&rt_dir)?;
    run_ok(&["init-db", "--db", &db_path.to_string_lossy()])?;
    run_ok(&[
        "migrate-legacy-policy",
        "--db",
        &db_path.to_string_lossy(),
        "--legacy-config-dir",
        &leg_cfg.to_string_lossy(),
        "--legacy-index-dir",
        &leg_idx.to_string_lossy(),
    ])?;

    let codex_dir = base.join("codex");
    let cursor_dir = base.join("cursor");
    let claude_dir = base.join("claude");
    let oc_dir = base.join("opencode");
    for d in [&codex_dir, &cursor_dir, &claude_dir] {
        fs::create_dir_all(d)?;
    }
    fs::create_dir_all(oc_dir.join("plugins"))?;

    let orig_codex_toml = concat!(
        "model = \"gpt-5\"\n\n[mcp_servers.custom_tool]\ncommand = \"/usr/local/bin/custom-mcp\"\n",
        "args = [\"--ok\"]\n\n[mcp_servers.deja]\ncommand = \"/Users/example/.config/deja/bin/deja-hook\"\n",
        "args = [\"mcp\"]\n\n[mcp_servers.deja.tools.deja]\napproval_mode = \"approve\"\n\n[features]\ncodex_hooks = true\n",
    );
    let orig_codex_hooks = serde_json::to_string_pretty(&json!({
        "hooks": {
            "UserPromptSubmit": [{
                "hooks": [
                    { "type": "command", "command": "/usr/local/bin/keep-me --flag", "timeout": 3 },
                    { "type": "command", "command": "/Users/example/.config/deja/bin/deja-hook hook-prompt", "timeout": 5 }
                ]
            }],
            "SessionStart": [{
                "hooks": [{ "type": "command", "command": "/Users/example/.config/deja/bin/deja-hook session-start", "timeout": 5 }]
            }]
        }
    }))?;
    fs::write(codex_dir.join("config.toml"), orig_codex_toml)?;
    fs::write(codex_dir.join("hooks.json"), &orig_codex_hooks)?;

    let orig_cursor_mcp = serde_json::to_string_pretty(&json!({
        "mcpServers": {
            "other_srv": { "command": "/usr/bin/true", "args": [] },
            "deja": { "command": "/Users/example/.local/bin/deja", "args": ["mcp"] }
        }
    }))?;
    let orig_cursor_hooks = serde_json::to_string_pretty(&json!({
        "version": 1,
        "hooks": {
            "beforeSubmitPrompt": [
                { "command": "/usr/local/bin/cursor-keep" },
                { "command": "/Users/example/.config/deja/bin/deja-hook cursor-prompt" }
            ],
            "sessionEnd": [{ "command": "/Users/example/.config/deja/bin/deja-hook session-end" }]
        }
    }))?;
    fs::write(cursor_dir.join("mcp.json"), &orig_cursor_mcp)?;
    fs::write(cursor_dir.join("hooks.json"), &orig_cursor_hooks)?;

    let orig_claude_settings = serde_json::to_string_pretty(&json!({
        "env": { "KEEP": "1" },
        "hooks": {
            "UserPromptSubmit": [
                { "hooks": [{ "type": "command", "command": "/usr/local/bin/claude-keep", "timeout": 3 }] },
                { "hooks": [{ "type": "command", "command": "/Users/example/.config/deja/bin/deja-hook claude-prompt", "timeout": 5 }] }
            ]
        }
    }))?;
    fs::write(claude_dir.join("settings.json"), &orig_claude_settings)?;

    let orig_oc_json = serde_json::to_string_pretty(&json!({
        "theme": "default",
        "mcp": {
            "other": { "type": "local", "command": ["/usr/bin/true"] },
            "deja": { "type": "local", "command": ["/Users/example/.local/bin/deja", "mcp"] }
        }
    }))?;
    let orig_oc_plugin = "// legacy deja plugin placeholder\n";
    fs::write(oc_dir.join("opencode.json"), &orig_oc_json)?;
    fs::write(oc_dir.join("plugins/deja.js"), orig_oc_plugin)?;

    // P0-1: symlinked backup directory must be refused before any mutation.
    #[cfg(unix)]
    {
        use std::os::unix::fs::{PermissionsExt, symlink};
        fs::set_permissions(
            codex_dir.join("config.toml"),
            fs::Permissions::from_mode(0o600),
        )?;
        let bak_target = base.join("bak_victim");
        fs::create_dir_all(&bak_target)?;
        let bak_link = base.join("bak_symlink");
        symlink(&bak_target, &bak_link)?;
        run_fail(&[
            "cutover",
            "backup",
            "--client",
            "codex",
            "--client-dir",
            &codex_dir.to_string_lossy(),
            "--backup-dir",
            &bak_link.to_string_lossy(),
        ])?;
    }

    // Backup Codex & verify overwrite guard + private permissions.
    let codex_bak = base.join("bak/codex");
    let bak_rep = backup_client("codex", &codex_dir, &codex_bak)?;
    assert_eq!(bak_rep["files_backed_up"].as_u64(), Some(2));
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            fs::metadata(&codex_bak)?.permissions().mode() & 0o777,
            0o700
        );
        let mf = codex_bak.join("manifest.sha256.json");
        assert_eq!(fs::metadata(mf)?.permissions().mode() & 0o777, 0o600);
    }
    let codex_s = codex_dir.to_string_lossy().into_owned();
    let codex_bak_s = codex_bak.to_string_lossy().into_owned();
    run_fail(&[
        "cutover",
        "backup",
        "--client",
        "codex",
        "--client-dir",
        &codex_s,
        "--backup-dir",
        &codex_bak_s,
    ])?;

    let rt_s = rt_dir.to_string_lossy().into_owned();
    let lc_s = leg_cfg.to_string_lossy().into_owned();
    let ld_s = leg_data.to_string_lossy().into_owned();
    let li_s = leg_idx.to_string_lossy().into_owned();
    let db_s = db_path.to_string_lossy().into_owned();
    let db_unm_s = db_unmigrated.to_string_lossy().into_owned();

    // Unmigrated DB & legacy overlap must refuse cutover apply.
    let bad_unm = apply_args(
        "codex",
        &codex_s,
        &codex_bak_s,
        &db_unm_s,
        &rt_s,
        &lc_s,
        &ld_s,
        &li_s,
    );
    run_fail(&bad_unm)?;

    let overlap_db = leg_idx.join("bad.db");
    run_ok(&["init-db", "--db", &overlap_db.to_string_lossy()])?;
    let ov_s = overlap_db.to_string_lossy().into_owned();
    let bad_ov = apply_args(
        "codex",
        &codex_s,
        &codex_bak_s,
        &ov_s,
        &rt_s,
        &lc_s,
        &ld_s,
        &li_s,
    );
    run_fail(&bad_ov)?;

    // P0-3: cross-directory backup, incomplete manifest, and stale live-file drift must fail.
    let wrong_client_dir = base.join("wrong_codex");
    fs::create_dir_all(&wrong_client_dir)?;
    fs::write(wrong_client_dir.join("config.toml"), orig_codex_toml)?;
    fs::write(wrong_client_dir.join("hooks.json"), &orig_codex_hooks)?;
    let wrong_s = wrong_client_dir.to_string_lossy().into_owned();
    let wrong_args = apply_args(
        "codex",
        &wrong_s,
        &codex_bak_s,
        &db_s,
        &rt_s,
        &lc_s,
        &ld_s,
        &li_s,
    );
    run_fail(&wrong_args)?;

    // Verify P0-3 incomplete manifest rejection & live drift rejection.
    let mf_path = codex_bak.join("manifest.sha256.json");
    let saved_mf = fs::read(&mf_path)?;
    let mut bad_mf: Value = serde_json::from_slice(&saved_mf)?;
    bad_mf["files"].as_array_mut().ok_or("files")?.pop();
    fs::write(&mf_path, serde_json::to_vec_pretty(&bad_mf)?)?;
    run_fail(&apply_args(
        "codex",
        &codex_s,
        &codex_bak_s,
        &db_s,
        &rt_s,
        &lc_s,
        &ld_s,
        &li_s,
    ))?;
    fs::write(&mf_path, saved_mf)?;

    fs::write(wrong_client_dir.join("hooks.json"), "{\"hooks\":{}}")?;
    let wrong_bak = base.join("bak/wrong_codex");
    backup_client("codex", &wrong_client_dir, &wrong_bak)?;
    fs::write(
        wrong_client_dir.join("config.toml"),
        "model = \"drifted\"\n",
    )?;
    run_fail(&apply_args(
        "codex",
        &wrong_client_dir.to_string_lossy(),
        &wrong_bak.to_string_lossy(),
        &db_s,
        &rt_s,
        &lc_s,
        &ld_s,
        &li_s,
    ))?;

    // P1-2: client with ONLY SessionStart legacy hook must still get UserPromptSubmit installed.
    let session_only_dir = base.join("codex_sess_only");
    fs::create_dir_all(&session_only_dir)?;
    fs::write(
        session_only_dir.join("hooks.json"),
        serde_json::to_string_pretty(&json!({
            "hooks": {
                "SessionStart": [{
                    "hooks": [{ "type": "command", "command": "/Users/example/.config/deja/bin/deja-hook ss", "timeout": 5 }]
                }]
            }
        }))?,
    )?;
    let sess_bak = base.join("bak/codex_sess_only");
    backup_client("codex", &session_only_dir, &sess_bak)?;
    run_ok(&apply_args(
        "codex",
        &session_only_dir.to_string_lossy(),
        &sess_bak.to_string_lossy(),
        &db_s,
        &rt_s,
        &lc_s,
        &ld_s,
        &li_s,
    ))?;
    let sess_hooks_out: Value =
        serde_json::from_str(&fs::read_to_string(session_only_dir.join("hooks.json"))?)?;
    assert!(
        sess_hooks_out["hooks"]["UserPromptSubmit"]
            .as_array()
            .is_some_and(|a| !a.is_empty()),
        "UserPromptSubmit must be added when legacy had only SessionStart"
    );

    for (client, cdir) in [
        ("codex", &codex_dir),
        ("cursor", &cursor_dir),
        ("claude-code", &claude_dir),
        ("opencode", &oc_dir),
    ] {
        let bak_dir = base.join("bak").join(client);
        if client != "codex" {
            backup_client(client, cdir, &bak_dir)?;
        }
        let cdir_s = cdir.to_string_lossy().into_owned();
        let bak_s = bak_dir.to_string_lossy().into_owned();
        let args = apply_args(client, &cdir_s, &bak_s, &db_s, &rt_s, &lc_s, &ld_s, &li_s);
        let app = run_ok(&args)?;
        assert_eq!(app["audit"]["rsvu_active"].as_bool(), Some(true));
        assert_eq!(app["audit"]["legacy_active"].as_bool(), Some(false));
        assert_eq!(app["audit"]["dual_active"].as_bool(), Some(false));
        run_ok(&[
            "cutover",
            "check-single-hook",
            "--client",
            client,
            "--client-dir",
            &cdir_s,
            "--expect-mode",
            "rsvu",
        ])?;
    }

    let new_codex_toml = fs::read_to_string(codex_dir.join("config.toml"))?;
    assert!(new_codex_toml.contains("[mcp_servers.custom_tool]"));
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            fs::metadata(codex_dir.join("config.toml"))?
                .permissions()
                .mode()
                & 0o777,
            0o600
        );
    }
    assert!(!new_codex_toml.contains("mcp_servers.deja"));
    assert!(fs::read_to_string(codex_dir.join("hooks.json"))?.contains("/usr/local/bin/keep-me"));
    assert!(fs::read_to_string(cursor_dir.join("mcp.json"))?.contains("other_srv"));
    assert!(fs::read_to_string(cursor_dir.join("hooks.json"))?.contains("cursor-keep"));
    assert!(fs::read_to_string(claude_dir.join("settings.json"))?.contains("claude-keep"));
    assert!(!oc_dir.join("plugins/deja.js").exists());

    // Injecting a dual legacy hook must fail closed with dual_active: true.
    let hooks_path = codex_dir.join("hooks.json");
    let mut injected: Value = serde_json::from_str(&fs::read_to_string(&hooks_path)?)?;
    injected["hooks"]["UserPromptSubmit"]
        .as_array_mut()
        .ok_or("ups")?
        .push(json!({ "hooks": [{ "type": "command", "command": "/Users/example/.config/deja/bin/deja-hook dup" }] }));
    fs::write(&hooks_path, serde_json::to_string_pretty(&injected)?)?;
    let dual_fail = run_fail(&[
        "cutover",
        "check-single-hook",
        "--client",
        "codex",
        "--client-dir",
        &codex_s,
    ])?;
    let dual_json: Value = serde_json::from_slice(&dual_fail.stdout)?;
    assert_eq!(dual_json["dual_active"].as_bool(), Some(true));

    // Rollback must refuse corrupted backup, then restore all 4 clients on intact backup.
    let bak_toml = codex_bak.join("files/config.toml");
    let saved_bak_toml = fs::read(&bak_toml)?;
    fs::write(&bak_toml, b"tampered = true\n")?;
    run_fail(&[
        "cutover",
        "rollback",
        "--client",
        "codex",
        "--client-dir",
        &codex_s,
        "--backup-dir",
        &codex_bak_s,
    ])?;
    fs::write(&bak_toml, saved_bak_toml)?;

    for (client, cdir) in [
        ("codex", &codex_dir),
        ("cursor", &cursor_dir),
        ("claude-code", &claude_dir),
        ("opencode", &oc_dir),
    ] {
        let bak_dir = base.join("bak").join(client);
        let cdir_s = cdir.to_string_lossy().into_owned();
        let rb = run_ok(&[
            "cutover",
            "rollback",
            "--client",
            client,
            "--client-dir",
            &cdir_s,
            "--backup-dir",
            &bak_dir.to_string_lossy(),
        ])?;
        assert_eq!(rb["all_sha256_matched"].as_bool(), Some(true));
        run_ok(&[
            "cutover",
            "check-single-hook",
            "--client",
            client,
            "--client-dir",
            &cdir_s,
            "--expect-mode",
            "legacy",
        ])?;
    }

    for (path, orig) in [
        (codex_dir.join("config.toml"), orig_codex_toml),
        (codex_dir.join("hooks.json"), orig_codex_hooks.as_str()),
        (cursor_dir.join("mcp.json"), orig_cursor_mcp.as_str()),
        (cursor_dir.join("hooks.json"), orig_cursor_hooks.as_str()),
        (
            claude_dir.join("settings.json"),
            orig_claude_settings.as_str(),
        ),
        (oc_dir.join("opencode.json"), orig_oc_json.as_str()),
        (oc_dir.join("plugins/deja.js"), orig_oc_plugin),
    ] {
        assert_eq!(fs::read_to_string(path)?, orig);
    }
    Ok(())
}
