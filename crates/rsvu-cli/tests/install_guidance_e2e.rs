//! End-to-end verification for `rsvu install` / `rsvu setup` host Coding-Agent Guidance:
//! - Five-host guidance rendering (`AGENTS.md`, `CLAUDE.md`, `rules/rsvu-memory.mdc`)
//! - Lossless preservation of pre-existing user rules & legacy `deja` fence replacement
//! - Idempotent re-application and `rsvu doctor` `rsvu_guidance_active` reporting
//! - `--no-guidance` opt-out and standalone `cutover --with-guidance`
//! - SHA-256 verified `--rollback` restoring pre-existing guidance byte-for-byte & removing new files
#![forbid(unsafe_code)]

use std::fs;
use std::path::Path;
use std::process::Command;

use serde_json::{Value, json};

fn rsvu_bin() -> &'static str {
    env!("CARGO_BIN_EXE_rsvu")
}

fn run_ok_raw(args: &[&str]) -> Result<std::process::Output, Box<dyn std::error::Error>> {
    let out = Command::new(rsvu_bin()).args(args).output()?;
    assert!(
        out.status.success(),
        "rsvu {args:?} failed ({}): stdout={}, stderr={}",
        out.status,
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    Ok(out)
}

fn run_ok_json(args: &[&str]) -> Result<Value, Box<dyn std::error::Error>> {
    let out = run_ok_raw(args)?;
    Ok(serde_json::from_slice(&out.stdout)?)
}

#[test]
fn install_help_exits_zero_with_zero_side_effects() -> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let home = tmp.path().join("help-home");
    fs::create_dir_all(home.join(".claude"))?;
    let home_s = home.to_string_lossy().into_owned();

    let out = run_ok_raw(&["install", "--home-dir", &home_s, "--help"])?;
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(stdout.contains("usage: rsvu install [options]"));
    assert!(stdout.contains("--no-guidance"));
    assert!(!home.join(".claude/CLAUDE.md").exists());
    assert!(!home.join(".claude/settings.json").exists());
    Ok(())
}

#[test]
fn install_five_hosts_merges_user_guidance_is_idempotent_and_rolls_back_byte_exact()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let home = tmp.path().join("guidance-home");
    let codex_dir = home.join(".codex");
    let cursor_dir = home.join(".cursor");
    let claude_dir = home.join(".claude");
    let opencode_dir = home.join(".config/opencode");
    let grok_dir = home.join(".grok");
    for d in [
        &codex_dir,
        &cursor_dir,
        &claude_dir,
        &opencode_dir,
        &grok_dir,
    ] {
        fs::create_dir_all(d)?;
    }

    let orig_claude_md = "# My Personal Claude Instructions\n\n- Prefer small, testable Rust functions.\n- Always explain root causes.\n";
    let orig_codex_md = concat!(
        "# Codex Global Preferences\n\n- Run cargo clippy with -D warnings.\n\n",
        "<!-- deja:start -->\n## Legacy deja instructions\nCall deja remember.\n<!-- deja:end -->\n\n",
        "## Security\n- Never commit credentials.\n"
    );
    let orig_cursor_other_rule =
        "---\ndescription: unrelated user rule\nalwaysApply: true\n---\nKeep TypeScript strict.\n";

    fs::write(claude_dir.join("CLAUDE.md"), orig_claude_md)?;
    fs::write(codex_dir.join("AGENTS.md"), orig_codex_md)?;
    fs::create_dir_all(cursor_dir.join("rules"))?;
    fs::write(
        cursor_dir.join("rules/user-style.mdc"),
        orig_cursor_other_rule,
    )?;

    let orig_claude_settings = serde_json::to_string_pretty(&json!({
        "env": { "KEEP_ME": "1" }
    }))?;
    fs::write(claude_dir.join("settings.json"), &orig_claude_settings)?;

    let home_s = home.to_string_lossy().into_owned();

    let dry = run_ok_json(&[
        "install",
        "--dry-run",
        "--skip-sync",
        "--home-dir",
        &home_s,
        "--json",
    ])?;
    assert_eq!(dry["dry_run"], true);
    assert_eq!(dry["guidance_enabled"], true);
    let dry_clients = dry["clients"].as_array().ok_or("dry clients")?;
    assert_eq!(dry_clients.len(), 5);
    for c in dry_clients {
        assert_eq!(c["guidance_active"], true, "dry client={c}");
    }
    assert_eq!(
        fs::read_to_string(claude_dir.join("CLAUDE.md"))?,
        orig_claude_md
    );
    assert!(!opencode_dir.join("AGENTS.md").exists());
    assert!(!grok_dir.join("AGENTS.md").exists());

    let applied = run_ok_json(&["install", "--skip-sync", "--home-dir", &home_s, "--json"])?;
    assert_eq!(applied["dry_run"], false);
    assert_eq!(applied["guidance_enabled"], true);
    for c in applied["clients"].as_array().ok_or("applied clients")? {
        assert_eq!(c["guidance_active"], true);
        assert_eq!(c["single_hook_verified"], true);
    }

    let claude_after = fs::read_to_string(claude_dir.join("CLAUDE.md"))?;
    assert!(claude_after.contains("# My Personal Claude Instructions"));
    assert!(claude_after.contains("- Always explain root causes."));
    assert!(claude_after.contains("<!-- rsvu:guidance:start -->"));
    assert!(claude_after.contains("rsvu_note"));
    assert!(claude_after.contains("rsvu_recall"));

    let codex_after = fs::read_to_string(codex_dir.join("AGENTS.md"))?;
    assert!(codex_after.contains("# Codex Global Preferences"));
    assert!(codex_after.contains("- Never commit credentials."));
    assert!(!codex_after.contains("Call deja remember."));
    assert!(codex_after.contains("<!-- rsvu:guidance:start -->"));

    let cursor_mdc_path = cursor_dir.join("rules/rsvu-memory.mdc");
    let cursor_after = fs::read_to_string(&cursor_mdc_path)?;
    assert!(cursor_after.starts_with("---\ndescription:"));
    assert!(cursor_after.contains("alwaysApply: true"));
    assert!(cursor_after.contains("rsvu_note"));
    assert_eq!(
        fs::read_to_string(cursor_dir.join("rules/user-style.mdc"))?,
        orig_cursor_other_rule
    );

    let oc_after = fs::read_to_string(opencode_dir.join("AGENTS.md"))?;
    let grok_after = fs::read_to_string(grok_dir.join("AGENTS.md"))?;
    assert!(oc_after.contains("rsvu_note"));
    assert!(grok_after.contains("rsvu_note"));

    let rerun = run_ok_json(&["install", "--skip-sync", "--home-dir", &home_s, "--json"])?;
    for c in rerun["clients"].as_array().ok_or("rerun clients")? {
        assert_eq!(c["idempotent_reapply"], true);
        assert_eq!(c["guidance_active"], true);
    }
    assert_eq!(
        fs::read_to_string(claude_dir.join("CLAUDE.md"))?,
        claude_after
    );
    assert_eq!(
        fs::read_to_string(codex_dir.join("AGENTS.md"))?,
        codex_after
    );
    assert_eq!(fs::read_to_string(&cursor_mdc_path)?, cursor_after);
    assert_eq!(
        fs::read_to_string(opencode_dir.join("AGENTS.md"))?,
        oc_after
    );
    assert_eq!(fs::read_to_string(grok_dir.join("AGENTS.md"))?, grok_after);

    let doc = run_ok_json(&["doctor", "--home-dir", &home_s, "--json"])?;
    assert_eq!(doc["overall_ok"], true);
    for c in doc["clients"].as_array().ok_or("doctor clients")? {
        assert_eq!(c["status"], "rsvu_only");
        assert_eq!(c["audit"]["rsvu_guidance_active"], true);
    }
    let doc_human = run_ok_raw(&["doctor", "--home-dir", &home_s])?;
    assert!(String::from_utf8_lossy(&doc_human.stdout).contains("(guidance=active)"));

    let rb = run_ok_json(&["install", "--rollback", "--home-dir", &home_s, "--json"])?;
    assert_eq!(rb["rollback"], true);
    for r in rb["rollbacks"].as_array().ok_or("rollbacks")? {
        assert_eq!(r["all_sha256_matched"], true);
    }

    assert_eq!(
        fs::read_to_string(claude_dir.join("CLAUDE.md"))?,
        orig_claude_md
    );
    assert_eq!(
        fs::read_to_string(codex_dir.join("AGENTS.md"))?,
        orig_codex_md
    );
    assert_eq!(
        fs::read_to_string(claude_dir.join("settings.json"))?,
        orig_claude_settings
    );
    assert!(!cursor_mdc_path.exists());
    assert_eq!(
        fs::read_to_string(cursor_dir.join("rules/user-style.mdc"))?,
        orig_cursor_other_rule
    );
    assert!(!opencode_dir.join("AGENTS.md").exists());
    assert!(!grok_dir.join("AGENTS.md").exists());
    Ok(())
}

#[test]
fn setup_no_guidance_and_standalone_cutover_with_guidance() -> Result<(), Box<dyn std::error::Error>>
{
    let tmp = tempfile::tempdir()?;
    let home = tmp.path().join("opt-home");
    let codex_dir = home.join(".codex");
    fs::create_dir_all(&codex_dir)?;
    let home_s = home.to_string_lossy().into_owned();

    let no_g = run_ok_json(&[
        "setup",
        "--no-guidance",
        "--skip-sync",
        "--home-dir",
        &home_s,
        "--json",
    ])?;
    assert_eq!(no_g["guidance_enabled"], false);
    assert_eq!(no_g["clients"][0]["guidance_active"], false);
    assert!(!codex_dir.join("AGENTS.md").exists());

    let upgraded = run_ok_json(&["install", "--skip-sync", "--home-dir", &home_s, "--json"])?;
    assert_eq!(upgraded["clients"][0]["guidance_active"], true);
    assert!(codex_dir.join("AGENTS.md").is_file());

    let rb = run_ok_json(&["install", "--rollback", "--home-dir", &home_s, "--json"])?;
    assert_eq!(rb["rollbacks"][0]["all_sha256_matched"], true);
    assert!(!codex_dir.join("AGENTS.md").exists());

    let cur_dir = tmp.path().join("standalone-cursor");
    let bak_dir = tmp.path().join("standalone-bak");
    let rt_dir = tmp.path().join("standalone-rt");
    let empty_cfg = tmp.path().join("empty-cfg");
    let empty_idx = tmp.path().join("empty-idx");
    for d in [&cur_dir, &rt_dir, &empty_cfg, &empty_idx] {
        fs::create_dir_all(d)?;
    }
    let db_path = Path::new(
        no_g["db_path"]
            .as_str()
            .ok_or("missing db_path from earlier setup")?,
    )
    .to_path_buf();
    let cur_s = cur_dir.to_string_lossy().into_owned();
    let bak_s = bak_dir.to_string_lossy().into_owned();
    let db_s = db_path.to_string_lossy().into_owned();
    let rt_s = rt_dir.to_string_lossy().into_owned();

    let bak = run_ok_json(&[
        "cutover",
        "backup",
        "--with-guidance",
        "--client",
        "cursor",
        "--client-dir",
        &cur_s,
        "--backup-dir",
        &bak_s,
    ])?;
    assert_eq!(bak["files_absent"], 3);

    let app = run_ok_json(&[
        "cutover",
        "apply",
        "--with-guidance",
        "--client",
        "cursor",
        "--client-dir",
        &cur_s,
        "--backup-dir",
        &bak_s,
        "--db",
        &db_s,
        "--runtime-dir",
        &rt_s,
        "--rsvu-bin",
        rsvu_bin(),
        "--legacy-config-dir",
        &empty_cfg.to_string_lossy(),
        "--legacy-index-dir",
        &empty_idx.to_string_lossy(),
    ])?;
    assert_eq!(app["audit"]["rsvu_guidance_active"], true);
    assert!(cur_dir.join("rules/rsvu-memory.mdc").is_file());

    let rb_cur = run_ok_json(&[
        "cutover",
        "rollback",
        "--client",
        "cursor",
        "--client-dir",
        &cur_s,
        "--backup-dir",
        &bak_s,
    ])?;
    assert_eq!(rb_cur["all_sha256_matched"], true);
    assert!(!cur_dir.join("rules/rsvu-memory.mdc").exists());
    assert!(!cur_dir.join("rules").exists());
    Ok(())
}

#[test]
fn symlinked_guidance_allows_no_guidance_and_failed_upgrade_rolls_back_guidance()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let home = tmp.path().join("edge-home");
    let codex_dir = home.join(".codex");
    let cursor_dir = home.join(".cursor");
    fs::create_dir_all(&codex_dir)?;
    fs::create_dir_all(&cursor_dir)?;
    let home_s = home.to_string_lossy().into_owned();

    // 1. Symlinked dotfiles AGENTS.md must not block `install --no-guidance`
    let dotfile_agents = tmp.path().join("dotfiles_AGENTS.md");
    fs::write(&dotfile_agents, "# Dotfiles managed AGENTS\n")?;
    #[cfg(unix)]
    std::os::unix::fs::symlink(&dotfile_agents, codex_dir.join("AGENTS.md"))?;

    let no_g = run_ok_json(&[
        "install",
        "--no-guidance",
        "--skip-sync",
        "--clients",
        "codex,cursor",
        "--home-dir",
        &home_s,
        "--json",
    ])?;
    assert_eq!(no_g["clients"][0]["guidance_active"], false);
    assert!(codex_dir.join("hooks.json").is_file());

    // Remove symlink so codex can be upgraded with guidance, then corrupt cursor hooks.json to trigger mid-upgrade failure
    fs::remove_file(codex_dir.join("AGENTS.md"))?;
    fs::write(cursor_dir.join("hooks.json"), "{ broken json")?;

    let fail_out = Command::new(rsvu_bin())
        .args([
            "install",
            "--skip-sync",
            "--clients",
            "codex,cursor",
            "--home-dir",
            &home_s,
            "--json",
        ])
        .output()?;
    assert!(
        !fail_out.status.success(),
        "corrupt cursor hooks must fail install"
    );
    assert!(
        !codex_dir.join("AGENTS.md").exists(),
        "newly written codex AGENTS.md must be rolled back when cursor fails"
    );
    assert!(
        codex_dir.join("hooks.json").is_file(),
        "previously active codex hooks must remain intact after guidance-upgrade rollback"
    );
    Ok(())
}

#[test]
fn upgrade_from_no_guidance_with_preexisting_fence_and_preserve_preexisting_empty_rules_dir()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let home = tmp.path().join("r2-home");
    let codex_dir = home.join(".codex");
    let cursor_dir = home.join(".cursor");
    fs::create_dir_all(&codex_dir)?;
    fs::create_dir_all(cursor_dir.join("rules"))?;
    let pre_fenced =
        "# Custom Rules\n\n<!-- rsvu:guidance:start -->\nold block\n<!-- rsvu:guidance:end -->\n";
    fs::write(codex_dir.join("AGENTS.md"), pre_fenced)?;
    let home_s = home.to_string_lossy().into_owned();

    let _ = run_ok_json(&[
        "install",
        "--no-guidance",
        "--skip-sync",
        "--clients",
        "codex,cursor",
        "--home-dir",
        &home_s,
        "--json",
    ])?;
    let up = run_ok_json(&[
        "install",
        "--skip-sync",
        "--clients",
        "codex,cursor",
        "--home-dir",
        &home_s,
        "--json",
    ])?;
    assert_eq!(up["clients"][0]["guidance_active"], true);
    assert_eq!(up["clients"][1]["guidance_active"], true);

    let _ = run_ok_json(&[
        "install",
        "--rollback",
        "--clients",
        "codex,cursor",
        "--home-dir",
        &home_s,
        "--json",
    ])?;
    assert_eq!(fs::read_to_string(codex_dir.join("AGENTS.md"))?, pre_fenced);
    assert!(!cursor_dir.join("rules/rsvu-memory.mdc").exists());
    assert!(
        cursor_dir.join("rules").is_dir(),
        "pre-existing empty Cursor rules/ directory must survive rollback"
    );
    Ok(())
}
