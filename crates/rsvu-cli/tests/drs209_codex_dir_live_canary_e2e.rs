//! End-to-end live canary flow for `ingest-codex-dir`, `hook-codex`, and Codex `mcp-stdio` (`DRS-209`).
#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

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

fn init_git(dir: &Path) -> Result<(), Box<dyn std::error::Error>> {
    fs::create_dir_all(dir)?;
    for args in [
        &["init"][..],
        &["config", "user.email", "t@rsvu.local"][..],
        &["config", "user.name", "T"][..],
    ] {
        let out = Command::new("git").current_dir(dir).args(args).output()?;
        assert!(out.status.success(), "git {args:?} failed");
    }
    fs::write(dir.join("README.md"), "seed\n")?;
    Command::new("git")
        .current_dir(dir)
        .args(["add", "README.md"])
        .output()?;
    Command::new("git")
        .current_dir(dir)
        .args(["commit", "-m", "init"])
        .output()?;
    Ok(())
}

fn wait_daemon(rt_dir: &Path, db_path: &Path) -> Result<Child, Box<dyn std::error::Error>> {
    let sock = rt_dir.join("rsvu.sock");
    let child = Command::new(rsvu_bin())
        .args([
            "daemon",
            "--runtime-dir",
            &rt_dir.to_string_lossy(),
            "--db",
            &db_path.to_string_lossy(),
            "--require-migrated-policy",
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()?;
    for _ in 0..80 {
        if sock.exists() {
            return Ok(child);
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    Err("daemon socket did not appear in time".into())
}

#[test]
fn ingest_codex_dir_and_live_cutover_hook_plus_mcp_flow() -> Result<(), Box<dyn std::error::Error>>
{
    let tmp = tempfile::tempdir()?;
    let base = tmp.path();
    let repo = base.join("repo_canary");
    init_git(&repo)?;

    let leg_cfg = base.join("leg_cfg");
    let leg_data = base.join("leg_data");
    let leg_idx = base.join("leg_idx");
    let rsvu_dir = base.join("rsvu_state");
    for d in [&leg_cfg, &leg_data, &leg_idx, &rsvu_dir] {
        fs::create_dir_all(d)?;
    }
    fs::write(leg_cfg.join("config.toml"), "exclude_projects = []\n")?;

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

    let sessions_dir = base.join("sessions/2026/12/16");
    fs::create_dir_all(&sessions_dir)?;
    fs::write(
        sessions_dir.join("rollout-valid.jsonl"),
        format!(
            "{}\n{}\n",
            json!({
                "timestamp": "2026-12-16T01:00:00Z",
                "type": "session_meta",
                "payload": { "id": "canary-sess-1", "cwd": repo }
            }),
            json!({
                "timestamp": "2026-12-16T01:00:02Z",
                "type": "response_item",
                "payload": {
                    "type": "message",
                    "role": "user",
                    "content": [{ "type": "input_text", "text": "canonical rule `canary_token_v9` always use jittered gateway backoff" }]
                }
            })
        ),
    )?;
    fs::write(
        sessions_dir.join("rollout-orphan.jsonl"),
        format!(
            "{}\n",
            json!({
                "timestamp": "2026-12-16T01:01:00Z",
                "type": "event_msg",
                "payload": { "type": "user_message", "message": "cwd-less orphan line" }
            })
        ),
    )?;

    let ingest_rep = run_ok(&[
        "ingest-codex-dir",
        "--db",
        &db_path.to_string_lossy(),
        "--dir",
        &base.join("sessions").to_string_lossy(),
        "--require-migrated-policy",
    ])?;
    assert_eq!(ingest_rep["files_discovered"].as_u64(), Some(2));
    assert_eq!(ingest_rep["files_ingested"].as_u64(), Some(1));
    assert_eq!(
        ingest_rep["files_skipped_unresolvable_scope"].as_u64(),
        Some(1)
    );

    let codex_dir = base.join("codex_live_sim");
    let bak_dir = base.join("bak_codex");
    fs::create_dir_all(&codex_dir)?;
    let bak = run_ok(&[
        "cutover",
        "backup",
        "--client",
        "codex",
        "--client-dir",
        &codex_dir.to_string_lossy(),
        "--backup-dir",
        &bak_dir.to_string_lossy(),
    ])?;
    assert_eq!(bak["files_absent"].as_u64(), Some(2));

    run_ok(&[
        "cutover",
        "apply",
        "--client",
        "codex",
        "--client-dir",
        &codex_dir.to_string_lossy(),
        "--backup-dir",
        &bak_dir.to_string_lossy(),
        "--db",
        &db_path.to_string_lossy(),
        "--runtime-dir",
        &rt_dir.to_string_lossy(),
        "--rsvu-bin",
        rsvu_bin(),
        "--legacy-config-dir",
        &leg_cfg.to_string_lossy(),
        "--legacy-data-dir",
        &leg_data.to_string_lossy(),
        "--legacy-index-dir",
        &leg_idx.to_string_lossy(),
    ])?;

    let mut daemon = wait_daemon(&rt_dir, &db_path)?;
    let flow_res = (|| -> Result<(), Box<dyn std::error::Error>> {
        let hooks_val: Value =
            serde_json::from_str(&fs::read_to_string(codex_dir.join("hooks.json"))?)?;
        let hook_cmd = hooks_val["hooks"]["UserPromptSubmit"][0]["hooks"][0]["command"]
            .as_str()
            .ok_or("missing UserPromptSubmit hook command")?;
        assert!(hook_cmd.contains("hook-codex"));

        let mut hook_child = Command::new("sh")
            .args(["-c", hook_cmd])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()?;
        if let Some(mut sin) = hook_child.stdin.take() {
            writeln!(
                sin,
                "{}",
                json!({
                    "hook_event_name": "UserPromptSubmit",
                    "session_id": "codex-canary-1",
                    "cwd": repo,
                    "prompt": "Configure `canary_token_v9` jittered gateway backoff"
                })
            )?;
        }
        let hook_out = hook_child.wait_with_output()?;
        assert!(hook_out.status.success());
        let hook_json: Value = serde_json::from_slice(&hook_out.stdout)?;
        let ctx = hook_json["hookSpecificOutput"]["additionalContext"]
            .as_str()
            .ok_or("expected additionalContext from hook-codex")?;
        assert!(
            ctx.contains("canary_token_v9"),
            "unexpected hook ctx: {ctx}"
        );

        let mut ss_child = Command::new(rsvu_bin())
            .args([
                "hook-codex",
                "--runtime-dir",
                &rt_dir.to_string_lossy(),
                "--event",
                "SessionStart",
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()?;
        if let Some(mut sin) = ss_child.stdin.take() {
            writeln!(
                sin,
                "{}",
                json!({ "hook_event_name": "SessionStart", "cwd": repo, "session_id": "s1" })
            )?;
        }
        let ss_out = ss_child.wait_with_output()?;
        assert_eq!(serde_json::from_slice::<Value>(&ss_out.stdout)?, json!({}));

        let toml_txt = fs::read_to_string(codex_dir.join("config.toml"))?;
        let args_line = toml_txt
            .lines()
            .find(|l| l.starts_with("args = "))
            .ok_or("missing args in config.toml")?;
        let mcp_args: Vec<String> = serde_json::from_str(args_line.trim_start_matches("args = "))?;
        let mut mcp = Command::new(rsvu_bin())
            .args(&mcp_args)
            .current_dir(&repo)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()?;
        let mut sin = mcp.stdin.take().ok_or("mcp stdin")?;
        let mut sout = BufReader::new(mcp.stdout.take().ok_or("mcp stdout")?);
        writeln!(
            sin,
            "{}",
            json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{}})
        )?;
        writeln!(
            sin,
            "{}",
            json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {
                    "name": "rsvu_project_context",
                    "arguments": { "prompt": "canary_token_v9", "mode": "active" }
                }
            })
        )?;
        sin.flush()?;
        drop(sin);

        let mut by_id: BTreeMap<i64, Value> = BTreeMap::new();
        for _ in 0..2 {
            let mut l = String::new();
            sout.read_line(&mut l)?;
            let v: Value = serde_json::from_str(&l)?;
            let id = v["id"].as_i64().ok_or("mcp id")?;
            by_id.insert(id, v);
        }
        let _ = mcp.wait();
        let items = by_id[&2]["result"]["structuredContent"]["items"]
            .as_array()
            .ok_or("items")?;
        assert!(
            items.iter().any(|it| {
                it["summary_text"]
                    .as_str()
                    .is_some_and(|s| s.contains("canary_token_v9"))
            }),
            "mcp-stdio with --cwd-from-host-process failed to recall decision: {items:?}"
        );
        Ok(())
    })();

    let _ = daemon.kill();
    let _ = daemon.wait();
    flow_res?;

    let rb = run_ok(&[
        "cutover",
        "rollback",
        "--client",
        "codex",
        "--client-dir",
        &codex_dir.to_string_lossy(),
        "--backup-dir",
        &bak_dir.to_string_lossy(),
    ])?;
    assert_eq!(rb["files_removed"].as_u64(), Some(2));
    assert!(!codex_dir.join("config.toml").exists());
    assert!(!codex_dir.join("hooks.json").exists());
    Ok(())
}

#[test]
fn ingest_dir_distinct_roots_preserve_both_and_mcp_rejects_unverified_daemon()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let base = tmp.path();
    let repo_a = base.join("repo_a");
    let repo_b = base.join("repo_b");
    init_git(&repo_a)?;
    init_git(&repo_b)?;

    let root_a = base.join("roots/a/2026/12/16");
    let root_b = base.join("roots/b/2026/12/16");
    fs::create_dir_all(&root_a)?;
    fs::create_dir_all(&root_b)?;
    for (r_dir, repo, sess, tok) in [
        (&root_a, &repo_a, "sess-a", "roottokalpha77"),
        (&root_b, &repo_b, "sess-b", "roottokbeta88"),
    ] {
        fs::write(
            r_dir.join("rollout-shared.jsonl"),
            format!(
                "{}\n{}\n",
                json!({
                    "timestamp": "2026-12-16T01:00:00Z",
                    "type": "session_meta",
                    "payload": { "id": sess, "cwd": repo }
                }),
                json!({
                    "timestamp": "2026-12-16T01:00:02Z",
                    "type": "response_item",
                    "payload": {
                        "type": "message",
                        "role": "user",
                        "content": [{ "type": "input_text", "text": format!("canonical rule `{tok}` always enforce isolation") }]
                    }
                })
            ),
        )?;
    }

    let rsvu_dir = base.join("rsvu_state");
    fs::create_dir_all(&rsvu_dir)?;
    let db_a = rsvu_dir.join("rsvu_a.db");
    let db_b = rsvu_dir.join("rsvu_b.db");
    let leg_cfg = base.join("leg_cfg");
    let leg_idx = base.join("leg_idx");
    fs::create_dir_all(&leg_cfg)?;
    fs::create_dir_all(&leg_idx)?;
    fs::write(leg_cfg.join("config.toml"), "exclude_projects = []\n")?;

    for db in [&db_a, &db_b] {
        run_ok(&["init-db", "--db", &db.to_string_lossy()])?;
        run_ok(&[
            "migrate-legacy-policy",
            "--db",
            &db.to_string_lossy(),
            "--legacy-config-dir",
            &leg_cfg.to_string_lossy(),
            "--legacy-index-dir",
            &leg_idx.to_string_lossy(),
        ])?;
    }

    run_ok(&[
        "ingest-codex-dir",
        "--db",
        &db_a.to_string_lossy(),
        "--dir",
        &base.join("roots/a").to_string_lossy(),
        "--require-migrated-policy",
    ])?;
    run_ok(&[
        "ingest-codex-dir",
        "--db",
        &db_a.to_string_lossy(),
        "--dir",
        &base.join("roots/b").to_string_lossy(),
        "--require-migrated-policy",
    ])?;

    let q_a = run_ok(&[
        "search",
        "--db",
        &db_a.to_string_lossy(),
        "--cwd",
        &repo_a.to_string_lossy(),
        "--host",
        "codex",
        "--session",
        "p-a",
        "--query",
        "roottokalpha77",
    ])?;
    assert!(!q_a["hits"].as_array().ok_or("hits_a")?.is_empty());

    // Start daemon WITHOUT --require-migrated-policy on db_a: mcp-stdio requiring policy OR db_b must fail closed!
    let rt_dir = rsvu_dir.join("rt");
    fs::create_dir_all(&rt_dir)?;
    let sock = rt_dir.join("rsvu.sock");
    let mut unverified_daemon = Command::new(rsvu_bin())
        .args([
            "daemon",
            "--runtime-dir",
            &rt_dir.to_string_lossy(),
            "--db",
            &db_a.to_string_lossy(),
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()?;
    for _ in 0..80 {
        if sock.exists() {
            break;
        }
        std::thread::sleep(Duration::from_millis(25));
    }

    let check_res = (|| -> Result<(), Box<dyn std::error::Error>> {
        let out1 = Command::new(rsvu_bin())
            .args([
                "mcp-stdio",
                "--runtime-dir",
                &rt_dir.to_string_lossy(),
                "--host",
                "codex",
                "--cwd",
                &repo_a.to_string_lossy(),
                "--session",
                "s1",
                "--require-migrated-policy",
            ])
            .stdin(Stdio::null())
            .output()?;
        assert!(
            !out1.status.success(),
            "mcp-stdio must reject daemon without --require-migrated-policy"
        );

        let out2 = Command::new(rsvu_bin())
            .args([
                "mcp-stdio",
                "--runtime-dir",
                &rt_dir.to_string_lossy(),
                "--spawn-db",
                &db_b.to_string_lossy(),
                "--host",
                "codex",
                "--cwd",
                &repo_b.to_string_lossy(),
                "--session",
                "s2",
                "--require-migrated-policy",
            ])
            .stdin(Stdio::null())
            .output()?;
        assert!(
            !out2.status.success(),
            "mcp-stdio must reject daemon serving wrong db_path"
        );
        Ok(())
    })();

    let _ = unverified_daemon.kill();
    let _ = unverified_daemon.wait();
    check_res
}
