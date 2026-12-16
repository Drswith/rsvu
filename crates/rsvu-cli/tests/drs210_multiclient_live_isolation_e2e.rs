//! Concurrent four-client live isolation, secret redaction, evidence provenance traceability,
//! session forgetting, and single-client independent rollback (`DRS-210`).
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
        "rsvu {args:?} failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    Ok(serde_json::from_slice(&out.stdout)?)
}

fn init_git(dir: &Path) -> Result<(), Box<dyn std::error::Error>> {
    fs::create_dir_all(dir)?;
    for a in [
        &["init"][..],
        &["config", "user.email", "t@rsvu.local"][..],
        &["config", "user.name", "T"][..],
    ] {
        assert!(
            Command::new("git")
                .current_dir(dir)
                .args(a)
                .output()?
                .status
                .success()
        );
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

fn wait_daemon(rt_s: &str, db_s: &str, rt_dir: &Path) -> Result<Child, Box<dyn std::error::Error>> {
    let sock = rt_dir.join("rsvu.sock");
    let child = Command::new(rsvu_bin())
        .args([
            "daemon",
            "--runtime-dir",
            rt_s,
            "--db",
            db_s,
            "--memory-profile",
            "baseline",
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

fn run_sh_hook(cmd: &str, payload: &Value) -> Result<Value, Box<dyn std::error::Error>> {
    let mut child = Command::new("sh")
        .args(["-c", cmd])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()?;
    if let Some(mut sin) = child.stdin.take() {
        writeln!(sin, "{payload}")?;
    }
    let out = child.wait_with_output()?;
    assert!(out.status.success(), "hook failed: {cmd}");
    Ok(serde_json::from_slice(&out.stdout)?)
}

fn call_mcp_query(args: &[String], cwd: &Path, prompt: &str) -> Result<Vec<Value>, String> {
    let mut mcp = Command::new(rsvu_bin())
        .args(args)
        .current_dir(cwd)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|e| e.to_string())?;
    let mut sin = mcp.stdin.take().ok_or_else(|| "mcp stdin".to_owned())?;
    let mut sout = BufReader::new(mcp.stdout.take().ok_or_else(|| "mcp stdout".to_owned())?);
    writeln!(
        sin,
        "{}",
        json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{}})
    )
    .map_err(|e| e.to_string())?;
    writeln!(sin, "{}", json!({"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"rsvu_project_context","arguments":{"prompt":prompt,"mode":"active"}}})).map_err(|e| e.to_string())?;
    sin.flush().map_err(|e| e.to_string())?;
    drop(sin);

    let mut by_id: BTreeMap<i64, Value> = BTreeMap::new();
    for _ in 0..2 {
        let mut l = String::new();
        sout.read_line(&mut l).map_err(|e| e.to_string())?;
        let v: Value = serde_json::from_str(&l).map_err(|e| e.to_string())?;
        by_id.insert(v["id"].as_i64().ok_or_else(|| "mcp id".to_owned())?, v);
    }
    let st = mcp.wait().map_err(|e| e.to_string())?;
    if !st.success() {
        return Err(format!("mcp-stdio exited {st}"));
    }
    Ok(by_id[&2]["result"]["structuredContent"]["items"]
        .as_array()
        .cloned()
        .unwrap_or_default())
}

#[test]
fn four_client_concurrent_isolation_provenance_forgetting_and_cursor_rollback()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let base = tmp.path();
    let (repo_a, repo_b) = (base.join("repo_a"), base.join("repo_b"));
    init_git(&repo_a)?;
    init_git(&repo_b)?;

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
    let (db_s, rt_s, lc_s, ld_s, li_s, ra_s, rb_s) = (
        db.to_string_lossy().into_owned(),
        rt.to_string_lossy().into_owned(),
        leg_cfg.to_string_lossy().into_owned(),
        leg_data.to_string_lossy().into_owned(),
        leg_idx.to_string_lossy().into_owned(),
        repo_a.to_string_lossy().into_owned(),
        repo_b.to_string_lossy().into_owned(),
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

    let cdx_in = base.join("cdx.jsonl");
    fs::write(
        &cdx_in,
        format!(
            "{}\n{}\n{}\n{}\n",
            json!({"timestamp":"2026-12-16T01:00:00Z","type":"session_meta","payload":{"id":"cdx-a","cwd":repo_a}}),
            json!({"timestamp":"2026-12-16T01:00:01Z","type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"canonical rule `stage4_gate_alpha` always use bounded WAL pool; key sk-testsecretvalue1234567890"}]}}),
            json!({"timestamp":"2026-12-16T01:01:00Z","type":"session_meta","payload":{"id":"cdx-forget","cwd":repo_a}}),
            json!({"timestamp":"2026-12-16T01:01:01Z","type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"canonical rule `ephemeral_forgetting_omega99` never retain this rule"}]}}),
        ),
    )?;
    run_ok(&[
        "ingest-codex",
        "--db",
        &db_s,
        "--file",
        &cdx_in.to_string_lossy(),
        "--cwd",
        &ra_s,
        "--source-id",
        "seed-a",
        "--require-migrated-policy",
    ])?;

    let cl_in = base.join("cl_b.jsonl");
    fs::write(
        &cl_in,
        format!(
            "{}\n",
            json!({"type":"user","sessionId":"cl-b","uuid":"m1","cwd":repo_b,"timestamp":"2026-12-16T01:02:00Z","message":{"role":"user","content":"canonical rule `repo_b_isolated_v9` only inside repo_b"}})
        ),
    )?;
    run_ok(&[
        "ingest-claude",
        "--db",
        &db_s,
        "--jsonl",
        &cl_in.to_string_lossy(),
        "--cwd",
        &rb_s,
        "--source-id",
        "seed-b",
        "--require-migrated-policy",
    ])?;

    let (cdx_dir, cur_dir, cc_dir, oc_dir) = (
        base.join("c_cdx"),
        base.join("c_cur"),
        base.join("c_cc"),
        base.join("c_oc"),
    );
    for d in [&cdx_dir, &cur_dir, &cc_dir] {
        fs::create_dir_all(d)?;
    }
    fs::create_dir_all(oc_dir.join("plugins"))?;
    let cur_orig_mcp =
        json!({"mcpServers":{"deja":{"command":"/Users/example/.local/bin/deja","args":["mcp"]}}})
            .to_string();
    fs::write(cur_dir.join("mcp.json"), &cur_orig_mcp)?;
    fs::write(oc_dir.join("plugins/deja.js"), "// legacy\n")?;

    for (client, dir) in [
        ("codex", &cdx_dir),
        ("cursor", &cur_dir),
        ("claude-code", &cc_dir),
        ("opencode", &oc_dir),
    ] {
        let ds = dir.to_string_lossy().into_owned();
        let bs = base.join("bak").join(client).to_string_lossy().into_owned();
        run_ok(&[
            "cutover",
            "backup",
            "--client",
            client,
            "--client-dir",
            &ds,
            "--backup-dir",
            &bs,
        ])?;
        run_ok(&[
            "cutover",
            "apply",
            "--client",
            client,
            "--client-dir",
            &ds,
            "--backup-dir",
            &bs,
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
    }

    let mut daemon = wait_daemon(&rt_s, &db_s, &rt)?;
    let sim = (|| -> Result<(), Box<dyn std::error::Error>> {
        let cdx_h: Value = serde_json::from_str(&fs::read_to_string(cdx_dir.join("hooks.json"))?)?;
        let cdx_cmd = cdx_h["hooks"]["UserPromptSubmit"][0]["hooks"][0]["command"]
            .as_str()
            .ok_or("cdx")?;
        let cur_h: Value = serde_json::from_str(&fs::read_to_string(cur_dir.join("hooks.json"))?)?;
        let cur_cmd = cur_h["hooks"]["beforeSubmitPrompt"][0]["command"]
            .as_str()
            .ok_or("cur")?;
        let cc_h: Value = serde_json::from_str(&fs::read_to_string(cc_dir.join("settings.json"))?)?;
        let cc_cmd = cc_h["hooks"]["UserPromptSubmit"][0]["hooks"][0]["command"]
            .as_str()
            .ok_or("cc")?;

        let ctx_a = run_sh_hook(
            cdx_cmd,
            &json!({"hook_event_name":"UserPromptSubmit","session_id":"s1","cwd":repo_a,"prompt":"Check `stage4_gate_alpha` bounded WAL pool"}),
        )?;
        let txt_a = ctx_a["hookSpecificOutput"]["additionalContext"]
            .as_str()
            .ok_or("ctx_a")?;
        assert!(txt_a.contains("stage4_gate_alpha") && !txt_a.contains("sk-testsecretvalue"));

        let cur_out = run_sh_hook(
            cur_cmd,
            &json!({"hook_event_name":"beforeSubmitPrompt","conversation_id":"s2","cwd":repo_a,"prompt":"Check `stage4_gate_alpha` bounded WAL pool"}),
        )?;
        assert!(
            cur_out["additional_context"]
                .as_str()
                .is_some_and(|s| s.contains("stage4_gate_alpha"))
        );

        let cc_out = run_sh_hook(
            cc_cmd,
            &json!({"hook_event_name":"UserPromptSubmit","session_id":"s3","cwd":repo_b,"prompt":"Check `stage4_gate_alpha` bounded WAL pool"}),
        )?;
        assert!(cc_out.get("hookSpecificOutput").is_none());

        let oc_cfg: Value =
            serde_json::from_str(&fs::read_to_string(oc_dir.join("opencode.json"))?)?;
        let oc_args: Vec<String> = oc_cfg["mcp"]["rsvu"]["command"]
            .as_array()
            .ok_or("oc")?
            .iter()
            .skip(1)
            .filter_map(|v| v.as_str().map(str::to_owned))
            .collect();
        let cur_cfg: Value = serde_json::from_str(&fs::read_to_string(cur_dir.join("mcp.json"))?)?;
        let cur_args: Vec<String> = cur_cfg["mcpServers"]["rsvu"]["args"]
            .as_array()
            .ok_or("cur")?
            .iter()
            .filter_map(|v| v.as_str().map(str::to_owned))
            .collect();

        let (oc_items, cur_items) =
            std::thread::scope(|s| -> Result<(Vec<Value>, Vec<Value>), String> {
                let h1 = s.spawn(|| call_mcp_query(&oc_args, &repo_a, "stage4_gate_alpha"));
                let h2 = s.spawn(|| call_mcp_query(&cur_args, &repo_b, "repo_b_isolated_v9"));
                Ok((
                    h1.join().map_err(|_| "t1".to_owned())??,
                    h2.join().map_err(|_| "t2".to_owned())??,
                ))
            })?;
        let hit_a = oc_items
            .into_iter()
            .find(|it| {
                it["summary_text"]
                    .as_str()
                    .is_some_and(|s| s.contains("stage4_gate_alpha"))
            })
            .ok_or("oc_miss")?;
        let ev = &hit_a["evidence"][0];
        run_ok(&[
            "read-evidence",
            "--runtime-dir",
            &rt_s,
            "--cwd",
            &ra_s,
            "--host",
            "opencode",
            "--session",
            "ev-1",
            "--target-host",
            ev["host"].as_str().ok_or("h")?,
            "--target-source",
            ev["source_id"].as_str().ok_or("sid")?,
            "--target-session",
            ev["session_id"].as_str().ok_or("sess")?,
            "--offset",
            &ev["evidence_offset"].as_u64().ok_or("off")?.to_string(),
        ])?;
        assert!(cur_items.iter().any(|it| {
            it["summary_text"]
                .as_str()
                .is_some_and(|s| s.contains("repo_b_isolated_v9"))
        }));

        // Rollback Cursor independently while Codex keeps working.
        run_ok(&[
            "cutover",
            "rollback",
            "--client",
            "cursor",
            "--client-dir",
            &cur_dir.to_string_lossy(),
            "--backup-dir",
            &base.join("bak/cursor").to_string_lossy(),
        ])?;
        assert_eq!(fs::read_to_string(cur_dir.join("mcp.json"))?, cur_orig_mcp);
        assert!(!cur_dir.join("hooks.json").exists());
        let after = run_sh_hook(
            cdx_cmd,
            &json!({"hook_event_name":"UserPromptSubmit","session_id":"s4","cwd":repo_a,"prompt":"Check `stage4_gate_alpha` bounded WAL pool"}),
        )?;
        assert!(
            after["hookSpecificOutput"]["additionalContext"]
                .as_str()
                .is_some_and(|s| s.contains("stage4_gate_alpha"))
        );
        Ok(())
    })();

    let _ = daemon.kill();
    let _ = daemon.wait();
    sim?;

    run_ok(&[
        "forget-session",
        "--db",
        &db_s,
        "--host",
        "codex",
        "--source-id",
        "seed-a",
        "--session",
        "cdx-forget",
    ])?;
    let f_search = run_ok(&[
        "search",
        "--db",
        &db_s,
        "--cwd",
        &ra_s,
        "--host",
        "codex",
        "--session",
        "chk",
        "--query",
        "ephemeral_forgetting_omega99",
    ])?;
    assert!(f_search["hits"].as_array().is_some_and(Vec::is_empty));
    Ok(())
}
