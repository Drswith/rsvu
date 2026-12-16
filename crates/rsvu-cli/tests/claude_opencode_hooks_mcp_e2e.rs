//! End-to-end binary tests for `ingest-claude`, `ingest-opencode`, `hook-claude`,
//! `hook-opencode`, and cross-host MCP `mcp-stdio` flows (`DRS-206`).
#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use rusqlite::{Connection, params};
use serde_json::{Value, json};

struct DualEnv {
    repo_a_main: PathBuf,
    repo_a_feat: PathBuf,
    repo_b_main: PathBuf,
    rsvu_db: PathBuf,
    claude_jsonl: PathBuf,
    opencode_db: PathBuf,
    opencode_jsonl: PathBuf,
}

fn setup_dual_env(base: &Path) -> Result<DualEnv, Box<dyn std::error::Error>> {
    let repo_a_main = base.join("repo_a_main");
    let repo_a_feat = base.join("repo_a_feat");
    let repo_b_main = base.join("repo_b_main");
    let repo_a_ssh = repo_a_main.join(".ssh");
    fs::create_dir_all(repo_a_main.join("packages/gateway"))?;
    fs::create_dir_all(repo_a_main.join("packages/cache"))?;
    fs::create_dir_all(&repo_a_ssh)?;
    fs::create_dir_all(&repo_b_main)?;
    for d in [&repo_a_main, &repo_b_main] {
        Command::new("git").current_dir(d).args(["init"]).output()?;
        Command::new("git")
            .current_dir(d)
            .args(["config", "user.email", "t@rsvu.local"])
            .output()?;
        Command::new("git")
            .current_dir(d)
            .args(["config", "user.name", "Test"])
            .output()?;
        fs::write(d.join("README.md"), "seed\n")?;
        Command::new("git")
            .current_dir(d)
            .args(["add", "README.md"])
            .output()?;
        Command::new("git")
            .current_dir(d)
            .args(["commit", "-m", "init"])
            .output()?;
    }
    Command::new("git")
        .current_dir(&repo_a_main)
        .args([
            "worktree",
            "add",
            "-b",
            "feat",
            &repo_a_feat.to_string_lossy(),
        ])
        .output()?;

    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let cc_raw =
        fs::read_to_string(root.join("fixtures/frozen/claude_v1/sources/claude_wt_main.jsonl"))?
            .replace("__REPO_A_MAIN__", &repo_a_main.to_string_lossy())
            .replace("__REPO_A_SSH__", &repo_a_ssh.to_string_lossy());
    let claude_jsonl = base.join("claude_main.jsonl");
    fs::write(&claude_jsonl, cc_raw)?;

    let oc_raw =
        fs::read_to_string(root.join("fixtures/frozen/opencode_v1/sources/opencode_dataset.json"))?
            .replace("__REPO_A_MAIN__", &repo_a_main.to_string_lossy())
            .replace("__REPO_A_FEAT__", &repo_a_feat.to_string_lossy())
            .replace("__REPO_B_MAIN__", &repo_b_main.to_string_lossy())
            .replace("__REPO_A_SSH__", &repo_a_ssh.to_string_lossy());
    let ds: Value = serde_json::from_str(&oc_raw)?;
    let opencode_db = base.join("opencode.db");
    let c = Connection::open(&opencode_db)?;
    c.execute_batch(
        "PRAGMA journal_mode = WAL;
         CREATE TABLE project (id TEXT PRIMARY KEY, worktree TEXT NOT NULL);
         CREATE TABLE session (id TEXT PRIMARY KEY, project_id TEXT, directory TEXT NOT NULL, time_created INTEGER NOT NULL);
         CREATE TABLE message (id TEXT PRIMARY KEY, session_id TEXT NOT NULL, time_created INTEGER NOT NULL, data TEXT NOT NULL);
         CREATE TABLE part (id TEXT PRIMARY KEY, message_id TEXT NOT NULL, session_id TEXT NOT NULL, time_created INTEGER NOT NULL, data TEXT NOT NULL);",
    )?;
    for p in ds["projects"].as_array().ok_or("projects")? {
        c.execute(
            "INSERT INTO project (id, worktree) VALUES (?1, ?2)",
            params![p["id"].as_str(), p["worktree"].as_str()],
        )?;
    }
    for s in ds["sessions"].as_array().ok_or("sessions")? {
        c.execute(
            "INSERT INTO session (id, project_id, directory, time_created) VALUES (?1, ?2, ?3, ?4)",
            params![
                s["id"].as_str(),
                s["project_id"].as_str(),
                s["directory"].as_str(),
                s["time_created"].as_i64()
            ],
        )?;
    }
    for m in ds["messages"].as_array().ok_or("messages")? {
        c.execute(
            "INSERT INTO message (id, session_id, time_created, data) VALUES (?1, ?2, ?3, ?4)",
            params![
                m["id"].as_str(),
                m["session_id"].as_str(),
                m["time_created"].as_i64(),
                serde_json::to_string(&m["data"])?
            ],
        )?;
    }
    for p in ds["phase1_parts"].as_array().ok_or("parts")? {
        c.execute("INSERT INTO part (id, message_id, session_id, time_created, data) VALUES (?1, ?2, ?3, ?4, ?5)",
            params![p["id"].as_str(), p["message_id"].as_str(), p["session_id"].as_str(), p["time_created"].as_i64(), serde_json::to_string(&p["data"])?])?;
    }

    let oc_jl_raw =
        fs::read_to_string(root.join("fixtures/frozen/opencode_v1/sources/opencode_stream.jsonl"))?
            .replace("__REPO_A_MAIN__", &repo_a_main.to_string_lossy());
    let opencode_jsonl = base.join("opencode_stream.jsonl");
    fs::write(&opencode_jsonl, oc_jl_raw)?;

    let rsvu_db = base.join("rsvu.db");
    Ok(DualEnv {
        repo_a_main,
        repo_a_feat,
        repo_b_main,
        rsvu_db,
        claude_jsonl,
        opencode_db,
        opencode_jsonl,
    })
}

fn start_daemon_bg(
    db_path: &Path,
    runtime_dir: &Path,
) -> Result<Child, Box<dyn std::error::Error>> {
    let child = Command::new(env!("CARGO_BIN_EXE_rsvu"))
        .args([
            "daemon",
            "--db",
            &db_path.to_string_lossy(),
            "--runtime-dir",
            &runtime_dir.to_string_lossy(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()?;
    let sock = runtime_dir.join("rsvu.sock");
    for _ in 0..80 {
        if sock.exists() {
            return Ok(child);
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    Err("daemon socket timed out".into())
}

fn run_hook_json(
    subcmd: &str,
    args: &[&str],
    stdin_json: &str,
) -> Result<(Option<i32>, Value), Box<dyn std::error::Error>> {
    let mut child = Command::new(env!("CARGO_BIN_EXE_rsvu"))
        .arg(subcmd)
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    if let Some(mut sin) = child.stdin.take() {
        sin.write_all(stdin_json.as_bytes())?;
    }
    let out = child.wait_with_output()?;
    let body: Value = serde_json::from_slice(&out.stdout)?;
    Ok((out.status.code(), body))
}

fn run_cli(args: &[&str]) -> Result<std::process::Output, Box<dyn std::error::Error>> {
    Ok(Command::new(env!("CARGO_BIN_EXE_rsvu"))
        .args(args)
        .output()?)
}

#[test]
fn claude_opencode_ingest_hooks_and_mcp_e2e_oracles() -> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let env = setup_dual_env(tmp.path())?;
    let bin = env!("CARGO_BIN_EXE_rsvu");
    let db_s = env.rsvu_db.to_string_lossy().into_owned();
    let repo_a_s = env.repo_a_main.to_string_lossy().into_owned();

    let cc_out = run_cli(&[
        "ingest-claude",
        "--db",
        &db_s,
        "--jsonl",
        &env.claude_jsonl.to_string_lossy(),
        "--cwd",
        &env.repo_a_main.join("packages/gateway").to_string_lossy(),
    ])?;
    assert!(
        cc_out.status.success(),
        "{}",
        String::from_utf8_lossy(&cc_out.stderr)
    );
    let oc_sql_out = run_cli(&[
        "ingest-opencode",
        "--db",
        &db_s,
        "--opencode-db",
        &env.opencode_db.to_string_lossy(),
        "--cwd",
        &repo_a_s,
    ])?;
    assert!(
        oc_sql_out.status.success(),
        "{}",
        String::from_utf8_lossy(&oc_sql_out.stderr)
    );
    let oc_jl_out = run_cli(&[
        "ingest-opencode",
        "--db",
        &db_s,
        "--jsonl",
        &env.opencode_jsonl.to_string_lossy(),
        "--cwd",
        &env.repo_a_main.join("packages/cache").to_string_lossy(),
    ])?;
    assert!(
        oc_jl_out.status.success(),
        "{}",
        String::from_utf8_lossy(&oc_jl_out.stderr)
    );

    // 2. Start daemon & verify hook-claude + hook-opencode differential oracles
    let runtime_dir = tmp.path().join("run");
    fs::create_dir_all(&runtime_dir)?;
    let mut daemon = start_daemon_bg(&env.rsvu_db, &runtime_dir)?;
    let rt_s = runtime_dir.to_string_lossy().into_owned();

    let res = (|| -> Result<(), Box<dyn std::error::Error>> {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let cc_oracles: Value = serde_json::from_str(&fs::read_to_string(
            root.join("fixtures/frozen/claude_v1/oracles/claude_hook_cases.json"),
        )?)?;
        for case in cc_oracles["cases"].as_array().ok_or("cc_cases")? {
            let cid = case["id"].as_str().ok_or("cid")?;
            let audit = tmp.path().join(format!("audit_{cid}.json"));
            let missing_rt = tmp.path().join("missing_rt");
            let rt_arg = if case["force_missing_socket"].as_bool() == Some(true) {
                missing_rt.to_string_lossy().into_owned()
            } else {
                rt_s.clone()
            };
            let mut payload = json!({
                "hook_event_name": case["event"],
                "cwd": env.repo_a_main.join("packages/gateway"),
            });
            if case["omit_session"].as_bool() != Some(true) {
                payload["session_id"] = json!("cc-hook-s1");
            }
            if let Some(p) = case.get("prompt").and_then(Value::as_str) {
                payload["prompt"] = json!(p);
            }
            if let Some(t) = case.get("tool_name").and_then(Value::as_str) {
                payload["tool_name"] = json!(t);
                payload["tool_input"] = json!({
                    "file_path": case.get("file_path").and_then(Value::as_str).unwrap_or(""),
                    "command": case.get("command").and_then(Value::as_str).unwrap_or(""),
                });
            }
            let (code, body) = run_hook_json(
                "hook-claude",
                &[
                    "--runtime-dir",
                    &rt_arg,
                    "--audit-json",
                    &audit.to_string_lossy(),
                ],
                &payload.to_string(),
            )?;
            assert_eq!(code, Some(0), "{cid} exit");
            assert!(
                body["hookSpecificOutput"]
                    .get("permissionDecision")
                    .is_none(),
                "PreToolUse hook must never override tool permissions: {body}"
            );
            let has_ctx = body["hookSpecificOutput"]["additionalContext"]
                .as_str()
                .is_some_and(|s| !s.is_empty());
            assert_eq!(
                Some(has_ctx),
                case["expect_has_additional_context"].as_bool(),
                "{cid}: {body}"
            );
            if let Some(exp_deg) = case.get("expect_degraded_reason").and_then(Value::as_str) {
                let aud: Value = serde_json::from_str(&fs::read_to_string(&audit)?)?;
                assert_eq!(aud["degraded_reason"].as_str(), Some(exp_deg), "{cid}");
            }
        }

        let oc_oracles: Value = serde_json::from_str(&fs::read_to_string(
            root.join("fixtures/frozen/opencode_v1/oracles/opencode_hook_cases.json"),
        )?)?;
        for case in oc_oracles["cases"].as_array().ok_or("oc_cases")? {
            let cid = case["id"].as_str().ok_or("cid")?;
            let audit = tmp.path().join(format!("audit_{cid}.json"));
            let missing_rt = tmp.path().join("missing_rt2");
            let rt_arg = if case["force_missing_socket"].as_bool() == Some(true) {
                missing_rt.to_string_lossy().into_owned()
            } else {
                rt_s.clone()
            };
            let mut payload = json!({
                "event": case["event"],
                "directory": env.repo_a_feat,
            });
            if case["omit_session"].as_bool() != Some(true) {
                payload["sessionID"] = json!("oc-hook-s1");
            }
            if let Some(p) = case.get("prompt").and_then(Value::as_str) {
                payload["prompt"] = json!(p);
            }
            if let Some(t) = case.get("tool").and_then(Value::as_str) {
                payload["tool"] = json!(t);
                payload["args"] =
                    json!({ "command": case.get("command").and_then(Value::as_str).unwrap_or("") });
            }
            let (code, body) = run_hook_json(
                "hook-opencode",
                &[
                    "--runtime-dir",
                    &rt_arg,
                    "--audit-json",
                    &audit.to_string_lossy(),
                ],
                &payload.to_string(),
            )?;
            assert_eq!(code, Some(0), "{cid} exit");
            if let Some(sys_exp) = case.get("expect_system_nonempty").and_then(Value::as_bool) {
                let sys_ok = body["system"].as_array().is_some_and(|a| !a.is_empty());
                assert_eq!(sys_ok, sys_exp, "{cid}: {body}");
            }
            assert!(
                body.get("allow").is_none(),
                "OpenCode tool hook must never emit allow override: {body}"
            );
            if let Some(ctx_exp) = case
                .get("expect_has_additional_context")
                .and_then(Value::as_bool)
            {
                let has_ctx = body["additionalContext"]
                    .as_str()
                    .is_some_and(|s| !s.is_empty());
                assert_eq!(has_ctx, ctx_exp, "{cid}: {body}");
            }
        }

        // 3. Cross-host MCP stdio (`--host opencode` searching repo_b denied without flag, searching repo_a works!)
        let mut mcp = Command::new(bin)
            .args([
                "mcp-stdio",
                "--runtime-dir",
                &rt_s,
                "--cwd",
                &env.repo_a_feat.to_string_lossy(),
                "--host",
                "opencode",
                "--session",
                "oc-mcp-1",
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()?;
        let mut sin = mcp.stdin.take().ok_or("stdin")?;
        let mut sout = BufReader::new(mcp.stdout.take().ok_or("stdout")?);
        let calls = [
            json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}),
            json!({"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"rsvu_search","arguments":{"query":"lru_shard_policy"}}}),
            json!({"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"rsvu_project_context","arguments":{"prompt":"rate_limiter_v3","mode":"active"}}}),
            json!({"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"rsvu_search","arguments":{"query":"opencoderepobisolation44","target_cwds":[env.repo_b_main],"allow_cross_project":false}}}),
        ];
        for req in &calls {
            writeln!(sin, "{req}")?;
        }
        sin.flush()?;

        let mut by_id: BTreeMap<i64, Value> = BTreeMap::new();
        for _ in 0..4 {
            let mut l = String::new();
            sout.read_line(&mut l)?;
            let v: Value = serde_json::from_str(&l)?;
            let id = v["id"].as_i64().ok_or("mcp id")?;
            by_id.insert(id, v);
        }

        let search_json = &by_id[&2]["result"]["structuredContent"];
        assert!(!search_json["hits"].as_array().ok_or("hits")?.is_empty());

        let ctx_json = &by_id[&3]["result"]["structuredContent"];
        let cc_item = ctx_json["items"]
            .as_array()
            .ok_or("items")?
            .iter()
            .find(|it| {
                it["summary_text"]
                    .as_str()
                    .is_some_and(|s| s.contains("rate_limiter_v3"))
            })
            .ok_or("opencode mcp failed to recall claude-code confirmed repo decision")?;
        let cc_ev = &cc_item["evidence"][0];
        assert_eq!(cc_ev["host"].as_str(), Some("claude-code"));

        assert_eq!(
            by_id[&4]["result"]["isError"].as_bool(),
            Some(true),
            "cross-project without flag must fail closed"
        );

        let ev_req = json!({
            "jsonrpc": "2.0",
            "id": 5,
            "method": "tools/call",
            "params": {
                "name": "rsvu_read_evidence",
                "arguments": {
                    "host": cc_ev["host"],
                    "source_id": cc_ev["source_id"],
                    "session_id": cc_ev["session_id"],
                    "evidence_offset": cc_ev["evidence_offset"]
                }
            }
        });
        writeln!(sin, "{ev_req}")?;
        sin.flush()?;
        drop(sin);

        let mut ev_line = String::new();
        sout.read_line(&mut ev_line)?;
        let ev_resp: Value = serde_json::from_str(&ev_line)?;
        let _ = mcp.wait();
        let ev_sc = &ev_resp["result"]["structuredContent"];
        assert_eq!(ev_sc["host"].as_str(), Some("claude-code"));
        assert!(!ev_sc["messages"].as_array().ok_or("ev msgs")?.is_empty());
        Ok(())
    })();

    let _ = daemon.kill();
    let _ = daemon.wait();
    res
}
