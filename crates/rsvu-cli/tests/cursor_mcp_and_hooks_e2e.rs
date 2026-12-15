//! End-to-end differential tests for Cursor adapter, MCP 4-tool set, and Cursor hooks (`DRS-205`).
#![forbid(unsafe_code)]

use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::{self, Receiver};
use std::time::Duration;

use rusqlite::{Connection, params};
use serde_json::{Value, json};

use rsvu_daemon::{DaemonConfig, DaemonServer};
use rsvu_ipc::RuntimePaths;

struct TestEnv {
    repo_a_main: PathBuf,
    repo_a_ssh: PathBuf,
    repo_b_main: PathBuf,
    _cursor_db: PathBuf,
    rsvu_db: PathBuf,
}

fn setup_cursor_env(base: &Path) -> Result<TestEnv, Box<dyn std::error::Error>> {
    let repo_a_main = base.join("repo_a_main");
    let repo_a_feat = base.join("repo_a_feat");
    let repo_b_main = base.join("repo_b_main");
    let repo_a_ssh = repo_a_main.join(".ssh");
    fs::create_dir_all(repo_a_main.join("packages/pay"))?;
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

    let fixture_root =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/frozen/cursor_v1");
    let ds_raw = fs::read_to_string(fixture_root.join("sources/cursor_dataset.json"))?
        .replace("__REPO_A_MAIN__", &repo_a_main.to_string_lossy())
        .replace("__REPO_A_FEAT__", &repo_a_feat.to_string_lossy())
        .replace("__REPO_B_MAIN__", &repo_b_main.to_string_lossy())
        .replace("__REPO_A_SSH__", &repo_a_ssh.to_string_lossy());
    let dataset: Value = serde_json::from_str(&ds_raw)?;

    let cursor_db = base.join("state.vscdb");
    let c = Connection::open(&cursor_db)?;
    c.execute_batch(
        "PRAGMA journal_mode = WAL; CREATE TABLE cursorDiskKV (key TEXT PRIMARY KEY, value BLOB);",
    )?;
    for arr_key in ["phase1_composers", "phase1_bubbles"] {
        for item in dataset[arr_key].as_array().ok_or("phase1")? {
            c.execute(
                "INSERT INTO cursorDiskKV (key, value) VALUES (?1, ?2)",
                params![
                    item["key"].as_str().ok_or("k")?,
                    serde_json::to_string(&item["value"])?
                ],
            )?;
        }
    }

    let rsvu_db = base.join("rsvu.db");
    let out = Command::new(env!("CARGO_BIN_EXE_rsvu"))
        .args(["ingest-cursor", "--db"])
        .arg(&rsvu_db)
        .arg("--cursor-db")
        .arg(&cursor_db)
        .args(["--source-id", "cursor-frozen-v1"])
        .output()?;
    if !out.status.success() {
        return Err(format!(
            "ingest-cursor failed: {}",
            String::from_utf8_lossy(&out.stderr)
        )
        .into());
    }

    Ok(TestEnv {
        repo_a_main,
        repo_a_ssh,
        repo_b_main,
        _cursor_db: cursor_db,
        rsvu_db,
    })
}

fn spawn_line_reader<R: std::io::Read + Send + 'static>(reader: R) -> Receiver<String> {
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let mut br = BufReader::new(reader);
        loop {
            let mut line = String::new();
            match br.read_line(&mut line) {
                Ok(0) | Err(_) => break,
                Ok(_) => {
                    if tx
                        .send(line.trim_end_matches(['\r', '\n']).to_owned())
                        .is_err()
                    {
                        break;
                    }
                }
            }
        }
    });
    rx
}

fn write_line(w: &mut impl Write, val: &Value) -> Result<(), Box<dyn std::error::Error>> {
    writeln!(w, "{}", serde_json::to_string(val)?)?;
    w.flush()?;
    Ok(())
}

fn call_mcp(
    stdin: &mut impl Write,
    rx: &Receiver<String>,
    id: u64,
    tool: &str,
    args: Value,
) -> Result<Value, Box<dyn std::error::Error>> {
    write_line(
        stdin,
        &json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": "tools/call",
            "params": { "name": tool, "arguments": args }
        }),
    )?;
    let line = rx.recv_timeout(Duration::from_secs(5))?;
    Ok(serde_json::from_str(&line)?)
}

#[test]
fn frozen_cursor_v1_mcp_protocol_and_hook_differential_oracles_pass()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let env = setup_cursor_env(tmp.path())?;
    let _ = &env.repo_a_ssh;

    let rt_dir = tmp.path().join("rt");
    let paths = RuntimePaths::resolve(Some(&rt_dir))?;
    let mut server = DaemonServer::bind_and_start(DaemonConfig::with_defaults(
        paths.clone(),
        env.rsvu_db.clone(),
    ))?;
    let ctrl = server.controller();
    let d_handle = std::thread::spawn(move || {
        let _ = server.run();
    });

    // Discover a repo_b evidence coordinate via CLI for cross-repo denied oracle.
    let b_search_out = Command::new(env!("CARGO_BIN_EXE_rsvu"))
        .args(["search", "--socket"])
        .arg(&paths.socket_path)
        .args(["--cwd"])
        .arg(&env.repo_b_main)
        .args([
            "--host",
            "cursor",
            "--session",
            "probe-b",
            "--query",
            "forbidden_b_repo_isolation_token",
        ])
        .output()?;
    assert!(b_search_out.status.success());
    let b_json: Value = serde_json::from_slice(&b_search_out.stdout)?;
    let b_ev = &b_json["hits"][0]["evidence"][0];

    let mut mcp: Child = Command::new(env!("CARGO_BIN_EXE_rsvu"))
        .args(["mcp-stdio", "--cwd"])
        .arg(&env.repo_a_main)
        .args(["--host", "cursor", "--session", "mcp-a", "--socket"])
        .arg(&paths.socket_path)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    let mut mcp_in = mcp.stdin.take().ok_or("stdin")?;
    let mcp_rx = spawn_line_reader(mcp.stdout.take().ok_or("stdout")?);

    write_line(
        &mut mcp_in,
        &json!({"jsonrpc":"2.0","id":1,"method":"initialize"}),
    )?;
    let _ = mcp_rx.recv_timeout(Duration::from_secs(5))?;
    write_line(
        &mut mcp_in,
        &json!({"jsonrpc":"2.0","id":2,"method":"tools/list"}),
    )?;
    let list_resp: Value = serde_json::from_str(&mcp_rx.recv_timeout(Duration::from_secs(5))?)?;
    let names: Vec<&str> = list_resp["result"]["tools"]
        .as_array()
        .ok_or("tools")?
        .iter()
        .filter_map(|t| t["name"].as_str())
        .collect();
    for expected in [
        "rsvu_search",
        "rsvu_project_context",
        "rsvu_read_evidence",
        "rsvu_hook_prompt",
    ] {
        assert!(names.contains(&expected), "missing tool {expected}");
    }

    let fixture_root =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/frozen/cursor_v1");
    let mcp_oracles: Value = serde_json::from_str(&fs::read_to_string(
        fixture_root.join("oracles/mcp_protocol_cases.json"),
    )?)?;
    let mut next_id = 10_u64;
    for case in mcp_oracles["cases"].as_array().ok_or("cases")? {
        next_id += 1;
        let cid = case["id"].as_str().ok_or("id")?;
        let tool = case["tool"].as_str().ok_or("tool")?;
        let mut args = case["arguments"].clone();
        if let Some(roles) = args.get("target_cwds_roles").and_then(Value::as_array) {
            let cwds: Vec<Value> = roles
                .iter()
                .filter_map(Value::as_str)
                .map(|r| match r {
                    "repo_b_main" => json!(env.repo_b_main.to_string_lossy()),
                    _ => json!(env.repo_a_main.to_string_lossy()),
                })
                .collect();
            args.as_object_mut()
                .ok_or("obj")?
                .remove("target_cwds_roles");
            args.as_object_mut()
                .ok_or("obj")?
                .insert("target_cwds".to_owned(), Value::Array(cwds));
        }
        if case.get("target_role").and_then(Value::as_str) == Some("repo_b_evidence") {
            let map = args.as_object_mut().ok_or("obj")?;
            map.insert("host".into(), b_ev["host"].clone());
            map.insert("source_id".into(), b_ev["source_id"].clone());
            map.insert("session_id".into(), b_ev["session_id"].clone());
            map.insert("evidence_offset".into(), b_ev["evidence_offset"].clone());
        }

        let resp = call_mcp(&mut mcp_in, &mcp_rx, next_id, tool, args)?;
        if case["expect_jsonrpc_error"] == json!(true) {
            assert_eq!(
                resp["error"]["code"], case["expected_jsonrpc_code"],
                "case {cid}"
            );
            continue;
        }
        let res = &resp["result"];
        assert_eq!(
            res["isError"], case["expect_tool_error"],
            "case {cid}: {resp}"
        );
        if let Some(code) = case.get("expected_error_code").and_then(Value::as_str) {
            assert_eq!(
                res["structuredContent"]["error_code"],
                json!(code),
                "case {cid}"
            );
            continue;
        }
        let sc = &res["structuredContent"];
        if let Some(min_hits) = case.get("min_hits").and_then(Value::as_u64) {
            assert!(
                sc["hits"].as_array().ok_or("hits")?.len() as u64 >= min_hits,
                "case {cid}"
            );
        }
        if let Some(exact_hits) = case.get("exact_hits").and_then(Value::as_u64) {
            assert_eq!(
                sc["hits"].as_array().ok_or("hits")?.len() as u64,
                exact_hits,
                "case {cid}"
            );
        }
        if let Some(bad_list) = case.get("must_not_contain").and_then(Value::as_array) {
            let encoded = serde_json::to_string(sc)?;
            for bad in bad_list {
                let s = bad.as_str().ok_or("bad")?;
                assert!(!encoded.contains(s), "case {cid} leaked '{s}'");
            }
        }
        if case.get("verify_evidence_deep_read") == Some(&json!(true)) {
            let ev = &sc["items"][0]["evidence"][0];
            next_id += 1;
            let deep = call_mcp(
                &mut mcp_in,
                &mcp_rx,
                next_id,
                "rsvu_read_evidence",
                json!({
                    "host": ev["host"],
                    "source_id": ev["source_id"],
                    "session_id": ev["session_id"],
                    "evidence_offset": ev["evidence_offset"]
                }),
            )?;
            assert_eq!(deep["result"]["isError"], json!(false), "deep read: {deep}");
            assert!(
                !deep["result"]["structuredContent"]["messages"]
                    .as_array()
                    .ok_or("msgs")?
                    .is_empty()
            );
        }
    }

    // Run every Cursor hook differential oracle and round-trip cited coordinates through MCP.
    let hook_oracles: Value = serde_json::from_str(&fs::read_to_string(
        fixture_root.join("oracles/cursor_hook_cases.json"),
    )?)?;
    for (idx, hcase) in hook_oracles["cases"]
        .as_array()
        .ok_or("hcases")?
        .iter()
        .enumerate()
    {
        let hid = hcase["id"].as_str().ok_or("hid")?;
        let audit_file = tmp.path().join(format!("hook_audit_{idx}.json"));
        let sock = if hcase.get("use_missing_socket") == Some(&json!(true)) {
            tmp.path().join("nonexistent.sock")
        } else {
            paths.socket_path.clone()
        };
        let mut stdin_val = hcase.get("stdin").cloned().unwrap_or(json!({}));
        if hcase.get("cwd_role").and_then(Value::as_str) == Some("repo_a_main")
            && let Some(obj) = stdin_val.as_object_mut()
        {
            obj.insert("cwd".into(), json!(env.repo_a_main.to_string_lossy()));
        }
        let raw_stdin = if let Some(raw) = hcase.get("raw_stdin").and_then(Value::as_str) {
            raw.to_owned()
        } else {
            serde_json::to_string(&stdin_val)?
        };
        let mut child = Command::new(env!("CARGO_BIN_EXE_rsvu"))
            .args(["hook-cursor", "--socket"])
            .arg(&sock)
            .args(["--audit-json"])
            .arg(&audit_file)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()?;
        child
            .stdin
            .take()
            .ok_or("hook stdin")?
            .write_all(raw_stdin.as_bytes())?;
        let out = child.wait_with_output()?;
        assert!(out.status.success(), "hook {hid} non-zero exit");
        let resp: Value = serde_json::from_slice(&out.stdout)?;
        assert_eq!(resp["continue"], hcase["expect_continue"], "hook {hid}");
        if let Some(perm) = hcase.get("expect_permission") {
            assert_eq!(resp["permission"], *perm, "hook {hid}");
        }
        let ctx_str = resp
            .get("additional_context")
            .and_then(Value::as_str)
            .unwrap_or("");
        assert_eq!(
            !ctx_str.is_empty(),
            hcase["expect_context_non_empty"] == json!(true),
            "hook {hid}: {resp}"
        );

        if let Some(coord_host) = hcase.get("expect_coordinate_host").and_then(Value::as_str) {
            let (source_id, sess_id, off) = extract_first_coordinate(ctx_str, coord_host)
                .ok_or_else(|| format!("missing coordinate in hook output: {ctx_str}"))?;
            next_id += 1;
            let deep = call_mcp(
                &mut mcp_in,
                &mcp_rx,
                next_id,
                "rsvu_read_evidence",
                json!({
                    "host": coord_host,
                    "source_id": source_id,
                    "session_id": sess_id,
                    "evidence_offset": off
                }),
            )?;
            assert_eq!(
                deep["result"]["isError"],
                json!(false),
                "hook->MCP failed: {deep}"
            );
        }
        if let Some(reason) = hcase.get("expect_degraded_reason").and_then(Value::as_str) {
            let audit: Value = serde_json::from_str(&fs::read_to_string(&audit_file)?)?;
            assert_eq!(audit["degraded_reason"], json!(reason), "hook {hid} audit");
        }
    }

    drop(mcp_in);
    let _ = mcp.wait();
    ctrl.request_stop();
    let _ = d_handle.join();

    // Verify authorized cross-project MCP search succeeds only when server enables opt-in.
    let rt_cross = tmp.path().join("rt_cross");
    let paths_cross = RuntimePaths::resolve(Some(&rt_cross))?;
    let mut cross_cfg = DaemonConfig::with_defaults(paths_cross.clone(), env.rsvu_db);
    cross_cfg.allow_cross_project_queries = true;
    let mut cross_srv = DaemonServer::bind_and_start(cross_cfg)?;
    let cross_ctrl = cross_srv.controller();
    let cross_handle = std::thread::spawn(move || {
        let _ = cross_srv.run();
    });
    let mut cmcp = Command::new(env!("CARGO_BIN_EXE_rsvu"))
        .args(["mcp-stdio", "--cwd"])
        .arg(&env.repo_a_main)
        .args(["--host", "cursor", "--session", "mcp-cross", "--socket"])
        .arg(&paths_cross.socket_path)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()?;
    let mut cmcp_in = cmcp.stdin.take().ok_or("stdin")?;
    let cmcp_rx = spawn_line_reader(cmcp.stdout.take().ok_or("stdout")?);
    write_line(
        &mut cmcp_in,
        &json!({"jsonrpc":"2.0","id":1,"method":"initialize"}),
    )?;
    let _ = cmcp_rx.recv_timeout(Duration::from_secs(5))?;
    let xresp = call_mcp(
        &mut cmcp_in,
        &cmcp_rx,
        2,
        "rsvu_search",
        json!({
            "query": "forbidden_b_repo_isolation_token",
            "allow_cross_project": true,
            "target_cwds": [env.repo_b_main.to_string_lossy()]
        }),
    )?;
    assert_eq!(
        xresp["result"]["isError"],
        json!(false),
        "authorized cross failed: {xresp}"
    );
    assert!(
        !xresp["result"]["structuredContent"]["hits"]
            .as_array()
            .ok_or("hits")?
            .is_empty()
    );
    drop(cmcp_in);
    let _ = cmcp.wait();
    cross_ctrl.request_stop();
    let _ = cross_handle.join();
    Ok(())
}

fn extract_first_coordinate(text: &str, host: &str) -> Option<(String, String, u64)> {
    let needle = format!("source: {host}:");
    let idx = text.find(&needle)?;
    let rest = &text[idx + needle.len()..];
    let (src_sess, after_space) = rest.split_once(' ')?;
    let (source_id, session_id) = src_sess.split_once('/')?;
    let off_start = after_space.find("#off=")? + 5;
    let digits: String = after_space[off_start..]
        .chars()
        .take_while(char::is_ascii_digit)
        .collect();
    let off = digits.parse::<u64>().ok()?;
    Some((source_id.to_owned(), session_id.to_owned(), off))
}
