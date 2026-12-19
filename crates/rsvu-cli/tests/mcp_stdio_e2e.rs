//! End-to-end subprocess tests for `rsvu mcp-stdio` daemon handshake, `notifications/cancelled`,
//! runtime zero-Tokio / zero-SQLite checks, and macOS release footprint (`DRS-201`).
#![forbid(unsafe_code)]

use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::{self, Receiver};
use std::time::Duration;

use rsvu_core::SessionId;
use rsvu_daemon::{DaemonConfig, DaemonServer};
use rsvu_ipc::RuntimePaths;
use serde_json::{Value, json};

fn spawn_line_reader<R: std::io::Read + Send + 'static>(reader: R) -> Receiver<String> {
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let mut br = BufReader::new(reader);
        loop {
            let mut line = String::new();
            match br.read_line(&mut line) {
                Ok(0) | Err(_) => break,
                Ok(_) => {
                    let trimmed = line.trim_end_matches(['\r', '\n']).to_owned();
                    if tx.send(trimmed).is_err() {
                        break;
                    }
                }
            }
        }
    });
    rx
}

fn recv_json_timeout(
    rx: &Receiver<String>,
    timeout: Duration,
) -> Result<Value, Box<dyn std::error::Error>> {
    let line = rx.recv_timeout(timeout)?;
    Ok(serde_json::from_str(&line)?)
}

fn write_json_line(w: &mut impl Write, val: &Value) -> Result<(), Box<dyn std::error::Error>> {
    let s = serde_json::to_string(val)?;
    w.write_all(s.as_bytes())?;
    w.write_all(b"\n")?;
    w.flush()?;
    Ok(())
}

fn spawn_rsvu_mcp(
    cwd: &Path,
    socket_path: &Path,
    session: &str,
) -> Result<Child, Box<dyn std::error::Error>> {
    let bin = env!("CARGO_BIN_EXE_rsvu");
    let child = Command::new(bin)
        .args(["mcp-stdio", "--cwd"])
        .arg(cwd)
        .args(["--host", "codex", "--session", session, "--socket"])
        .arg(socket_path)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    Ok(child)
}

struct SeededDaemon {
    paths: RuntimePaths,
    repo: std::path::PathBuf,
    controller: rsvu_daemon::DaemonController,
    daemon_thread: std::thread::JoinHandle<()>,
}

fn setup_seeded_daemon(
    base: &Path,
    slow_steps: Option<u64>,
) -> Result<SeededDaemon, Box<dyn std::error::Error>> {
    let rt_dir = base.join("rt");
    let db_path = base.join("rsvu.db");
    let repo = base.join("repo");
    fs::create_dir_all(repo.join(".git"))?;

    let jsonl = base.join("seed.jsonl");
    let lines = [
        json!({
            "timestamp": "2026-12-10T10:00:00Z",
            "type": "session_meta",
            "payload": { "session_id": "s-e2e-seed", "cwd": repo.to_string_lossy() }
        }),
        json!({
            "timestamp": "2026-12-10T10:00:05Z",
            "role": "user",
            "id": "m-seed-1",
            "content": "拍板确认：支付幂等键必须携带 tenant_id packages/pay/idempotency.rs"
        }),
    ];
    fs::write(
        &jsonl,
        lines
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join("\n")
            + "\n",
    )?;

    let ingest_out = Command::new(env!("CARGO_BIN_EXE_rsvu"))
        .args(["ingest-codex", "--db"])
        .arg(&db_path)
        .arg("--file")
        .arg(&jsonl)
        .arg("--cwd")
        .arg(&repo)
        .output()?;
    if !ingest_out.status.success() {
        return Err(format!(
            "ingest-codex failed: {}",
            String::from_utf8_lossy(&ingest_out.stderr)
        )
        .into());
    }

    let paths = RuntimePaths::resolve(Some(&rt_dir))?;
    let mut cfg = DaemonConfig::with_defaults(paths.clone(), db_path);
    cfg.test_slow_query_steps = slow_steps;
    let mut server = DaemonServer::bind_and_start(cfg)?;
    let controller = server.controller();
    let handle = std::thread::spawn(move || {
        let _ = server.run();
    });
    Ok(SeededDaemon {
        paths,
        repo,
        controller,
        daemon_thread: handle,
    })
}

#[test]
fn e2e_daemon_mcp_handshake_tools_and_cancelled_slow_query()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let SeededDaemon {
        paths,
        repo,
        controller,
        daemon_thread,
    } = setup_seeded_daemon(tmp.path(), Some(150_000_000))?;

    let mut child = spawn_rsvu_mcp(&repo, &paths.socket_path, "s-e2e-1")?;
    let mut stdin = child.stdin.take().ok_or("missing child stdin")?;
    let stdout = child.stdout.take().ok_or("missing child stdout")?;
    let rx = spawn_line_reader(stdout);

    write_json_line(
        &mut stdin,
        &json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-06-18",
                "capabilities": {},
                "clientInfo": { "name": "test-host", "version": "0.1.0" }
            }
        }),
    )?;
    let init_resp = recv_json_timeout(&rx, Duration::from_secs(3))?;
    assert_eq!(init_resp["id"], 1);
    assert_eq!(init_resp["result"]["protocolVersion"], "2025-06-18");

    write_json_line(
        &mut stdin,
        &json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }),
    )?;

    write_json_line(
        &mut stdin,
        &json!({ "jsonrpc": "2.0", "id": "list-1", "method": "tools/list" }),
    )?;
    let list_resp = recv_json_timeout(&rx, Duration::from_secs(3))?;
    assert_eq!(list_resp["id"], "list-1");
    let tools = list_resp["result"]["tools"]
        .as_array()
        .ok_or("tools array")?;
    assert!(tools.iter().any(|t| t["name"] == "rsvu_search"));
    assert!(tools.iter().any(|t| t["name"] == "rsvu_hook_prompt"));

    write_json_line(
        &mut stdin,
        &json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": { "name": "rsvu_search", "arguments": { "query": "tenant_id" } }
        }),
    )?;
    let search_resp = recv_json_timeout(&rx, Duration::from_secs(3))?;
    assert_eq!(search_resp["id"], 2);
    assert_eq!(search_resp["result"]["isError"], false);
    assert_eq!(
        search_resp["result"]["structuredContent"]["hits"]
            .as_array()
            .map(Vec::len),
        Some(1)
    );

    write_json_line(
        &mut stdin,
        &json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": { "name": "rsvu_hook_prompt", "arguments": { "prompt": "idempotency.rs tenant_id" } }
        }),
    )?;
    let hook_resp = recv_json_timeout(&rx, Duration::from_secs(3))?;
    assert_eq!(hook_resp["id"], 3);
    assert_eq!(hook_resp["result"]["isError"], false);
    assert_eq!(
        hook_resp["result"]["structuredContent"]["items"]
            .as_array()
            .map(Vec::len),
        Some(1)
    );

    // Out-of-bounds schema argument must return JSON-RPC -32602 rather than silently defaulting.
    write_json_line(
        &mut stdin,
        &json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": { "name": "rsvu_search", "arguments": { "query": "tenant_id", "limit": 999 } }
        }),
    )?;
    let bad_param_resp = recv_json_timeout(&rx, Duration::from_secs(3))?;
    assert_eq!(bad_param_resp["id"], 4);
    assert_eq!(bad_param_resp["error"]["code"].as_i64(), Some(-32602));

    // Trigger slow query then immediately cancel via MCP notifications/cancelled.
    write_json_line(
        &mut stdin,
        &json!({
            "jsonrpc": "2.0",
            "id": 99,
            "method": "tools/call",
            "params": { "name": "rsvu_search", "arguments": { "query": "__rsvu_test_slow_query__" } }
        }),
    )?;
    std::thread::sleep(Duration::from_millis(60));
    write_json_line(
        &mut stdin,
        &json!({
            "jsonrpc": "2.0",
            "method": "notifications/cancelled",
            "params": { "requestId": 99, "reason": "user_aborted" }
        }),
    )?;
    write_json_line(
        &mut stdin,
        &json!({ "jsonrpc": "2.0", "id": 100, "method": "ping" }),
    )?;

    let ping_resp = recv_json_timeout(&rx, Duration::from_secs(3))?;
    assert_eq!(ping_resp["id"], 100);
    // Late response for cancelled 99 must NEVER appear.
    assert!(rx.recv_timeout(Duration::from_millis(250)).is_err());

    drop(stdin);
    let status = child.wait()?;
    assert!(status.success(), "mcp-stdio exited non-zero: {status:?}");

    let (_, _, _, reads_cancelled) = controller.counts();
    assert!(
        reads_cancelled >= 1,
        "expected SQLite interrupt cancellation, got {reads_cancelled}"
    );
    controller.request_stop();
    let _ = daemon_thread.join();
    Ok(())
}

#[test]
fn e2e_runtime_zero_tokio_zero_sqlite_and_release_footprint()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let SeededDaemon {
        paths,
        repo,
        controller,
        daemon_thread,
    } = setup_seeded_daemon(tmp.path(), None)?;
    let _ = SessionId::parse("s-foot")?;

    let mut child = spawn_rsvu_mcp(&repo, &paths.socket_path, "s-foot")?;
    let pid = child.id().to_string();
    let mut stdin = child.stdin.take().ok_or("missing stdin")?;
    let rx = spawn_line_reader(child.stdout.take().ok_or("missing stdout")?);

    write_json_line(
        &mut stdin,
        &json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": { "protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": { "name": "fp", "version": "1" } }
        }),
    )?;
    let _ = recv_json_timeout(&rx, Duration::from_secs(3))?;
    write_json_line(
        &mut stdin,
        &json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }),
    )?;
    write_json_line(
        &mut stdin,
        &json!({ "jsonrpc": "2.0", "id": 2, "method": "ping" }),
    )?;
    let _ = recv_json_timeout(&rx, Duration::from_secs(3))?;

    // Check 1: Single OS thread (zero Tokio worker threads).
    let ps_flag = if cfg!(target_os = "linux") {
        "-T"
    } else {
        "-M"
    };
    let ps_out = Command::new("ps").args([ps_flag, "-p", &pid]).output()?;
    assert!(ps_out.status.success());
    let ps_str = String::from_utf8_lossy(&ps_out.stdout);
    let thread_lines = ps_str
        .lines()
        .skip(1)
        .filter(|l| !l.trim().is_empty())
        .count();
    assert_eq!(
        thread_lines, 1,
        "expected 1 thread (zero Tokio), ps -M:\n{ps_str}"
    );

    // Check 2: Zero SQLite files opened in forwarder process.
    if let Ok(lsof_out) = Command::new("lsof").args(["-p", &pid]).output()
        && lsof_out.status.success()
    {
        let lsof_str = String::from_utf8_lossy(&lsof_out.stdout);
        assert!(
            !lsof_str.contains(".db"),
            "mcp-stdio must never open SQLite db:\n{lsof_str}"
        );
    }

    // Check 3: Under --release, verify macOS physical footprint <= 2 MiB budget.
    #[cfg(all(target_os = "macos", not(debug_assertions)))]
    {
        let fp_out = Command::new("/usr/bin/footprint")
            .args(["-p", &pid, "-f", "bytes"])
            .output()?;
        assert!(
            fp_out.status.success(),
            "footprint failed: {}",
            String::from_utf8_lossy(&fp_out.stderr)
        );
        let fp_str = String::from_utf8_lossy(&fp_out.stdout);
        let bytes = parse_phys_footprint_bytes(&fp_str)
            .ok_or_else(|| format!("unable to parse phys_footprint from:\n{fp_str}"))?;
        eprintln!("rsvu mcp-stdio steady phys_footprint = {bytes} B");
        assert!(
            bytes <= 2 * 1024 * 1024,
            "mcp-stdio steady physical footprint ({bytes} B) exceeded 2 MiB budget"
        );
    }

    drop(stdin);
    let status = child.wait()?;
    assert!(status.success());
    controller.request_stop();
    let _ = daemon_thread.join();
    Ok(())
}

#[cfg(all(target_os = "macos", not(debug_assertions)))]
fn parse_phys_footprint_bytes(output: &str) -> Option<u64> {
    for line in output.lines() {
        let trimmed = line.trim();
        if let Some(rest) = trimmed.strip_prefix("phys_footprint:") {
            let num_str = rest.trim().split_whitespace().next()?;
            if let Ok(val) = num_str.parse::<u64>() {
                return Some(val);
            }
        }
    }
    None
}
