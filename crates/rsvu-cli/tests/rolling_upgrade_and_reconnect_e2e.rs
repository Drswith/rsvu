//! End-to-end tests for `DRS-202`:
//! 1. Live `mcp-stdio` transparent reconnect + `initialize`/`initialized` replay after daemon restart;
//! 2. Clean exit + single `stderr` diagnostic on protocol mismatch / MCP capability change;
//! 3. Concurrent `upgrade.lock` rolling upgrade + safe abort when old daemon stalls `daemon.lock`.
#![forbid(unsafe_code)]

use std::collections::HashSet;
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::mpsc::{self, Receiver};
use std::thread;
use std::time::{Duration, Instant};

use rsvu_core::RsvuError;
use rsvu_ipc::{
    AdvisoryLock, IpcRequest, IpcResponse, RuntimePaths, UpgradePolicy, connect_or_upgrade_daemon,
};
use serde_json::{Value, json};

fn spawn_line_reader<R: std::io::Read + Send + 'static>(reader: R) -> Receiver<String> {
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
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

fn wait_for_socket(sock: &Path, timeout: Duration) -> Result<(), Box<dyn std::error::Error>> {
    let deadline = Instant::now() + timeout;
    while !sock.exists() {
        if Instant::now() >= deadline {
            return Err(format!("timed out waiting for socket {}", sock.display()).into());
        }
        thread::sleep(Duration::from_millis(15));
    }
    Ok(())
}

fn seed_repo_and_db(
    base: &Path,
) -> Result<(std::path::PathBuf, std::path::PathBuf), Box<dyn std::error::Error>> {
    let db_path = base.join("rsvu.db");
    let repo = base.join("repo");
    fs::create_dir_all(repo.join(".git"))?;

    let jsonl = base.join("seed.jsonl");
    let lines = [
        json!({
            "timestamp": "2026-12-10T10:00:00Z",
            "type": "session_meta",
            "payload": { "session_id": "s-upg-seed", "cwd": repo.to_string_lossy() }
        }),
        json!({
            "timestamp": "2026-12-10T10:00:05Z",
            "role": "user",
            "id": "m-upg-1",
            "content": "拍板确认：滚动升级后仍保留 upgrade_anchor_token packages/core/upg.rs"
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
    let out = Command::new(env!("CARGO_BIN_EXE_rsvu"))
        .args(["ingest-codex", "--db"])
        .arg(&db_path)
        .arg("--file")
        .arg(&jsonl)
        .arg("--cwd")
        .arg(&repo)
        .output()?;
    if !out.status.success() {
        return Err(String::from_utf8_lossy(&out.stderr).into_owned().into());
    }
    Ok((repo, db_path))
}

fn spawn_daemon_proc(
    rt_dir: &Path,
    db_path: &Path,
    extra: &[&str],
) -> Result<Child, Box<dyn std::error::Error>> {
    let child = Command::new(env!("CARGO_BIN_EXE_rsvu"))
        .args(["daemon", "--runtime-dir"])
        .arg(rt_dir)
        .arg("--db")
        .arg(db_path)
        .args(extra)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()?;
    Ok(child)
}

#[test]
fn e2e_mcp_stdio_reconnects_after_daemon_restart_and_replays_initialize()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let rt_dir = tmp.path().join("rt");
    let paths = RuntimePaths::resolve(Some(&rt_dir))?;
    let (repo, db_path) = seed_repo_and_db(tmp.path())?;

    let mut d1 = spawn_daemon_proc(&rt_dir, &db_path, &[])?;
    wait_for_socket(&paths.socket_path, Duration::from_secs(4))?;

    let mut mcp = Command::new(env!("CARGO_BIN_EXE_rsvu"))
        .args(["mcp-stdio", "--cwd"])
        .arg(&repo)
        .args(["--host", "codex", "--session", "s-recon-1", "--runtime-dir"])
        .arg(&rt_dir)
        .args(["--reconnect-timeout-ms", "1500"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    let mut mcp_in = mcp.stdin.take().ok_or("missing stdin")?;
    let mcp_out = spawn_line_reader(mcp.stdout.take().ok_or("missing stdout")?);

    write_json_line(
        &mut mcp_in,
        &json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": { "protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": { "name": "test", "version": "1" } }
        }),
    )?;
    assert_eq!(
        recv_json_timeout(&mcp_out, Duration::from_secs(3))?["id"],
        1
    );
    write_json_line(
        &mut mcp_in,
        &json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }),
    )?;

    // Restart core daemon cleanly.
    let _ = d1.kill();
    let _ = d1.wait();
    let _ = fs::remove_file(&paths.socket_path);
    let mut d2 = spawn_daemon_proc(&rt_dir, &db_path, &[])?;
    wait_for_socket(&paths.socket_path, Duration::from_secs(4))?;

    // Next host request transparently reconnects, replays initialize/initialized, and succeeds!
    write_json_line(
        &mut mcp_in,
        &json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": { "name": "rsvu_search", "arguments": { "query": "upgrade_anchor_token" } }
        }),
    )?;
    let resp2 = recv_json_timeout(&mcp_out, Duration::from_secs(4))?;
    assert_eq!(resp2["id"], 2);
    assert_eq!(
        resp2["result"]["structuredContent"]["hits"]
            .as_array()
            .map(Vec::len),
        Some(1)
    );

    drop(mcp_in);
    assert!(mcp.wait()?.success());
    let _ = d2.kill();
    let _ = d2.wait();
    Ok(())
}

#[test]
fn e2e_mcp_stdio_exits_cleanly_on_capability_or_protocol_incompatibility()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let rt_dir = tmp.path().join("rt");
    let paths = RuntimePaths::resolve(Some(&rt_dir))?;
    let (repo, db_path) = seed_repo_and_db(tmp.path())?;

    let mut d1 = spawn_daemon_proc(&rt_dir, &db_path, &["--protocol-range", "1:1"])?;
    wait_for_socket(&paths.socket_path, Duration::from_secs(4))?;

    let mut mcp = Command::new(env!("CARGO_BIN_EXE_rsvu"))
        .args(["mcp-stdio", "--cwd"])
        .arg(&repo)
        .args([
            "--host",
            "codex",
            "--session",
            "s-incompat",
            "--runtime-dir",
        ])
        .arg(&rt_dir)
        .args(["--protocol-range", "1:1", "--reconnect-timeout-ms", "1500"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    let mut mcp_in = mcp.stdin.take().ok_or("missing stdin")?;
    let mcp_out = spawn_line_reader(mcp.stdout.take().ok_or("missing stdout")?);
    let mcp_err = spawn_line_reader(mcp.stderr.take().ok_or("missing stderr")?);

    write_json_line(
        &mut mcp_in,
        &json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": { "protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": { "name": "t", "version": "1" } }
        }),
    )?;
    assert_eq!(
        recv_json_timeout(&mcp_out, Duration::from_secs(3))?["id"],
        1
    );

    // Replace with incompatible protocol core (2:2 only).
    let _ = d1.kill();
    let _ = d1.wait();
    let _ = fs::remove_file(&paths.socket_path);
    let mut d2 = spawn_daemon_proc(&rt_dir, &db_path, &["--protocol-range", "2:2"])?;
    wait_for_socket(&paths.socket_path, Duration::from_secs(4))?;

    write_json_line(
        &mut mcp_in,
        &json!({ "jsonrpc": "2.0", "id": 2, "method": "ping" }),
    )?;
    let err_resp = recv_json_timeout(&mcp_out, Duration::from_secs(3))?;
    assert_eq!(err_resp["id"], 2);
    assert_eq!(err_resp["error"]["code"], -32004);
    assert_eq!(err_resp["error"]["data"]["action"], "restart_client");

    let status = mcp.wait()?;
    assert!(!status.success());
    let first_diag = mcp_err.recv_timeout(Duration::from_secs(2))?;
    assert!(
        first_diag.contains("event=core_disconnected"),
        "first_diag={first_diag}"
    );
    let fatal_diag = mcp_err.recv_timeout(Duration::from_secs(2))?;
    assert!(
        fatal_diag.contains("event=fatal_incompatible"),
        "fatal_diag={fatal_diag}"
    );
    assert!(
        fatal_diag.contains("reason=protocol_mismatch"),
        "fatal_diag={fatal_diag}"
    );
    assert!(
        fatal_diag.contains("action=restart_client"),
        "fatal_diag={fatal_diag}"
    );
    // Strictly one fatal diagnostic line emitted after incompatibility.
    assert!(mcp_err.recv_timeout(Duration::from_millis(80)).is_err());

    let _ = d2.kill();
    let _ = d2.wait();
    Ok(())
}

#[test]
fn e2e_concurrent_upgrade_lock_and_stalled_old_daemon_abort()
-> Result<(), Box<dyn std::error::Error>> {
    // Part A: 8 concurrent 0.1.0 callers encounter running 0.0.9 daemon -> single upgrade, 0 dual cores.
    let tmp = tempfile::tempdir()?;
    let rt_a = tmp.path().join("rta");
    let paths_a = RuntimePaths::resolve(Some(&rt_a))?;
    let db_a = tmp.path().join("a.db");

    let mut old_proc = spawn_daemon_proc(&rt_a, &db_a, &["--server-version", "0.0.9"])?;
    let old_pid = old_proc.id();
    wait_for_socket(&paths_a.socket_path, Duration::from_secs(4))?;

    let bin = Arc::new(Path::new(env!("CARGO_BIN_EXE_rsvu")).to_path_buf());
    let rt_shared = Arc::new(paths_a.clone());
    let db_shared = Arc::new(db_a);
    let mut joins = Vec::new();
    for _ in 0..8_u32 {
        let b = Arc::clone(&bin);
        let p = Arc::clone(&rt_shared);
        let d = Arc::clone(&db_shared);
        joins.push(thread::spawn(move || -> Result<u32, String> {
            let daemon_args = vec![
                "daemon".to_owned(),
                "--runtime-dir".to_owned(),
                p.runtime_dir.to_string_lossy().into_owned(),
                "--db".to_owned(),
                d.to_string_lossy().into_owned(),
                "--server-version".to_owned(),
                "0.1.0".to_owned(),
            ];
            let mut client = connect_or_upgrade_daemon(
                &p,
                &b,
                &daemon_args,
                &UpgradePolicy {
                    client_version: "0.1.0".to_owned(),
                    drain_timeout: Duration::from_millis(1000),
                    lock_release_timeout: Duration::from_secs(4),
                    ..UpgradePolicy::default()
                },
            )
            .map_err(|e| e.to_string())?;
            let (sv, _, pid) = client.hello().map_err(|e| e.to_string())?;
            if sv != "0.1.0" {
                return Err(format!("expected 0.1.0, got {sv}"));
            }
            match client.call(IpcRequest::Ping).map_err(|e| e.to_string())? {
                IpcResponse::Pong { server_pid, .. } if server_pid == pid => Ok(server_pid),
                other => Err(format!("unexpected pong: {other:?}")),
            }
        }));
    }

    let mut pids = HashSet::new();
    for j in joins {
        pids.insert(j.join().map_err(|_| "upgrade thread panicked")??);
    }
    assert_eq!(
        pids.len(),
        1,
        "all callers must converge on a single new daemon PID"
    );
    let new_pid = pids.into_iter().next().ok_or("missing new pid")?;
    assert_ne!(new_pid, old_pid);
    let _ = old_proc.wait();

    // Clean stop new daemon.
    if let Ok(mut c) = rsvu_ipc::IpcClient::connect(&paths_a.socket_path, Duration::from_secs(2)) {
        let _ = c.call(IpcRequest::DrainAndStop { timeout_ms: 1000 });
    }
    thread::sleep(Duration::from_millis(120));

    // Part B: Old daemon stalls daemon.lock past deadline -> upgrade MUST abort with zero dual cores.
    let rt_b = tmp.path().join("rtb");
    let paths_b = RuntimePaths::resolve(Some(&rt_b))?;
    let db_b = tmp.path().join("b.db");
    let mut stalled = spawn_daemon_proc(
        &rt_b,
        &db_b,
        &["--server-version", "0.0.9", "--test-block-drain-ms", "2500"],
    )?;
    wait_for_socket(&paths_b.socket_path, Duration::from_secs(4))?;

    let daemon_args_b = vec![
        "daemon".to_owned(),
        "--runtime-dir".to_owned(),
        paths_b.runtime_dir.to_string_lossy().into_owned(),
        "--db".to_owned(),
        db_b.to_string_lossy().into_owned(),
        "--server-version".to_owned(),
        "0.1.0".to_owned(),
    ];
    let err = connect_or_upgrade_daemon(
        &paths_b,
        &bin,
        &daemon_args_b,
        &UpgradePolicy {
            client_version: "0.1.0".to_owned(),
            drain_timeout: Duration::from_millis(100),
            lock_release_timeout: Duration::from_millis(300),
            ..UpgradePolicy::default()
        },
    )
    .err()
    .ok_or("expected upgrade abort on stalled lock")?;
    assert!(
        matches!(
            err,
            RsvuError::Storage {
                category: "daemon_upgrade_drain_timeout",
                ..
            }
        ),
        "unexpected error category: {err}"
    );
    // `daemon.lock` MUST still be exclusively held by the old daemon (no second daemon started).
    assert!(
        AdvisoryLock::try_acquire_exclusive(&paths_b.daemon_lock_path)?.is_none(),
        "old daemon must still hold daemon.lock"
    );

    let _ = stalled.kill();
    let _ = stalled.wait();

    // Part C: Custom protocol range (2:2) passes through upgrade cold-start hello without falling back to 1:1.
    let rt_c = tmp.path().join("rtc");
    let paths_c = RuntimePaths::resolve(Some(&rt_c))?;
    let db_c = tmp.path().join("c.db");
    let daemon_args_c = vec![
        "daemon".to_owned(),
        "--runtime-dir".to_owned(),
        paths_c.runtime_dir.to_string_lossy().into_owned(),
        "--db".to_owned(),
        db_c.to_string_lossy().into_owned(),
        "--server-version".to_owned(),
        "0.2.0".to_owned(),
        "--protocol-range".to_owned(),
        "2:2".to_owned(),
    ];
    let mut client_c = connect_or_upgrade_daemon(
        &paths_c,
        &bin,
        &daemon_args_c,
        &UpgradePolicy {
            client_version: "0.2.0".to_owned(),
            min_protocol: 2,
            max_protocol: 2,
            ..UpgradePolicy::default()
        },
    )?;
    let (sv_c, pv_c, _) = client_c.hello_with_config("0.2.0", 2, 2)?;
    assert_eq!(sv_c, "0.2.0");
    assert_eq!(pv_c, 2);
    let _ = client_c.call(IpcRequest::DrainAndStop { timeout_ms: 500 });
    Ok(())
}
