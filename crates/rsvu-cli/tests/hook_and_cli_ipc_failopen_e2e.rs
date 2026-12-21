//! End-to-end tests for `rsvu hook-prompt`, `search`, and `query-project` over shared Unix
//! socket IPC and bounded fail-open degradation (`DRS-202`).
#![forbid(unsafe_code)]

use std::fs;
use std::ops::{Deref, DerefMut};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use rsvu_ipc::{IpcClient, IpcRequest, RuntimePaths};
use serde_json::{Value, json};

struct DaemonGuard(Child);

impl Deref for DaemonGuard {
    type Target = Child;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl DerefMut for DaemonGuard {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

impl Drop for DaemonGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn wait_for_socket(sock: &Path, timeout: Duration) -> Result<(), Box<dyn std::error::Error>> {
    let deadline = Instant::now() + timeout;
    while !sock.exists() {
        if Instant::now() >= deadline {
            return Err(format!("timed out waiting for socket {}", sock.display()).into());
        }
        std::thread::sleep(Duration::from_millis(15));
    }
    Ok(())
}

fn spawn_daemon_proc(
    rt_dir: &Path,
    db_path: &Path,
    extra: &[&str],
) -> Result<DaemonGuard, Box<dyn std::error::Error>> {
    let child = Command::new(env!("CARGO_BIN_EXE_rsvu"))
        .args(["daemon", "--runtime-dir"])
        .arg(rt_dir)
        .arg("--db")
        .arg(db_path)
        .args(extra)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()?;
    Ok(DaemonGuard(child))
}

#[test]
fn hook_prompt_ipc_fails_open_when_daemon_unavailable_timeout_or_draining()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let bin = env!("CARGO_BIN_EXE_rsvu");
    let rt_dir = tmp.path().join("rt");
    let repo = tmp.path().join("repo-hook");
    fs::create_dir_all(repo.join(".git"))?;
    let never_db = tmp.path().join("must-not-exist.db");

    // 1. Daemon unavailable -> exit 0, empty stdout, degraded_reason=daemon_unavailable, no DB created.
    let audit_unavail = tmp.path().join("audit-unavail.json");
    let out1 = Command::new(bin)
        .args(["hook-prompt", "--runtime-dir"])
        .arg(&rt_dir)
        .arg("--cwd")
        .arg(&repo)
        .args([
            "--host",
            "codex",
            "--session",
            "s-h1",
            "--prompt",
            "check",
            "--audit-json",
        ])
        .arg(&audit_unavail)
        .output()?;
    assert!(out1.status.success());
    assert!(out1.stdout.is_empty());
    assert!(!never_db.exists());
    let a1: Value = serde_json::from_slice(&fs::read(&audit_unavail)?)?;
    assert_eq!(a1["degraded_reason"], "daemon_unavailable");

    // Seed real DB + start daemon with slow-query hook.
    let db_path = tmp.path().join("real.db");
    let jsonl = tmp.path().join("seed.jsonl");
    let lines = [
        json!({
            "timestamp": "2026-12-10T10:00:00Z",
            "type": "session_meta",
            "payload": { "session_id": "s-h1", "cwd": repo.to_string_lossy() }
        }),
        json!({
            "timestamp": "2026-12-10T10:00:05Z",
            "role": "user",
            "id": "m-h-1",
            "content": "拍板确认：支付回调必须校验证书 packages/pay/cert.rs"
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
    assert!(
        Command::new(bin)
            .args(["ingest-codex", "--db"])
            .arg(&db_path)
            .arg("--file")
            .arg(&jsonl)
            .arg("--cwd")
            .arg(&repo)
            .status()?
            .success()
    );

    let paths = RuntimePaths::resolve(Some(&rt_dir))?;
    let mut daemon =
        spawn_daemon_proc(&rt_dir, &db_path, &["--test-slow-query-steps", "150000000"])?;
    wait_for_socket(&paths.socket_path, Duration::from_secs(4))?;

    // 2. Healthy IPC query returns CONFIRMED RULE + sanitized audit.
    let audit_ok = tmp.path().join("audit-ok.json");
    let out_ok = Command::new(bin)
        .args(["hook-prompt", "--runtime-dir"])
        .arg(&rt_dir)
        .arg("--cwd")
        .arg(&repo)
        .args([
            "--host",
            "codex",
            "--session",
            "s-h1",
            "--prompt",
            "修改 packages/pay/cert.rs",
            "--audit-json",
        ])
        .arg(&audit_ok)
        .output()?;
    assert!(out_ok.status.success());
    let stdout_ok = String::from_utf8(out_ok.stdout)?;
    assert!(
        stdout_ok.contains("[OBSERVED ") && !stdout_ok.contains("CONFIRMED RULE"),
        "stdout={stdout_ok}"
    );
    let prom_out = Command::new(bin)
        .args(["promote", "--runtime-dir"])
        .arg(&rt_dir)
        .arg("--cwd")
        .arg(&repo)
        .args([
            "path:packages/pay/cert.rs",
            "--state",
            "confirmed",
            "--json",
        ])
        .output()?;
    assert!(
        prom_out.status.success(),
        "promote stderr={}",
        String::from_utf8_lossy(&prom_out.stderr)
    );
    let out_after_prom = Command::new(bin)
        .args(["hook-prompt", "--runtime-dir"])
        .arg(&rt_dir)
        .arg("--cwd")
        .arg(&repo)
        .args([
            "--host",
            "codex",
            "--session",
            "s-h1b",
            "--prompt",
            "修改 packages/pay/cert.rs",
        ])
        .output()?;
    assert!(String::from_utf8_lossy(&out_after_prom.stdout).contains("[CONFIRMED RULE]"));
    assert!(stdout_ok.contains("校验证书"));
    let audit_ok_raw = fs::read_to_string(&audit_ok)?;
    assert!(!audit_ok_raw.contains("校验证书"));
    let a_ok: Value = serde_json::from_str(&audit_ok_raw)?;
    assert!(a_ok["degraded_reason"].is_null());
    assert_eq!(a_ok["items_returned"], 1);
    let scanned_map = a_ok["audit"]["experience_rows_scanned"]
        .as_object()
        .ok_or("expected real experience_rows_scanned audit map")?;
    assert!(
        scanned_map.values().any(|v| v.as_u64().unwrap_or(0) >= 1),
        "expected non-zero real scanned count in audit: {a_ok}"
    );
    let reload_map = a_ok["audit"]["cache_reloads_by_project"]
        .as_object()
        .ok_or("expected real cache_reloads_by_project audit map")?;
    assert!(
        reload_map.values().any(|v| v.as_u64().unwrap_or(0) >= 1),
        "expected non-zero real reload count in audit: {a_ok}"
    );

    // 3. Injected timeout exceeds --timeout-ms 120 -> fail-open exit 0 + empty stdout + ipc_timeout.
    let audit_to = tmp.path().join("audit-timeout.json");
    let t0 = Instant::now();
    let out_to = Command::new(bin)
        .args(["hook-prompt", "--runtime-dir"])
        .arg(&rt_dir)
        .arg("--cwd")
        .arg(&repo)
        .args([
            "--host",
            "codex",
            "--session",
            "s-h1",
            "--prompt",
            "__rsvu_test_slow_query__",
            "--timeout-ms",
            "120",
            "--audit-json",
        ])
        .arg(&audit_to)
        .output()?;
    assert!(out_to.status.success());
    assert!(out_to.stdout.is_empty());
    assert!(t0.elapsed() < Duration::from_secs(2));
    let a_to: Value = serde_json::from_slice(&fs::read(&audit_to)?)?;
    assert_eq!(a_to["degraded_reason"], "ipc_timeout");

    // 4. Draining daemon window -> exit 0 + empty stdout + daemon_draining.
    let mut ctrl = IpcClient::connect(&paths.socket_path, Duration::from_secs(2))?;
    let _ = ctrl.call(IpcRequest::DrainAndStop { timeout_ms: 1500 })?;
    let audit_dr = tmp.path().join("audit-draining.json");
    let out_dr = Command::new(bin)
        .args(["hook-prompt", "--runtime-dir"])
        .arg(&rt_dir)
        .arg("--cwd")
        .arg(&repo)
        .args([
            "--host",
            "codex",
            "--session",
            "s-h1",
            "--prompt",
            "cert.rs",
            "--audit-json",
        ])
        .arg(&audit_dr)
        .output()?;
    assert!(out_dr.status.success());
    assert!(out_dr.stdout.is_empty());
    let a_dr: Value = serde_json::from_slice(&fs::read(&audit_dr)?)?;
    let dr_reason = a_dr["degraded_reason"].as_str().unwrap_or_default();
    assert!(
        dr_reason == "daemon_draining" || dr_reason == "daemon_unavailable",
        "unexpected draining reason: {dr_reason}"
    );

    let _ = daemon.kill();
    let _ = daemon.wait();

    // 5. Absolute deadline check: 100ms stall during Hello leaves only ~50ms for HookPrompt under --timeout-ms 150.
    let stall_sock = tmp.path().join("stall.sock");
    let listener = std::os::unix::net::UnixListener::bind(&stall_sock)?;
    let stall_srv = std::thread::spawn(move || -> Result<(), String> {
        use std::io::{BufRead, BufReader, Write};
        let (mut sock, _) = listener.accept().map_err(|e| e.to_string())?;
        let mut rdr = BufReader::new(sock.try_clone().map_err(|e| e.to_string())?);
        let mut line = String::new();
        let _ = rdr.read_line(&mut line).map_err(|e| e.to_string())?;
        let env: rsvu_ipc::IpcEnvelope = serde_json::from_str(&line).map_err(|e| e.to_string())?;
        std::thread::sleep(Duration::from_millis(100));
        let ack = rsvu_ipc::IpcResponseEnvelope {
            request_id: env.request_id,
            payload: rsvu_ipc::IpcResponse::HelloAck {
                server_version: "0.1.0".to_owned(),
                protocol_version: rsvu_ipc::IPC_PROTOCOL_VERSION,
                server_pid: 1,
            },
        };
        let mut enc = serde_json::to_vec(&ack).map_err(|e| e.to_string())?;
        enc.push(b'\n');
        let _ = sock.write_all(&enc);
        let _ = sock.flush();
        std::thread::sleep(Duration::from_millis(400));
        Ok(())
    });

    let audit_abs = tmp.path().join("audit-abs-deadline.json");
    let t_abs = Instant::now();
    let out_abs = Command::new(bin)
        .args(["hook-prompt", "--socket"])
        .arg(&stall_sock)
        .args([
            "--cwd",
            &repo.to_string_lossy(),
            "--host",
            "codex",
            "--session",
            "s-abs",
            "--prompt",
            "hi",
            "--timeout-ms",
            "150",
            "--audit-json",
        ])
        .arg(&audit_abs)
        .output()?;
    let abs_elapsed = t_abs.elapsed();
    assert!(out_abs.status.success());
    assert!(out_abs.stdout.is_empty());
    assert!(
        abs_elapsed < Duration::from_millis(240),
        "expected shared absolute deadline <240ms (150ms total budget), took {abs_elapsed:?}"
    );
    let a_abs: Value = serde_json::from_slice(&fs::read(&audit_abs)?)?;
    assert_eq!(a_abs["degraded_reason"], "ipc_timeout");
    let _ = stall_srv.join();
    Ok(())
}

#[test]
fn cli_search_and_query_project_route_via_ipc_and_return_diagnosable_errors()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let bin = env!("CARGO_BIN_EXE_rsvu");
    let rt_dir = tmp.path().join("rt");
    let repo_a = tmp.path().join("repo-a");
    let repo_b = tmp.path().join("repo-b");
    fs::create_dir_all(repo_a.join(".git"))?;
    fs::create_dir_all(repo_b.join(".git"))?;

    // Unavailable daemon -> non-zero diagnostic error.
    let err_out = Command::new(bin)
        .args(["search", "--runtime-dir"])
        .arg(&rt_dir)
        .arg("--cwd")
        .arg(&repo_a)
        .args(["--host", "codex", "--session", "s-cli", "--query", "cert"])
        .output()?;
    assert!(!err_out.status.success());
    assert!(
        String::from_utf8_lossy(&err_out.stderr).contains("ipc_connect"),
        "stderr={}",
        String::from_utf8_lossy(&err_out.stderr)
    );

    let db_path = tmp.path().join("cli.db");
    let jsonl = tmp.path().join("seed.jsonl");
    let lines = [
        json!({
            "timestamp": "2026-12-10T10:00:00Z",
            "type": "session_meta",
            "payload": { "session_id": "s-cli", "cwd": repo_a.to_string_lossy() }
        }),
        json!({
            "timestamp": "2026-12-10T10:00:05Z",
            "role": "user",
            "id": "m-c-1",
            "content": "拍板确认：只读检索路由唯一键 cert_ipc_key packages/pay/cert.rs"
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
    assert!(
        Command::new(bin)
            .args(["ingest-codex", "--db"])
            .arg(&db_path)
            .arg("--file")
            .arg(&jsonl)
            .arg("--cwd")
            .arg(&repo_a)
            .status()?
            .success()
    );

    let paths = RuntimePaths::resolve(Some(&rt_dir))?;
    let mut daemon = spawn_daemon_proc(&rt_dir, &db_path, &[])?;
    wait_for_socket(&paths.socket_path, Duration::from_secs(4))?;

    // Project A returns hit without passing --db.
    let s_a = Command::new(bin)
        .args(["search", "--runtime-dir"])
        .arg(&rt_dir)
        .arg("--cwd")
        .arg(&repo_a)
        .args([
            "--host",
            "codex",
            "--session",
            "s-cli",
            "--query",
            "cert_ipc_key",
        ])
        .output()?;
    assert!(
        s_a.status.success(),
        "{}",
        String::from_utf8_lossy(&s_a.stderr)
    );
    let ja: Value = serde_json::from_slice(&s_a.stdout)?;
    assert_eq!(ja["hits"].as_array().map(Vec::len), Some(1));

    // Project B isolated (0 hits).
    let s_b = Command::new(bin)
        .args(["search", "--runtime-dir"])
        .arg(&rt_dir)
        .arg("--cwd")
        .arg(&repo_b)
        .args([
            "--host",
            "codex",
            "--session",
            "s-cli",
            "--query",
            "cert_ipc_key",
        ])
        .output()?;
    assert!(s_b.status.success());
    let jb: Value = serde_json::from_slice(&s_b.stdout)?;
    assert_eq!(jb["hits"].as_array().map(Vec::len), Some(0));

    // `query-project --mode hook` works via IPC as well.
    let q_a = Command::new(bin)
        .args(["query-project", "--runtime-dir"])
        .arg(&rt_dir)
        .arg("--cwd")
        .arg(&repo_a)
        .args([
            "--host",
            "codex",
            "--session",
            "s-cli",
            "--prompt",
            "修改 packages/pay/cert.rs cert_ipc_key",
            "--mode",
            "hook",
        ])
        .output()?;
    assert!(q_a.status.success());
    let qa: Value = serde_json::from_slice(&q_a.stdout)?;
    assert_eq!(qa["items"].as_array().map(Vec::len), Some(1));

    // Passing `--include-global` as a `--query` value must NOT enable global-rule flag.
    let s_flag_val = Command::new(bin)
        .args(["search", "--runtime-dir"])
        .arg(&rt_dir)
        .arg("--cwd")
        .arg(&repo_b)
        .args([
            "--host",
            "codex",
            "--session",
            "s-cli",
            "--query",
            "--include-global",
        ])
        .output()?;
    assert!(s_flag_val.status.success());
    let jfv: Value = serde_json::from_slice(&s_flag_val.stdout)?;
    assert_eq!(jfv["hits"].as_array().map(Vec::len), Some(0));

    let _ = daemon.kill();
    let _ = daemon.wait();
    Ok(())
}
