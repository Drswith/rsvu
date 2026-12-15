//! Stage 2.4 acceptance fault-injection matrix E2E tests (`DRS-203`).
#![forbid(unsafe_code)]

use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::{self, Receiver};
use std::thread;
use std::time::{Duration, Instant};

use rsvu_ipc::mcp::JSONRPC_CORE_DISCONNECTED;
use rsvu_ipc::{
    IPC_PROTOCOL_VERSION, IpcClient, IpcEnvelope, IpcRequest, IpcResponse, IpcResponseEnvelope,
    MAX_IPC_FRAME_BYTES, RuntimePaths, read_frame_bounded, write_frame_bounded,
};
use serde_json::{Value, json};

struct McpProc {
    child: Child,
    stdin: std::process::ChildStdin,
    stdout_rx: Receiver<String>,
}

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

fn seed_repo_and_db(base: &Path) -> Result<(PathBuf, PathBuf), Box<dyn std::error::Error>> {
    let db_path = base.join("rsvu.db");
    let repo = base.join("repo");
    fs::create_dir_all(repo.join(".git"))?;
    let jsonl = base.join("seed.jsonl");
    let lines = [
        json!({
            "timestamp": "2026-12-10T10:00:00Z",
            "type": "session_meta",
            "payload": { "session_id": "s-s24-seed", "cwd": repo.to_string_lossy() }
        }),
        json!({
            "timestamp": "2026-12-10T10:00:05Z",
            "role": "user",
            "id": "m-s24-1",
            "content": "拍板确认：核心验收必须验证 upgrade_anchor_token packages/core/s24.rs"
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

fn spawn_mcp_proc(
    rt_dir: Option<&Path>,
    sock: Option<&Path>,
    spawn_db: Option<&Path>,
    cwd: &Path,
    session: &str,
) -> Result<McpProc, Box<dyn std::error::Error>> {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_rsvu"));
    cmd.args(["mcp-stdio", "--cwd"])
        .arg(cwd)
        .args(["--host", "codex", "--session", session])
        .args([
            "--connect-timeout-ms",
            "5000",
            "--reconnect-timeout-ms",
            "3000",
        ]);
    if let Some(rt) = rt_dir {
        cmd.arg("--runtime-dir").arg(rt);
    }
    if let Some(s) = sock {
        cmd.arg("--socket").arg(s);
    }
    if let Some(db) = spawn_db {
        cmd.arg("--spawn-db").arg(db);
    }
    let mut child = cmd
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    let stdin = child.stdin.take().ok_or("missing mcp stdin")?;
    let stdout_rx = spawn_line_reader(child.stdout.take().ok_or("missing mcp stdout")?);
    Ok(McpProc {
        child,
        stdin,
        stdout_rx,
    })
}

fn send_init_and_wait(
    proc: &mut McpProc,
    timeout: Duration,
) -> Result<(), Box<dyn std::error::Error>> {
    write_json_line(
        &mut proc.stdin,
        &json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": { "protocolVersion": "2025-03-26", "capabilities": {}, "clientInfo": { "name": "codex" } }
        }),
    )?;
    let init = recv_json_timeout(&proc.stdout_rx, timeout)?;
    assert_eq!(init["id"], 1);
    assert!(init["result"]["serverInfo"].is_object());
    write_json_line(
        &mut proc.stdin,
        &json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }),
    )?;
    Ok(())
}

#[test]
fn e2e_response_writeback_disconnect_race_exact_once_no_dup()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let repo = tmp.path().join("repo-race");
    fs::create_dir_all(repo.join(".git"))?;
    let sock_path = tmp.path().join("race.sock");
    let listener = UnixListener::bind(&sock_path)?;

    let large_payload = "A".repeat(32 * 1024);
    let large_clone = large_payload.clone();
    let srv = thread::spawn(move || -> Result<(), String> {
        let (mut stream, _) = listener.accept().map_err(|e| e.to_string())?;
        let mut rdr = BufReader::new(stream.try_clone().map_err(|e| e.to_string())?);

        let hello: IpcEnvelope = serde_json::from_str(
            &read_frame_bounded(&mut rdr, MAX_IPC_FRAME_BYTES)
                .map_err(|e| e.to_string())?
                .ok_or("eof hello")?,
        )
        .map_err(|e| e.to_string())?;
        write_frame_bounded(
            &mut stream,
            &IpcResponseEnvelope {
                request_id: hello.request_id,
                payload: IpcResponse::HelloAck {
                    server_version: env!("CARGO_PKG_VERSION").to_owned(),
                    protocol_version: IPC_PROTOCOL_VERSION,
                    server_pid: std::process::id(),
                },
            },
            MAX_IPC_FRAME_BYTES,
        )
        .map_err(|e| e.to_string())?;

        let attach: IpcEnvelope = serde_json::from_str(
            &read_frame_bounded(&mut rdr, MAX_IPC_FRAME_BYTES)
                .map_err(|e| e.to_string())?
                .ok_or("eof attach")?,
        )
        .map_err(|e| e.to_string())?;
        write_frame_bounded(
            &mut stream,
            &IpcResponseEnvelope {
                request_id: attach.request_id,
                payload: IpcResponse::McpSessionAttached {
                    server_version: env!("CARGO_PKG_VERSION").to_owned(),
                    protocol_version: IPC_PROTOCOL_VERSION,
                },
            },
            MAX_IPC_FRAME_BYTES,
        )
        .map_err(|e| e.to_string())?;

        let _init = read_frame_bounded(&mut rdr, MAX_IPC_FRAME_BYTES).map_err(|e| e.to_string())?;
        let init_resp = serde_json::to_string(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "result": { "protocolVersion": "2025-03-26", "capabilities": {}, "serverInfo": { "name": "rsvu", "version": "0.1.0" } }
        }))
        .map_err(|e| e.to_string())?;
        stream
            .write_all(format!("{init_resp}\n").as_bytes())
            .map_err(|e| e.to_string())?;
        stream.flush().map_err(|e| e.to_string())?;

        let _initialized =
            read_frame_bounded(&mut rdr, MAX_IPC_FRAME_BYTES).map_err(|e| e.to_string())?;
        let _call = read_frame_bounded(&mut rdr, MAX_IPC_FRAME_BYTES).map_err(|e| e.to_string())?;

        let big_resp = serde_json::to_string(&json!({
            "jsonrpc": "2.0",
            "id": 42,
            "result": { "content": [{ "type": "text", "text": large_clone }] }
        }))
        .map_err(|e| e.to_string())?;
        stream
            .write_all(format!("{big_resp}\n").as_bytes())
            .map_err(|e| e.to_string())?;
        stream.flush().map_err(|e| e.to_string())?;
        drop(stream);
        Ok(())
    });

    let mut mcp = spawn_mcp_proc(None, Some(&sock_path), None, &repo, "s-race")?;
    send_init_and_wait(&mut mcp, Duration::from_secs(3))?;

    write_json_line(
        &mut mcp.stdin,
        &json!({ "jsonrpc": "2.0", "id": 42, "method": "tools/call", "params": { "name": "ping", "arguments": {} } }),
    )?;
    thread::sleep(Duration::from_millis(80));
    let resp = recv_json_timeout(&mcp.stdout_rx, Duration::from_secs(3))?;
    assert_eq!(resp["id"], 42);
    assert_eq!(resp["result"]["content"][0]["text"], large_payload);
    assert!(
        mcp.stdout_rx
            .recv_timeout(Duration::from_millis(150))
            .is_err(),
        "must deliver response exactly once without duplicate error frame"
    );

    drop(mcp.stdin);
    assert!(mcp.child.wait()?.success());
    srv.join().map_err(|_| "mock server join")??;
    Ok(())
}

#[test]
fn e2e_daemon_sigkill_crash_transparent_reconnect_without_replaying_inflight()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let rt_dir = tmp.path().join("rt-crash");
    let paths = RuntimePaths::resolve(Some(&rt_dir))?;
    let (repo, db_path) = seed_repo_and_db(tmp.path())?;

    let mut d1 = Command::new(env!("CARGO_BIN_EXE_rsvu"))
        .args(["daemon", "--runtime-dir"])
        .arg(&rt_dir)
        .arg("--db")
        .arg(&db_path)
        .args(["--test-slow-query-steps", "300000000"])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()?;
    wait_for_socket(&paths.socket_path, Duration::from_secs(4))?;
    let pid1 = fs::read_to_string(&paths.pid_path)?.trim().to_owned();

    let mut mcp = spawn_mcp_proc(Some(&rt_dir), None, Some(&db_path), &repo, "s-crash-e2e")?;
    send_init_and_wait(&mut mcp, Duration::from_secs(4))?;

    write_json_line(
        &mut mcp.stdin,
        &json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": { "name": "rsvu_search", "arguments": { "query": "upgrade_anchor_token" } }
        }),
    )?;
    let r2 = recv_json_timeout(&mcp.stdout_rx, Duration::from_secs(4))?;
    assert_eq!(r2["id"], 2);
    assert_eq!(
        r2["result"]["structuredContent"]["hits"]
            .as_array()
            .map(Vec::len),
        Some(1)
    );

    write_json_line(
        &mut mcp.stdin,
        &json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": { "name": "rsvu_search", "arguments": { "query": "__rsvu_test_slow_query__" } }
        }),
    )?;
    thread::sleep(Duration::from_millis(60));
    d1.kill()?;
    let _ = d1.wait()?;

    let r3 = recv_json_timeout(&mcp.stdout_rx, Duration::from_secs(4))?;
    assert_eq!(r3["id"], 3);
    assert_eq!(r3["error"]["code"], JSONRPC_CORE_DISCONNECTED);

    // Next fresh request must transparently spawn a new daemon, replay initialize, and succeed.
    write_json_line(
        &mut mcp.stdin,
        &json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": { "name": "rsvu_search", "arguments": { "query": "upgrade_anchor_token" } }
        }),
    )?;
    let r4 = recv_json_timeout(&mcp.stdout_rx, Duration::from_secs(6))?;
    assert_eq!(r4["id"], 4);
    assert_eq!(
        r4["result"]["structuredContent"]["hits"]
            .as_array()
            .map(Vec::len),
        Some(1)
    );
    assert!(
        mcp.stdout_rx
            .recv_timeout(Duration::from_millis(150))
            .is_err(),
        "killed in-flight id=3 must never replay after reconnect"
    );

    let pid2 = fs::read_to_string(&paths.pid_path)?.trim().to_owned();
    assert_ne!(pid1, pid2);

    drop(mcp.stdin);
    let _ = mcp.child.wait()?;
    if let Ok(mut client) = IpcClient::connect(&paths.socket_path, Duration::from_secs(2)) {
        let _ = client.call(IpcRequest::DrainAndStop { timeout_ms: 1_500 });
    }
    Ok(())
}
