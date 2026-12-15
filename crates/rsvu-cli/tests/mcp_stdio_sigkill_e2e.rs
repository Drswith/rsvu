//! End-to-end subprocess tests for `rsvu mcp-stdio` disconnect synthesis & bidirectional ID
//! isolation (`DRS-201`).
#![forbid(unsafe_code)]

use std::collections::{HashMap, HashSet};
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixListener;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::{self, Receiver};
use std::time::{Duration, Instant};

use rsvu_ipc::mcp::JSONRPC_CORE_DISCONNECTED;
use rsvu_ipc::{
    IPC_PROTOCOL_VERSION, IpcEnvelope, IpcRequest, IpcResponse, IpcResponseEnvelope,
    MAX_IPC_FRAME_BYTES, read_frame_bounded, write_frame_bounded,
};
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

#[test]
fn e2e_sigkill_backend_synthesizes_exact_once_errors_without_replay()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let sock_path = tmp.path().join("sigkill-mock.sock");
    let py_script = r#"
import json, os, socket, sys

sock_path = sys.argv[1]
srv = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
srv.bind(sock_path)
srv.listen(4)
print("READY", flush=True)
conn, _ = srv.accept()
f = conn.makefile("rwb", buffering=0)

hello = json.loads(f.readline().decode())
f.write((json.dumps({
    "request_id": hello["request_id"],
    "payload": {
        "kind": "hello_ack",
        "server_version": "0.1.0",
        "protocol_version": 1,
        "server_pid": os.getpid()
    }
}) + "\n").encode())

attach = json.loads(f.readline().decode())
f.write((json.dumps({
    "request_id": attach["request_id"],
    "payload": {
        "kind": "mcp_session_attached",
        "server_version": "0.1.0",
        "protocol_version": 1
    }
}) + "\n").encode())

f.write((json.dumps({"jsonrpc": "2.0", "id": 1, "method": "roots/list"}) + "\n").encode())
seen = 0
while seen < 6:
    line = f.readline()
    if not line:
        break
    seen += 1
print(f"SEEN_{seen}", flush=True)
os.read(conn.fileno(), 64)
"#;

    let mut backend = Command::new("python3")
        .arg("-u")
        .arg("-c")
        .arg(py_script)
        .arg(&sock_path)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    let be_rx = spawn_line_reader(backend.stdout.take().ok_or("missing backend stdout")?);
    let ready = be_rx.recv_timeout(Duration::from_secs(3))?;
    assert_eq!(ready, "READY");

    let repo = tmp.path().join("repo-kill");
    fs::create_dir_all(&repo)?;
    let mut mcp = spawn_rsvu_mcp(&repo, &sock_path, "s-sigkill")?;
    let mut mcp_stdin = mcp.stdin.take().ok_or("missing mcp stdin")?;
    let mcp_rx = spawn_line_reader(mcp.stdout.take().ok_or("missing mcp stdout")?);
    let mcp_err_rx = spawn_line_reader(mcp.stderr.take().ok_or("missing mcp stderr")?);

    let core_req = recv_json_timeout(&mcp_rx, Duration::from_secs(3))?;
    assert_eq!(core_req["id"], 1);
    assert_eq!(core_req["method"], "roots/list");

    write_json_line(
        &mut mcp_stdin,
        &json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list" }),
    )?;
    write_json_line(
        &mut mcp_stdin,
        &json!({ "jsonrpc": "2.0", "id": "req-2", "method": "ping" }),
    )?;
    write_json_line(
        &mut mcp_stdin,
        &json!({ "jsonrpc": "2.0", "id": 3, "method": "ping" }),
    )?;
    write_json_line(
        &mut mcp_stdin,
        &json!({ "jsonrpc": "2.0", "id": 4, "method": "ping" }),
    )?;
    write_json_line(
        &mut mcp_stdin,
        &json!({ "jsonrpc": "2.0", "method": "notifications/progress" }),
    )?;
    write_json_line(
        &mut mcp_stdin,
        &json!({ "jsonrpc": "2.0", "method": "notifications/cancelled", "params": { "requestId": 4 } }),
    )?;

    let seen_line = be_rx.recv_timeout(Duration::from_secs(3))?;
    assert_eq!(seen_line, "SEEN_6");

    backend.kill()?;
    let _ = backend.wait()?;

    let mut errors_by_id: HashMap<String, Value> = HashMap::new();
    for _ in 0..3 {
        let msg = recv_json_timeout(&mcp_rx, Duration::from_secs(3))?;
        assert_eq!(
            msg["error"]["code"].as_i64(),
            Some(JSONRPC_CORE_DISCONNECTED)
        );
        let key = serde_json::to_string(&msg["id"])?;
        assert!(
            errors_by_id.insert(key, msg).is_none(),
            "duplicate disconnect error"
        );
    }
    assert!(errors_by_id.contains_key("1"));
    assert!(errors_by_id.contains_key("\"req-2\""));
    assert!(errors_by_id.contains_key("3"));
    assert!(mcp_rx.recv_timeout(Duration::from_millis(120)).is_err());

    write_json_line(
        &mut mcp_stdin,
        &json!({ "jsonrpc": "2.0", "id": 5, "method": "ping" }),
    )?;
    write_json_line(
        &mut mcp_stdin,
        &json!({ "jsonrpc": "2.0", "method": "notifications/after" }),
    )?;
    let post = recv_json_timeout(&mcp_rx, Duration::from_secs(3))?;
    assert_eq!(post["id"], 5);
    assert_eq!(
        post["error"]["code"].as_i64(),
        Some(JSONRPC_CORE_DISCONNECTED)
    );
    assert!(mcp_rx.recv_timeout(Duration::from_millis(100)).is_err());

    drop(mcp_stdin);
    let status = mcp.wait()?;
    assert!(
        status.success(),
        "mcp-stdio failed after clean EOF: {status:?}"
    );
    let diag = mcp_err_rx.recv_timeout(Duration::from_secs(2))?;
    assert!(
        diag.contains("event=core_disconnected"),
        "unexpected diag: {diag}"
    );
    assert!(
        diag.contains("synthesized_errors=3"),
        "unexpected diag: {diag}"
    );
    Ok(())
}

#[test]
fn e2e_bidirectional_same_id_interleaving_does_not_crosstalk()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let sock_path = tmp.path().join("bidir.sock");
    let listener = UnixListener::bind(&sock_path)?;

    let server_thread = std::thread::spawn(move || -> Result<(), String> {
        let (mut sock, _) = listener.accept().map_err(|e| e.to_string())?;
        let mut rdr = BufReader::new(sock.try_clone().map_err(|e| e.to_string())?);
        for expected in 0..2 {
            let line = read_frame_bounded(&mut rdr, MAX_IPC_FRAME_BYTES)
                .map_err(|e| e.to_string())?
                .ok_or("eof")?;
            let env: IpcEnvelope = serde_json::from_str(&line).map_err(|e| e.to_string())?;
            let payload = match (expected, env.payload) {
                (0, IpcRequest::Hello { .. }) => IpcResponse::HelloAck {
                    server_version: "0.1.0".to_owned(),
                    protocol_version: IPC_PROTOCOL_VERSION,
                    server_pid: 1,
                },
                (1, IpcRequest::AttachMcpSession { .. }) => IpcResponse::McpSessionAttached {
                    server_version: "0.1.0".to_owned(),
                    protocol_version: IPC_PROTOCOL_VERSION,
                },
                _ => return Err("unexpected handshake frame".to_owned()),
            };
            write_frame_bounded(
                &mut sock,
                &IpcResponseEnvelope {
                    request_id: env.request_id,
                    payload,
                },
                MAX_IPC_FRAME_BYTES,
            )
            .map_err(|e| e.to_string())?;
        }

        write_json_line(
            &mut sock,
            &json!({ "jsonrpc": "2.0", "id": 1, "method": "roots/list" }),
        )
        .map_err(|e| e.to_string())?;
        write_json_line(
            &mut sock,
            &json!({ "jsonrpc": "2.0", "id": "k", "method": "sampling/createMessage" }),
        )
        .map_err(|e| e.to_string())?;

        let mut got_host_resp_1 = false;
        let mut got_host_resp_k = false;
        let mut got_host_req_k = false;
        let mut got_host_cancel_1 = false;
        while !(got_host_resp_1 && got_host_resp_k && got_host_req_k && got_host_cancel_1) {
            let line = read_frame_bounded(&mut rdr, MAX_IPC_FRAME_BYTES)
                .map_err(|e| e.to_string())?
                .ok_or("unexpected eof")?;
            let v: Value = serde_json::from_str(&line).map_err(|e| e.to_string())?;
            if v.get("method").and_then(Value::as_str) == Some("notifications/cancelled") {
                got_host_cancel_1 = v["params"]["requestId"] == 1;
                write_json_line(
                    &mut sock,
                    &json!({ "jsonrpc": "2.0", "id": 1, "result": { "late": true } }),
                )
                .map_err(|e| e.to_string())?;
            } else if v.get("method").and_then(Value::as_str) == Some("tools/list")
                && v["id"] == "k"
            {
                got_host_req_k = true;
                write_json_line(
                    &mut sock,
                    &json!({ "jsonrpc": "2.0", "id": "k", "result": { "tools": ["rsvu_search"] } }),
                )
                .map_err(|e| e.to_string())?;
            } else if v.get("result").is_some() && v["id"] == 1 {
                got_host_resp_1 = true;
            } else if v.get("result").is_some() && v["id"] == "k" {
                got_host_resp_k = true;
            }
        }
        Ok(())
    });

    let repo = tmp.path().join("repo-bidir");
    fs::create_dir_all(&repo)?;
    let mut mcp = spawn_rsvu_mcp(&repo, &sock_path, "s-bidir")?;
    let mut mcp_stdin = mcp.stdin.take().ok_or("missing stdin")?;
    let mcp_rx = spawn_line_reader(mcp.stdout.take().ok_or("missing stdout")?);

    write_json_line(
        &mut mcp_stdin,
        &json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list" }),
    )?;
    write_json_line(
        &mut mcp_stdin,
        &json!({ "jsonrpc": "2.0", "id": "k", "method": "tools/list" }),
    )?;
    write_json_line(
        &mut mcp_stdin,
        &json!({ "jsonrpc": "2.0", "method": "notifications/cancelled", "params": { "requestId": 1 } }),
    )?;
    write_json_line(
        &mut mcp_stdin,
        &json!({ "jsonrpc": "2.0", "id": 1, "result": { "roots": [] } }),
    )?;
    write_json_line(
        &mut mcp_stdin,
        &json!({ "jsonrpc": "2.0", "id": "k", "result": { "ok": true } }),
    )?;

    let mut seen_methods = HashSet::new();
    let mut saw_resp_k = false;
    let deadline = Instant::now() + Duration::from_secs(3);
    while (!saw_resp_k || seen_methods.len() < 2) && Instant::now() < deadline {
        let msg = recv_json_timeout(&mcp_rx, Duration::from_secs(2))?;
        if let Some(m) = msg.get("method").and_then(Value::as_str) {
            seen_methods.insert(m.to_owned());
        } else {
            assert_ne!(
                msg["id"], 1,
                "cancelled host request 1 leaked response: {msg}"
            );
            if msg["id"] == "k" {
                saw_resp_k = true;
            }
        }
    }
    assert!(saw_resp_k);
    assert!(seen_methods.contains("roots/list"));
    assert!(seen_methods.contains("sampling/createMessage"));
    assert!(mcp_rx.recv_timeout(Duration::from_millis(120)).is_err());

    drop(mcp_stdin);
    let status = mcp.wait()?;
    assert!(status.success());
    server_thread.join().map_err(|_| "server join")??;
    Ok(())
}
