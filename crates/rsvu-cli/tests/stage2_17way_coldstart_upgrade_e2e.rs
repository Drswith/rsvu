//! 17-way concurrent cold-start single-daemon & rolling upgrade recovery E2E test (`DRS-203`).
#![forbid(unsafe_code)]

use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::{self, Receiver};
use std::thread;
use std::time::Duration;

use rsvu_ipc::{
    IPC_PROTOCOL_VERSION, IpcClient, IpcRequest, RuntimePaths, UpgradePolicy,
    connect_or_upgrade_daemon,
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

fn seed_repo_and_db(base: &Path) -> Result<(PathBuf, PathBuf), Box<dyn std::error::Error>> {
    let db_path = base.join("rsvu.db");
    let repo = base.join("repo");
    fs::create_dir_all(repo.join(".git"))?;
    let jsonl = base.join("seed.jsonl");
    let lines = [
        json!({
            "timestamp": "2026-12-10T10:00:00Z",
            "type": "session_meta",
            "payload": { "session_id": "s-17way-seed", "cwd": repo.to_string_lossy() }
        }),
        json!({
            "timestamp": "2026-12-10T10:00:05Z",
            "role": "user",
            "id": "m-17way-1",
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

fn count_daemons_for_rt(rt_dir: &Path) -> usize {
    let Ok(out) = Command::new("pgrep")
        .args(["-f", &format!("daemon --runtime-dir {}", rt_dir.display())])
        .output()
    else {
        return 0;
    };
    String::from_utf8_lossy(&out.stdout)
        .lines()
        .filter(|l| !l.trim().is_empty())
        .count()
}

#[test]
fn e2e_17way_concurrent_cold_start_and_rolling_upgrade_transparent_recovery()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let rt_dir = tmp.path().join("rt-17way");
    let paths = RuntimePaths::resolve(Some(&rt_dir))?;
    let (repo, db_path) = seed_repo_and_db(tmp.path())?;

    let hosts: Vec<String> = (0..10)
        .map(|_| "cursor".to_owned())
        .chain((0..6).map(|_| "codex".to_owned()))
        .chain(std::iter::once("grok".to_owned()))
        .collect();

    let mut procs = Vec::with_capacity(hosts.len());
    for (idx, host) in hosts.iter().enumerate() {
        let mut child = Command::new(env!("CARGO_BIN_EXE_rsvu"))
            .args(["mcp-stdio", "--runtime-dir"])
            .arg(&rt_dir)
            .args(["--spawn-db"])
            .arg(&db_path)
            .args(["--cwd"])
            .arg(&repo)
            .args(["--host", host, "--session", &format!("s17-{idx}")])
            .args([
                "--connect-timeout-ms",
                "5000",
                "--reconnect-timeout-ms",
                "3000",
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()?;
        let stdin = child.stdin.take().ok_or("missing mcp stdin")?;
        let stdout_rx = spawn_line_reader(child.stdout.take().ok_or("missing mcp stdout")?);
        procs.push(McpProc {
            child,
            stdin,
            stdout_rx,
        });
    }

    for (idx, proc) in procs.iter_mut().enumerate() {
        write_json_line(
            &mut proc.stdin,
            &json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": {
                    "protocolVersion": "2025-03-26",
                    "capabilities": {},
                    "clientInfo": { "name": hosts[idx] }
                }
            }),
        )?;
        let init = recv_json_timeout(&proc.stdout_rx, Duration::from_secs(8))?;
        assert_eq!(init["id"], 1);
        write_json_line(
            &mut proc.stdin,
            &json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }),
        )?;
        write_json_line(
            &mut proc.stdin,
            &json!({ "jsonrpc": "2.0", "id": 10, "method": "tools/list", "params": {} }),
        )?;
        let listed = recv_json_timeout(&proc.stdout_rx, Duration::from_secs(5))?;
        assert_eq!(listed["id"], 10);
        assert!(listed["result"]["tools"].is_array());
    }

    let pid_v1 = fs::read_to_string(&paths.pid_path)?.trim().to_owned();
    assert_eq!(count_daemons_for_rt(&rt_dir), 1, "must run single daemon");

    let bin = Path::new(env!("CARGO_BIN_EXE_rsvu"));
    let rt_arg = rt_dir.to_string_lossy().into_owned();
    let db_arg = db_path.to_string_lossy().into_owned();
    let daemon_args = [
        "daemon",
        "--runtime-dir",
        &rt_arg,
        "--db",
        &db_arg,
        "--server-version",
        "0.2.0",
    ];
    let policy = UpgradePolicy {
        client_version: "0.2.0".to_owned(),
        connect_timeout: Duration::from_secs(5),
        drain_timeout: Duration::from_secs(2),
        lock_release_timeout: Duration::from_secs(3),
        ..UpgradePolicy::default()
    };
    let mut upg = connect_or_upgrade_daemon(&paths, bin, &daemon_args, &policy)?;
    let (srv_ver, _, _) = upg.hello_with_config("0.2.0", 1, IPC_PROTOCOL_VERSION)?;
    assert_eq!(srv_ver, "0.2.0");
    drop(upg);

    let pid_v2 = fs::read_to_string(&paths.pid_path)?.trim().to_owned();
    assert_ne!(pid_v1, pid_v2);
    assert_eq!(count_daemons_for_rt(&rt_dir), 1, "zero dual-core allowed");

    for proc in &mut procs {
        write_json_line(
            &mut proc.stdin,
            &json!({
                "jsonrpc": "2.0",
                "id": 20,
                "method": "tools/call",
                "params": { "name": "rsvu_search", "arguments": { "query": "upgrade_anchor_token" } }
            }),
        )?;
        let resp = recv_json_timeout(&proc.stdout_rx, Duration::from_secs(6))?;
        assert_eq!(resp["id"], 20);
        assert_eq!(
            resp["result"]["structuredContent"]["hits"]
                .as_array()
                .map(Vec::len),
            Some(1)
        );
    }

    for mut proc in procs {
        drop(proc.stdin);
        let status = proc.child.wait()?;
        assert!(status.success());
    }
    if let Ok(mut client) = IpcClient::connect(&paths.socket_path, Duration::from_secs(2)) {
        let _ = client.call(IpcRequest::DrainAndStop { timeout_ms: 1_500 });
    }
    Ok(())
}
