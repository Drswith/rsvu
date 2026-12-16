//! Regression coverage for PR #8 Round-1 P0/P1/P2 findings (`DRS-200`):
//! cross-project ForgetSession denial, late reader interrupt isolation, watcher retry on
//! full queue, host/mode/SessionId validation, and non-socket/symlink protection.

use std::fs;
use std::io::Write;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use rsvu_core::SessionId;
use rsvu_daemon::{DaemonConfig, DaemonServer, DaemonStartError, WatchSourceConfig};
use rsvu_ipc::{
    IpcClient, IpcErrorCode, IpcRequest, IpcResponse, MAX_IPC_FRAME_BYTES, RequestContext,
    RuntimePaths,
};
use rsvu_storage::{MemoryBudget, StoragePool};

fn init_git_repo(dir: &Path) -> Result<(), Box<dyn std::error::Error>> {
    fs::create_dir_all(dir)?;
    assert!(
        std::process::Command::new("git")
            .args(["init", "-q"])
            .current_dir(dir)
            .status()?
            .success()
    );
    Ok(())
}

#[test]
fn cross_project_forget_host_mode_and_empty_session_validation()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let rt_dir = tmp.path().join("rt");
    let db_path = tmp.path().join("r1.db");
    let repo_a = tmp.path().join("ra");
    let repo_b = tmp.path().join("rb");
    init_git_repo(&repo_a)?;
    init_git_repo(&repo_b)?;

    let jsonl_a = tmp.path().join("a.jsonl");
    fs::write(
        &jsonl_a,
        [
            serde_json::json!({
                "timestamp": "2026-12-15T12:00:00Z",
                "type": "session_meta",
                "payload": { "session_id": "s-a-owned", "cwd": repo_a.to_string_lossy() }
            })
            .to_string(),
            serde_json::json!({
                "timestamp": "2026-12-15T12:00:01Z",
                "role": "user",
                "id": "m-owned-1",
                "content": "确认规则 cfg:owned_rule：仅属于项目 A 的确认决策"
            })
            .to_string(),
        ]
        .join("\n")
            + "\n",
    )?;

    let paths = RuntimePaths::resolve(Some(&rt_dir))?;
    let mut server =
        DaemonServer::bind_and_start(DaemonConfig::with_defaults(paths.clone(), db_path))?;
    let ctrl = server.controller();
    let srv = thread::spawn(move || server.run());

    let mut client = IpcClient::connect(&paths.socket_path, Duration::from_secs(3))?;
    client.hello()?;

    // Invalid ingest host and invalid ingest mode are deterministically rejected.
    let bad_host = client.call(IpcRequest::IngestHint {
        ctx: RequestContext {
            cwd: repo_a.clone(),
            host: "unsupported-host".to_owned(),
            session_id: SessionId::parse("s-a-owned")?,
        },
        file_path: jsonl_a.clone(),
        source_id: "a.jsonl".to_owned(),
        mode: "online".to_owned(),
    })?;
    assert!(matches!(
        bad_host,
        IpcResponse::Error(ref e) if e.code == IpcErrorCode::InvalidRequest
    ));

    let bad_mode = client.call(IpcRequest::IngestHint {
        ctx: RequestContext {
            cwd: repo_a.clone(),
            host: "codex".to_owned(),
            session_id: SessionId::parse("s-a-owned")?,
        },
        file_path: jsonl_a.clone(),
        source_id: "a.jsonl".to_owned(),
        mode: "bogus".to_owned(),
    })?;
    assert!(matches!(
        bad_mode,
        IpcResponse::Error(ref e) if e.code == IpcErrorCode::InvalidRequest
    ));

    // Empty SessionId injected via raw JSON fails RequestContext::validate (MissingContext).
    let raw_empty_sid = serde_json::json!({
        "request_id": 910,
        "payload": {
            "op": "search",
            "ctx": { "cwd": repo_a, "host": "codex", "session_id": "" },
            "query": "owned_rule",
            "limit": 5,
            "include_global_rules": false
        }
    });
    let mut raw_stream = std::os::unix::net::UnixStream::connect(&paths.socket_path)?;
    raw_stream.set_read_timeout(Some(Duration::from_secs(2)))?;
    rsvu_ipc::write_frame_bounded(&mut raw_stream, &raw_empty_sid, MAX_IPC_FRAME_BYTES)?;
    let mut rdr = std::io::BufReader::new(raw_stream);
    let line = rsvu_ipc::read_frame_bounded(&mut rdr, MAX_IPC_FRAME_BYTES)?
        .ok_or("missing response for empty session_id")?;
    let empty_sid_env: rsvu_ipc::IpcResponseEnvelope = serde_json::from_str(&line)?;
    assert!(matches!(
        empty_sid_env.payload,
        IpcResponse::Error(ref e) if e.code == IpcErrorCode::MissingContext
    ));

    // Ingest using valid offline mode, then attempt cross-project ForgetSession from repo B.
    let ok_ing = client.call(IpcRequest::IngestHint {
        ctx: RequestContext {
            cwd: repo_a.clone(),
            host: "codex".to_owned(),
            session_id: SessionId::parse("s-a-owned")?,
        },
        file_path: jsonl_a,
        source_id: "a.jsonl".to_owned(),
        mode: "offline".to_owned(),
    })?;
    assert!(matches!(
        ok_ing,
        IpcResponse::IngestAck {
            committed_messages: 1,
            ..
        }
    ));

    let cross_forget = client.call(IpcRequest::ForgetSession {
        ctx: RequestContext {
            cwd: repo_b,
            host: "codex".to_owned(),
            session_id: SessionId::parse("s-a-owned")?,
        },
        source_id: "a.jsonl".to_owned(),
    })?;
    assert!(matches!(
        cross_forget,
        IpcResponse::Error(ref e) if e.code == IpcErrorCode::UnauthorizedCrossProject
    ));

    let msg_cnt: i64 = ctrl.pool().with_reader(|r| {
        r.query_row("SELECT COUNT(*) FROM messages", [], |row| row.get(0))
            .map_err(|e| rsvu_core::RsvuError::SelfCheckFailed(e.to_string()))
    })?;
    assert_eq!(msg_cnt, 1);

    let same_forget = client.call(IpcRequest::ForgetSession {
        ctx: RequestContext {
            cwd: repo_a,
            host: "codex".to_owned(),
            session_id: SessionId::parse("s-a-owned")?,
        },
        source_id: "a.jsonl".to_owned(),
    })?;
    assert!(matches!(
        same_forget,
        IpcResponse::ForgetAck { purged_messages: 1 }
    ));

    let _ = client.call(IpcRequest::DrainAndStop { timeout_ms: 1000 })?;
    srv.join().map_err(|_| "server join")??;
    Ok(())
}

#[test]
fn late_cancel_after_reader_release_never_interrupts_next_borrower()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let budget = MemoryBudget {
        reader_count: 1,
        ..MemoryBudget::default()
    };
    let pool = Arc::new(StoragePool::open(&tmp.path().join("int.db"), budget)?);
    let cancel1 = AtomicBool::new(false);
    let saved_handle: Arc<Mutex<Option<rusqlite::InterruptHandle>>> = Arc::new(Mutex::new(None));
    let mut release_order = Vec::new();
    let ok1: i64 = pool.with_reader_cancellable(
        &cancel1,
        Duration::from_secs(2),
        |h| {
            if let Ok(mut g) = saved_handle.lock() {
                *g = Some(h);
            }
        },
        || {
            if let Ok(mut g) = saved_handle.lock() {
                *g = None;
            }
            release_order.push("detached");
        },
        |conn| {
            conn.query_row("SELECT 42", [], |r| r.get(0))
                .map_err(|e| rsvu_core::RsvuError::SelfCheckFailed(e.to_string()))
        },
    )?;
    assert_eq!(ok1, 42);
    assert_eq!(release_order, vec!["detached"]);
    assert!(saved_handle.lock().map_err(|_| "lock")?.is_none());

    // Subsequent borrower on the same connection runs cleanly.
    let cancel2 = AtomicBool::new(false);
    let ok2: i64 = pool.with_reader_cancellable(
        &cancel2,
        Duration::from_secs(2),
        |_| {},
        || {},
        |conn| {
            conn.query_row(
                "WITH RECURSIVE cnt(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM cnt WHERE x < 50000) SELECT SUM(x) FROM cnt",
                [],
                |r| r.get(0),
            )
            .map_err(|e| rsvu_core::RsvuError::SelfCheckFailed(e.to_string()))
        },
    )?;
    assert!(ok2 > 0);
    assert!(!cancel2.load(Ordering::Acquire));
    Ok(())
}

#[test]
fn watcher_retains_rejected_paths_when_queue_full_and_refuses_non_socket()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let rt = tmp.path().join("rt");
    let paths = RuntimePaths::resolve(Some(&rt))?;
    paths.ensure_private_dir()?;

    // Non-socket regular file or symlink at `rsvu.sock` must be refused without unlinking target.
    let victim = tmp.path().join("victim.txt");
    fs::write(&victim, "do-not-delete")?;
    std::os::unix::fs::symlink(&victim, &paths.socket_path)?;
    assert!(matches!(
        DaemonServer::bind_and_start(DaemonConfig::with_defaults(
            paths.clone(),
            tmp.path().join("bad-sock.db"),
        )),
        Err(DaemonStartError::Failed(_))
    ));
    assert_eq!(fs::read_to_string(&victim)?, "do-not-delete");
    fs::remove_file(&paths.socket_path)?;

    // Reject unsupported WatchSourceConfig host at startup.
    let mut bad_watch_cfg =
        DaemonConfig::with_defaults(paths.clone(), tmp.path().join("bad-host.db"));
    bad_watch_cfg.watch_sources.push(WatchSourceConfig {
        root_dir: tmp.path().join("w-bad"),
        host: "unsupported-host".to_owned(),
        default_workdir: None,
        path_prefix_remap: None,
    });
    assert!(matches!(
        DaemonServer::bind_and_start(bad_watch_cfg),
        Err(DaemonStartError::Failed(_))
    ));

    // Watcher retries when queue is tiny (`max_pending_write_jobs = 1`, clamped to 16; seed > 20 files).
    let watch_dir = tmp.path().join("w");
    let repo = tmp.path().join("rp");
    init_git_repo(&repo)?;
    fs::create_dir_all(&watch_dir)?;
    for idx in 0..24_u32 {
        let mut f = fs::File::create(watch_dir.join(format!("s{idx:02}.jsonl")))?;
        writeln!(
            f,
            "{}",
            serde_json::json!({
                "timestamp": "2026-12-15T13:00:00Z",
                "type": "session_meta",
                "payload": { "session_id": format!("s-{idx:02}"), "cwd": repo.to_string_lossy() }
            })
        )?;
        writeln!(
            f,
            "{}",
            serde_json::json!({
                "timestamp": "2026-12-15T13:00:01Z",
                "role": "user",
                "id": format!("m-{idx:02}"),
                "content": format!("第 {idx} 个文件写入：确认规则 cfg:retry_all_{idx} 必须无漏记")
            })
        )?;
    }

    let mut cfg = DaemonConfig::with_defaults(paths.clone(), tmp.path().join("retry.db"));
    cfg.max_pending_write_jobs = 16;
    cfg.reconcile_interval_secs = 0;
    cfg.watch_sources.push(WatchSourceConfig {
        root_dir: watch_dir,
        host: "codex".to_owned(),
        default_workdir: Some(repo),
        path_prefix_remap: None,
    });
    let mut server = DaemonServer::bind_and_start(cfg)?;
    let ctrl = server.controller();
    let srv = thread::spawn(move || server.run());

    let deadline = Instant::now() + Duration::from_secs(6);
    let mut cnt = 0_i64;
    while Instant::now() < deadline {
        cnt = ctrl.pool().with_reader(|r| {
            r.query_row("SELECT COUNT(*) FROM messages", [], |row| row.get(0))
                .map_err(|e| rsvu_core::RsvuError::SelfCheckFailed(e.to_string()))
        })?;
        if cnt == 24 {
            break;
        }
        thread::sleep(Duration::from_millis(30));
    }
    assert_eq!(cnt, 24, "all 24 watched files must eventually land");

    let mut client = IpcClient::connect(&paths.socket_path, Duration::from_secs(3))?;
    let _ = client.call(IpcRequest::DrainAndStop { timeout_ms: 1000 })?;
    srv.join().map_err(|_| "server join")??;
    Ok(())
}
