//! Integration tests for SQLite `InterruptHandle` cancellation (on disconnect & `Cancel`),
//! bounded reader slot release, and macOS FSEvents coalescing + single-writer durability (`DRS-200`).

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::net::Shutdown;
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::thread;
use std::time::{Duration, Instant};

use rsvu_core::SessionId;
use rsvu_daemon::{DaemonConfig, DaemonServer, WatchSourceConfig};
use rsvu_ipc::{
    IpcClient, IpcEnvelope, IpcErrorCode, IpcRequest, IpcResponse, IpcResponseEnvelope,
    MAX_IPC_FRAME_BYTES, RequestContext, RuntimePaths, SearchScopeMode, read_frame_bounded,
    write_frame_bounded,
};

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
fn disconnect_and_cancel_interrupt_slow_sqlite_query_and_free_reader_slot()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let rt_dir = tmp.path().join("rt");
    let db_path = tmp.path().join("c.db");
    let repo = tmp.path().join("rp");
    init_git_repo(&repo)?;

    let paths = RuntimePaths::resolve(Some(&rt_dir))?;
    let mut cfg = DaemonConfig::with_defaults(paths.clone(), db_path);
    cfg.max_concurrent_reads = 1;
    cfg.read_timeout_ms = 2_000;
    cfg.test_slow_query_steps = Some(150_000_000);
    let mut server = DaemonServer::bind_and_start(cfg)?;
    let ctrl = server.controller();
    let srv_thread = thread::spawn(move || server.run());

    // Case A: Disconnect raw UnixStream while holding the sole reader slot in a slow SQLite CTE.
    let mut raw_stream = UnixStream::connect(&paths.socket_path)?;
    raw_stream.set_read_timeout(Some(Duration::from_secs(2)))?;
    write_frame_bounded(
        &mut raw_stream,
        &IpcEnvelope {
            request_id: 77,
            payload: IpcRequest::Search {
                ctx: RequestContext {
                    cwd: repo.clone(),
                    host: "codex".to_owned(),
                    session_id: SessionId::parse("slow-disc")?,
                },
                query: "__rsvu_test_slow_query__".to_owned(),
                limit: 5,
                include_global_rules: false,
                scope_mode: SearchScopeMode::CurrentProject,
            },
        },
        MAX_IPC_FRAME_BYTES,
    )?;
    thread::sleep(Duration::from_millis(80));
    let _ = raw_stream.shutdown(Shutdown::Both);
    drop(raw_stream);

    // Client #2 must rapidly re-acquire the sole reader slot without hitting `read_timeout_ms`.
    let t_start = Instant::now();
    let mut fast_client = IpcClient::connect(&paths.socket_path, Duration::from_secs(3))?;
    let res_after_disc = fast_client.call(IpcRequest::Search {
        ctx: RequestContext {
            cwd: repo.clone(),
            host: "codex".to_owned(),
            session_id: SessionId::parse("fast-1")?,
        },
        query: "normal".to_owned(),
        limit: 5,
        include_global_rules: false,
        scope_mode: SearchScopeMode::CurrentProject,
    })?;
    assert!(matches!(res_after_disc, IpcResponse::Search { .. }));
    assert!(
        t_start.elapsed() < Duration::from_millis(1200),
        "disconnect did not free reader slot quickly: {:?}",
        t_start.elapsed()
    );

    // Case B: Explicit IpcRequest::Cancel frame on an active connection.
    let mut c_sock = UnixStream::connect(&paths.socket_path)?;
    c_sock.set_read_timeout(Some(Duration::from_secs(3)))?;
    let mut c_cancel = c_sock.try_clone()?;
    write_frame_bounded(
        &mut c_sock,
        &IpcEnvelope {
            request_id: 88,
            payload: IpcRequest::Search {
                ctx: RequestContext {
                    cwd: repo.clone(),
                    host: "codex".to_owned(),
                    session_id: SessionId::parse("slow-cancel")?,
                },
                query: "__rsvu_test_slow_query__".to_owned(),
                limit: 5,
                include_global_rules: false,
                scope_mode: SearchScopeMode::CurrentProject,
            },
        },
        MAX_IPC_FRAME_BYTES,
    )?;
    thread::sleep(Duration::from_millis(80));
    write_frame_bounded(
        &mut c_cancel,
        &IpcEnvelope {
            request_id: 89,
            payload: IpcRequest::Cancel {
                target_request_id: 88,
            },
        },
        MAX_IPC_FRAME_BYTES,
    )?;

    let mut rdr = std::io::BufReader::new(c_sock);
    let mut saw_cancelled = false;
    let mut saw_ack = false;
    for _ in 0..2 {
        let line =
            read_frame_bounded(&mut rdr, MAX_IPC_FRAME_BYTES)?.ok_or("expected response frame")?;
        let env: IpcResponseEnvelope = serde_json::from_str(&line)?;
        match (env.request_id, env.payload) {
            (89, IpcResponse::CancelAck) => saw_ack = true,
            (88, IpcResponse::Error(e)) if e.code == IpcErrorCode::Cancelled => {
                saw_cancelled = true
            }
            other => return Err(format!("unexpected frame: {other:?}").into()),
        }
    }
    assert!(saw_ack && saw_cancelled);
    assert!(ctrl.counts().3 >= 1);

    let _ = fast_client.call(IpcRequest::DrainAndStop { timeout_ms: 1000 })?;
    srv_thread.join().map_err(|_| "server join failed")??;
    Ok(())
}

#[test]
fn macos_fsevents_coalesces_30_rapid_appends_and_writer_queue_loses_zero_turns()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let rt_dir = tmp.path().join("rt");
    let db_path = tmp.path().join("fs.db");
    let watch_dir = tmp.path().join("w");
    let repo = tmp.path().join("rp");
    init_git_repo(&repo)?;
    fs::create_dir_all(&watch_dir)?;

    let paths = RuntimePaths::resolve(Some(&rt_dir))?;
    let mut cfg = DaemonConfig::with_defaults(paths.clone(), db_path);
    cfg.debounce_ms = 40;
    cfg.max_coalesce_delay_ms = 120;
    cfg.reconcile_interval_secs = 0; // Only FSEvents may trigger post-startup writes.
    cfg.watch_sources.push(WatchSourceConfig {
        root_dir: watch_dir.clone(),
        host: "codex".to_owned(),
        default_workdir: Some(repo.clone()),
        path_prefix_remap: None,
    });
    let mut server = DaemonServer::bind_and_start(cfg)?;
    let ctrl = server.controller();
    let srv_thread = thread::spawn(move || server.run());

    // Give macOS FSEvents stream a brief moment to register directory watch before bursting writes.
    thread::sleep(Duration::from_millis(200));

    let jsonl = watch_dir.join("burst.jsonl");
    {
        let mut fh = OpenOptions::new().create(true).append(true).open(&jsonl)?;
        writeln!(
            fh,
            "{}",
            serde_json::json!({
                "timestamp": "2026-12-15T11:00:00Z",
                "type": "session_meta",
                "payload": { "session_id": "s-fs-burst", "cwd": repo.to_string_lossy() }
            })
        )?;
        fh.flush()?;
        for i in 1..=28_u32 {
            writeln!(
                fh,
                "{}",
                serde_json::json!({
                    "timestamp": format!("2026-12-15T11:00:{:02}Z", i),
                    "role": "user",
                    "id": format!("m-{i}"),
                    "content": format!("常规高频写入轮次 #{i}：保持 FSEvents 批量归并")
                })
            )?;
            fh.flush()?;
            thread::sleep(Duration::from_millis(3));
        }
        writeln!(
            fh,
            "{}",
            serde_json::json!({
                "timestamp": "2026-12-15T11:00:59Z",
                "role": "user",
                "id": "m-29",
                "content": "确认规则 cfg:fsevents_coalesce_v2：高频追加必须零漏记且事件合并"
            })
        )?;
        fh.flush()?;
    }

    let expected_len = i64::try_from(fs::metadata(&jsonl)?.len())?;
    let wait_deadline = Instant::now() + Duration::from_secs(6);
    let mut msg_cnt = 0_i64;
    let mut committed_off = 0_i64;
    while Instant::now() < wait_deadline {
        let (mc, off): (i64, i64) = ctrl.pool().with_reader(|r| {
            let m: i64 = r
                .query_row("SELECT COUNT(*) FROM messages", [], |row| row.get(0))
                .map_err(|e| rsvu_core::RsvuError::SelfCheckFailed(e.to_string()))?;
            let o: i64 = r
                .query_row(
                    "SELECT COALESCE(MAX(byte_offset), 0) FROM source_progress",
                    [],
                    |row| row.get(0),
                )
                .map_err(|e| rsvu_core::RsvuError::SelfCheckFailed(e.to_string()))?;
            Ok((m, o))
        })?;
        msg_cnt = mc;
        committed_off = off;
        if msg_cnt == 29 && committed_off == expected_len {
            break;
        }
        thread::sleep(Duration::from_millis(40));
    }
    assert_eq!(msg_cnt, 29, "expected all 29 appended messages ingested");
    assert_eq!(committed_off, expected_len);

    let (events_rx, batches_flushed, writes_done, _) = ctrl.counts();
    assert!(events_rx >= 1);
    assert!(
        writes_done <= 10,
        "expected coalesced writer commits (<< 30), got writes_done={writes_done} batches={batches_flushed} events={events_rx}"
    );

    let mut client = IpcClient::connect(&paths.socket_path, Duration::from_secs(3))?;
    let search = client.call(IpcRequest::Search {
        ctx: RequestContext {
            cwd: repo,
            host: "codex".to_owned(),
            session_id: SessionId::parse("verify-fs")?,
        },
        query: "fsevents_coalesce_v2".to_owned(),
        limit: 5,
        include_global_rules: false,
        scope_mode: SearchScopeMode::CurrentProject,
    })?;
    let IpcResponse::Search { data, .. } = search else {
        return Err(format!("expected Search response, got {search:?}").into());
    };
    let hits = data["hits"].as_array().ok_or("missing hits array")?;
    assert!(
        !hits.is_empty(),
        "expected >= 1 search hit after FSEvents ingest"
    );
    assert_eq!(hits[0]["kind"], "Decision");
    assert_eq!(hits[0]["topic_key"], "cfg:fsevents_coalesce_v2");

    let _ = client.call(IpcRequest::DrainAndStop { timeout_ms: 1000 })?;
    srv_thread.join().map_err(|_| "server join failed")??;
    Ok(())
}
