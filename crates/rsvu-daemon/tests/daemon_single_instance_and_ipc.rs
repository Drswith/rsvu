//! Integration tests for single-instance `flock`, `0700`/`0600` permissions, explicit context,
//! cross-project rejection, response payload caps, and privacy-safe logging (`DRS-200`).

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use rsvu_core::SessionId;
use rsvu_daemon::{DaemonConfig, DaemonServer, DaemonStartError};
use rsvu_ipc::{
    IpcClient, IpcErrorCode, IpcRequest, IpcResponse, MAX_IPC_FRAME_BYTES, RequestContext,
    RuntimePaths, SearchScopeMode,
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
fn single_instance_permissions_explicit_scope_payload_cap_and_sanitized_logs()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let rt_dir = tmp.path().join("rt");
    let db_path = tmp.path().join("r.db");
    let repo_a = tmp.path().join("ra");
    let repo_b = tmp.path().join("rb");
    init_git_repo(&repo_a)?;
    init_git_repo(&repo_b)?;

    let jsonl_a = tmp.path().join("a.jsonl");
    fs::write(
        &jsonl_a,
        [
            serde_json::json!({
                "timestamp": "2026-12-15T10:00:00Z",
                "type": "session_meta",
                "payload": { "session_id": "s-a", "cwd": repo_a.to_string_lossy() }
            })
            .to_string(),
            serde_json::json!({
                "timestamp": "2026-12-15T10:00:01Z",
                "role": "user",
                "id": "m-a1",
                "content": "确认规则 cfg:daemon_alpha_secret：仅 repo_a 可见，RSVU_CANARY_ALPHA_771"
            })
            .to_string(),
        ]
        .join("\n")
            + "\n",
    )?;

    let paths = RuntimePaths::resolve(Some(&rt_dir))?;
    let mut cfg = DaemonConfig::with_defaults(paths.clone(), db_path.clone());
    cfg.max_response_bytes = 2048;
    let mut server = DaemonServer::bind_and_start(cfg.clone())?;

    // Second bind on the same runtime_paths must fail immediately with AlreadyRunning.
    assert!(matches!(
        DaemonServer::bind_and_start(cfg),
        Err(DaemonStartError::AlreadyRunning)
    ));

    // Verify 0o700 runtime directory & 0o600 Unix socket permissions.
    assert_eq!(
        fs::symlink_metadata(&paths.runtime_dir)?
            .permissions()
            .mode()
            & 0o777,
        0o700
    );
    assert_eq!(
        fs::symlink_metadata(&paths.socket_path)?
            .permissions()
            .mode()
            & 0o777,
        0o600
    );

    let ctrl = server.controller();
    let srv_thread = thread::spawn(move || server.run());

    // Seed project A through the daemon's single-writer queue via IngestHint.
    let mut seed_client = IpcClient::connect(&paths.socket_path, Duration::from_secs(5))?;
    seed_client.hello()?;
    let ack = seed_client.call(IpcRequest::IngestHint {
        ctx: RequestContext {
            cwd: repo_a.clone(),
            host: "codex".to_owned(),
            session_id: SessionId::parse("seed-a")?,
        },
        file_path: jsonl_a,
        source_id: "a.jsonl".to_owned(),
        mode: "offline".to_owned(),
    })?;
    assert!(matches!(
        ack,
        IpcResponse::IngestAck {
            committed_messages: 1,
            ..
        }
    ));

    // 1. 20 concurrent client connections hit Ping & scoped HookPrompt cleanly.
    let sock = Arc::new(paths.socket_path.clone());
    let ra_shared = Arc::new(repo_a.clone());
    let mut handles = Vec::new();
    for idx in 0..20_u32 {
        let s = Arc::clone(&sock);
        let ra = Arc::clone(&ra_shared);
        handles.push(thread::spawn(move || -> Result<u32, String> {
            let mut c =
                IpcClient::connect(&s, Duration::from_secs(5)).map_err(|e| e.to_string())?;
            let (_, _, pid) = c.hello().map_err(|e| e.to_string())?;
            let resp = c
                .call(IpcRequest::HookPrompt {
                    ctx: RequestContext {
                        cwd: (*ra).clone(),
                        host: "codex".to_owned(),
                        session_id: SessionId::parse(&format!("c-{idx}"))
                            .map_err(|e| e.to_string())?,
                    },
                    prompt: "检查 cfg:daemon_alpha_secret".to_owned(),
                    max_items: 5,
                    max_context_chars: 600,
                    include_global_rules: false,
                    scope_mode: SearchScopeMode::CurrentProject,
                })
                .map_err(|e| e.to_string())?;
            match resp {
                IpcResponse::HookPrompt { .. } => Ok(pid),
                other => Err(format!("unexpected resp: {other:?}")),
            }
        }));
    }
    let mut pids = Vec::new();
    for h in handles {
        pids.push(h.join().map_err(|_| "worker panicked")??);
    }
    assert!(pids.iter().all(|&p| p == std::process::id()));

    // 2. Reject missing/relative cwd deterministically (MissingContext).
    let missing_resp = seed_client.call(IpcRequest::Search {
        ctx: RequestContext {
            cwd: std::path::PathBuf::from("relative/repo"),
            host: "codex".to_owned(),
            session_id: SessionId::parse("ctx-bad")?,
        },
        query: "daemon_alpha_secret".to_owned(),
        limit: 5,
        include_global_rules: false,
        scope_mode: SearchScopeMode::CurrentProject,
    })?;
    assert!(matches!(
        missing_resp,
        IpcResponse::Error(ref e) if e.code == IpcErrorCode::MissingContext
    ));

    // 3. Project B must NOT see Project A decisions.
    let b_resp = seed_client.call(IpcRequest::Search {
        ctx: RequestContext {
            cwd: repo_b.clone(),
            host: "codex".to_owned(),
            session_id: SessionId::parse("b-check")?,
        },
        query: "daemon_alpha_secret".to_owned(),
        limit: 5,
        include_global_rules: false,
        scope_mode: SearchScopeMode::CurrentProject,
    })?;
    let IpcResponse::Search { data, .. } = b_resp else {
        return Err(format!("expected Search response, got {b_resp:?}").into());
    };
    assert_eq!(data["hits"].as_array().map_or(99, Vec::len), 0);

    // 4. Unauthorized cross-project search must fail closed.
    let cross_deny = seed_client.call(IpcRequest::Search {
        ctx: RequestContext {
            cwd: repo_b,
            host: "codex".to_owned(),
            session_id: SessionId::parse("x-deny")?,
        },
        query: "daemon_alpha_secret".to_owned(),
        limit: 5,
        include_global_rules: false,
        scope_mode: SearchScopeMode::CrossProject {
            allow_cross_project: true,
            target_cwds: vec![repo_a.clone()],
        },
    })?;
    assert!(matches!(
        cross_deny,
        IpcResponse::Error(ref e) if e.code == IpcErrorCode::UnauthorizedCrossProject
    ));

    // 5. Oversized request frame exceeding `MAX_IPC_FRAME_BYTES` is rejected cleanly.
    let raw_big = seed_client.call(IpcRequest::Search {
        ctx: RequestContext {
            cwd: repo_a.clone(),
            host: "codex".to_owned(),
            session_id: SessionId::parse("big-q")?,
        },
        query: "a".repeat(MAX_IPC_FRAME_BYTES + 128),
        limit: 5,
        include_global_rules: false,
        scope_mode: SearchScopeMode::CurrentProject,
    });
    assert!(raw_big.is_err());

    // Shutdown cleanly and inspect sanitized logs (must contain zero plaintext / canary).
    let mut stop_client = IpcClient::connect(&paths.socket_path, Duration::from_secs(5))?;
    assert!(matches!(
        stop_client.call(IpcRequest::DrainAndStop { timeout_ms: 1000 })?,
        IpcResponse::DrainAck
    ));
    srv_thread.join().map_err(|_| "server join failed")??;

    let logs = ctrl.log_snapshot();
    assert!(!logs.is_empty());
    let logs_debug = format!("{logs:?}");
    assert!(!logs_debug.contains("daemon_alpha_secret"));
    assert!(!logs_debug.contains("RSVU_CANARY_ALPHA_771"));
    assert!(!paths.socket_path.exists());
    Ok(())
}

#[test]
fn response_exceeding_max_response_bytes_is_rejected_with_payload_too_large()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let repo = tmp.path().join("r");
    init_git_repo(&repo)?;
    let paths = RuntimePaths::resolve(Some(&tmp.path().join("rt")))?;
    let mut cfg = DaemonConfig::with_defaults(paths.clone(), tmp.path().join("p.db"));
    cfg.max_response_bytes = 256;
    let mut server = DaemonServer::bind_and_start(cfg)?;
    let srv_thread = thread::spawn(move || server.run());

    let mut client = IpcClient::connect(&paths.socket_path, Duration::from_secs(3))?;
    let resp = client.call(IpcRequest::Search {
        ctx: RequestContext {
            cwd: repo,
            host: "codex".to_owned(),
            session_id: SessionId::parse("resp-cap")?,
        },
        query: "anything".to_owned(),
        limit: 5,
        include_global_rules: false,
        scope_mode: SearchScopeMode::CurrentProject,
    })?;
    assert!(matches!(
        resp,
        IpcResponse::Error(ref e) if e.code == IpcErrorCode::PayloadTooLarge
    ));
    let _ = client.call(IpcRequest::DrainAndStop { timeout_ms: 1000 })?;
    srv_thread.join().map_err(|_| "server join failed")??;
    Ok(())
}

#[test]
fn search_over_oversized_messages_stays_under_default_ipc_response_cap()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let repo = tmp.path().join("r");
    init_git_repo(&repo)?;

    let mut lines = vec![
        serde_json::json!({
            "timestamp": "2026-12-16T10:00:00Z",
            "type": "session_meta",
            "payload": { "session_id": "s-big", "cwd": repo.to_string_lossy() }
        })
        .to_string(),
    ];
    let pad = "padding_trace_segment_".repeat(8_000);
    for idx in 0..6 {
        lines.push(
            serde_json::json!({
                "timestamp": format!("2026-12-16T10:00:{:02}Z", idx + 1),
                "role": "user",
                "id": format!("m-big-{idx}"),
                "content": format!("msg {idx} {pad} oversized_ipc_canary_marker")
            })
            .to_string(),
        );
    }
    let jsonl_path = tmp.path().join("big.jsonl");
    fs::write(&jsonl_path, lines.join("\n") + "\n")?;

    let paths = RuntimePaths::resolve(Some(&tmp.path().join("rt")))?;
    let cfg = DaemonConfig::with_defaults(paths.clone(), tmp.path().join("big.db"));
    let mut server = DaemonServer::bind_and_start(cfg)?;
    let srv_thread = thread::spawn(move || server.run());

    let mut client = IpcClient::connect(&paths.socket_path, Duration::from_secs(10))?;
    client.hello()?;
    let ack = client.call(IpcRequest::IngestHint {
        ctx: RequestContext {
            cwd: repo.clone(),
            host: "codex".to_owned(),
            session_id: SessionId::parse("seed-big")?,
        },
        file_path: jsonl_path,
        source_id: "big.jsonl".to_owned(),
        mode: "offline".to_owned(),
    })?;
    assert!(matches!(
        ack,
        IpcResponse::IngestAck {
            committed_messages: 6,
            ..
        }
    ));

    let resp = client.call(IpcRequest::Search {
        ctx: RequestContext {
            cwd: repo,
            host: "codex".to_owned(),
            session_id: SessionId::parse("search-big")?,
        },
        query: "oversized_ipc_canary_marker".to_owned(),
        limit: 5,
        include_global_rules: false,
        scope_mode: SearchScopeMode::CurrentProject,
    })?;
    match resp {
        IpcResponse::Search { data, .. } => {
            let hits = data["hits"].as_array().ok_or("missing hits array")?;
            assert_eq!(hits.len(), 5);
            for h in hits {
                let summary = h["summary_text"].as_str().ok_or("missing summary_text")?;
                assert!(
                    summary.len() <= 2_048,
                    "summary too long: {}",
                    summary.len()
                );
                assert!(summary.contains("oversized_ipc_canary_marker"));
            }
        }
        other => return Err(format!("expected Search response, got {other:?}").into()),
    }
    let _ = client.call(IpcRequest::DrainAndStop { timeout_ms: 1000 })?;
    srv_thread.join().map_err(|_| "server join failed")??;
    Ok(())
}
