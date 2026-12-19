//! E2E regressions for chunked hook-prompt deadline enforcement and strict audit validation.

use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixListener;
use std::process::Command;
use std::thread;
use std::time::{Duration, Instant};

use rsvu_core::{ProjectVersion, resolve_scope};
use rsvu_experience::{HookFunnelStats, HookPromptResponse};
use rsvu_ipc::{IPC_PROTOCOL_VERSION, IpcEnvelope, IpcRequest, IpcResponse, IpcResponseEnvelope};
use serde_json::{Value, json};

#[test]
fn hook_prompt_enforces_deadline_across_chunked_response_frames()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let bin = env!("CARGO_BIN_EXE_rsvu");
    // Warm up dyld/AMFI executable page cache for the freshly compiled binary before timing.
    let _ = Command::new(bin).arg("--version").output()?;
    let repo = tmp.path().join("repo-chunk");
    fs::create_dir_all(repo.join(".git"))?;

    let sock = tmp.path().join("chunked.sock");
    let listener = UnixListener::bind(&sock)?;
    let srv = thread::spawn(move || -> Result<(), String> {
        let (mut sock, _) = listener.accept().map_err(|e| e.to_string())?;
        let mut rdr = BufReader::new(sock.try_clone().map_err(|e| e.to_string())?);

        let mut hello_line = String::new();
        let _ = rdr.read_line(&mut hello_line).map_err(|e| e.to_string())?;
        let hello_env: IpcEnvelope =
            serde_json::from_str(&hello_line).map_err(|e| e.to_string())?;
        let ack = IpcResponseEnvelope {
            request_id: hello_env.request_id,
            payload: IpcResponse::HelloAck {
                server_version: "0.1.0".to_owned(),
                protocol_version: IPC_PROTOCOL_VERSION,
                server_pid: 1,
            },
        };
        let mut enc = serde_json::to_vec(&ack).map_err(|e| e.to_string())?;
        enc.push(b'\n');
        sock.write_all(&enc).map_err(|e| e.to_string())?;
        sock.flush().map_err(|e| e.to_string())?;

        let mut req_line = String::new();
        let _ = rdr.read_line(&mut req_line).map_err(|e| e.to_string())?;
        // Trickle incomplete JSON chunks (<150ms each, >300ms total) with no trailing newline until the end.
        for chunk in [
            br#"{"request_id":2,"payload":"#.as_slice(),
            br#"{"kind":"HookPrompt","data":{},"#.as_slice(),
            br#""audit":null}}"#.as_slice(),
            b"\n".as_slice(),
        ] {
            thread::sleep(Duration::from_millis(85));
            if sock.write_all(chunk).is_err() || sock.flush().is_err() {
                break;
            }
        }
        Ok(())
    });

    let audit_path = tmp.path().join("audit-chunk.json");
    let t0 = Instant::now();
    let out = Command::new(bin)
        .args(["hook-prompt", "--socket"])
        .arg(&sock)
        .args([
            "--cwd",
            &repo.to_string_lossy(),
            "--host",
            "codex",
            "--session",
            "s-chunk",
            "--prompt",
            "hi",
            "--timeout-ms",
            "150",
            "--audit-json",
        ])
        .arg(&audit_path)
        .output()?;
    let elapsed = t0.elapsed();

    assert!(out.status.success());
    assert!(out.stdout.is_empty());
    let audit: Value = serde_json::from_slice(&fs::read(&audit_path)?)?;
    assert_eq!(audit["degraded_reason"], "ipc_timeout");
    assert!(audit["audit"].is_null());
    let in_proc_us = audit["elapsed_us"].as_u64().unwrap_or(u64::MAX);
    assert!(
        in_proc_us < 220_000 && elapsed < Duration::from_millis(280),
        "chunked slow response exceeded 150ms shared deadline: in_proc_us={in_proc_us}, elapsed={elapsed:?}, audit={audit}"
    );

    let _ = srv.join();
    Ok(())
}

#[test]
fn hook_prompt_rejects_missing_or_malformed_audit_instead_of_false_zero()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let bin = env!("CARGO_BIN_EXE_rsvu");
    let repo = tmp.path().join("repo-audit");
    fs::create_dir_all(repo.join(".git"))?;
    let scope = resolve_scope(&repo)?;

    for (idx, bogus_audit) in [None, Some(json!("malformed-audit-payload"))]
        .into_iter()
        .enumerate()
    {
        let sock = tmp.path().join(format!("audit-{idx}.sock"));
        let listener = UnixListener::bind(&sock)?;
        let resp_data = serde_json::to_value(HookPromptResponse {
            repo_id: Some(scope.repo_id.clone()),
            worktree_id: Some(scope.worktree_id.clone()),
            project_version: ProjectVersion::initial(),
            cache_hit: false,
            items: Vec::new(),
            unanchored_conflicts: Vec::new(),
            formatted_context: "CONFIRMED RULE: must not emit without audit\n".to_owned(),
            degraded_reason: None,
            funnel: HookFunnelStats::default(),
        })?;
        let srv = thread::spawn(move || -> Result<(), String> {
            let (mut sock, _) = listener.accept().map_err(|e| e.to_string())?;
            let mut rdr = BufReader::new(sock.try_clone().map_err(|e| e.to_string())?);
            for _ in 0..2 {
                let mut line = String::new();
                let n = rdr.read_line(&mut line).map_err(|e| e.to_string())?;
                if n == 0 {
                    break;
                }
                let env: IpcEnvelope = serde_json::from_str(&line).map_err(|e| e.to_string())?;
                let payload = match env.payload {
                    IpcRequest::Hello { .. } => IpcResponse::HelloAck {
                        server_version: "0.25.5".to_owned(),
                        protocol_version: IPC_PROTOCOL_VERSION,
                        server_pid: 1,
                    },
                    _ => IpcResponse::HookPrompt {
                        data: resp_data.clone(),
                        audit: bogus_audit.clone(),
                    },
                };
                let mut enc = serde_json::to_vec(&IpcResponseEnvelope {
                    request_id: env.request_id,
                    payload,
                })
                .map_err(|e| e.to_string())?;
                enc.push(b'\n');
                sock.write_all(&enc).map_err(|e| e.to_string())?;
                sock.flush().map_err(|e| e.to_string())?;
            }
            Ok(())
        });

        let audit_path = tmp.path().join(format!("out-{idx}.json"));
        let out = Command::new(bin)
            .args(["hook-prompt", "--socket"])
            .arg(&sock)
            .args([
                "--cwd",
                &repo.to_string_lossy(),
                "--host",
                "codex",
                "--session",
                "s-audit",
                "--prompt",
                "hi",
                "--audit-json",
            ])
            .arg(&audit_path)
            .output()?;
        assert!(out.status.success());
        assert!(
            out.stdout.is_empty(),
            "must fail open with empty stdout when daemon audit is missing/invalid"
        );
        let log: Value = serde_json::from_slice(&fs::read(&audit_path)?)?;
        assert_eq!(log["degraded_reason"], "missing_or_invalid_audit");
        assert!(log["audit"].is_null());

        srv.join().map_err(|_| "server join")??;
    }
    Ok(())
}

#[test]
fn cli_version_flags_succeed_without_db_arg() -> Result<(), Box<dyn std::error::Error>> {
    let bin = env!("CARGO_BIN_EXE_rsvu");
    for flag in ["--version", "-V", "version"] {
        let out = Command::new(bin).arg(flag).output()?;
        assert!(
            out.status.success(),
            "flag {flag} failed with status {:?}, stderr={:?}",
            out.status,
            String::from_utf8_lossy(&out.stderr)
        );
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert_eq!(stdout.trim(), format!("rsvu {}", env!("CARGO_PKG_VERSION")));
        assert!(out.stderr.is_empty());
    }
    Ok(())
}
