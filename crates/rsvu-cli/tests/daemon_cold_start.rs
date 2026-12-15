//! Real `rsvu daemon` subprocess 20-client concurrent cold-start test (`DRS-200`).

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use rsvu_ipc::{IpcClient, IpcRequest, IpcResponse, RuntimePaths, connect_or_spawn_daemon};

#[test]
fn concurrent_20_clients_spawn_single_daemon_subprocess_and_drain_cleanly()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let rt_dir = tmp.path().join("rt");
    let db_path = tmp.path().join("cli.db");
    let bin = Arc::new(Path::new(env!("CARGO_BIN_EXE_rsvu")).to_path_buf());
    let paths = Arc::new(RuntimePaths::resolve(Some(&rt_dir))?);

    let mut handles = Vec::new();
    for _ in 0..20_u32 {
        let b = Arc::clone(&bin);
        let p = Arc::clone(&paths);
        let db = db_path.clone();
        handles.push(thread::spawn(move || -> Result<u32, String> {
            let args = vec![
                "daemon".to_owned(),
                "--runtime-dir".to_owned(),
                p.runtime_dir.to_string_lossy().into_owned(),
                "--db".to_owned(),
                db.to_string_lossy().into_owned(),
            ];
            let mut client = connect_or_spawn_daemon(&p, &b, &args, Duration::from_secs(10))
                .map_err(|e| e.to_string())?;
            let (_, _, hello_pid) = client.hello().map_err(|e| e.to_string())?;
            let pong = client.call(IpcRequest::Ping).map_err(|e| e.to_string())?;
            match pong {
                IpcResponse::Pong { server_pid, .. } if server_pid == hello_pid => Ok(server_pid),
                other => Err(format!("unexpected pong: {other:?}")),
            }
        }));
    }

    let mut observed_pids = Vec::with_capacity(20);
    for h in handles {
        observed_pids.push(h.join().map_err(|_| "client thread panicked")??);
    }
    let daemon_pid = observed_pids[0];
    assert!(observed_pids.iter().all(|&p| p == daemon_pid));

    // Verify 0700 / 0600 permissions created by spawned subprocess.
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

    // Invoking a duplicate `rsvu daemon` must observe `already_running` and exit 0 cleanly.
    let dup = Command::new(bin.as_ref())
        .args([
            "daemon",
            "--runtime-dir",
            &paths.runtime_dir.to_string_lossy(),
            "--db",
            &db_path.to_string_lossy(),
        ])
        .output()?;
    assert!(dup.status.success());

    // Gracefully drain & stop the spawned daemon subprocess.
    let mut stop_client = IpcClient::connect(&paths.socket_path, Duration::from_secs(5))?;
    assert!(matches!(
        stop_client.call(IpcRequest::DrainAndStop { timeout_ms: 1000 })?,
        IpcResponse::DrainAck
    ));
    drop(stop_client);
    for _ in 0..40 {
        if !paths.socket_path.exists() {
            break;
        }
        thread::sleep(Duration::from_millis(25));
    }
    assert!(!paths.socket_path.exists());
    Ok(())
}
