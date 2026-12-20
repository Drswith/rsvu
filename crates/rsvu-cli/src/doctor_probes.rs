//! Daemon IPC, kernel footprint, client hook, and SQLite guard probes for `rsvu doctor` (`DRS-216`).

use rusqlite::Connection;
use serde::Serialize;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use rsvu_core::RsvuError;
use rsvu_ipc::{IpcClient, IpcRequest, IpcResponse};
use rsvu_sqlite_ffi::{HeapLimitSnapshot, configure_and_verify_heap_limits};
use rsvu_storage::MemoryBudgetProfile;

use crate::cutover_transform::{ClientKind, SingleHookAudit, inspect_client_dir};
use crate::nomem_probe::verify_real_c_allocator_nomem_rollback;
use crate::path_guard::resolve_path_strict;
use crate::query_cmds::open_pool_with_budget;

#[derive(Debug, Serialize)]
pub(crate) struct DaemonDiagnostic {
    pub socket_exists: bool,
    pub reachable: bool,
    pub server_pid: Option<u32>,
    pub server_version: Option<String>,
    pub protocol_version: Option<u32>,
    pub db_path_matches: Option<bool>,
    pub require_migrated_policy: Option<bool>,
    pub policy_migrated: Option<bool>,
    pub events_received: Option<u64>,
    pub batches_flushed: Option<u64>,
    pub writes_completed: Option<u64>,
    pub physical_footprint_bytes: Option<u64>,
    pub physical_footprint_peak_bytes: Option<u64>,
    pub rss_bytes: Option<u64>,
    pub status: String,
}

#[derive(Debug, Serialize)]
pub(crate) struct ClientHookDiagnostic {
    pub client: &'static str,
    pub client_dir: String,
    pub dir_present: bool,
    pub status: &'static str,
    pub audit: Option<SingleHookAudit>,
}

#[derive(Debug, Serialize)]
pub(crate) struct SqliteGuardDiagnostic {
    pub memory_profile: &'static str,
    pub fts5_enabled: bool,
    pub memory_management_enabled: bool,
    pub heap_guard_verified: bool,
    pub journal_mode: Option<String>,
    pub heap: HeapLimitSnapshot,
    pub nomem_probe_verified: Option<bool>,
}

pub(crate) fn inspect_daemon_health(
    socket_path: &Path,
    expected_db: &Path,
    require_daemon: bool,
    critical_issues: &mut Vec<String>,
    warnings: &mut Vec<String>,
) -> DaemonDiagnostic {
    if !socket_path.exists() {
        let msg = "rsvu daemon socket is absent (daemon not running)".to_owned();
        if require_daemon {
            critical_issues.push(msg);
        } else {
            warnings.push(msg);
        }
        return empty_daemon_diag(false, "not_running");
    }

    let deadline = Instant::now() + Duration::from_millis(500);
    let mut client = match IpcClient::connect_until(socket_path, deadline) {
        Ok(c) => c,
        Err(e) => {
            let msg = format!("daemon IPC connect failed: {e}");
            if require_daemon {
                critical_issues.push(msg);
            } else {
                warnings.push(msg);
            }
            return empty_daemon_diag(true, "unreachable");
        }
    };

    let (server_version, protocol_version) = match client.hello() {
        Ok((server_version, protocol_version, _)) => (Some(server_version), Some(protocol_version)),
        Err(_) => {
            let msg = "daemon IPC hello handshake failed".to_owned();
            if require_daemon {
                critical_issues.push(msg);
            } else {
                warnings.push(msg);
            }
            return empty_daemon_diag(true, "handshake_failed");
        }
    };

    let (server_pid, events_received, batches_flushed, writes_completed) =
        match client.call(IpcRequest::Ping) {
            Ok(IpcResponse::Pong {
                server_pid,
                events_received,
                batches_flushed,
                writes_completed,
            }) => (
                Some(server_pid),
                Some(events_received),
                Some(batches_flushed),
                Some(writes_completed),
            ),
            _ => (None, None, None, None),
        };

    let (db_matches, req_mig, live_mig) = match client.call(IpcRequest::ServerPolicyInfo) {
        Ok(IpcResponse::ServerPolicyInfo {
            db_path,
            require_migrated_policy,
            policy_migrated,
        }) => {
            let expected_resolved = resolve_path_strict("--db", expected_db)
                .ok()
                .map(|p| p.to_string_lossy().into_owned());
            let matched = expected_resolved.map(|e| e == db_path);
            if matched == Some(false) {
                critical_issues
                    .push("running daemon serves a different rsvu database path".to_owned());
            }
            (
                matched,
                Some(require_migrated_policy),
                Some(policy_migrated),
            )
        }
        _ => (None, None, None),
    };

    let (physical_footprint_bytes, physical_footprint_peak_bytes, rss_bytes) =
        server_pid.map_or((None, None, None), probe_process_memory);

    DaemonDiagnostic {
        socket_exists: true,
        reachable: true,
        server_pid,
        server_version,
        protocol_version,
        db_path_matches: db_matches,
        require_migrated_policy: req_mig,
        policy_migrated: live_mig,
        events_received,
        batches_flushed,
        writes_completed,
        physical_footprint_bytes,
        physical_footprint_peak_bytes,
        rss_bytes,
        status: "healthy".to_owned(),
    }
}

fn empty_daemon_diag(socket_exists: bool, status: &str) -> DaemonDiagnostic {
    DaemonDiagnostic {
        socket_exists,
        reachable: false,
        server_pid: None,
        server_version: None,
        protocol_version: None,
        db_path_matches: None,
        require_migrated_policy: None,
        policy_migrated: None,
        events_received: None,
        batches_flushed: None,
        writes_completed: None,
        physical_footprint_bytes: None,
        physical_footprint_peak_bytes: None,
        rss_bytes: None,
        status: status.to_owned(),
    }
}

fn probe_process_memory(pid: u32) -> (Option<u64>, Option<u64>, Option<u64>) {
    let pid_str = pid.to_string();
    let rss_bytes = Command::new("ps")
        .args(["-o", "rss=", "-p", &pid_str])
        .output()
        .ok()
        .filter(|o| o.status.success())
        .and_then(|o| String::from_utf8(o.stdout).ok())
        .and_then(|s| s.trim().parse::<u64>().ok())
        .map(|kib| kib.saturating_mul(1024));

    let (footprint, peak) = if cfg!(target_os = "macos") {
        Command::new("footprint")
            .args(["-f", "bytes", "-p", &pid_str])
            .output()
            .ok()
            .filter(|o| o.status.success())
            .and_then(|o| String::from_utf8(o.stdout).ok())
            .map(|text| parse_macos_footprint_bytes(&text))
            .unwrap_or((None, None))
    } else {
        (None, None)
    };
    (footprint, peak, rss_bytes)
}

fn parse_macos_footprint_bytes(text: &str) -> (Option<u64>, Option<u64>) {
    let mut current = None;
    let mut peak = None;
    for line in text.lines() {
        let trimmed = line.trim();
        if let Some(rest) = trimmed.strip_prefix("phys_footprint:") {
            current = rest
                .split_whitespace()
                .next()
                .and_then(|n| n.parse::<u64>().ok());
        } else if let Some(rest) = trimmed.strip_prefix("phys_footprint_peak:") {
            peak = rest
                .split_whitespace()
                .next()
                .and_then(|n| n.parse::<u64>().ok());
        }
    }
    (current, peak)
}

pub(crate) fn inspect_single_client_health(
    client: ClientKind,
    dir: &Path,
    critical_issues: &mut Vec<String>,
    warnings: &mut Vec<String>,
) -> ClientHookDiagnostic {
    let dir_str = dir.to_string_lossy().into_owned();
    let Ok(meta) = fs::symlink_metadata(dir) else {
        return ClientHookDiagnostic {
            client: client.as_str(),
            client_dir: dir_str,
            dir_present: false,
            status: "absent",
            audit: None,
        };
    };
    if meta.file_type().is_symlink() || !meta.is_dir() {
        critical_issues.push(format!(
            "client {} directory is a symlink or non-directory",
            client.as_str()
        ));
        return ClientHookDiagnostic {
            client: client.as_str(),
            client_dir: dir_str,
            dir_present: false,
            status: "invalid_dir",
            audit: None,
        };
    }
    match inspect_client_dir(client, dir) {
        Ok(audit) => {
            let status = if audit.dual_active {
                critical_issues.push(format!(
                    "dual-hook conflict for {}: both legacy deja and rsvu entries active",
                    client.as_str()
                ));
                "dual_active"
            } else if audit.rsvu_active && audit.rsvu_prompt_hook_active && !audit.legacy_active {
                "rsvu_only"
            } else if audit.rsvu_active && !audit.legacy_active {
                warnings.push(format!(
                    "client {} has rsvu entries without UserPromptSubmit prompt hook",
                    client.as_str()
                ));
                "partial_rsvu"
            } else if audit.legacy_active {
                "legacy_only"
            } else {
                "unconfigured"
            };
            ClientHookDiagnostic {
                client: client.as_str(),
                client_dir: dir_str,
                dir_present: true,
                status,
                audit: Some(audit),
            }
        }
        Err(e) => {
            warnings.push(format!(
                "failed inspecting {} client configs: {e}",
                client.as_str()
            ));
            ClientHookDiagnostic {
                client: client.as_str(),
                client_dir: dir_str,
                dir_present: true,
                status: "parse_error",
                audit: None,
            }
        }
    }
}

pub(crate) fn inspect_sqlite_guard(
    profile: MemoryBudgetProfile,
    journal_mode: Option<String>,
    verify_nomem: bool,
    critical_issues: &mut Vec<String>,
) -> Result<SqliteGuardDiagnostic, RsvuError> {
    let budget = profile.budget();
    budget.validate()?;
    let heap = configure_and_verify_heap_limits(
        budget.soft_heap_limit_bytes,
        budget.hard_heap_limit_bytes,
    )?;

    let mem = Connection::open_in_memory().map_err(|e| RsvuError::Storage {
        category: "doctor_sqlite_mem",
        detail: e.to_string(),
    })?;
    let mut st = mem
        .prepare("PRAGMA compile_options")
        .map_err(|e| RsvuError::Storage {
            category: "doctor_sqlite_opts",
            detail: e.to_string(),
        })?;
    let opts = st
        .query_map([], |r| r.get::<_, String>(0))
        .map_err(|e| RsvuError::Storage {
            category: "doctor_sqlite_opts",
            detail: e.to_string(),
        })?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| RsvuError::Storage {
            category: "doctor_sqlite_opts",
            detail: e.to_string(),
        })?;

    let fts5_enabled = opts.iter().any(|o| o == "ENABLE_FTS5");
    let memory_management_enabled = opts.iter().any(|o| o == "ENABLE_MEMORY_MANAGEMENT");
    let heap_guard_verified = heap.hard_limit_bytes
        == i64::try_from(budget.hard_heap_limit_bytes).unwrap_or(0)
        && fts5_enabled
        && memory_management_enabled;
    if !heap_guard_verified {
        critical_issues
            .push("SQLite FTS5/memory-management/hard_heap_limit64 guard mismatch".to_owned());
    }

    let nomem_probe_verified = if verify_nomem {
        struct ScratchDirGuard(PathBuf);
        impl Drop for ScratchDirGuard {
            fn drop(&mut self) {
                let _ = fs::remove_dir_all(&self.0);
            }
        }
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos());
        let scratch_guard = ScratchDirGuard(
            std::env::temp_dir().join(format!("rsvu-doctor-nomem-{}-{nanos}", std::process::id())),
        );
        fs::create_dir_all(&scratch_guard.0).map_err(|e| RsvuError::Storage {
            category: "doctor_nomem_mkdir",
            detail: e.kind().to_string(),
        })?;
        let scratch_db = scratch_guard.0.join("probe.db");
        let probe_res = open_pool_with_budget(&scratch_db, budget)
            .and_then(|pool| verify_real_c_allocator_nomem_rollback(&pool));
        drop(scratch_guard);
        match probe_res {
            Ok(()) => Some(true),
            Err(e) => {
                critical_issues.push(format!("real SQLITE_NOMEM probe failed: {e}"));
                Some(false)
            }
        }
    } else {
        None
    };

    Ok(SqliteGuardDiagnostic {
        memory_profile: profile.as_str(),
        fts5_enabled,
        memory_management_enabled,
        heap_guard_verified,
        journal_mode,
        heap,
        nomem_probe_verified,
    })
}
