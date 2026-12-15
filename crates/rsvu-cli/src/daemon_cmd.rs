//! CLI handler for `rsvu daemon` (user-private Unix socket server & FSEvents watcher).

use std::ffi::OsString;
use std::io::{self, Write};
use std::path::PathBuf;
use std::process::ExitCode;

use rsvu_daemon::{DaemonConfig, DaemonServer, DaemonStartError, WatchSourceConfig};
use rsvu_ipc::RuntimePaths;

use crate::query_cmds::{has_flag, parse_path_flag, parse_str_flag, parse_usize_flag};

pub(crate) fn run_daemon(flags: &[OsString]) -> ExitCode {
    let rt_override = parse_path_flag(flags, "--runtime-dir");
    let runtime_paths = match RuntimePaths::resolve(rt_override.as_deref()) {
        Ok(p) => p,
        Err(err) => {
            let _ = writeln!(io::stderr(), "rsvu daemon error: {err}");
            return ExitCode::from(1);
        }
    };

    let Some(db_path) = parse_path_flag(flags, "--db") else {
        let _ = writeln!(io::stderr(), "rsvu daemon error: missing --db <PATH>");
        return ExitCode::from(2);
    };

    let mut cfg = DaemonConfig::with_defaults(runtime_paths, db_path);
    if let Some(n) = parse_usize_flag(flags, "--max-concurrent-reads") {
        cfg.max_concurrent_reads = n.max(1);
    }
    if let Some(n) = parse_usize_flag(flags, "--max-batch-bytes") {
        cfg.max_write_batch_bytes = n.max(1024);
    }
    if let Some(n) = parse_usize_flag(flags, "--max-response-bytes") {
        cfg.max_response_bytes = n.max(256);
    }
    if let Some(ms) = parse_u64_flag(flags, "--debounce-ms") {
        cfg.debounce_ms = ms;
    }
    if let Some(ms) = parse_u64_flag(flags, "--max-coalesce-ms") {
        cfg.max_coalesce_delay_ms = ms;
    }
    if let Some(secs) = parse_u64_flag(flags, "--reconcile-secs") {
        cfg.reconcile_interval_secs = secs;
    }
    if has_flag(flags, "--allow-cross-project") {
        cfg.allow_cross_project_queries = true;
    }
    if has_flag(flags, "--log-stderr") {
        cfg.log_to_stderr = true;
    }
    if let Some(steps) = parse_u64_flag(flags, "--test-slow-query-steps") {
        cfg.test_slow_query_steps = Some(steps);
    }

    if let Some(watch_dir) = parse_path_flag(flags, "--watch-codex-dir") {
        let host = parse_str_flag(flags, "--watch-host").unwrap_or_else(|| "codex".to_owned());
        let default_workdir = parse_path_flag(flags, "--default-cwd");
        let remap = parse_str_flag(flags, "--path-remap").and_then(|s| {
            let (from, to) = s.split_once('=')?;
            Some((PathBuf::from(from), PathBuf::from(to)))
        });
        cfg.watch_sources.push(WatchSourceConfig {
            root_dir: watch_dir,
            host,
            default_workdir,
            path_prefix_remap: remap,
        });
    }

    let mut server = match DaemonServer::bind_and_start(cfg) {
        Ok(s) => s,
        Err(DaemonStartError::AlreadyRunning) => {
            let _ = writeln!(io::stderr(), "rsvu daemon: status=already_running");
            return ExitCode::SUCCESS;
        }
        Err(err) => {
            let _ = writeln!(io::stderr(), "rsvu daemon error: {err}");
            return ExitCode::from(1);
        }
    };

    match server.run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            let _ = writeln!(io::stderr(), "rsvu daemon error: {err}");
            ExitCode::from(1)
        }
    }
}

fn parse_u64_flag(args: &[OsString], flag: &str) -> Option<u64> {
    parse_str_flag(args, flag).and_then(|s| s.parse::<u64>().ok())
}
