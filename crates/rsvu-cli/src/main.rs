//! Single-binary entrypoint for `rsvu` with early thin-forwarder dispatch.
#![forbid(unsafe_code)]

mod commands;
mod cursor_cmds;
mod cursor_hook;
mod daemon_cmd;
mod ipc_cmds;
mod mcp_cmd;
mod nomem_probe;
mod query_cmds;

use std::env;
use std::ffi::OsString;
use std::io::{self, Write};
use std::process::ExitCode;

fn main() -> ExitCode {
    let args: Vec<OsString> = env::args_os().skip(1).collect();
    let Some(first) = args.first() else {
        let _ = writeln!(
            io::stderr(),
            "usage: rsvu <init-db|self-check|bench-fts|ingest-codex|ingest-cursor|query-project|search|read-evidence|forget-session|hook-prompt|hook-cursor|daemon|mcp-stdio> [options]"
        );
        return ExitCode::from(2);
    };

    let Some(subcmd) = first.to_str() else {
        let _ = writeln!(io::stderr(), "rsvu error: subcommand must be valid UTF-8");
        return ExitCode::from(1);
    };

    if subcmd == "mcp-stdio" {
        return mcp_cmd::run_mcp_stdio(&args[1..]);
    }

    if subcmd == "hook-prompt" {
        return commands::run_hook_prompt(&args[1..]);
    }

    if subcmd == "hook-cursor" {
        return cursor_hook::run_hook_cursor(&args[1..]);
    }

    if subcmd == "daemon" {
        return daemon_cmd::run_daemon(&args[1..]);
    }

    if subcmd == "bench-fts" {
        return match commands::run_bench_fts(&args[1..]) {
            Ok(()) => ExitCode::SUCCESS,
            Err(err) => {
                let _ = writeln!(io::stderr(), "rsvu error: {err}");
                ExitCode::from(1)
            }
        };
    }

    match commands::run_admin_command(subcmd, &args[1..]) {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            let _ = writeln!(io::stderr(), "rsvu error: {err}");
            ExitCode::from(1)
        }
    }
}
