//! Single-binary entrypoint for `rsvu` with early thin-forwarder dispatch.
#![forbid(unsafe_code)]

mod claude_hook;
mod claude_opencode_cmds;
mod cli_context;
mod cli_help;
mod commands;
mod cursor_cmds;
mod cursor_hook;
mod cutover_backup;
mod cutover_cmds;
mod cutover_grok;
mod cutover_grok_toml;
mod cutover_guidance;
mod cutover_guidance_undo;
mod cutover_hooks;
mod cutover_toml;
mod cutover_transform;
mod daemon_cmd;
mod doctor_cmd;
mod doctor_probes;
mod hook_shared;
mod ingest_dir_cmd;
mod ingest_dir_scope;
mod ipc_cmds;
mod legacy_cmds;
mod mcp_cmd;
mod nomem_probe;
mod opencode_hook;
mod path_guard;
mod promote_cmd;
mod query_cmds;
mod recall_cmd;
mod setup_cmd;
mod setup_ops;
mod setup_paths;
mod show_cmd;
mod stats_cmd;
mod stats_note_cmd;
mod sync_cmd;
mod sync_report;

use std::env;
use std::ffi::OsString;
use std::io::{self, Write};
use std::process::ExitCode;

fn main() -> ExitCode {
    let args: Vec<OsString> = env::args_os().skip(1).collect();
    let Some(first) = args.first() else {
        let _ = writeln!(io::stderr(), "{}", cli_help::ROOT_USAGE);
        return ExitCode::from(2);
    };

    let Some(subcmd) = first.to_str() else {
        let _ = writeln!(io::stderr(), "rsvu error: subcommand must be valid UTF-8");
        return ExitCode::from(1);
    };

    if subcmd == "--help" || subcmd == "-h" || subcmd == "help" {
        return cli_help::write_root_help();
    }

    if subcmd == "--version" || subcmd == "-V" || subcmd == "version" {
        return cli_help::write_root_version();
    }

    if subcmd == "mcp-stdio" {
        return mcp_cmd::run_mcp_stdio(&args[1..]);
    }

    if subcmd == "hook-prompt" {
        return commands::run_hook_prompt(&args[1..]);
    }

    if subcmd == "hook-cursor" {
        return cursor_hook::run_hook_cursor(&args[1..]);
    }

    if subcmd == "hook-claude" {
        return claude_hook::run_hook_claude(&args[1..]);
    }

    if subcmd == "hook-codex" {
        return claude_hook::run_hook_codex(&args[1..]);
    }

    if subcmd == "hook-opencode" {
        return opencode_hook::run_hook_opencode(&args[1..]);
    }

    if subcmd == "hook-grok" {
        return claude_hook::run_hook_grok(&args[1..]);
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
