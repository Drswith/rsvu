//! CLI handler for `rsvu stats` (`DRS-213` / `DRS-289`).

use std::ffi::OsString;
use std::path::Path;

use rsvu_core::{RsvuError, resolve_scope};
use rsvu_experience::{IndexStatsReport, collect_index_stats_with_conn, format_stats_human};
use rsvu_ipc::{IpcRequest, IpcResponse};

use crate::cli_context::{
    IpcAttemptOutcome, allow_db_fallback, build_cli_request_context, current_unix_secs,
    open_readonly_with_fts_tokenizer, resolve_cli_cwd, resolve_fallback_db_path,
    should_prefer_direct_db, try_connect_cli_ipc, write_text_stdout,
};
use crate::ipc_cmds::map_ipc_error_to_rsvu;
use crate::query_cmds::{has_flag, write_json_stdout};

pub(crate) fn run_stats(flags: &[OsString]) -> Result<(), RsvuError> {
    let cwd = resolve_cli_cwd(flags)?;
    let project_only = has_flag(flags, "--project");
    let json_mode = has_flag(flags, "--json");

    let report = if should_prefer_direct_db(flags) {
        let db_path = resolve_fallback_db_path(flags).ok_or_else(|| RsvuError::Storage {
            category: "db_missing",
            detail: "missing required --db <PATH> argument".to_owned(),
        })?;
        stats_direct_db(&db_path, &cwd, project_only)?
    } else {
        let ctx = build_cli_request_context(flags, cwd.clone())?;
        match try_connect_cli_ipc(flags)? {
            IpcAttemptOutcome::Connected(mut client) => {
                match client.call(IpcRequest::Stats { ctx, project_only })? {
                    IpcResponse::Stats { data } => serde_json::from_value::<IndexStatsReport>(data)
                        .map_err(|e| RsvuError::Storage {
                            category: "ipc_decode_stats",
                            detail: e.to_string(),
                        })?,
                    IpcResponse::Error(err) => return Err(map_ipc_error_to_rsvu(err.code)),
                    _ => {
                        return Err(RsvuError::Storage {
                            category: "ipc_unexpected_response",
                            detail: "expected Stats response".to_owned(),
                        });
                    }
                }
            }
            IpcAttemptOutcome::TransportUnavailable(ipc_err) => {
                if allow_db_fallback(flags)
                    && let Some(db_path) = resolve_fallback_db_path(flags)
                {
                    stats_direct_db(&db_path, &cwd, project_only)?
                } else {
                    return Err(ipc_err);
                }
            }
        }
    };

    if json_mode {
        write_json_stdout(&report)
    } else {
        write_text_stdout(&format_stats_human(&report))
    }
}

fn stats_direct_db(
    db_path: &Path,
    cwd: &Path,
    project_only: bool,
) -> Result<IndexStatsReport, RsvuError> {
    let conn = open_readonly_with_fts_tokenizer(db_path)?;
    let scope = if project_only {
        Some(resolve_scope(cwd)?)
    } else {
        None
    };
    collect_index_stats_with_conn(&conn, db_path, scope.as_ref(), current_unix_secs())
}
