//! CLI handler for `rsvu recall <query>` (`DRS-213`).

use std::ffi::OsString;
use std::path::Path;

use rsvu_core::RsvuError;
use rsvu_experience::{
    RecallQueryRequest, RecallResponse, format_recall_framed, format_recall_human,
    parse_since_spec, recall_with_conn,
};
use rsvu_ipc::{IpcRequest, IpcResponse, RecallIpcRequest};

use crate::cli_context::{
    IpcAttemptOutcome, allow_db_fallback, build_cli_request_context, current_unix_secs,
    open_readonly_with_fts_tokenizer, parse_positional_args, resolve_cli_cwd,
    resolve_fallback_db_path, should_prefer_direct_db, try_connect_cli_ipc, write_text_stdout,
};
use crate::ipc_cmds::map_ipc_error_to_rsvu;
use crate::query_cmds::{has_flag, parse_str_flag, parse_usize_flag, write_json_stdout};

pub(crate) fn run_recall(flags: &[OsString]) -> Result<(), RsvuError> {
    let cwd = resolve_cli_cwd(flags)?;
    let positional = parse_positional_args(flags)?;
    let query = parse_str_flag(flags, "--query")
        .or_else(|| parse_str_flag(flags, "--prompt"))
        .unwrap_or_else(|| positional.join(" "));

    let limit = parse_usize_flag(flags, "--limit")
        .unwrap_or(10)
        .clamp(1, 100);
    let offset = parse_usize_flag(flags, "--offset").unwrap_or(0);
    let allow_cross_project = has_flag(flags, "--all")
        || has_flag(flags, "--cross-project")
        || has_flag(flags, "--allow-cross-project");
    let include_global_rules = !has_flag(flags, "--no-global");
    let harness_filter = parse_str_flag(flags, "--harness")
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty());
    let since_unix = match parse_str_flag(flags, "--since") {
        Some(spec) => Some(parse_since_spec(&spec, current_unix_secs())?),
        None => None,
    };

    let json_mode = has_flag(flags, "--json");
    let framed_mode = has_flag(flags, "--framed");

    let resp = if should_prefer_direct_db(flags) {
        let db_path = resolve_fallback_db_path(flags).ok_or_else(|| RsvuError::Storage {
            category: "db_missing",
            detail: "missing required --db <PATH> argument".to_owned(),
        })?;
        let ctx = build_cli_request_context(flags, cwd)?;
        recall_direct_db(
            &db_path,
            &RecallQueryRequest {
                cwd: ctx.cwd,
                host: ctx.host,
                session_id: ctx.session_id,
                query: query.clone(),
                limit,
                offset,
                include_global_rules,
                allow_cross_project,
                harness_filter,
                since_unix,
            },
        )?
    } else {
        let ctx = build_cli_request_context(flags, cwd)?;
        match try_connect_cli_ipc(flags)? {
            IpcAttemptOutcome::Connected(mut client) => {
                match client.call(IpcRequest::Recall(RecallIpcRequest {
                    ctx,
                    query: query.clone(),
                    limit,
                    offset,
                    include_global_rules,
                    allow_cross_project,
                    harness_filter,
                    since_unix,
                }))? {
                    IpcResponse::Recall { data, .. } => {
                        serde_json::from_value::<RecallResponse>(data).map_err(|e| {
                            RsvuError::Storage {
                                category: "ipc_decode_recall",
                                detail: e.to_string(),
                            }
                        })?
                    }
                    IpcResponse::Error(err) => return Err(map_ipc_error_to_rsvu(err.code)),
                    _ => {
                        return Err(RsvuError::Storage {
                            category: "ipc_unexpected_response",
                            detail: "expected Recall response".to_owned(),
                        });
                    }
                }
            }
            IpcAttemptOutcome::TransportUnavailable(ipc_err) => {
                if allow_db_fallback(flags)
                    && let Some(db_path) = resolve_fallback_db_path(flags)
                {
                    recall_direct_db(
                        &db_path,
                        &RecallQueryRequest {
                            cwd: ctx.cwd,
                            host: ctx.host,
                            session_id: ctx.session_id,
                            query: query.clone(),
                            limit,
                            offset,
                            include_global_rules,
                            allow_cross_project,
                            harness_filter,
                            since_unix,
                        },
                    )?
                } else {
                    return Err(ipc_err);
                }
            }
        }
    };

    if json_mode {
        write_json_stdout(&resp)
    } else if framed_mode {
        write_text_stdout(&format_recall_framed(&resp, &query))
    } else {
        write_text_stdout(&format_recall_human(&resp, &query))
    }
}

fn recall_direct_db(db_path: &Path, req: &RecallQueryRequest) -> Result<RecallResponse, RsvuError> {
    let conn = open_readonly_with_fts_tokenizer(db_path)?;
    recall_with_conn(&conn, req)
}
