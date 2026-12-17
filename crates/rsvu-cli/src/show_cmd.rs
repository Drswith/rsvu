//! CLI handler for `rsvu show <session_id>` (`DRS-213`).

use std::ffi::OsString;
use std::path::Path;

use rsvu_core::{ByteOffset, RsvuError, TurnSeq};
use rsvu_experience::{
    SessionShowRequest, SessionShowResponse, format_session_show_framed, format_session_show_human,
    read_session_turns_with_conn,
};
use rsvu_ipc::{IpcErrorCode, IpcRequest, IpcResponse, ShowSessionIpcRequest};

use crate::cli_context::{
    IpcAttemptOutcome, allow_db_fallback, build_cli_request_context,
    open_readonly_with_fts_tokenizer, parse_positional_args, parse_u32_flag, parse_u64_flag,
    resolve_cli_cwd, resolve_fallback_db_path, should_prefer_direct_db, try_connect_cli_ipc,
    write_text_stdout,
};
use crate::ipc_cmds::map_ipc_error_to_rsvu;
use crate::query_cmds::{has_flag, parse_str_flag, parse_usize_flag, write_json_stdout};

pub(crate) fn run_show(flags: &[OsString]) -> Result<(), RsvuError> {
    let cwd = resolve_cli_cwd(flags)?;
    let positional = parse_positional_args(flags)?;
    let session_query = parse_str_flag(flags, "--session-id")
        .or_else(|| positional.first().cloned())
        .or_else(|| parse_str_flag(flags, "--session"))
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| RsvuError::InvalidDomainValue {
            field: "session_id",
            reason: "missing required <session_id> positional argument or --session-id <ID>"
                .to_owned(),
        })?;

    let from_turn = parse_u32_flag(flags, "--turn");
    let from_offset = parse_u64_flag(flags, "--offset");
    let limit = parse_usize_flag(flags, "--limit")
        .unwrap_or(20)
        .clamp(1, 200);
    let max_chars = parse_usize_flag(flags, "--max-chars")
        .unwrap_or(8_000)
        .clamp(128, 64_000);
    let allow_cross_project = has_flag(flags, "--all")
        || has_flag(flags, "--cross-project")
        || has_flag(flags, "--allow-cross-project");
    let harness_filter = parse_str_flag(flags, "--harness")
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty());

    let json_mode = has_flag(flags, "--json");
    let framed_mode = has_flag(flags, "--framed");

    let resp = if should_prefer_direct_db(flags) {
        let db_path = resolve_fallback_db_path(flags).ok_or_else(|| RsvuError::Storage {
            category: "db_missing",
            detail: "missing required --db <PATH> argument".to_owned(),
        })?;
        show_direct_db(
            &db_path,
            &SessionShowRequest {
                cwd,
                session_query,
                harness_filter,
                from_turn: from_turn.map(TurnSeq::new),
                from_offset: from_offset.map(ByteOffset::new),
                limit,
                max_chars,
                allow_cross_project,
            },
        )?
    } else {
        let ctx = build_cli_request_context(flags, cwd.clone())?;
        match try_connect_cli_ipc(flags)? {
            IpcAttemptOutcome::Connected(mut client) => {
                match client.call(IpcRequest::ShowSession(ShowSessionIpcRequest {
                    ctx,
                    session_query,
                    harness_filter,
                    from_turn,
                    from_offset,
                    limit,
                    max_chars,
                    allow_cross_project,
                }))? {
                    IpcResponse::SessionShow { data } => serde_json::from_value::<
                        SessionShowResponse,
                    >(data)
                    .map_err(|e| RsvuError::Storage {
                        category: "ipc_decode_show",
                        detail: e.to_string(),
                    })?,
                    IpcResponse::Error(err) => {
                        if err.code == IpcErrorCode::NotFound {
                            return Err(RsvuError::NotFound {
                                resource: "session",
                            });
                        }
                        if err.code == IpcErrorCode::InvalidRequest {
                            return Err(RsvuError::InvalidDomainValue {
                                field: "session_id",
                                reason: err.message,
                            });
                        }
                        return Err(map_ipc_error_to_rsvu(err.code));
                    }
                    _ => {
                        return Err(RsvuError::Storage {
                            category: "ipc_unexpected_response",
                            detail: "expected SessionShow response".to_owned(),
                        });
                    }
                }
            }
            IpcAttemptOutcome::TransportUnavailable(ipc_err) => {
                if allow_db_fallback(flags)
                    && let Some(db_path) = resolve_fallback_db_path(flags)
                {
                    show_direct_db(
                        &db_path,
                        &SessionShowRequest {
                            cwd,
                            session_query,
                            harness_filter,
                            from_turn: from_turn.map(TurnSeq::new),
                            from_offset: from_offset.map(ByteOffset::new),
                            limit,
                            max_chars,
                            allow_cross_project,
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
        write_text_stdout(&format_session_show_framed(&resp))
    } else {
        write_text_stdout(&format_session_show_human(&resp))
    }
}

fn show_direct_db(
    db_path: &Path,
    req: &SessionShowRequest,
) -> Result<SessionShowResponse, RsvuError> {
    let conn = open_readonly_with_fts_tokenizer(db_path)?;
    read_session_turns_with_conn(&conn, req)
}
