//! CLI handler for `rsvu promote <DECISION_ID_OR_TOPIC>` (`DRS-289`).

use std::ffi::OsString;
use std::path::{Path, PathBuf};

use rsvu_core::RsvuError;
use rsvu_experience::{
    CandidatePolarity, PromoteDecisionReport, PromoteDecisionRequest, PromoteTargetState,
    format_promote_human, promote_decision,
};
use rsvu_ingest::{Redactor, load_effective_exclusion_policy};
use rsvu_ipc::{IpcErrorCode, IpcRequest, IpcResponse, NoteWriteIpcRequest};

use crate::cli_context::{
    IpcAttemptOutcome, allow_db_fallback, build_cli_request_context, current_unix_secs,
    parse_positional_args, resolve_cli_cwd, resolve_fallback_db_path, should_prefer_direct_db,
    try_connect_cli_ipc, write_text_stdout,
};
use crate::cli_help::has_help_flag;
use crate::ipc_cmds::map_ipc_error_to_rsvu;
use crate::query_cmds::{
    has_flag, open_pool_with_budget, parse_memory_profile_flag, parse_str_flag, write_json_stdout,
};

pub(crate) fn run_promote(flags: &[OsString]) -> Result<(), RsvuError> {
    if has_help_flag(flags) {
        return write_text_stdout(
            "usage: rsvu promote <DECISION_ID_OR_TOPIC> [--state confirmed|rejected] [--polarity adopt|abandon] [--json]\n",
        );
    }
    let cwd = resolve_cli_cwd(flags)?;
    let positional = parse_positional_args(flags)?;
    let target = parse_str_flag(flags, "--target")
        .or_else(|| positional.first().cloned())
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| RsvuError::InvalidDomainValue {
            field: "target",
            reason: "usage: rsvu promote <DECISION_ID_OR_TOPIC> [--state confirmed|rejected]"
                .to_owned(),
        })?;
    let target_state = match parse_str_flag(flags, "--state") {
        None => PromoteTargetState::Confirmed,
        Some(raw) => PromoteTargetState::parse_str(&raw)?,
    };
    let polarity_override = parse_polarity_flag(flags)?;
    let json_mode = has_flag(flags, "--json");

    let report = if should_prefer_direct_db(flags) {
        let db_path = resolve_fallback_db_path(flags).ok_or_else(|| RsvuError::Storage {
            category: "db_missing",
            detail: "missing required --db <PATH> argument".to_owned(),
        })?;
        promote_direct_db(
            &db_path,
            flags,
            cwd,
            target,
            target_state,
            polarity_override,
        )?
    } else {
        let ctx = build_cli_request_context(flags, cwd.clone())?;
        match try_connect_cli_ipc(flags)? {
            IpcAttemptOutcome::Connected(mut client) => {
                let pol_str = polarity_override.map(|p| match p {
                    CandidatePolarity::Adopt => "adopt".to_owned(),
                    CandidatePolarity::Abandon => "abandon".to_owned(),
                });
                match client.call(IpcRequest::NoteWrite(NoteWriteIpcRequest {
                    ctx,
                    scope_kind: "repo".to_owned(),
                    title: None,
                    text: String::new(),
                    topic_key: None,
                    polarity: pol_str,
                    state: Some(target_state.as_str().to_owned()),
                    promote_target: Some(target.clone()),
                    created_at: None,
                }))? {
                    IpcResponse::NoteWrite { data } => serde_json::from_value::<
                        PromoteDecisionReport,
                    >(data)
                    .map_err(|e| RsvuError::Storage {
                        category: "ipc_decode_promote",
                        detail: e.to_string(),
                    })?,
                    IpcResponse::Error(err) => {
                        if err.code == IpcErrorCode::InvalidRequest {
                            return Err(RsvuError::InvalidDomainValue {
                                field: "promote",
                                reason: err.message,
                            });
                        }
                        return Err(map_ipc_error_to_rsvu(err.code));
                    }
                    _ => {
                        return Err(RsvuError::Storage {
                            category: "ipc_unexpected_response",
                            detail: "expected NoteWrite response for promote".to_owned(),
                        });
                    }
                }
            }
            IpcAttemptOutcome::TransportUnavailable(ipc_err) => {
                if allow_db_fallback(flags)
                    && let Some(db_path) = resolve_fallback_db_path(flags)
                {
                    promote_direct_db(
                        &db_path,
                        flags,
                        cwd,
                        target,
                        target_state,
                        polarity_override,
                    )?
                } else {
                    return Err(ipc_err);
                }
            }
        }
    };

    if json_mode {
        write_json_stdout(&report)
    } else {
        write_text_stdout(&format_promote_human(&report))
    }
}

pub(crate) fn parse_polarity_flag(
    flags: &[OsString],
) -> Result<Option<CandidatePolarity>, RsvuError> {
    match parse_str_flag(flags, "--polarity")
        .map(|s| s.trim().to_ascii_lowercase())
        .as_deref()
    {
        None => Ok(None),
        Some("adopt") => Ok(Some(CandidatePolarity::Adopt)),
        Some("abandon" | "avoid") => Ok(Some(CandidatePolarity::Abandon)),
        Some(other) => Err(RsvuError::InvalidDomainValue {
            field: "--polarity",
            reason: format!("invalid polarity '{other}', expected 'adopt' or 'abandon'"),
        }),
    }
}

fn promote_direct_db(
    db_path: &Path,
    flags: &[OsString],
    cwd: PathBuf,
    target: String,
    target_state: PromoteTargetState,
    polarity_override: Option<CandidatePolarity>,
) -> Result<PromoteDecisionReport, RsvuError> {
    let profile = parse_memory_profile_flag(flags)?;
    let pool = open_pool_with_budget(db_path, profile.budget())?;
    let require_migrated = has_flag(flags, "--require-migrated-policy");
    let exclusion = load_effective_exclusion_policy(&pool, require_migrated)?;
    let redactor = Redactor::new_default()?;
    promote_decision(
        &pool,
        &exclusion,
        &redactor,
        &PromoteDecisionRequest {
            cwd,
            target,
            target_state,
            polarity_override,
        },
        current_unix_secs(),
    )
}
