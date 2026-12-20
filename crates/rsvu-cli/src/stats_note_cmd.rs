//! CLI handlers for `rsvu stats` and `rsvu note` (`DRS-213` / `DRS-289`).

use std::ffi::OsString;
use std::path::Path;

use rsvu_core::{RsvuError, resolve_scope};
use rsvu_experience::{
    CandidatePolarity, IndexStatsReport, NoteListRequest, NoteRecord, NoteScopeKind,
    NoteWriteRequest, collect_index_stats_with_conn, format_note_list_human,
    format_note_write_human, format_stats_human, list_confirmed_notes_with_conn,
    parse_note_topic_key, write_confirmed_note_with_polarity,
};
use rsvu_ingest::{Redactor, load_effective_exclusion_policy};
use rsvu_ipc::{IpcErrorCode, IpcRequest, IpcResponse, NoteListIpcRequest, NoteWriteIpcRequest};

use crate::cli_context::{
    IpcAttemptOutcome, allow_db_fallback, build_cli_request_context, current_unix_secs,
    open_readonly_with_fts_tokenizer, parse_positional_args, resolve_cli_cwd,
    resolve_fallback_db_path, should_prefer_direct_db, try_connect_cli_ipc, write_text_stdout,
};
use crate::ipc_cmds::map_ipc_error_to_rsvu;
use crate::promote_cmd::parse_polarity_flag;
use crate::query_cmds::{
    has_flag, is_boolean_flag, open_pool_with_budget, parse_memory_profile_flag, parse_str_flag,
    parse_usize_flag, write_json_stdout,
};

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

pub(crate) fn run_note(flags: &[OsString]) -> Result<(), RsvuError> {
    let normalized = normalize_note_flags(flags);
    let positional = parse_positional_args(&normalized)?;
    let is_list = has_flag(&normalized, "--list")
        || (positional.first().map(String::as_str) == Some("list") && positional.len() == 1);
    if is_list {
        run_note_list(&normalized)
    } else {
        run_note_write(&normalized, &positional)
    }
}

fn normalize_note_flags(flags: &[OsString]) -> Vec<OsString> {
    let mut out = Vec::with_capacity(flags.len() + 1);
    let mut i = 0_usize;
    let mut rest_positional = false;
    while i < flags.len() {
        let arg = &flags[i];
        let Some(tok) = arg.to_str() else {
            out.push(arg.clone());
            i += 1;
            continue;
        };
        if rest_positional {
            out.push(arg.clone());
            i += 1;
            continue;
        }
        if tok == "--" {
            rest_positional = true;
            out.push(arg.clone());
            i += 1;
            continue;
        }
        if tok == "--repo" {
            out.push(OsString::from("--scope"));
            out.push(OsString::from("repo"));
            i += 1;
        } else if is_boolean_flag(tok) {
            out.push(arg.clone());
            i += 1;
        } else if tok.starts_with("--") {
            out.push(arg.clone());
            if let Some(val) = flags.get(i + 1) {
                out.push(val.clone());
            }
            i += 2;
        } else {
            out.push(arg.clone());
            i += 1;
        }
    }
    out
}

fn run_note_list(flags: &[OsString]) -> Result<(), RsvuError> {
    let cwd = resolve_cli_cwd(flags)?;
    let global_only = has_flag(flags, "--global");
    let include_global = !has_flag(flags, "--no-global");
    let limit = parse_usize_flag(flags, "--limit")
        .unwrap_or(50)
        .clamp(1, 200);
    let json_mode = has_flag(flags, "--json");

    let notes = if should_prefer_direct_db(flags) {
        let db_path = resolve_fallback_db_path(flags).ok_or_else(|| RsvuError::Storage {
            category: "db_missing",
            detail: "missing required --db <PATH> argument".to_owned(),
        })?;
        note_list_direct_db(&db_path, cwd, include_global, global_only, limit)?
    } else {
        let ctx = build_cli_request_context(flags, cwd.clone())?;
        match try_connect_cli_ipc(flags)? {
            IpcAttemptOutcome::Connected(mut client) => {
                match client.call(IpcRequest::NoteList(NoteListIpcRequest {
                    ctx,
                    include_global,
                    global_only,
                    limit,
                }))? {
                    IpcResponse::NoteList { data } => {
                        serde_json::from_value::<Vec<NoteRecord>>(data).map_err(|e| {
                            RsvuError::Storage {
                                category: "ipc_decode_note_list",
                                detail: e.to_string(),
                            }
                        })?
                    }
                    IpcResponse::Error(err) => return Err(map_ipc_error_to_rsvu(err.code)),
                    _ => {
                        return Err(RsvuError::Storage {
                            category: "ipc_unexpected_response",
                            detail: "expected NoteList response".to_owned(),
                        });
                    }
                }
            }
            IpcAttemptOutcome::TransportUnavailable(ipc_err) => {
                if allow_db_fallback(flags)
                    && let Some(db_path) = resolve_fallback_db_path(flags)
                {
                    note_list_direct_db(&db_path, cwd, include_global, global_only, limit)?
                } else {
                    return Err(ipc_err);
                }
            }
        }
    };

    if json_mode {
        write_json_stdout(&notes)
    } else {
        write_text_stdout(&format_note_list_human(&notes))
    }
}

fn run_note_write(flags: &[OsString], positional: &[String]) -> Result<(), RsvuError> {
    let cwd = resolve_cli_cwd(flags)?;
    let scope_kind = parse_note_scope_kind(flags)?;
    let polarity = parse_polarity_flag(flags)?.unwrap_or(CandidatePolarity::Adopt);
    let title = parse_str_flag(flags, "--title")
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty());
    let topic_raw = parse_str_flag(flags, "--topic")
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty());
    let text = parse_str_flag(flags, "--text").unwrap_or_else(|| {
        if positional.len() >= 2 && positional[0] == "add" {
            positional[1..].join(" ")
        } else {
            positional.join(" ")
        }
    });
    if text.trim().is_empty() {
        return Err(RsvuError::InvalidDomainValue {
            field: "text",
            reason: "usage: rsvu note [add] <TEXT> | rsvu note list".to_owned(),
        });
    }
    let created_at = match parse_str_flag(flags, "--created-at") {
        None => None,
        Some(raw) => {
            Some(
                raw.trim()
                    .parse::<i64>()
                    .map_err(|_| RsvuError::InvalidDomainValue {
                        field: "--created-at",
                        reason: "expected signed 64-bit Unix timestamp in seconds".to_owned(),
                    })?,
            )
        }
    };
    let json_mode = has_flag(flags, "--json");

    let rec = if should_prefer_direct_db(flags) {
        let db_path = resolve_fallback_db_path(flags).ok_or_else(|| RsvuError::Storage {
            category: "db_missing",
            detail: "missing required --db <PATH> argument".to_owned(),
        })?;
        note_write_direct_db(
            &db_path,
            flags,
            cwd,
            scope_kind,
            polarity,
            title,
            text,
            topic_raw.as_deref(),
            created_at,
        )?
    } else {
        let ctx = build_cli_request_context(flags, cwd.clone())?;
        let pol_str = match polarity {
            CandidatePolarity::Adopt => Some("adopt".to_owned()),
            CandidatePolarity::Abandon => Some("abandon".to_owned()),
        };
        match try_connect_cli_ipc(flags)? {
            IpcAttemptOutcome::Connected(mut client) => {
                match client.call(IpcRequest::NoteWrite(NoteWriteIpcRequest {
                    ctx,
                    scope_kind: scope_kind.as_str().to_owned(),
                    title: title.clone(),
                    text: text.clone(),
                    topic_key: topic_raw.clone(),
                    polarity: pol_str,
                    state: None,
                    promote_target: None,
                    created_at,
                }))? {
                    IpcResponse::NoteWrite { data } => serde_json::from_value::<NoteRecord>(data)
                        .map_err(|e| RsvuError::Storage {
                        category: "ipc_decode_note_write",
                        detail: e.to_string(),
                    })?,
                    IpcResponse::Error(err) => {
                        if err.code == IpcErrorCode::InvalidRequest {
                            return Err(RsvuError::InvalidDomainValue {
                                field: "note",
                                reason: err.message,
                            });
                        }
                        return Err(map_ipc_error_to_rsvu(err.code));
                    }
                    _ => {
                        return Err(RsvuError::Storage {
                            category: "ipc_unexpected_response",
                            detail: "expected NoteWrite response".to_owned(),
                        });
                    }
                }
            }
            IpcAttemptOutcome::TransportUnavailable(ipc_err) => {
                if allow_db_fallback(flags)
                    && let Some(db_path) = resolve_fallback_db_path(flags)
                {
                    note_write_direct_db(
                        &db_path,
                        flags,
                        cwd,
                        scope_kind,
                        polarity,
                        title,
                        text,
                        topic_raw.as_deref(),
                        created_at,
                    )?
                } else {
                    return Err(ipc_err);
                }
            }
        }
    };

    if json_mode {
        write_json_stdout(&rec)
    } else {
        write_text_stdout(&format_note_write_human(&rec))
    }
}

fn parse_note_scope_kind(flags: &[OsString]) -> Result<NoteScopeKind, RsvuError> {
    if has_flag(flags, "--global") {
        return Ok(NoteScopeKind::Global);
    }
    if has_flag(flags, "--worktree") {
        return Ok(NoteScopeKind::Worktree);
    }
    match parse_str_flag(flags, "--scope").as_deref() {
        None | Some("repo") => Ok(NoteScopeKind::Repo),
        Some("worktree") => Ok(NoteScopeKind::Worktree),
        Some("global") => Ok(NoteScopeKind::Global),
        Some(other) => Err(RsvuError::InvalidDomainValue {
            field: "--scope",
            reason: format!("unknown scope '{other}', expected repo|worktree|global"),
        }),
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

fn note_list_direct_db(
    db_path: &Path,
    cwd: std::path::PathBuf,
    include_global: bool,
    global_only: bool,
    limit: usize,
) -> Result<Vec<NoteRecord>, RsvuError> {
    let conn = open_readonly_with_fts_tokenizer(db_path)?;
    list_confirmed_notes_with_conn(
        &conn,
        &NoteListRequest {
            cwd,
            include_global,
            global_only,
            limit,
        },
    )
}

#[allow(clippy::too_many_arguments)]
fn note_write_direct_db(
    db_path: &Path,
    flags: &[OsString],
    cwd: std::path::PathBuf,
    scope_kind: NoteScopeKind,
    polarity: CandidatePolarity,
    title: Option<String>,
    text: String,
    topic_raw: Option<&str>,
    created_at: Option<i64>,
) -> Result<NoteRecord, RsvuError> {
    let profile = parse_memory_profile_flag(flags)?;
    let pool = open_pool_with_budget(db_path, profile.budget())?;
    let require_migrated = has_flag(flags, "--require-migrated-policy");
    let exclusion = load_effective_exclusion_policy(&pool, require_migrated)?;
    let redactor = Redactor::new_default()?;
    let topic_key = topic_raw.map(parse_note_topic_key).transpose()?;
    write_confirmed_note_with_polarity(
        &pool,
        &exclusion,
        &redactor,
        &NoteWriteRequest {
            cwd,
            scope_kind,
            title,
            text,
            topic_key,
        },
        polarity,
        created_at.unwrap_or_else(current_unix_secs),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::query_cmds::parse_path_flag;

    #[test]
    fn normalize_note_flags_preserves_following_cwd_and_value_flags() -> Result<(), RsvuError> {
        let raw: Vec<OsString> = [
            "--repo",
            "--cwd",
            "/tmp/repo-b",
            "--db",
            "/tmp/rsvu.db",
            "--title",
            "--repo",
            "note body",
        ]
        .into_iter()
        .map(OsString::from)
        .collect();
        let norm = normalize_note_flags(&raw);
        assert_eq!(
            parse_path_flag(&norm, "--cwd").as_deref(),
            Some(Path::new("/tmp/repo-b"))
        );
        assert_eq!(
            parse_path_flag(&norm, "--db").as_deref(),
            Some(Path::new("/tmp/rsvu.db"))
        );
        assert_eq!(parse_str_flag(&norm, "--title").as_deref(), Some("--repo"));
        assert_eq!(parse_note_scope_kind(&norm)?, NoteScopeKind::Repo);
        assert_eq!(parse_positional_args(&norm)?, vec!["note body".to_owned()]);
        Ok(())
    }
}
