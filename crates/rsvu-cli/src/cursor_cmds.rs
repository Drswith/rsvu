//! CLI handlers for `ingest-cursor` and `read-evidence` (DB & IPC modes) (`DRS-205`).

use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use rsvu_core::{ByteOffset, RsvuError, SessionId, SourceId, TurnSeq, resolve_scope, sha256_parts};
use rsvu_experience::{
    EvidenceReadRequest, IngestExtractMode, WindowBudget, ingest_cursor_sqlite_and_extract,
    read_evidence_with_conn,
};
use rsvu_ingest::{CursorIngestOptions, Redactor, load_effective_exclusion_policy};
use rsvu_ipc::{IpcRequest, IpcResponse, RequestContext};
use rsvu_storage::open_readonly_query_connection;

use crate::ipc_cmds::{connect_and_hello, map_ipc_error_to_rsvu};
use crate::query_cmds::{
    has_flag, open_pool_with_budget, parse_memory_profile_flag, parse_path_flag, parse_str_flag,
    parse_usize_flag, write_json_stdout,
};

pub(crate) fn run_ingest_cursor(db_path: &Path, flags: &[OsString]) -> Result<(), RsvuError> {
    let raw_cursor_db =
        parse_path_flag(flags, "--cursor-db").ok_or_else(|| RsvuError::InvalidDomainValue {
            field: "--cursor-db",
            reason: "missing required --cursor-db <PATH> argument".to_owned(),
        })?;
    if !raw_cursor_db.is_absolute() {
        return Err(RsvuError::InvalidDomainValue {
            field: "--cursor-db",
            reason: "--cursor-db must be an absolute path".to_owned(),
        });
    }
    let cursor_db = std::fs::canonicalize(&raw_cursor_db).unwrap_or(raw_cursor_db);
    let default_workdir = match parse_path_flag(flags, "--cwd") {
        Some(cwd) => {
            if !cwd.is_absolute() {
                return Err(RsvuError::InvalidDomainValue {
                    field: "--cwd",
                    reason: "--cwd must be an absolute path".to_owned(),
                });
            }
            let _ = resolve_scope(&cwd)?;
            Some(cwd)
        }
        None => None,
    };
    let source_id = match parse_str_flag(flags, "--source-id") {
        Some(raw) => SourceId::parse(&raw)?,
        None => {
            let digest = sha256_parts(&[cursor_db.as_os_str().as_encoded_bytes()]);
            SourceId::parse(&format!("cursor-{}", &digest[..16]))?
        }
    };
    let mode = match parse_str_flag(flags, "--mode").as_deref() {
        None | Some("online") => IngestExtractMode::OnlineAppend,
        Some("offline") => IngestExtractMode::OfflineCatchup { segment_turns: 32 },
        Some("rebuild") => IngestExtractMode::PrefixPenetratingRecompute {
            from_turn: TurnSeq::new(0),
        },
        Some(other) => {
            return Err(RsvuError::InvalidDomainValue {
                field: "--mode",
                reason: format!("unknown mode '{other}', expected online|offline|rebuild"),
            });
        }
    };
    let path_prefix_remap = match parse_str_flag(flags, "--path-remap") {
        Some(spec) => {
            let (from, to) = spec
                .split_once('=')
                .filter(|(a, b)| !a.is_empty() && !b.is_empty())
                .ok_or_else(|| RsvuError::InvalidDomainValue {
                    field: "--path-remap",
                    reason: "expected <FROM=TO> mapping".to_owned(),
                })?;
            Some((PathBuf::from(from), PathBuf::from(to)))
        }
        None => None,
    };
    let mut budget = WindowBudget::default();
    if let Some(turns) = parse_usize_flag(flags, "--recent-turns") {
        budget.recent_turns = u32::try_from(turns).map_err(|_| RsvuError::InvalidDomainValue {
            field: "--recent-turns",
            reason: "out of range".to_owned(),
        })?;
    }

    let profile = parse_memory_profile_flag(flags)?;
    let pool = open_pool_with_budget(db_path, profile.budget())?;
    let exclusion =
        load_effective_exclusion_policy(&pool, has_flag(flags, "--require-migrated-policy"))?;
    let redactor = Redactor::new_default()?;
    let now_unix = i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_secs()),
    )
    .unwrap_or(0);
    let opts = CursorIngestOptions {
        default_workdir,
        path_prefix_remap,
        ..CursorIngestOptions::default()
    };

    let rep = ingest_cursor_sqlite_and_extract(
        &pool, &cursor_db, &source_id, &exclusion, &redactor, now_unix, &opts, mode, budget,
    )?;
    write_json_stdout(&rep)
}

pub(crate) fn run_read_evidence_ipc(flags: &[OsString]) -> Result<(), RsvuError> {
    let parsed = parse_evidence_args(flags)?;
    let caller_host = parse_str_flag(flags, "--host")
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| "cli".to_owned());
    let caller_session = match parse_str_flag(flags, "--session") {
        Some(s) => SessionId::parse(&s)?,
        None => SessionId::parse("cli-evidence")?,
    };
    let mut client = connect_and_hello(flags)?;
    match client.call(IpcRequest::ReadEvidence {
        ctx: RequestContext {
            cwd: parsed.cwd,
            host: caller_host,
            session_id: caller_session,
        },
        host: parsed.target_host,
        source_id: parsed.target_source.as_str().to_owned(),
        session_id: parsed.target_session,
        evidence_offset: parsed.offset.as_u64(),
        context_before: parsed.context_before,
        context_after: parsed.context_after,
        max_chars: parsed.max_chars,
        allow_cross_project: parsed.allow_cross_project,
    })? {
        IpcResponse::Evidence { data } => write_json_stdout(&data),
        IpcResponse::Error(err) => Err(map_ipc_error_to_rsvu(err.code)),
        _ => Err(RsvuError::Storage {
            category: "ipc_unexpected_response",
            detail: "expected Evidence response".to_owned(),
        }),
    }
}

pub(crate) fn run_read_evidence_db(db_path: &Path, flags: &[OsString]) -> Result<(), RsvuError> {
    if !db_path.is_file() {
        return Err(RsvuError::Storage {
            category: "db_missing",
            detail: format!("database does not exist at {}", db_path.display()),
        });
    }
    let parsed = parse_evidence_args(flags)?;
    let conn = open_readonly_query_connection(db_path, 4096, 500)?;
    let resp = read_evidence_with_conn(
        &conn,
        &EvidenceReadRequest {
            cwd: parsed.cwd,
            host: parsed.target_host,
            source_id: parsed.target_source,
            session_id: parsed.target_session,
            evidence_offset: parsed.offset,
            context_before: parsed.context_before,
            context_after: parsed.context_after,
            max_chars: parsed.max_chars,
            allow_cross_project: parsed.allow_cross_project,
        },
    )?;
    write_json_stdout(&resp)
}

struct ParsedEvidenceCli {
    cwd: PathBuf,
    target_host: String,
    target_source: SourceId,
    target_session: SessionId,
    offset: ByteOffset,
    context_before: usize,
    context_after: usize,
    max_chars: usize,
    allow_cross_project: bool,
}

fn parse_evidence_args(flags: &[OsString]) -> Result<ParsedEvidenceCli, RsvuError> {
    let cwd = parse_path_flag(flags, "--cwd").ok_or_else(|| RsvuError::InvalidDomainValue {
        field: "--cwd",
        reason: "missing required --cwd <DIR> argument".to_owned(),
    })?;
    if !cwd.is_absolute() {
        return Err(RsvuError::InvalidDomainValue {
            field: "--cwd",
            reason: "--cwd must be an absolute path".to_owned(),
        });
    }
    let _ = resolve_scope(&cwd)?;
    let target_host = parse_str_flag(flags, "--target-host")
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| RsvuError::InvalidDomainValue {
            field: "--target-host",
            reason: "missing required --target-host <HOST> argument".to_owned(),
        })?;
    let source_raw =
        parse_str_flag(flags, "--target-source").ok_or_else(|| RsvuError::InvalidDomainValue {
            field: "--target-source",
            reason: "missing required --target-source <SOURCE_ID> argument".to_owned(),
        })?;
    let target_source = SourceId::parse(&source_raw)?;
    let sess_raw =
        parse_str_flag(flags, "--target-session").ok_or_else(|| RsvuError::InvalidDomainValue {
            field: "--target-session",
            reason: "missing required --target-session <SESSION_ID> argument".to_owned(),
        })?;
    let target_session = SessionId::parse(&sess_raw)?;
    let off_raw =
        parse_str_flag(flags, "--offset").ok_or_else(|| RsvuError::InvalidDomainValue {
            field: "--offset",
            reason: "missing required --offset <NUM> argument".to_owned(),
        })?;
    let off_u64 = off_raw
        .parse::<u64>()
        .map_err(|_| RsvuError::InvalidDomainValue {
            field: "--offset",
            reason: "--offset must be a non-negative integer".to_owned(),
        })?;
    Ok(ParsedEvidenceCli {
        cwd,
        target_host,
        target_source,
        target_session,
        offset: ByteOffset::new(off_u64),
        context_before: parse_usize_flag(flags, "--before").unwrap_or(2).min(10),
        context_after: parse_usize_flag(flags, "--after").unwrap_or(2).min(10),
        max_chars: parse_usize_flag(flags, "--max-chars")
            .unwrap_or(4000)
            .clamp(128, 32_000),
        allow_cross_project: has_flag(flags, "--allow-cross-project"),
    })
}
