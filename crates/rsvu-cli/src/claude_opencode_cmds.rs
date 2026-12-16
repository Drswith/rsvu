//! CLI ingestion handlers for `ingest-claude` and `ingest-opencode` (`DRS-206`).

use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use rsvu_core::{RsvuError, SourceId, TurnSeq, resolve_scope, sha256_parts};
use rsvu_experience::{
    IngestExtractMode, WindowBudget, ingest_claude_code_file_and_extract,
    ingest_opencode_jsonl_file_and_extract, ingest_opencode_sqlite_and_extract,
};
use rsvu_ingest::{
    IngestOptions, OpencodeIngestOptions, Redactor, load_effective_exclusion_policy,
};

use crate::query_cmds::{
    has_flag, open_pool_with_budget, parse_memory_profile_flag, parse_path_flag, parse_str_flag,
    parse_usize_flag, write_json_stdout,
};

pub(crate) fn run_ingest_claude(db_path: &Path, flags: &[OsString]) -> Result<(), RsvuError> {
    let raw_jsonl =
        parse_path_flag(flags, "--jsonl").ok_or_else(|| RsvuError::InvalidDomainValue {
            field: "--jsonl",
            reason: "missing required --jsonl <PATH> argument".to_owned(),
        })?;
    let jsonl_path = canonicalize_absolute("--jsonl", raw_jsonl)?;
    let raw_cwd = parse_path_flag(flags, "--cwd").ok_or_else(|| RsvuError::InvalidDomainValue {
        field: "--cwd",
        reason: "missing required --cwd <PATH> argument".to_owned(),
    })?;
    let cwd = canonicalize_absolute("--cwd", raw_cwd)?;
    let default_scope = resolve_scope(&cwd)?;

    let source_id = resolve_source_id(flags, "claude", &jsonl_path)?;
    let mode = parse_ingest_mode(flags)?;
    let path_prefix_remap = parse_path_remap(flags)?;
    let budget = parse_window_budget(flags)?;

    let profile = parse_memory_profile_flag(flags)?;
    let pool = open_pool_with_budget(db_path, profile.budget())?;
    let exclusion =
        load_effective_exclusion_policy(&pool, has_flag(flags, "--require-migrated-policy"))?;
    let redactor = Redactor::new_default()?;
    let opts = IngestOptions {
        default_workdir: Some(cwd),
        path_prefix_remap,
        ..IngestOptions::default()
    };
    let rep = ingest_claude_code_file_and_extract(
        &pool,
        &jsonl_path,
        &source_id,
        &default_scope,
        &exclusion,
        &redactor,
        current_unix_secs(),
        &opts,
        mode,
        budget,
    )?;
    write_json_stdout(&rep)
}

pub(crate) fn run_ingest_opencode(db_path: &Path, flags: &[OsString]) -> Result<(), RsvuError> {
    let raw_oc_db = parse_path_flag(flags, "--opencode-db");
    let raw_jsonl = parse_path_flag(flags, "--jsonl");
    match (raw_oc_db, raw_jsonl) {
        (Some(_), Some(_)) => Err(RsvuError::InvalidDomainValue {
            field: "--opencode-db/--jsonl",
            reason: "pass either --opencode-db <PATH> or --jsonl <PATH>, not both".to_owned(),
        }),
        (None, None) => Err(RsvuError::InvalidDomainValue {
            field: "--opencode-db/--jsonl",
            reason: "missing required --opencode-db <PATH> or --jsonl <PATH> argument".to_owned(),
        }),
        (Some(db_raw), None) => {
            let ext_db = canonicalize_absolute("--opencode-db", db_raw)?;
            let default_workdir = match parse_path_flag(flags, "--cwd") {
                Some(raw_cwd) => {
                    let abs_cwd = canonicalize_absolute("--cwd", raw_cwd)?;
                    let _ = resolve_scope(&abs_cwd)?;
                    Some(abs_cwd)
                }
                None => None,
            };
            let source_id = resolve_source_id(flags, "opencode", &ext_db)?;
            let mode = parse_ingest_mode(flags)?;
            let path_prefix_remap = parse_path_remap(flags)?;
            let budget = parse_window_budget(flags)?;

            let profile = parse_memory_profile_flag(flags)?;
            let pool = open_pool_with_budget(db_path, profile.budget())?;
            let exclusion = load_effective_exclusion_policy(
                &pool,
                has_flag(flags, "--require-migrated-policy"),
            )?;
            let redactor = Redactor::new_default()?;
            let opts = OpencodeIngestOptions {
                default_workdir,
                path_prefix_remap,
                ..OpencodeIngestOptions::default()
            };
            let rep = ingest_opencode_sqlite_and_extract(
                &pool,
                &ext_db,
                &source_id,
                &exclusion,
                &redactor,
                current_unix_secs(),
                &opts,
                mode,
                budget,
            )?;
            write_json_stdout(&rep)
        }
        (None, Some(jsonl_raw)) => {
            let jsonl_path = canonicalize_absolute("--jsonl", jsonl_raw)?;
            let raw_cwd =
                parse_path_flag(flags, "--cwd").ok_or_else(|| RsvuError::InvalidDomainValue {
                    field: "--cwd",
                    reason: "missing required --cwd <PATH> argument for OpenCode JSONL".to_owned(),
                })?;
            let cwd = canonicalize_absolute("--cwd", raw_cwd)?;
            let default_scope = resolve_scope(&cwd)?;

            let source_id = resolve_source_id(flags, "opencode", &jsonl_path)?;
            let mode = parse_ingest_mode(flags)?;
            let path_prefix_remap = parse_path_remap(flags)?;
            let budget = parse_window_budget(flags)?;

            let profile = parse_memory_profile_flag(flags)?;
            let pool = open_pool_with_budget(db_path, profile.budget())?;
            let exclusion = load_effective_exclusion_policy(
                &pool,
                has_flag(flags, "--require-migrated-policy"),
            )?;
            let redactor = Redactor::new_default()?;
            let opts = IngestOptions {
                default_workdir: Some(cwd),
                path_prefix_remap,
                ..IngestOptions::default()
            };
            let rep = ingest_opencode_jsonl_file_and_extract(
                &pool,
                &jsonl_path,
                &source_id,
                &default_scope,
                &exclusion,
                &redactor,
                current_unix_secs(),
                &opts,
                mode,
                budget,
            )?;
            write_json_stdout(&rep)
        }
    }
}

fn canonicalize_absolute(field: &'static str, raw: PathBuf) -> Result<PathBuf, RsvuError> {
    if !raw.is_absolute() {
        return Err(RsvuError::InvalidDomainValue {
            field,
            reason: format!("{field} must be an absolute path"),
        });
    }
    Ok(std::fs::canonicalize(&raw).unwrap_or(raw))
}

fn resolve_source_id(
    flags: &[OsString],
    prefix: &str,
    canonical_path: &Path,
) -> Result<SourceId, RsvuError> {
    match parse_str_flag(flags, "--source-id") {
        Some(raw) => SourceId::parse(&raw),
        None => {
            let digest = sha256_parts(&[canonical_path.as_os_str().as_encoded_bytes()]);
            SourceId::parse(&format!("{prefix}-{}", &digest[..16]))
        }
    }
}

fn parse_ingest_mode(flags: &[OsString]) -> Result<IngestExtractMode, RsvuError> {
    match parse_str_flag(flags, "--mode").as_deref() {
        None | Some("online") => Ok(IngestExtractMode::OnlineAppend),
        Some("offline") => Ok(IngestExtractMode::OfflineCatchup { segment_turns: 32 }),
        Some("rebuild") => Ok(IngestExtractMode::PrefixPenetratingRecompute {
            from_turn: TurnSeq::new(0),
        }),
        Some(other) => Err(RsvuError::InvalidDomainValue {
            field: "--mode",
            reason: format!("unknown mode '{other}', expected online|offline|rebuild"),
        }),
    }
}

fn parse_path_remap(flags: &[OsString]) -> Result<Option<(PathBuf, PathBuf)>, RsvuError> {
    match parse_str_flag(flags, "--path-remap") {
        Some(spec) => {
            let (from, to) = spec
                .split_once('=')
                .filter(|(a, b)| !a.is_empty() && !b.is_empty())
                .ok_or_else(|| RsvuError::InvalidDomainValue {
                    field: "--path-remap",
                    reason: "expected <FROM=TO> mapping".to_owned(),
                })?;
            Ok(Some((PathBuf::from(from), PathBuf::from(to))))
        }
        None => Ok(None),
    }
}

fn parse_window_budget(flags: &[OsString]) -> Result<WindowBudget, RsvuError> {
    let mut budget = WindowBudget::default();
    if let Some(turns) = parse_usize_flag(flags, "--recent-turns") {
        budget.recent_turns = u32::try_from(turns).map_err(|_| RsvuError::InvalidDomainValue {
            field: "--recent-turns",
            reason: "out of range".to_owned(),
        })?;
    }
    Ok(budget)
}

fn current_unix_secs() -> i64 {
    i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_secs()),
    )
    .unwrap_or(0)
}
