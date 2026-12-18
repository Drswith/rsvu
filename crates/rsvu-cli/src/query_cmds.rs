//! CLI handlers for `ingest-codex`, `query-project`, `search`, and shared flag parsing (`DRS-198`).

use serde::Serialize;
use std::ffi::OsString;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use rsvu_core::{RsvuError, SessionId, SourceId, TurnSeq, resolve_scope};
use rsvu_experience::{
    IngestExtractMode, ProjectExperienceEngine, ProjectQueryRequest, QueryMode,
    ScopedSearchRequest, WindowBudget, ingest_codex_file_and_extract, search_project_with_conn,
    tighten_privacy_forget_session,
};
use rsvu_ingest::{
    IngestOptions, Redactor, fts5_code_zh_callback, load_effective_exclusion_policy,
};
use rsvu_storage::{
    CustomTokenizer, MemoryBudget, MemoryBudgetProfile, StoragePool, TokenizerKind,
    open_readonly_query_connection, open_readonly_query_connection_with_tokenizer,
};

pub(crate) fn run_ingest_codex(db_path: &Path, flags: &[OsString]) -> Result<(), RsvuError> {
    let jsonl_path =
        parse_path_flag(flags, "--file").ok_or_else(|| RsvuError::InvalidDomainValue {
            field: "--file",
            reason: "missing required --file <JSONL> argument".to_owned(),
        })?;
    let cwd = parse_path_flag(flags, "--cwd").ok_or_else(|| RsvuError::InvalidDomainValue {
        field: "--cwd",
        reason: "missing required --cwd <DIR> argument".to_owned(),
    })?;
    let default_scope = resolve_scope(&cwd)?;
    let abs_cwd = if cwd.is_absolute() {
        cwd
    } else {
        return Err(RsvuError::InvalidDomainValue {
            field: "--cwd",
            reason: "--cwd must be an absolute path".to_owned(),
        });
    };

    let source_raw = parse_str_flag(flags, "--source-id").unwrap_or_else(|| {
        jsonl_path.file_name().map_or_else(
            || "codex.jsonl".to_owned(),
            |n| n.to_string_lossy().into_owned(),
        )
    });
    let source_id = SourceId::parse(&source_raw)?;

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
    let opts = IngestOptions {
        default_workdir: Some(abs_cwd),
        path_prefix_remap,
        ..IngestOptions::default()
    };

    let report = ingest_codex_file_and_extract(
        &pool,
        &jsonl_path,
        &source_id,
        &default_scope,
        &exclusion,
        &redactor,
        now_unix,
        &opts,
        mode,
        budget,
    )?;
    write_json_stdout(&report)
}

pub(crate) fn run_query_project(db_path: &Path, flags: &[OsString]) -> Result<(), RsvuError> {
    let (cwd, host, session_id, include_global_rules) = parse_query_identity(db_path, flags)?;
    let prompt = parse_str_flag(flags, "--prompt").unwrap_or_default();
    let mode = match parse_str_flag(flags, "--mode").as_deref() {
        None | Some("active") => QueryMode::ActiveQuery,
        Some("hook") => QueryMode::HookPrompt,
        Some(other) => {
            return Err(RsvuError::InvalidDomainValue {
                field: "--mode",
                reason: format!("unknown mode '{other}', expected hook|active"),
            });
        }
    };
    let max_items = parse_usize_flag(flags, "--max-items").unwrap_or(5);
    let max_context_chars = parse_usize_flag(flags, "--max-chars").unwrap_or(1200);

    let conn = open_readonly_query_connection(db_path, 4096, 500)?;
    let engine = ProjectExperienceEngine::new();
    let resp = engine.query_project_with_conn(
        &conn,
        &ProjectQueryRequest {
            cwd,
            host,
            session_id,
            prompt,
            mode,
            max_items,
            max_context_chars,
            include_global_rules,
        },
    )?;
    write_json_stdout(&resp)
}

pub(crate) fn run_search(db_path: &Path, flags: &[OsString]) -> Result<(), RsvuError> {
    let (cwd, host, session_id, include_global_rules) = parse_query_identity(db_path, flags)?;
    let query = parse_str_flag(flags, "--query")
        .or_else(|| parse_str_flag(flags, "--prompt"))
        .ok_or_else(|| RsvuError::InvalidDomainValue {
            field: "--query",
            reason: "missing required --query <TEXT> argument".to_owned(),
        })?;
    let limit = parse_usize_flag(flags, "--limit").unwrap_or(5).max(1);

    let conn = open_readonly_query_connection_with_tokenizer(
        db_path,
        4096,
        500,
        Some(CustomTokenizer {
            name: "rsvu_code_zh",
            callback: fts5_code_zh_callback,
        }),
    )?;
    let resp = search_project_with_conn(
        &conn,
        &ScopedSearchRequest {
            cwd,
            host,
            session_id,
            query,
            limit,
            include_global_rules,
        },
    )?;
    write_json_stdout(&resp)
}

#[derive(Serialize)]
struct ForgetSessionOutput {
    purged_messages: usize,
}

pub(crate) fn run_forget_session(db_path: &Path, flags: &[OsString]) -> Result<(), RsvuError> {
    if !db_path.is_file() {
        return Err(RsvuError::Storage {
            category: "db_missing",
            detail: format!("database does not exist at {}", db_path.display()),
        });
    }
    let host = parse_str_flag(flags, "--host")
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| RsvuError::InvalidDomainValue {
            field: "--host",
            reason: "missing required --host <HOST> argument".to_owned(),
        })?;
    let source_raw =
        parse_str_flag(flags, "--source-id").ok_or_else(|| RsvuError::InvalidDomainValue {
            field: "--source-id",
            reason: "missing required --source-id <ID> argument".to_owned(),
        })?;
    let source_id = SourceId::parse(&source_raw)?;
    let sess_raw =
        parse_str_flag(flags, "--session").ok_or_else(|| RsvuError::InvalidDomainValue {
            field: "--session",
            reason: "missing required --session <ID> argument".to_owned(),
        })?;
    let session_id = SessionId::parse(&sess_raw)?;
    let profile = parse_memory_profile_flag(flags)?;
    let pool = open_pool_with_budget(db_path, profile.budget())?;
    let purged_messages = tighten_privacy_forget_session(&pool, &host, &source_id, &session_id)?;
    write_json_stdout(&ForgetSessionOutput { purged_messages })
}

fn parse_query_identity(
    db_path: &Path,
    flags: &[OsString],
) -> Result<(PathBuf, String, SessionId, bool), RsvuError> {
    if !db_path.is_file() {
        return Err(RsvuError::Storage {
            category: "db_missing",
            detail: format!("database does not exist at {}", db_path.display()),
        });
    }
    let cwd = parse_path_flag(flags, "--cwd").ok_or_else(|| RsvuError::InvalidDomainValue {
        field: "--cwd",
        reason: "missing required --cwd <DIR> argument".to_owned(),
    })?;
    let host = parse_str_flag(flags, "--host")
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| RsvuError::InvalidDomainValue {
            field: "--host",
            reason: "missing required --host <HOST> argument".to_owned(),
        })?;
    let sess_raw =
        parse_str_flag(flags, "--session").ok_or_else(|| RsvuError::InvalidDomainValue {
            field: "--session",
            reason: "missing required --session <ID> argument".to_owned(),
        })?;
    let session_id = SessionId::parse(&sess_raw)?;
    let include_global_rules = has_flag(flags, "--include-global");
    Ok((cwd, host, session_id, include_global_rules))
}

pub(crate) fn open_pool_with_budget(
    db_path: &Path,
    budget: MemoryBudget,
) -> Result<StoragePool, RsvuError> {
    StoragePool::open_with_tokenizer(
        db_path,
        budget,
        TokenizerKind::RsvuCodeZhV1,
        Some(CustomTokenizer {
            name: "rsvu_code_zh",
            callback: fts5_code_zh_callback,
        }),
    )
}

pub(crate) fn parse_memory_profile_flag(
    args: &[OsString],
) -> Result<MemoryBudgetProfile, RsvuError> {
    let mut i = 0_usize;
    while i < args.len() {
        let Some(tok) = args[i].to_str() else {
            i += 1;
            continue;
        };
        if tok == "--" {
            break;
        }
        if is_boolean_flag(tok) {
            i += 1;
            continue;
        }
        if tok == "--memory-profile" {
            let val = args
                .get(i + 1)
                .ok_or_else(|| RsvuError::InvalidDomainValue {
                    field: "--memory-profile",
                    reason: "missing value for --memory-profile, expected baseline|expanded"
                        .to_owned(),
                })?;
            let raw = val.to_str().ok_or_else(|| RsvuError::InvalidDomainValue {
                field: "--memory-profile",
                reason: "--memory-profile value must be valid UTF-8".to_owned(),
            })?;
            return MemoryBudgetProfile::parse(raw);
        }
        if tok.starts_with("--") {
            i += 2;
        } else {
            i += 1;
        }
    }
    Ok(MemoryBudgetProfile::Baseline)
}

pub(crate) fn is_boolean_flag(flag: &str) -> bool {
    matches!(
        flag,
        "--include-global"
            | "--verify-nomem-guard"
            | "--allow-cross-project"
            | "--log-stderr"
            | "--require-migrated-policy"
            | "--overwrite-backup"
            | "--dry-run"
            | "--auto-discover-sources"
            | "--framed"
            | "--all"
            | "--cross-project"
            | "--json"
            | "--global"
            | "--worktree"
            | "--list"
            | "--no-global"
            | "--project"
            | "--from-deja"
            | "--rollback"
            | "--skip-sync"
            | "--no-guidance"
            | "--with-guidance"
            | "--strict"
            | "--require-daemon"
            | "-h"
            | "--help"
    )
}

pub(crate) fn parse_path_flag(args: &[OsString], target: &str) -> Option<PathBuf> {
    let mut i = 0_usize;
    while i < args.len() {
        let Some(tok) = args[i].to_str() else {
            i += 1;
            continue;
        };
        if tok == "--" {
            break;
        }
        if is_boolean_flag(tok) {
            i += 1;
            continue;
        }
        if tok.starts_with("--") {
            if tok == target {
                return args.get(i + 1).map(PathBuf::from);
            }
            i += 2;
        } else {
            i += 1;
        }
    }
    None
}

pub(crate) fn parse_str_flag(args: &[OsString], target: &str) -> Option<String> {
    let mut i = 0_usize;
    while i < args.len() {
        let Some(tok) = args[i].to_str() else {
            i += 1;
            continue;
        };
        if tok == "--" {
            break;
        }
        if is_boolean_flag(tok) {
            i += 1;
            continue;
        }
        if tok.starts_with("--") {
            if tok == target {
                return args.get(i + 1).and_then(|v| v.to_str().map(str::to_owned));
            }
            i += 2;
        } else {
            i += 1;
        }
    }
    None
}

pub(crate) fn parse_usize_flag(args: &[OsString], flag: &str) -> Option<usize> {
    parse_str_flag(args, flag).and_then(|s| s.parse::<usize>().ok())
}

pub(crate) fn has_flag(args: &[OsString], target: &str) -> bool {
    let mut i = 0_usize;
    while i < args.len() {
        let Some(tok) = args[i].to_str() else {
            i += 1;
            continue;
        };
        if tok == "--" {
            break;
        }
        if is_boolean_flag(tok) {
            if tok == target {
                return true;
            }
            i += 1;
        } else if tok.starts_with("--") {
            // Skip `--flag <VALUE>` so a query/prompt value like `--include-global` is NEVER parsed as a flag.
            if tok == target {
                return true;
            }
            i += 2;
        } else {
            i += 1;
        }
    }
    false
}

pub(crate) fn write_json_stdout<T: Serialize>(value: &T) -> Result<(), RsvuError> {
    let encoded = serde_json::to_string_pretty(value).map_err(|e| RsvuError::Storage {
        category: "json_encode",
        detail: e.to_string(),
    })?;
    let mut out = io::stdout().lock();
    writeln!(out, "{encoded}").map_err(|e| RsvuError::Storage {
        category: "stdout_write",
        detail: e.kind().to_string(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn flag_scanner_never_treats_option_value_as_boolean_flag() {
        let args: Vec<OsString> = [
            "--cwd",
            "/tmp",
            "--prompt",
            "--include-global",
            "--host",
            "codex",
        ]
        .into_iter()
        .map(OsString::from)
        .collect();
        assert!(!has_flag(&args, "--include-global"));
        assert_eq!(
            parse_str_flag(&args, "--prompt").as_deref(),
            Some("--include-global")
        );
        assert_eq!(parse_str_flag(&args, "--host").as_deref(), Some("codex"));

        let args_enabled: Vec<OsString> = [
            "--prompt",
            "--include-global",
            "--include-global",
            "--host",
            "codex",
        ]
        .into_iter()
        .map(OsString::from)
        .collect();
        assert!(has_flag(&args_enabled, "--include-global"));
        assert_eq!(
            parse_str_flag(&args_enabled, "--host").as_deref(),
            Some("codex")
        );
    }

    #[test]
    fn memory_profile_flag_rejects_missing_or_non_utf8_value() {
        let missing = vec![OsString::from("--memory-profile")];
        assert!(parse_memory_profile_flag(&missing).is_err());

        #[cfg(unix)]
        {
            use std::os::unix::ffi::OsStringExt;
            let non_utf8 = vec![
                OsString::from("--memory-profile"),
                OsString::from_vec(vec![0xff, 0xfe]),
            ];
            assert!(parse_memory_profile_flag(&non_utf8).is_err());
        }
    }
}
