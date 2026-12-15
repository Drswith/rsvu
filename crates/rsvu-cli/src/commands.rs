//! Subcommand implementations for `rsvu` CLI, `hook-prompt`, and project query audit.

use serde::Serialize;
use std::ffi::OsString;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use rsvu_core::{
    ProjectVersion, ResolvedScope, RsvuError, SessionId, SourceId, TurnSeq, resolve_scope,
};
use rsvu_experience::{
    AuditSnapshot, IngestExtractMode, ProjectExperienceEngine, ProjectQueryRequest, QueryMode,
    WindowBudget, ingest_codex_file_and_extract,
};
use rsvu_ingest::{
    ExclusionPolicy, IngestOptions, Redactor, evaluate_frozen_v1_corpus, fts5_code_zh_callback,
};
use rsvu_storage::{
    CustomTokenizer, MemoryBudget, SelfCheckReport, StoragePool, TokenizerKind,
    open_readonly_query_connection,
};

use crate::nomem_probe::verify_real_c_allocator_nomem_rollback;

#[derive(Debug, Serialize)]
struct SelfCheckOutput {
    status: &'static str,
    storage: SelfCheckReport,
    scope: Option<ResolvedScope>,
    real_nomem_guard_verified: bool,
}

#[derive(Debug, Serialize)]
struct HookPromptAuditLog {
    repo_id: Option<String>,
    worktree_id: Option<String>,
    project_version: ProjectVersion,
    cache_hit: bool,
    items_returned: usize,
    conflicts_returned: usize,
    context_chars: usize,
    elapsed_us: u64,
    degraded_reason: Option<String>,
    audit: AuditSnapshot,
}

pub(crate) fn run_hook_prompt(flags: &[OsString]) -> ExitCode {
    let started = Instant::now();
    let audit_path = parse_path_flag(flags, "--audit-json");
    let write_degraded = |reason: &str| {
        if let Some(ref p) = audit_path {
            let log = HookPromptAuditLog {
                repo_id: None,
                worktree_id: None,
                project_version: ProjectVersion::initial(),
                cache_hit: false,
                items_returned: 0,
                conflicts_returned: 0,
                context_chars: 0,
                elapsed_us: u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX),
                degraded_reason: Some(reason.to_owned()),
                audit: AuditSnapshot::default(),
            };
            if let Ok(encoded) = serde_json::to_vec_pretty(&log) {
                let _ = std::fs::write(p, encoded);
            }
        }
    };

    let Some(db_path) = parse_path_flag(flags, "--db") else {
        write_degraded("missing_db_flag");
        return ExitCode::SUCCESS;
    };
    let Some(cwd) = parse_path_flag(flags, "--cwd") else {
        write_degraded("missing_cwd_flag");
        return ExitCode::SUCCESS;
    };
    let Some(host) = parse_str_flag(flags, "--host").filter(|s| !s.trim().is_empty()) else {
        write_degraded("missing_host_flag");
        return ExitCode::SUCCESS;
    };
    let Some(sess_raw) = parse_str_flag(flags, "--session") else {
        write_degraded("missing_session_flag");
        return ExitCode::SUCCESS;
    };
    let Ok(session_id) = SessionId::parse(&sess_raw) else {
        write_degraded("invalid_session_id");
        return ExitCode::SUCCESS;
    };
    if !db_path.is_file() {
        write_degraded("db_not_initialized");
        return ExitCode::SUCCESS;
    }

    let prompt = parse_str_flag(flags, "--prompt").unwrap_or_default();
    let max_items = parse_usize_flag(flags, "--max-items").unwrap_or(5);
    let max_context_chars = parse_usize_flag(flags, "--max-chars").unwrap_or(1200);
    let include_global_rules = has_flag(flags, "--include-global");

    let Ok(conn) = open_readonly_query_connection(&db_path, 4096, 50) else {
        write_degraded("readonly_open_failed");
        return ExitCode::SUCCESS;
    };

    let engine = ProjectExperienceEngine::new();
    let req = ProjectQueryRequest {
        cwd,
        host,
        session_id,
        prompt,
        mode: QueryMode::HookPrompt,
        max_items,
        max_context_chars,
        include_global_rules,
    };

    let resp = engine.execute_hook_prompt_readonly_fail_open(&conn, &req);
    if !resp.formatted_context.is_empty() {
        let mut out = io::stdout().lock();
        let _ = write!(out, "{}", resp.formatted_context);
    }
    if let Some(p) = audit_path {
        let log = HookPromptAuditLog {
            repo_id: resp.repo_id.map(|r| r.as_str().to_owned()),
            worktree_id: resp.worktree_id.map(|w| w.as_str().to_owned()),
            project_version: resp.project_version,
            cache_hit: resp.cache_hit,
            items_returned: resp.items.len(),
            conflicts_returned: resp.unanchored_conflicts.len(),
            context_chars: resp.formatted_context.chars().count(),
            elapsed_us: u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX),
            degraded_reason: resp.degraded_reason,
            audit: engine.audit_snapshot(),
        };
        if let Ok(encoded) = serde_json::to_vec_pretty(&log) {
            let _ = std::fs::write(p, encoded);
        }
    }
    ExitCode::SUCCESS
}

pub(crate) fn run_bench_fts(flags: &[OsString]) -> Result<(), RsvuError> {
    let fixtures_root =
        parse_path_flag(flags, "--fixtures").ok_or_else(|| RsvuError::InvalidDomainValue {
            field: "--fixtures",
            reason: "missing required --fixtures <DIR> argument".to_owned(),
        })?;
    let rounds = match parse_str_flag(flags, "--rounds") {
        Some(val) => val
            .parse::<usize>()
            .ok()
            .filter(|&n| n >= 1)
            .ok_or_else(|| RsvuError::InvalidDomainValue {
                field: "--rounds",
                reason: "--rounds must be a positive integer".to_owned(),
            })?,
        None => 20,
    };
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    let scratch =
        std::env::temp_dir().join(format!("rsvu-bench-fts-{}-{nanos}", std::process::id()));
    let _ = std::fs::remove_dir_all(&scratch);
    std::fs::create_dir_all(&scratch).map_err(|e| RsvuError::Storage {
        category: "bench_mkdir",
        detail: e.kind().to_string(),
    })?;
    let metrics = evaluate_frozen_v1_corpus(&fixtures_root, &scratch, rounds);
    let _ = std::fs::remove_dir_all(&scratch);
    write_json_stdout(&metrics?)
}

pub(crate) fn run_admin_command(subcmd: &str, flags: &[OsString]) -> Result<(), RsvuError> {
    let db_path = parse_path_flag(flags, "--db").ok_or_else(|| RsvuError::InvalidDomainValue {
        field: "--db",
        reason: "missing required --db <PATH> argument".to_owned(),
    })?;

    match subcmd {
        "init-db" => {
            let pool = open_default_pool(&db_path)?;
            let report = pool.self_check()?;
            write_json_stdout(&report)
        }
        "self-check" => {
            let pool = open_default_pool(&db_path)?;
            let scope = match parse_path_flag(flags, "--cwd") {
                Some(cwd) => Some(resolve_scope(&cwd)?),
                None => None,
            };
            let verify_nomem = has_flag(flags, "--verify-nomem-guard");
            if verify_nomem {
                verify_real_c_allocator_nomem_rollback(&pool)?;
            }
            let report = pool.self_check()?;
            write_json_stdout(&SelfCheckOutput {
                status: "ok",
                storage: report,
                scope,
                real_nomem_guard_verified: verify_nomem,
            })
        }
        "ingest-codex" => run_ingest_codex(&db_path, flags),
        "query-project" => run_query_project(&db_path, flags),
        other => Err(RsvuError::InvalidDomainValue {
            field: "subcommand",
            reason: format!("unknown subcommand '{other}'"),
        }),
    }
}

fn run_ingest_codex(db_path: &Path, flags: &[OsString]) -> Result<(), RsvuError> {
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

    let mut budget = WindowBudget::default();
    if let Some(turns) = parse_usize_flag(flags, "--recent-turns") {
        budget.recent_turns = u32::try_from(turns).map_err(|_| RsvuError::InvalidDomainValue {
            field: "--recent-turns",
            reason: "out of range".to_owned(),
        })?;
    }

    let pool = open_default_pool(db_path)?;
    let exclusion = ExclusionPolicy::with_standard_defaults();
    let redactor = Redactor::new_default()?;
    let now_unix = i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_secs()),
    )
    .unwrap_or(0);
    let opts = IngestOptions {
        default_workdir: Some(abs_cwd),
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

fn run_query_project(db_path: &Path, flags: &[OsString]) -> Result<(), RsvuError> {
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
    let include_global_rules = has_flag(flags, "--include-global");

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

fn open_default_pool(db_path: &Path) -> Result<StoragePool, RsvuError> {
    StoragePool::open_with_tokenizer(
        db_path,
        MemoryBudget::default(),
        TokenizerKind::RsvuCodeZhV1,
        Some(CustomTokenizer {
            name: "rsvu_code_zh",
            callback: fts5_code_zh_callback,
        }),
    )
}

fn parse_path_flag(args: &[OsString], flag: &str) -> Option<PathBuf> {
    args.windows(2)
        .find(|pair| pair[0].to_str() == Some(flag))
        .map(|pair| PathBuf::from(&pair[1]))
}

fn parse_str_flag(args: &[OsString], flag: &str) -> Option<String> {
    args.windows(2)
        .find(|pair| pair[0].to_str() == Some(flag))
        .and_then(|pair| pair[1].to_str().map(str::to_owned))
}

fn parse_usize_flag(args: &[OsString], flag: &str) -> Option<usize> {
    parse_str_flag(args, flag).and_then(|s| s.parse::<usize>().ok())
}

fn has_flag(args: &[OsString], flag: &str) -> bool {
    args.iter().any(|a| a.to_str() == Some(flag))
}

fn write_json_stdout<T: Serialize>(value: &T) -> Result<(), RsvuError> {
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
