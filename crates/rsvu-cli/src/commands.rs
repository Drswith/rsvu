//! Subcommand implementations for `rsvu` CLI, `hook-prompt`, and project query audit.

use rusqlite::TransactionBehavior;
use serde::Serialize;
use std::ffi::OsString;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::{SystemTime, UNIX_EPOCH};

use rsvu_core::{
    ByteOffset, ProjectVersion, ResolvedScope, RsvuError, SessionId, SourceId, TurnSeq,
    resolve_scope,
};
use rsvu_experience::{
    HookPromptResponse, IngestExtractMode, ProjectExperienceEngine, ProjectQueryRequest, QueryMode,
    WindowBudget, ingest_codex_file_and_extract,
};
use rsvu_ingest::{
    ExclusionPolicy, IngestOptions, Redactor, evaluate_frozen_v1_corpus, fts5_code_zh_callback,
};
use rsvu_sqlite_ffi::{configure_and_verify_heap_limits, current_heap_limits};
use rsvu_storage::{
    CustomTokenizer, MemoryBudget, SelfCheckReport, StoragePool, TokenizerKind, is_sqlite_nomem,
};

#[derive(Debug, Serialize)]
struct SelfCheckOutput {
    status: &'static str,
    storage: SelfCheckReport,
    scope: Option<ResolvedScope>,
    real_nomem_guard_verified: bool,
}

struct HeapLimitGuard {
    restore_soft: u64,
    restore_hard: u64,
}

impl Drop for HeapLimitGuard {
    fn drop(&mut self) {
        let _ = configure_and_verify_heap_limits(self.restore_soft, self.restore_hard);
    }
}

pub(crate) fn run_hook_prompt(flags: &[OsString]) -> ExitCode {
    let audit_path = parse_path_flag(flags, "--audit-json");
    let write_degraded = |reason: &str| {
        if let Some(ref p) = audit_path {
            let resp = HookPromptResponse {
                repo_id: None,
                worktree_id: None,
                project_version: ProjectVersion::initial(),
                cache_hit: false,
                items: Vec::new(),
                unanchored_conflicts: Vec::new(),
                formatted_context: String::new(),
                degraded_reason: Some(reason.to_owned()),
            };
            if let Ok(encoded) = serde_json::to_vec_pretty(&resp) {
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
    if !db_path.is_file() {
        write_degraded("db_not_initialized");
        return ExitCode::SUCCESS;
    }

    let prompt = parse_str_flag(flags, "--prompt").unwrap_or_default();
    let host = parse_str_flag(flags, "--host").unwrap_or_else(|| "codex".to_owned());
    let sess_raw = parse_str_flag(flags, "--session").unwrap_or_else(|| "hook-default".to_owned());
    let Ok(session_id) = SessionId::parse(&sess_raw) else {
        write_degraded("invalid_session_id");
        return ExitCode::SUCCESS;
    };
    let max_items = parse_usize_flag(flags, "--max-items").unwrap_or(5);
    let max_context_chars = parse_usize_flag(flags, "--max-chars").unwrap_or(1200);
    let include_global_rules = has_flag(flags, "--include-global");

    let Ok(pool) = open_default_pool(&db_path) else {
        write_degraded("pool_open_failed");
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

    let resp = engine.execute_hook_prompt_fail_open(&pool, &req);
    if !resp.formatted_context.is_empty() {
        let mut out = io::stdout().lock();
        let _ = write!(out, "{}", resp.formatted_context);
    }
    if let Some(p) = audit_path
        && let Ok(encoded) = serde_json::to_vec_pretty(&resp)
    {
        let _ = std::fs::write(p, encoded);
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
    let prompt = parse_str_flag(flags, "--prompt").unwrap_or_default();
    let host = parse_str_flag(flags, "--host").unwrap_or_else(|| "codex".to_owned());
    let sess_raw = parse_str_flag(flags, "--session").unwrap_or_else(|| "query-default".to_owned());
    let session_id = SessionId::parse(&sess_raw)?;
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

    let pool = open_default_pool(db_path)?;
    let engine = ProjectExperienceEngine::new();
    let resp = engine.query_project(
        &pool,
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

fn verify_real_c_allocator_nomem_rollback(pool: &StoragePool) -> Result<(), RsvuError> {
    let budget = pool.budget();
    pool.with_writer(|w| {
        w.execute_batch(
            "CREATE TEMP TABLE IF NOT EXISTS _rsvu_nomem_probe (
                 id INTEGER PRIMARY KEY,
                 byte_offset INTEGER NOT NULL
             );
             INSERT OR REPLACE INTO temp._rsvu_nomem_probe (id, byte_offset) VALUES (1, 4096);",
        )
        .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;

        let tx = w
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        let updated_rows = tx
            .execute(
                "UPDATE temp._rsvu_nomem_probe SET byte_offset = 999999 WHERE id = 1",
                [],
            )
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        if updated_rows != 1 {
            return Err(RsvuError::SelfCheckFailed(format!(
                "expected 1 probe row updated in tx, got {updated_rows}"
            )));
        }
        let in_tx_val: i64 = tx
            .query_row(
                "SELECT byte_offset FROM temp._rsvu_nomem_probe WHERE id = 1",
                [],
                |r| r.get(0),
            )
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        if in_tx_val != 999_999 {
            return Err(RsvuError::SelfCheckFailed(format!(
                "expected updated probe value 999999 in tx, got {in_tx_val}"
            )));
        }

        let alloc_res = {
            let _guard = HeapLimitGuard {
                restore_soft: budget.soft_heap_limit_bytes,
                restore_hard: budget.hard_heap_limit_bytes,
            };
            let baseline_used = u64::try_from(current_heap_limits().memory_used_bytes.max(65_536))
                .unwrap_or(262_144);
            let tight_hard = baseline_used + 64 * 1024;
            let tight_soft = baseline_used + 32 * 1024;
            let _ = configure_and_verify_heap_limits(tight_soft, tight_hard)?;
            tx.query_row("SELECT length(hex(zeroblob(524288)));", [], |r| {
                r.get::<_, usize>(0)
            })
        };

        let _ = configure_and_verify_heap_limits(
            budget.soft_heap_limit_bytes,
            budget.hard_heap_limit_bytes,
        )?;

        let rb_res = tx.rollback();
        if !w.is_autocommit() {
            w.execute_batch("ROLLBACK;")
                .map_err(|e| RsvuError::SelfCheckFailed(format!("probe rollback failed: {e}")))?;
        }
        if !w.is_autocommit() {
            return Err(RsvuError::SelfCheckFailed(
                "writer connection failed to return to autocommit after OOM probe".to_owned(),
            ));
        }
        let _ = rb_res;

        match alloc_res {
            Err(ref e) if is_sqlite_nomem(e) => {}
            other => {
                return Err(RsvuError::SelfCheckFailed(format!(
                    "expected real SQLITE_NOMEM under tight hard limit, got {other:?}"
                )));
            }
        }

        let raw_cursor: i64 = w
            .query_row(
                "SELECT byte_offset FROM temp._rsvu_nomem_probe WHERE id = 1",
                [],
                |r| r.get(0),
            )
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        let preserved = ByteOffset::from_sqlite_i64(raw_cursor)?;
        if preserved != ByteOffset::new(4096) {
            return Err(RsvuError::SelfCheckFailed(format!(
                "cursor corrupted after OOM: expected 4096, got {}",
                preserved.as_u64()
            )));
        }

        w.execute_batch("DROP TABLE IF EXISTS temp._rsvu_nomem_probe;")
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        Ok(())
    })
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
