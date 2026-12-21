//! Subcommand implementations for `rsvu` CLI (`init-db`, `self-check`, `bench-fts`, `hook-prompt`).

use serde::Serialize;
use std::ffi::OsString;
use std::io::{self, Write};
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use rsvu_core::{ProjectVersion, ResolvedScope, RsvuError, SessionId, resolve_scope};
use rsvu_experience::{
    AuditSnapshot, HookFunnelStats, ProjectExperienceEngine, ProjectQueryRequest, QueryMode,
};
use rsvu_ingest::evaluate_frozen_v1_corpus;
use rsvu_storage::{SelfCheckReport, open_readonly_query_connection};

use crate::claude_opencode_cmds::{run_ingest_claude, run_ingest_opencode};
use crate::cursor_cmds::{run_ingest_cursor, run_read_evidence_db, run_read_evidence_ipc};
use crate::nomem_probe::verify_real_c_allocator_nomem_rollback;
use crate::query_cmds::{
    has_flag, open_pool_with_budget, parse_memory_profile_flag, parse_path_flag, parse_str_flag,
    parse_usize_flag, run_forget_session, run_ingest_codex, run_query_project, run_search,
    write_json_stdout,
};

#[derive(Debug, Serialize)]
struct SelfCheckOutput {
    status: &'static str,
    memory_profile: &'static str,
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
    funnel: HookFunnelStats,
    audit: AuditSnapshot,
}

pub(crate) fn run_hook_prompt(flags: &[OsString]) -> ExitCode {
    let started = Instant::now();
    let audit_path = parse_path_flag(flags, "--audit-json");
    let has_ipc_flag = parse_path_flag(flags, "--socket").is_some()
        || parse_path_flag(flags, "--runtime-dir").is_some();
    let has_db_flag = parse_path_flag(flags, "--db").is_some();
    if has_ipc_flag || !has_db_flag {
        return crate::ipc_cmds::run_hook_prompt_ipc(flags, audit_path, started);
    }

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
                funnel: HookFunnelStats::default(),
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
            funnel: resp.funnel,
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
    struct ScratchDirGuard(PathBuf);
    impl Drop for ScratchDirGuard {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    let scratch_guard = ScratchDirGuard(
        std::env::temp_dir().join(format!("rsvu-bench-fts-{}-{nanos}", std::process::id())),
    );
    let _ = std::fs::remove_dir_all(&scratch_guard.0);
    std::fs::create_dir_all(&scratch_guard.0).map_err(|e| RsvuError::Storage {
        category: "bench_mkdir",
        detail: e.kind().to_string(),
    })?;
    let metrics = evaluate_frozen_v1_corpus(&fixtures_root, &scratch_guard.0, rounds);
    drop(scratch_guard);
    write_json_stdout(&metrics?)
}

pub(crate) fn run_admin_command(subcmd: &str, flags: &[OsString]) -> Result<(), RsvuError> {
    if subcmd == "check-isolation" {
        return crate::legacy_cmds::run_check_isolation(flags);
    }
    if subcmd == "inventory-legacy" {
        return crate::legacy_cmds::run_inventory_legacy(flags);
    }
    if subcmd == "cutover" {
        return crate::cutover_cmds::run_cutover(flags);
    }
    if subcmd == "doctor" {
        return crate::doctor_cmd::run_doctor(flags);
    }
    if subcmd == "setup" || subcmd == "install" {
        return crate::setup_cmd::run_setup_with_verb(subcmd, flags);
    }
    if subcmd == "recall" {
        return crate::recall_cmd::run_recall(flags);
    }
    if subcmd == "show" {
        return crate::show_cmd::run_show(flags);
    }
    if subcmd == "stats" {
        return crate::stats_note_cmd::run_stats(flags);
    }
    if subcmd == "note" {
        return crate::stats_note_cmd::run_note(flags);
    }
    if subcmd == "promote" {
        return crate::promote_cmd::run_promote(flags);
    }
    let has_ipc_flag = parse_path_flag(flags, "--socket").is_some()
        || parse_path_flag(flags, "--runtime-dir").is_some();
    let maybe_db = parse_path_flag(flags, "--db");
    if subcmd == "search" && (has_ipc_flag || maybe_db.is_none()) {
        return crate::ipc_cmds::run_search_ipc(flags);
    }
    if subcmd == "query-project" && (has_ipc_flag || maybe_db.is_none()) {
        return crate::ipc_cmds::run_query_project_ipc(flags);
    }
    if subcmd == "read-evidence" && (has_ipc_flag || maybe_db.is_none()) {
        return run_read_evidence_ipc(flags);
    }

    let db_path = maybe_db.ok_or_else(|| RsvuError::InvalidDomainValue {
        field: "--db",
        reason: "missing required --db <PATH> argument".to_owned(),
    })?;

    match subcmd {
        "init-db" => {
            let profile = parse_memory_profile_flag(flags)?;
            let pool = open_pool_with_budget(&db_path, profile.budget())?;
            let report = pool.self_check()?;
            write_json_stdout(&report)
        }
        "self-check" => {
            let profile = parse_memory_profile_flag(flags)?;
            let pool = open_pool_with_budget(&db_path, profile.budget())?;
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
                memory_profile: profile.as_str(),
                storage: report,
                scope,
                real_nomem_guard_verified: verify_nomem,
            })
        }
        "ingest-codex" => run_ingest_codex(&db_path, flags),
        "ingest-codex-dir" => crate::ingest_dir_cmd::run_ingest_codex_dir(&db_path, flags),
        "ingest-claude-dir" => crate::ingest_dir_cmd::run_ingest_claude_dir(&db_path, flags),
        "ingest-cursor" => run_ingest_cursor(&db_path, flags),
        "ingest-claude" => run_ingest_claude(&db_path, flags),
        "ingest-opencode" => run_ingest_opencode(&db_path, flags),
        "sync" => crate::sync_cmd::run_sync(&db_path, flags),
        "query-project" => run_query_project(&db_path, flags),
        "search" => run_search(&db_path, flags),
        "read-evidence" => run_read_evidence_db(&db_path, flags),
        "forget-session" => run_forget_session(&db_path, flags),
        "migrate-legacy-policy" => crate::legacy_cmds::run_migrate_legacy_policy(&db_path, flags),
        "import-legacy-assets" => crate::legacy_cmds::run_import_legacy_assets(&db_path, flags),
        other => Err(RsvuError::InvalidDomainValue {
            field: "subcommand",
            reason: format!("unknown subcommand '{other}'"),
        }),
    }
}
