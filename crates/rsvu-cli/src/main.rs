//! Single-binary entrypoint for `rsvu` with early thin-forwarder dispatch.
#![forbid(unsafe_code)]

use rusqlite::{TransactionBehavior, params};
use serde::Serialize;
use std::env;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use rsvu_core::{ByteOffset, ResolvedScope, RsvuError, resolve_scope};
use rsvu_sqlite_ffi::{configure_and_verify_heap_limits, current_heap_limits};
use rsvu_storage::{MemoryBudget, SelfCheckReport, StoragePool, is_sqlite_nomem};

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

fn main() -> ExitCode {
    let args: Vec<String> = env::args().skip(1).collect();
    let Some(subcmd) = args.first().map(String::as_str) else {
        let _ = writeln!(
            io::stderr(),
            "usage: rsvu <init-db|self-check|hook-prompt|mcp-stdio> [options]"
        );
        return ExitCode::from(2);
    };

    if subcmd == "mcp-stdio" {
        let _ = writeln!(
            io::stderr(),
            "rsvu mcp-stdio: Stage 2 thin forwarder stub (zero async runtime)"
        );
        return ExitCode::from(1);
    }

    if subcmd == "hook-prompt" {
        return run_hook_prompt(&args[1..]);
    }

    match run_admin_command(subcmd, &args[1..]) {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            let _ = writeln!(io::stderr(), "rsvu error: {err}");
            ExitCode::from(1)
        }
    }
}

fn run_hook_prompt(flags: &[String]) -> ExitCode {
    let Some(cwd_raw) = parse_flag(flags, "--cwd") else {
        return ExitCode::SUCCESS;
    };
    if resolve_scope(Path::new(&cwd_raw)).is_err() {
        return ExitCode::SUCCESS;
    }
    ExitCode::SUCCESS
}

fn run_admin_command(subcmd: &str, flags: &[String]) -> Result<(), RsvuError> {
    let db_raw = parse_flag(flags, "--db").ok_or_else(|| RsvuError::InvalidDomainValue {
        field: "--db",
        reason: "missing required --db <PATH> argument".to_owned(),
    })?;
    let db_path = PathBuf::from(db_raw);

    match subcmd {
        "init-db" => {
            let pool = StoragePool::open(&db_path, MemoryBudget::default())?;
            let report = pool.self_check()?;
            write_json_stdout(&report)
        }
        "self-check" => {
            let pool = StoragePool::open(&db_path, MemoryBudget::default())?;
            let scope = match parse_flag(flags, "--cwd") {
                Some(cwd) => Some(resolve_scope(Path::new(&cwd))?),
                None => None,
            };
            let verify_nomem = flags.iter().any(|a| a == "--verify-nomem-guard");
            if verify_nomem {
                verify_real_c_allocator_nomem_rollback(&pool)?;
            }
            let report = pool.self_check()?;
            let out = SelfCheckOutput {
                status: "ok",
                storage: report,
                scope,
                real_nomem_guard_verified: verify_nomem,
            };
            write_json_stdout(&out)
        }
        other => Err(RsvuError::InvalidDomainValue {
            field: "subcommand",
            reason: format!("unknown subcommand '{other}'"),
        }),
    }
}

fn verify_real_c_allocator_nomem_rollback(pool: &StoragePool) -> Result<(), RsvuError> {
    let budget = pool.budget();
    pool.with_writer(|w| {
        w.execute(
            "INSERT OR REPLACE INTO source_progress (
                host, source_id, file_identity, byte_offset, fingerprint, parser_version, updated_at
            ) VALUES ('selfcheck', 'probe', 'f0', 4096, 'fp0', 1, 1)",
            [],
        )
        .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;

        let oom_outcome = {
            let _guard = HeapLimitGuard {
                restore_soft: budget.soft_heap_limit_bytes,
                restore_hard: budget.hard_heap_limit_bytes,
            };
            let baseline_used = u64::try_from(current_heap_limits().memory_used_bytes.max(65_536))
                .unwrap_or(262_144);
            let tight_hard = baseline_used + 64 * 1024;
            let tight_soft = baseline_used + 32 * 1024;
            let _ = configure_and_verify_heap_limits(tight_soft, tight_hard)?;

            (|| -> Result<(), rusqlite::Error> {
                let tx = w.transaction_with_behavior(TransactionBehavior::Immediate)?;
                tx.execute(
                    "UPDATE source_progress SET byte_offset = 999999
                     WHERE host = 'selfcheck' AND source_id = 'probe'",
                    [],
                )?;
                let _: usize =
                    tx.query_row("SELECT length(hex(zeroblob(524288)));", [], |r| r.get(0))?;
                tx.commit()
            })()
        };

        let _ = configure_and_verify_heap_limits(
            budget.soft_heap_limit_bytes,
            budget.hard_heap_limit_bytes,
        )?;

        match oom_outcome {
            Err(ref e) if is_sqlite_nomem(e) => {}
            other => {
                return Err(RsvuError::SelfCheckFailed(format!(
                    "expected real SQLITE_NOMEM under tight hard limit, got {other:?}"
                )));
            }
        }

        let raw_cursor: i64 = w
            .query_row(
                "SELECT byte_offset FROM source_progress
                 WHERE host = 'selfcheck' AND source_id = 'probe'",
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

        w.execute(
            "DELETE FROM source_progress WHERE host = 'selfcheck' AND source_id = 'probe'",
            params![],
        )
        .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        Ok(())
    })
}

fn parse_flag(args: &[String], flag: &str) -> Option<String> {
    args.windows(2)
        .find(|pair| pair[0] == flag)
        .map(|pair| pair[1].clone())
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
