//! Single-binary entrypoint for `rsvu` with early thin-forwarder dispatch.
#![forbid(unsafe_code)]

use rusqlite::TransactionBehavior;
use serde::Serialize;
use std::env;
use std::ffi::OsString;
use std::io::{self, Write};
use std::path::PathBuf;
use std::process::ExitCode;

use rsvu_core::{ByteOffset, ResolvedScope, RsvuError, resolve_scope};
use rsvu_ingest::{evaluate_frozen_v1_corpus, fts5_code_zh_callback};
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

fn main() -> ExitCode {
    let args: Vec<OsString> = env::args_os().skip(1).collect();
    let Some(first) = args.first() else {
        let _ = writeln!(
            io::stderr(),
            "usage: rsvu <init-db|self-check|bench-fts|hook-prompt|mcp-stdio> [options]"
        );
        return ExitCode::from(2);
    };

    let Some(subcmd) = first.to_str() else {
        let _ = writeln!(io::stderr(), "rsvu error: subcommand must be valid UTF-8");
        return ExitCode::from(1);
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

    if subcmd == "bench-fts" {
        return match run_bench_fts(&args[1..]) {
            Ok(()) => ExitCode::SUCCESS,
            Err(err) => {
                let _ = writeln!(io::stderr(), "rsvu error: {err}");
                ExitCode::from(1)
            }
        };
    }

    match run_admin_command(subcmd, &args[1..]) {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            let _ = writeln!(io::stderr(), "rsvu error: {err}");
            ExitCode::from(1)
        }
    }
}

fn run_hook_prompt(flags: &[OsString]) -> ExitCode {
    let Some(cwd) = parse_path_flag(flags, "--cwd") else {
        return ExitCode::SUCCESS;
    };
    if resolve_scope(&cwd).is_err() {
        return ExitCode::SUCCESS;
    }
    ExitCode::SUCCESS
}

fn open_default_pool(db_path: &std::path::Path) -> Result<StoragePool, RsvuError> {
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

fn run_bench_fts(flags: &[OsString]) -> Result<(), RsvuError> {
    let fixtures_root =
        parse_path_flag(flags, "--fixtures").ok_or_else(|| RsvuError::InvalidDomainValue {
            field: "--fixtures",
            reason: "missing required --fixtures <DIR> argument".to_owned(),
        })?;
    let rounds = match parse_path_flag(flags, "--rounds") {
        Some(val) => val
            .to_str()
            .and_then(|s| s.parse::<usize>().ok())
            .filter(|&n| n >= 1)
            .ok_or_else(|| RsvuError::InvalidDomainValue {
                field: "--rounds",
                reason: "--rounds must be a positive integer".to_owned(),
            })?,
        None => 20,
    };
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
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

fn run_admin_command(subcmd: &str, flags: &[OsString]) -> Result<(), RsvuError> {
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
            let verify_nomem = flags
                .iter()
                .any(|a| a.to_str() == Some("--verify-nomem-guard"));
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
