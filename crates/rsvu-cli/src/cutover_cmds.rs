//! Subcommand dispatch for `rsvu cutover` (`check-single-hook`, `apply`, `rollback`) (`DRS-209`).

use serde::Serialize;
use std::ffi::OsString;
use std::fs;
use std::path::{Path, PathBuf};

use rsvu_core::{RsvuError, sha256_parts};
use rsvu_storage::{open_readonly_query_connection, read_privacy_migration_state};

use crate::cutover_backup::{
    ensure_relative_path_no_symlinks, load_and_verify_manifest, parse_client_flag,
    parse_existing_real_dir, remove_regular_file_if_exists, run_backup,
    verify_live_matches_manifest,
};
use crate::cutover_transform::{
    ClientKind, CutoverTargetConfig, SingleHookAudit, inspect_client_dir, inspect_rendered_cutover,
    render_client_cutover,
};
use crate::legacy_cmds::collect_isolation_report_with_extras;
use crate::path_guard::{reject_user_symlinks_in_path, resolve_path_strict, write_atomic_file};
use crate::query_cmds::{parse_path_flag, parse_str_flag, write_json_stdout};

#[derive(Debug, Serialize)]
pub(crate) struct CutoverApplyReport {
    pub client: String,
    pub backup_manifest_sha256: String,
    pub files_written: usize,
    pub files_removed: usize,
    pub audit: SingleHookAudit,
}

#[derive(Debug, Serialize)]
pub(crate) struct CutoverRollbackReport {
    pub client: String,
    pub files_restored: usize,
    pub files_removed: usize,
    pub all_sha256_matched: bool,
    pub audit: SingleHookAudit,
}

pub(crate) struct CutoverApplyParams<'a> {
    pub client: ClientKind,
    pub client_dir: &'a Path,
    pub raw_backup_dir: &'a Path,
    pub db_path: &'a Path,
    pub rt_dir: &'a Path,
    pub rsvu_bin: &'a Path,
    pub project_cwd: Option<PathBuf>,
    pub discovery_home: Option<PathBuf>,
    pub source_overrides: Vec<(&'static str, PathBuf)>,
    pub legacy_cfg: Option<&'a Path>,
    pub legacy_data: Option<&'a Path>,
    pub legacy_idx_roots: &'a [PathBuf],
    pub require_live_match_manifest: bool,
}

pub(crate) fn run_cutover(args: &[OsString]) -> Result<(), RsvuError> {
    if args
        .first()
        .and_then(|s| s.to_str())
        .is_some_and(|s| s == "--help" || s == "-h" || s == "help")
        || crate::cli_help::has_help_flag(args)
    {
        return crate::cli_help::write_cutover_help();
    }
    let Some(action) = args.first().and_then(|s| s.to_str()) else {
        return Err(RsvuError::InvalidDomainValue {
            field: "cutover",
            reason: "missing action: expected backup|check-single-hook|apply|rollback".to_owned(),
        });
    };
    let flags = &args[1..];
    match action {
        "backup" => run_backup(flags),
        "check-single-hook" => run_check_single_hook(flags),
        "apply" => run_apply(flags),
        "rollback" => run_rollback(flags),
        other => Err(RsvuError::InvalidDomainValue {
            field: "cutover",
            reason: format!(
                "unknown cutover action '{other}', expected backup|check-single-hook|apply|rollback"
            ),
        }),
    }
}

fn run_check_single_hook(flags: &[OsString]) -> Result<(), RsvuError> {
    let client = parse_client_flag(flags)?;
    let client_dir = parse_existing_real_dir(flags, "--client-dir")?;
    let audit = inspect_client_dir(client, &client_dir)?;
    write_json_stdout(&audit)?;

    if audit.dual_active {
        return Err(RsvuError::InvalidDomainValue {
            field: "single_hook_guard",
            reason: format!(
                "dual injection active for {}: both legacy deja and rsvu entries found",
                client.as_str()
            ),
        });
    }
    if let Some(expect) = parse_str_flag(flags, "--expect-mode") {
        match expect.as_str() {
            "rsvu"
                if !audit.rsvu_active || !audit.rsvu_prompt_hook_active || audit.legacy_active =>
            {
                return Err(RsvuError::InvalidDomainValue {
                    field: "--expect-mode",
                    reason: format!("expected rsvu-only active state for {}", client.as_str()),
                });
            }
            "legacy" if audit.rsvu_active || audit.dual_active || !audit.legacy_active => {
                return Err(RsvuError::InvalidDomainValue {
                    field: "--expect-mode",
                    reason: format!("expected active legacy-only state for {}", client.as_str()),
                });
            }
            "rsvu" | "legacy" => {}
            other => {
                return Err(RsvuError::InvalidDomainValue {
                    field: "--expect-mode",
                    reason: format!("unknown mode '{other}', expected rsvu|legacy"),
                });
            }
        }
    }
    Ok(())
}

fn run_apply(flags: &[OsString]) -> Result<(), RsvuError> {
    let client = parse_client_flag(flags)?;
    let client_dir = parse_existing_real_dir(flags, "--client-dir")?;
    let raw_backup =
        parse_path_flag(flags, "--backup-dir").ok_or_else(|| RsvuError::InvalidDomainValue {
            field: "--backup-dir",
            reason: "missing required --backup-dir <DIR> argument".to_owned(),
        })?;
    let db_path = parse_path_flag(flags, "--db").ok_or_else(|| RsvuError::InvalidDomainValue {
        field: "--db",
        reason: "missing required --db <PATH> argument".to_owned(),
    })?;
    let rt_dir =
        parse_path_flag(flags, "--runtime-dir").ok_or_else(|| RsvuError::InvalidDomainValue {
            field: "--runtime-dir",
            reason: "missing required --runtime-dir <DIR> argument".to_owned(),
        })?;
    let raw_bin =
        parse_path_flag(flags, "--rsvu-bin").ok_or_else(|| RsvuError::InvalidDomainValue {
            field: "--rsvu-bin",
            reason: "missing required --rsvu-bin <PATH> argument".to_owned(),
        })?;
    let project_cwd = match parse_path_flag(flags, "--project-cwd") {
        Some(p) => {
            if !p.is_absolute() {
                return Err(RsvuError::InvalidDomainValue {
                    field: "--project-cwd",
                    reason: "--project-cwd must be absolute".to_owned(),
                });
            }
            Some(p)
        }
        None => None,
    };
    let discovery_home = match parse_path_flag(flags, "--home-dir") {
        Some(p) => {
            if !p.is_absolute() {
                return Err(RsvuError::InvalidDomainValue {
                    field: "--home-dir",
                    reason: "--home-dir must be absolute".to_owned(),
                });
            }
            Some(p)
        }
        None => None,
    };
    let legacy_cfg = parse_path_flag(flags, "--legacy-config-dir");
    let legacy_data = parse_path_flag(flags, "--legacy-data-dir");
    let legacy_idx_roots: Vec<PathBuf> = parse_path_flag(flags, "--legacy-index-dir")
        .into_iter()
        .collect();
    let source_overrides = crate::setup_paths::parse_source_watch_overrides(flags)?;

    let rep = execute_apply_for_client(&CutoverApplyParams {
        client,
        client_dir: &client_dir,
        raw_backup_dir: &raw_backup,
        db_path: &db_path,
        rt_dir: &rt_dir,
        rsvu_bin: &raw_bin,
        project_cwd,
        discovery_home,
        source_overrides,
        legacy_cfg: legacy_cfg.as_deref(),
        legacy_data: legacy_data.as_deref(),
        legacy_idx_roots: &legacy_idx_roots,
        require_live_match_manifest: true,
    })?;
    write_json_stdout(&rep)
}

pub(crate) fn execute_apply_for_client(
    params: &CutoverApplyParams<'_>,
) -> Result<CutoverApplyReport, RsvuError> {
    let client = params.client;
    let client_dir = params.client_dir;
    crate::cutover_backup::ensure_existing_real_dir("--client-dir", client_dir)?;
    reject_user_symlinks_in_path("--backup-dir", params.raw_backup_dir)?;
    let backup_dir = resolve_path_strict("--backup-dir", params.raw_backup_dir)?;
    if !params.rsvu_bin.is_absolute() || !params.rsvu_bin.is_file() {
        return Err(RsvuError::InvalidDomainValue {
            field: "--rsvu-bin",
            reason: "--rsvu-bin must be an existing absolute binary path".to_owned(),
        });
    }

    // Gate 1: storage isolation against legacy deja paths (including client destination).
    let iso = collect_isolation_report_with_extras(
        params.db_path,
        Some(params.rt_dir),
        params.legacy_cfg,
        params.legacy_data,
        params.legacy_idx_roots,
        &[
            ("rsvu_backup_root", params.raw_backup_dir),
            (client.isolation_role(), client_dir),
        ],
    )?;
    if !iso.isolated {
        return Err(RsvuError::InvalidDomainValue {
            field: "isolation",
            reason: "refusing cutover: target rsvu path overlaps legacy deja directory".to_owned(),
        });
    }

    // Gate 2: migrated privacy rules must already be committed to DB.
    if !params.db_path.is_file() {
        return Err(RsvuError::Storage {
            category: "db_missing",
            detail: "rsvu database must be initialized and policy-migrated before cutover"
                .to_owned(),
        });
    }
    let conn = open_readonly_query_connection(params.db_path, 4096, 500)?;
    let mig_state = read_privacy_migration_state(&conn)?;
    if !mig_state.policy_migrated {
        return Err(RsvuError::InvalidDomainValue {
            field: "privacy_migration",
            reason: "refusing cutover before `migrate-legacy-policy` has succeeded".to_owned(),
        });
    }
    drop(conn);

    // Gate 3: valid verified backup manifest must exist before mutating configs.
    let (manifest, backup_manifest_sha256) =
        load_and_verify_manifest(client, client_dir, &backup_dir)?;
    if params.require_live_match_manifest {
        verify_live_matches_manifest(client_dir, &manifest)?;
    }

    let db_resolved = resolve_path_strict("--db", params.db_path)?;
    let rt_resolved = resolve_path_strict("--runtime-dir", params.rt_dir)?;
    let _ = rsvu_ipc::RuntimePaths::resolve(Some(&rt_resolved))?;
    let target = CutoverTargetConfig {
        rsvu_bin: params.rsvu_bin.to_path_buf(),
        runtime_dir: rt_resolved,
        db_path: db_resolved,
        project_cwd: params.project_cwd.clone(),
        discovery_home: params.discovery_home.clone(),
        source_overrides: params.source_overrides.clone(),
    };
    let updates = render_client_cutover(client, client_dir, &target)?;
    let pre_audit = inspect_rendered_cutover(client, client_dir, &updates)?;
    ensure_single_hook_ready(&pre_audit, client, "pre-commit")?;

    let mut files_written = 0_usize;
    let mut files_removed = 0_usize;
    for (rel, content_opt) in updates {
        ensure_relative_path_no_symlinks(client_dir, Path::new(rel))?;
        let dst = client_dir.join(rel);
        match content_opt {
            Some(content) => {
                write_atomic_file(&dst, content.as_bytes(), None)?;
                files_written += 1;
            }
            None => {
                if remove_regular_file_if_exists(&dst)? {
                    files_removed += 1;
                }
            }
        }
    }

    let audit = inspect_client_dir(client, client_dir)?;
    ensure_single_hook_ready(&audit, client, "post-apply")?;

    Ok(CutoverApplyReport {
        client: client.as_str().to_owned(),
        backup_manifest_sha256,
        files_written,
        files_removed,
        audit,
    })
}

pub(crate) fn ensure_single_hook_ready(
    audit: &SingleHookAudit,
    client: ClientKind,
    phase: &str,
) -> Result<(), RsvuError> {
    if audit.dual_active
        || !audit.rsvu_active
        || !audit.rsvu_prompt_hook_active
        || audit.legacy_active
    {
        return Err(RsvuError::InvalidDomainValue {
            field: "single_hook_guard",
            reason: format!(
                "{phase} audit failed single-hook invariant for {}",
                client.as_str()
            ),
        });
    }
    Ok(())
}

fn run_rollback(flags: &[OsString]) -> Result<(), RsvuError> {
    let client = parse_client_flag(flags)?;
    let client_dir = parse_existing_real_dir(flags, "--client-dir")?;
    let raw_backup =
        parse_path_flag(flags, "--backup-dir").ok_or_else(|| RsvuError::InvalidDomainValue {
            field: "--backup-dir",
            reason: "missing required --backup-dir <DIR> argument".to_owned(),
        })?;
    let rep = execute_rollback_for_client(client, &client_dir, &raw_backup)?;
    write_json_stdout(&rep)
}

pub(crate) fn execute_rollback_for_client(
    client: ClientKind,
    client_dir: &Path,
    raw_backup: &Path,
) -> Result<CutoverRollbackReport, RsvuError> {
    crate::cutover_backup::ensure_existing_real_dir("--client-dir", client_dir)?;
    reject_user_symlinks_in_path("--backup-dir", raw_backup)?;
    let backup_dir = resolve_path_strict("--backup-dir", raw_backup)?;
    let (manifest, _) = load_and_verify_manifest(client, client_dir, &backup_dir)?;

    let files_dir = backup_dir.join("files");
    let mut files_restored = 0_usize;
    let mut files_removed = 0_usize;

    for entry in &manifest.files {
        let rel = Path::new(&entry.rel_path);
        ensure_relative_path_no_symlinks(client_dir, rel)?;
        let dst = client_dir.join(rel);
        if entry.existed {
            let expected_sha =
                entry
                    .sha256
                    .as_deref()
                    .ok_or_else(|| RsvuError::InvalidDomainValue {
                        field: "manifest",
                        reason: "existed=true entry missing sha256".to_owned(),
                    })?;
            let src = files_dir.join(rel);
            let bytes = fs::read(&src).map_err(|e| RsvuError::Storage {
                category: "rollback_read_backup",
                detail: e.kind().to_string(),
            })?;
            write_atomic_file(&dst, &bytes, entry.mode)?;
            let restored = fs::read(&dst).map_err(|e| RsvuError::Storage {
                category: "rollback_verify_read",
                detail: e.kind().to_string(),
            })?;
            if sha256_parts(&[&restored]) != expected_sha {
                return Err(RsvuError::InvalidDomainValue {
                    field: "rollback_verify",
                    reason: format!("sha256 mismatch after restoring '{}'", entry.rel_path),
                });
            }
            files_restored += 1;
        } else if remove_regular_file_if_exists(&dst)? {
            files_removed += 1;
        }
    }

    let audit = inspect_client_dir(client, client_dir)?;
    if audit.dual_active || audit.rsvu_active {
        return Err(RsvuError::InvalidDomainValue {
            field: "single_hook_guard",
            reason: format!(
                "post-rollback audit detected lingering rsvu entries for {}",
                client.as_str()
            ),
        });
    }

    Ok(CutoverRollbackReport {
        client: client.as_str().to_owned(),
        files_restored,
        files_removed,
        all_sha256_matched: true,
        audit,
    })
}
