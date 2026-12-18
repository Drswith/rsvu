//! Core step executors and transactional multi-client cutover/rollback helpers for `rsvu setup` / `rsvu install` (`DRS-216`).

use serde::Serialize;
use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

use rsvu_core::RsvuError;
use rsvu_experience::LegacyAssetImportReport;
use rsvu_ingest::{
    Redactor, collect_legacy_privacy_bundle, inventory_legacy_clone,
    load_effective_exclusion_policy,
};
use rsvu_storage::{MemoryBudgetProfile, read_privacy_migration_state};

use crate::cutover_backup::{ensure_existing_real_dir, execute_backup_with_options};
use crate::cutover_cmds::{
    CutoverApplyParams, CutoverRollbackReport, ensure_single_hook_ready, execute_apply_for_client,
    execute_rollback_for_client,
};
use crate::cutover_guidance::{
    AppliedClientUndo, prepare_existing_manifest_cutover, prevalidate_client_guidance_file,
    restore_reapply_snapshot,
};
use crate::cutover_transform::{
    ClientKind, CutoverTargetConfig, inspect_rendered_cutover, render_client_cutover_with_options,
};
use crate::legacy_cmds::{
    ImportAssetsCliReport, IsolationReport, MigratePolicyReport,
    collect_isolation_report_with_extras, execute_import_legacy_assets,
    execute_migrate_legacy_policy,
};
use crate::path_guard::ensure_dir_chain_no_symlinks;
use crate::query_cmds::open_pool_with_budget;
use crate::setup_paths::SetupResolvedPaths;
use crate::sync_cmd::{SyncCliOptions, execute_sync_options};
use crate::sync_report::SyncReport;

#[derive(Debug, Serialize)]
pub(crate) struct SetupClientCutoverResult {
    pub client: &'static str,
    pub client_dir: String,
    pub backup_dir: String,
    pub manifest_sha256: Option<String>,
    pub files_written: usize,
    pub files_removed: usize,
    pub guidance_file: &'static str,
    pub guidance_active: bool,
    pub idempotent_reapply: bool,
    pub single_hook_verified: bool,
}

#[derive(Debug, Serialize)]
pub(crate) struct SetupLegacyPreview {
    pub config_found: bool,
    pub notes_file_exists: bool,
    pub personal_notes_count: usize,
    pub repo_memory_files_count: usize,
    pub repo_memory_entries_count: usize,
    pub exclude_projects_count: usize,
    pub exclude_harnesses_count: usize,
    pub exclusion_rules_count: usize,
    pub forgotten_tombstones_count: usize,
}

#[derive(Debug, Serialize)]
pub(crate) struct SetupReport {
    pub dry_run: bool,
    pub rollback: bool,
    pub from_deja: bool,
    pub guidance_enabled: bool,
    pub db_path: String,
    pub runtime_dir: String,
    pub backup_root: String,
    pub isolation: IsolationReport,
    pub legacy_preview: Option<SetupLegacyPreview>,
    pub migrate_policy: Option<MigratePolicyReport>,
    pub policy_reused_existing: bool,
    pub import_assets: Option<ImportAssetsCliReport>,
    pub sync: Option<SyncReport>,
    pub clients: Vec<SetupClientCutoverResult>,
    pub rollbacks: Vec<CutoverRollbackReport>,
}

pub(crate) struct SetupRunConfig {
    pub from_deja: bool,
    pub dry_run: bool,
    pub skip_sync: bool,
    pub include_guidance: bool,
    pub json_mode: bool,
    pub explicit_clients: bool,
    pub memory_profile: MemoryBudgetProfile,
    pub project_cwd: Option<PathBuf>,
    pub notes_file_override: Option<PathBuf>,
    pub extra_prefixes: Vec<PathBuf>,
    pub extra_harnesses: Vec<String>,
    pub extra_forget: Vec<String>,
    pub sync_opts: SyncCliOptions,
}

pub(crate) fn run_isolation_preflight(
    paths: &SetupResolvedPaths,
    clients: &[ClientKind],
) -> Result<IsolationReport, RsvuError> {
    let mut extras: Vec<(&str, &Path)> = vec![("rsvu_backup_root", paths.backup_root.as_path())];
    for &client in clients {
        if let Some(dir) = paths.client_dir(client) {
            extras.push((client.isolation_role(), dir));
        }
    }
    let iso = collect_isolation_report_with_extras(
        &paths.db_path,
        Some(&paths.runtime_dir),
        paths.legacy_cfg_dir.as_deref(),
        paths.legacy_data_dir.as_deref(),
        &paths.legacy_idx_roots,
        &extras,
    )?;
    if !iso.isolated {
        return Err(RsvuError::InvalidDomainValue {
            field: "isolation",
            reason: format!(
                "refusing setup: {} target path(s) overlap legacy deja directories",
                iso.conflicts.len()
            ),
        });
    }
    Ok(iso)
}

pub(crate) fn preview_legacy_migration(
    paths: &SetupResolvedPaths,
    now_unix: i64,
) -> Result<SetupLegacyPreview, RsvuError> {
    let cfg_dir = paths.legacy_cfg_dir.as_deref().filter(|p| p.exists());
    let data_dir = paths.legacy_data_dir.as_deref().filter(|p| p.exists());
    let idx_dir = paths.legacy_idx_dir.as_deref().filter(|p| p.exists());
    let (bundle, cfg_sum) = collect_legacy_privacy_bundle(cfg_dir, idx_dir, now_unix)?;
    let inv = inventory_legacy_clone(cfg_dir, data_dir, idx_dir, &paths.extra_repos, now_unix)?;
    let config_found = paths
        .legacy_cfg_dir
        .as_ref()
        .is_some_and(|d| d.join("config.toml").is_file());
    let notes_exists = paths
        .legacy_data_dir
        .as_ref()
        .map(|d| d.join("notes.jsonl"))
        .is_some_and(|p| p.is_file());
    Ok(SetupLegacyPreview {
        config_found,
        notes_file_exists: notes_exists,
        personal_notes_count: inv.personal_notes_count,
        repo_memory_files_count: inv.repo_memory_files_count,
        repo_memory_entries_count: inv.repo_memory_entries_count,
        exclude_projects_count: cfg_sum.exclude_projects.len(),
        exclude_harnesses_count: cfg_sum.exclude_harnesses.len(),
        exclusion_rules_count: bundle.exclusion_rules.len(),
        forgotten_tombstones_count: bundle.tombstones.len(),
    })
}

pub(crate) fn preview_clients_cutover(
    paths: &SetupResolvedPaths,
    targets: &[ClientKind],
    project_cwd: Option<&Path>,
    include_guidance: bool,
) -> Result<Vec<SetupClientCutoverResult>, RsvuError> {
    let target_cfg = CutoverTargetConfig {
        rsvu_bin: paths.rsvu_bin.clone(),
        runtime_dir: paths.runtime_dir.clone(),
        db_path: paths.db_path.clone(),
        project_cwd: project_cwd.map(Path::to_path_buf),
        discovery_home: paths.explicit_home_dir.clone(),
        source_overrides: paths.source_overrides.clone(),
    };
    let mut out = Vec::with_capacity(targets.len());
    for &client in targets {
        let client_dir = resolve_client_dir_or_err(paths, client)?;
        if fs::symlink_metadata(client_dir).is_ok() {
            ensure_existing_real_dir("--client-dir", client_dir)?;
        }
        let updates =
            render_client_cutover_with_options(client, client_dir, &target_cfg, include_guidance)?;
        let audit = inspect_rendered_cutover(client, client_dir, &updates)?;
        ensure_single_hook_ready(&audit, client, "dry-run")?;
        let files_written = updates.iter().filter(|(_, v)| v.is_some()).count();
        let files_removed = updates.iter().filter(|(_, v)| v.is_none()).count();
        out.push(SetupClientCutoverResult {
            client: client.as_str(),
            client_dir: client_dir.to_string_lossy().into_owned(),
            backup_dir: paths.backup_dir_for(client).to_string_lossy().into_owned(),
            manifest_sha256: None,
            files_written,
            files_removed,
            guidance_file: client.guidance_relative_file(),
            guidance_active: audit.rsvu_guidance_active,
            idempotent_reapply: false,
            single_hook_verified: true,
        });
    }
    Ok(out)
}

pub(crate) struct SetupDbSyncOutcome {
    pub migrate_policy: Option<MigratePolicyReport>,
    pub policy_reused_existing: bool,
    pub import_assets: Option<ImportAssetsCliReport>,
    pub sync: Option<SyncReport>,
}

pub(crate) fn execute_setup_db_and_sync(
    paths: &SetupResolvedPaths,
    cfg: &SetupRunConfig,
) -> Result<SetupDbSyncOutcome, RsvuError> {
    let db_parent = paths
        .db_path
        .parent()
        .ok_or_else(|| RsvuError::InvalidDomainValue {
            field: "--db",
            reason: "--db path must have a parent directory".to_owned(),
        })?;
    ensure_dir_chain_no_symlinks("--db", db_parent, Some(0o700))?;

    let (migrate_report, reused_existing, import_report) = {
        let pool = open_pool_with_budget(&paths.db_path, cfg.memory_profile.budget())?;
        let _ = pool.self_check()?;
        let existing = pool.with_reader(read_privacy_migration_state)?;
        let has_extra_rules = !cfg.extra_prefixes.is_empty()
            || !cfg.extra_harnesses.is_empty()
            || !cfg.extra_forget.is_empty();

        let (mig_rep, reused) = if !cfg.from_deja && existing.policy_migrated && !has_extra_rules {
            (None, true)
        } else {
            let legacy_cfg = cfg
                .from_deja
                .then_some(paths.legacy_cfg_dir.as_deref())
                .flatten();
            let legacy_idx = cfg
                .from_deja
                .then(|| paths.legacy_idx_dir.as_deref().filter(|p| p.exists()))
                .flatten();
            let rep = execute_migrate_legacy_policy(
                &pool,
                legacy_cfg,
                legacy_idx,
                &cfg.extra_prefixes,
                &cfg.extra_harnesses,
                &cfg.extra_forget,
            )?;
            (Some(rep), false)
        };

        let imp_rep = if cfg.from_deja
            || cfg.notes_file_override.is_some()
            || !paths.extra_repos.is_empty()
        {
            let exclusion = load_effective_exclusion_policy(&pool, true)?;
            let redactor = Redactor::new_default()?;
            let notes_path = match cfg.notes_file_override.as_deref() {
                Some(explicit) => Some(explicit.to_path_buf()),
                None if cfg.from_deja => paths
                    .legacy_data_dir
                    .as_ref()
                    .map(|d| d.join("notes.jsonl"))
                    .filter(|p| p.is_file()),
                None => None,
            };
            if notes_path.is_some() || !paths.extra_repos.is_empty() {
                Some(execute_import_legacy_assets(
                    &pool,
                    &exclusion,
                    &redactor,
                    notes_path.as_deref(),
                    &paths.extra_repos,
                )?)
            } else {
                Some(ImportAssetsCliReport {
                    notes_report: LegacyAssetImportReport::default(),
                    repo_memory_report: LegacyAssetImportReport::default(),
                })
            }
        } else {
            None
        };
        (mig_rep, reused, imp_rep)
    };

    let sync_report = if cfg.skip_sync {
        None
    } else {
        Some(execute_sync_options(&paths.db_path, &cfg.sync_opts)?)
    };
    Ok(SetupDbSyncOutcome {
        migrate_policy: migrate_report,
        policy_reused_existing: reused_existing,
        import_assets: import_report,
        sync: sync_report,
    })
}

fn undo_client(paths: &SetupResolvedPaths, act: &AppliedClientUndo) -> Option<&'static str> {
    match act {
        AppliedClientUndo::Full {
            client,
            remove_fresh_backup,
            restore_manifest,
        } => {
            let c_dir = resolve_client_dir_or_err(paths, *client).ok()?;
            let b_dir = paths.backup_dir_for(*client);
            let ok = execute_rollback_for_client(*client, c_dir, &b_dir).is_ok();
            if ok {
                if *remove_fresh_backup {
                    let _ = fs::remove_dir_all(&b_dir);
                } else if let Some((m_path, m_bytes, added_opt)) = restore_manifest {
                    if let Some(added) = added_opt {
                        let _ = fs::remove_file(added);
                    }
                    let _ = crate::path_guard::write_atomic_file(m_path, m_bytes, Some(0o600));
                }
                Some(client.as_str())
            } else {
                None
            }
        }
        AppliedClientUndo::ReapplySnapshot {
            client,
            client_dir,
            prior_files,
            manifest_path,
            prior_manifest,
            added_backup_file,
        } => restore_reapply_snapshot(
            client_dir,
            prior_files,
            manifest_path,
            prior_manifest,
            added_backup_file.as_deref(),
        )
        .then_some(client.as_str()),
    }
}

pub(crate) fn apply_clients_transactional(
    paths: &SetupResolvedPaths,
    targets: &[ClientKind],
    explicit_clients: bool,
    project_cwd: Option<&Path>,
    include_guidance: bool,
) -> Result<Vec<SetupClientCutoverResult>, RsvuError> {
    if targets.is_empty() {
        return Ok(Vec::new());
    }
    ensure_dir_chain_no_symlinks("--backup-root", &paths.backup_root, Some(0o700))?;
    let mut results = Vec::with_capacity(targets.len());
    let mut undo_stack: Vec<AppliedClientUndo> = Vec::new();
    let mut unique = BTreeSet::new();

    for &client in targets {
        if !unique.insert(client.as_str()) {
            continue;
        }
        match apply_one_client(
            paths,
            client,
            explicit_clients,
            project_cwd,
            include_guidance,
        ) {
            Ok((res, undo)) => {
                undo_stack.push(undo);
                results.push(res);
            }
            Err(err) => {
                let rolled: Vec<&str> = undo_stack
                    .iter()
                    .rev()
                    .filter_map(|u| undo_client(paths, u))
                    .collect();
                return Err(RsvuError::InvalidDomainValue {
                    field: "setup_cutover",
                    reason: format!(
                        "client '{}' cutover failed ({err}); auto_rolled_back={rolled:?}",
                        client.as_str()
                    ),
                });
            }
        }
    }
    Ok(results)
}

fn apply_one_client(
    paths: &SetupResolvedPaths,
    client: ClientKind,
    explicit_clients: bool,
    project_cwd: Option<&Path>,
    include_guidance: bool,
) -> Result<(SetupClientCutoverResult, AppliedClientUndo), RsvuError> {
    let client_dir = resolve_client_dir_or_err(paths, client)?;
    if explicit_clients && fs::symlink_metadata(client_dir).is_err() {
        ensure_dir_chain_no_symlinks("--client-dir", client_dir, Some(0o700))?;
    }
    ensure_existing_real_dir("--client-dir", client_dir)?;

    let backup_dir = paths.backup_dir_for(client);
    let manifest_path = backup_dir.join("manifest.sha256.json");
    let (require_live_match, undo_act, idempotent_reapply) = if fs::symlink_metadata(&manifest_path)
        .is_err()
    {
        if include_guidance {
            prevalidate_client_guidance_file(client, client_dir)?;
        }
        let _ =
            execute_backup_with_options(client, client_dir, &backup_dir, false, include_guidance)?;
        (
            true,
            AppliedClientUndo::Full {
                client,
                remove_fresh_backup: true,
                restore_manifest: None,
            },
            false,
        )
    } else {
        prepare_existing_manifest_cutover(client, client_dir, &backup_dir, include_guidance)?
    };

    let rep = match execute_apply_for_client(&CutoverApplyParams {
        client,
        client_dir,
        raw_backup_dir: &backup_dir,
        db_path: &paths.db_path,
        rt_dir: &paths.runtime_dir,
        rsvu_bin: &paths.rsvu_bin,
        project_cwd: project_cwd.map(Path::to_path_buf),
        discovery_home: paths.explicit_home_dir.clone(),
        source_overrides: paths.source_overrides.clone(),
        legacy_cfg: paths.legacy_cfg_dir.as_deref(),
        legacy_data: paths.legacy_data_dir.as_deref(),
        legacy_idx_roots: &paths.legacy_idx_roots,
        require_live_match_manifest: require_live_match,
        include_guidance,
    }) {
        Ok(r) => r,
        Err(err) => {
            let _ = undo_client(paths, &undo_act);
            return Err(err);
        }
    };

    Ok((
        SetupClientCutoverResult {
            client: client.as_str(),
            client_dir: client_dir.to_string_lossy().into_owned(),
            backup_dir: backup_dir.to_string_lossy().into_owned(),
            manifest_sha256: Some(rep.backup_manifest_sha256),
            files_written: rep.files_written,
            files_removed: rep.files_removed,
            guidance_file: client.guidance_relative_file(),
            guidance_active: rep.audit.rsvu_guidance_active,
            idempotent_reapply,
            single_hook_verified: true,
        },
        undo_act,
    ))
}

pub(crate) fn resolve_client_dir_or_err(
    paths: &SetupResolvedPaths,
    client: ClientKind,
) -> Result<&Path, RsvuError> {
    paths
        .client_dir(client)
        .ok_or_else(|| RsvuError::InvalidDomainValue {
            field: "--client-dir",
            reason: format!(
                "cannot resolve config directory for client '{}' without HOME or override flag",
                client.as_str()
            ),
        })
}
