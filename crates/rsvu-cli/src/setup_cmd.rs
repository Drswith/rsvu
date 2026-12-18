//! Interactive / scripted one-command setup, agent guidance installation, and rollback (`rsvu setup` / `rsvu install`).

use std::ffi::OsString;
use std::time::{SystemTime, UNIX_EPOCH};

use rsvu_core::RsvuError;

use crate::cutover_backup::{ensure_existing_real_dir, load_and_verify_manifest};
use crate::cutover_cmds::{CutoverRollbackReport, execute_rollback_for_client};
use crate::cutover_transform::{ClientKind, inspect_client_dir};

use crate::cli_context::write_text_stdout;
use crate::legacy_cmds::{parse_repeated_path_flags, parse_repeated_str_flags};
use crate::query_cmds::{has_flag, parse_memory_profile_flag, parse_path_flag, write_json_stdout};
use crate::setup_ops::{
    SetupReport, SetupRunConfig, apply_clients_transactional, execute_setup_db_and_sync,
    preview_clients_cutover, preview_legacy_migration, resolve_client_dir_or_err,
    run_isolation_preflight,
};
use crate::setup_paths::{
    SetupResolvedPaths, detect_clients_with_backups, detect_present_client_dirs, parse_abs_opt,
    parse_selected_clients, resolve_setup_paths,
};
use crate::sync_cmd::parse_sync_options;

pub(crate) fn run_setup_with_verb(verb: &str, flags: &[OsString]) -> Result<(), RsvuError> {
    if crate::cli_help::has_help_flag(flags) {
        return crate::cli_help::write_setup_help_for_verb(verb);
    }
    let rollback = has_flag(flags, "--rollback");
    let dry_run = has_flag(flags, "--dry-run");
    let from_deja = has_flag(flags, "--from-deja");
    let skip_sync = has_flag(flags, "--skip-sync");
    let include_guidance = !has_flag(flags, "--no-guidance");
    let json_mode = has_flag(flags, "--json");
    let memory_profile = parse_memory_profile_flag(flags)?;

    let paths = resolve_setup_paths(flags, !rollback && !dry_run)?;
    let selected_opt = parse_selected_clients(flags)?;
    let explicit_clients = selected_opt.is_some();

    if rollback {
        let targets = match selected_opt {
            Some(list) => list,
            None => {
                let found = detect_clients_with_backups(&paths.backup_root);
                if found.is_empty() {
                    let _ = run_isolation_preflight(&paths, &[])?;
                    return Err(RsvuError::NotFound {
                        resource: "cutover_backup",
                    });
                }
                found
            }
        };
        let isolation = run_isolation_preflight(&paths, &targets)?;
        let rollbacks = rollback_clients(&paths, &targets, dry_run)?;
        let report = SetupReport {
            dry_run,
            rollback: true,
            from_deja,
            guidance_enabled: include_guidance,
            db_path: paths.db_path.to_string_lossy().into_owned(),
            runtime_dir: paths.runtime_dir.to_string_lossy().into_owned(),
            backup_root: paths.backup_root.to_string_lossy().into_owned(),
            isolation,
            legacy_preview: None,
            migrate_policy: None,
            policy_reused_existing: false,
            import_assets: None,
            sync: None,
            clients: Vec::new(),
            rollbacks,
        };
        return emit_setup_report(verb, &report, json_mode);
    }

    let targets = selected_opt.unwrap_or_else(|| detect_present_client_dirs(&paths));
    let all_clients = crate::cutover_transform::ClientKind::all();
    let iso_clients = if explicit_clients {
        targets.as_slice()
    } else {
        &all_clients
    };
    let isolation = run_isolation_preflight(&paths, iso_clients)?;
    let project_cwd = parse_abs_opt(flags, "--project-cwd")?;
    let notes_file_override = parse_path_flag(flags, "--notes-file");
    let extra_prefixes = parse_repeated_path_flags(flags, "--extra-exclude-prefix");
    let extra_harnesses = parse_repeated_str_flags(flags, "--extra-exclude-harness");
    let extra_forget = parse_repeated_str_flags(flags, "--extra-forget");

    let mut sync_opts = parse_sync_options(flags)?;
    sync_opts.roots = paths.discovery_roots.clone();
    sync_opts.dry_run = dry_run;
    sync_opts.require_migrated_policy = !dry_run;
    sync_opts.memory_profile = memory_profile;

    let cfg = SetupRunConfig {
        from_deja,
        dry_run,
        skip_sync,
        include_guidance,
        json_mode,
        explicit_clients,
        memory_profile,
        project_cwd,
        notes_file_override,
        extra_prefixes,
        extra_harnesses,
        extra_forget,
        sync_opts,
    };

    if cfg.dry_run {
        let now_unix = i64::try_from(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0, |d| d.as_secs()),
        )
        .unwrap_or(0);
        let legacy_preview = if cfg.from_deja {
            Some(preview_legacy_migration(&paths, now_unix)?)
        } else {
            None
        };
        let sync_rep = if cfg.skip_sync {
            None
        } else {
            Some(crate::sync_cmd::execute_sync_options(
                &paths.db_path,
                &cfg.sync_opts,
            )?)
        };
        let clients = preview_clients_cutover(
            &paths,
            &targets,
            cfg.project_cwd.as_deref(),
            cfg.include_guidance,
        )?;
        let report = SetupReport {
            dry_run: true,
            rollback: false,
            from_deja: cfg.from_deja,
            guidance_enabled: cfg.include_guidance,
            db_path: paths.db_path.to_string_lossy().into_owned(),
            runtime_dir: paths.runtime_dir.to_string_lossy().into_owned(),
            backup_root: paths.backup_root.to_string_lossy().into_owned(),
            isolation,
            legacy_preview,
            migrate_policy: None,
            policy_reused_existing: false,
            import_assets: None,
            sync: sync_rep,
            clients,
            rollbacks: Vec::new(),
        };
        return emit_setup_report(verb, &report, cfg.json_mode);
    }

    execute_live_setup(verb, &paths, &cfg, isolation, &targets)
}

fn execute_live_setup(
    verb: &str,
    paths: &SetupResolvedPaths,
    cfg: &SetupRunConfig,
    isolation: crate::legacy_cmds::IsolationReport,
    targets: &[crate::cutover_transform::ClientKind],
) -> Result<(), RsvuError> {
    let outcome = execute_setup_db_and_sync(paths, cfg)?;
    let clients = apply_clients_transactional(
        paths,
        targets,
        cfg.explicit_clients,
        cfg.project_cwd.as_deref(),
        cfg.include_guidance,
    )?;
    let report = SetupReport {
        dry_run: false,
        rollback: false,
        from_deja: cfg.from_deja,
        guidance_enabled: cfg.include_guidance,
        db_path: paths.db_path.to_string_lossy().into_owned(),
        runtime_dir: paths.runtime_dir.to_string_lossy().into_owned(),
        backup_root: paths.backup_root.to_string_lossy().into_owned(),
        isolation,
        legacy_preview: None,
        migrate_policy: outcome.migrate_policy,
        policy_reused_existing: outcome.policy_reused_existing,
        import_assets: outcome.import_assets,
        sync: outcome.sync,
        clients,
        rollbacks: Vec::new(),
    };
    emit_setup_report(verb, &report, cfg.json_mode)
}

fn emit_setup_report(verb: &str, report: &SetupReport, json_mode: bool) -> Result<(), RsvuError> {
    if json_mode {
        return write_json_stdout(report);
    }
    let mut out = String::new();
    let mode = if report.rollback {
        "rollback"
    } else if report.dry_run {
        "dry-run"
    } else {
        "apply"
    };
    out.push_str(&format!(
        "rsvu {verb} ({mode}): isolated={} from_deja={} guidance={} db={}\n",
        report.isolation.isolated, report.from_deja, report.guidance_enabled, report.db_path
    ));
    if let Some(lp) = &report.legacy_preview {
        out.push_str(&format!(
            "  legacy preview: config={} rules={} tombstones={} personal_notes={} repo_mem={}\n",
            lp.config_found,
            lp.exclusion_rules_count,
            lp.forgotten_tombstones_count,
            lp.personal_notes_count,
            lp.repo_memory_entries_count,
        ));
    }
    if let Some(mp) = &report.migrate_policy {
        out.push_str(&format!(
            "  privacy policy: migrated={} rules={} tombstones={} purged={}\n",
            mp.policy_migrated,
            mp.rules_persisted,
            mp.tombstones_persisted,
            mp.purged_existing_messages
        ));
    } else if report.policy_reused_existing {
        out.push_str("  privacy policy: preserved existing migrated rules\n");
    }
    if let Some(syn) = &report.sync {
        out.push_str(&format!(
            "  sync: discovered={} ingested={} messages_upserted={}\n",
            syn.discovered, syn.ingested, syn.messages_upserted
        ));
    }
    for c in &report.clients {
        out.push_str(&format!(
            "  client {}: written={} removed={} guidance={} ({}) idempotent={}\n",
            c.client,
            c.files_written,
            c.files_removed,
            c.guidance_active,
            c.guidance_file,
            c.idempotent_reapply
        ));
    }
    for r in &report.rollbacks {
        out.push_str(&format!(
            "  rollback {}: restored={} removed={} sha256_ok={}\n",
            r.client, r.files_restored, r.files_removed, r.all_sha256_matched
        ));
    }
    write_text_stdout(&out)
}

fn rollback_clients(
    paths: &SetupResolvedPaths,
    targets: &[ClientKind],
    dry_run: bool,
) -> Result<Vec<CutoverRollbackReport>, RsvuError> {
    let mut reports = Vec::with_capacity(targets.len());
    for &client in targets {
        let client_dir = resolve_client_dir_or_err(paths, client)?;
        ensure_existing_real_dir("--client-dir", client_dir)?;
        let backup_dir = paths.backup_dir_for(client);
        if dry_run {
            let (manifest, _) = load_and_verify_manifest(client, client_dir, &backup_dir)?;
            let audit = inspect_client_dir(client, client_dir)?;
            reports.push(CutoverRollbackReport {
                client: client.as_str().to_owned(),
                files_restored: manifest.files.iter().filter(|f| f.existed).count(),
                files_removed: manifest.files.iter().filter(|f| !f.existed).count(),
                all_sha256_matched: true,
                audit,
            });
        } else {
            reports.push(execute_rollback_for_client(
                client,
                client_dir,
                &backup_dir,
            )?);
        }
    }
    Ok(reports)
}
