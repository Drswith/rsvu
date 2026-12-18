//! System diagnostics and health checks (`rsvu doctor`, `DRS-216`).
//!
//! Strictly content-free and credential-free: never prints session bodies, rule patterns, or secrets.

use serde::Serialize;
use std::ffi::OsString;

use rsvu_core::RsvuError;
use rsvu_ingest::discover_host_sources;
use rsvu_storage::{
    MemoryBudgetProfile, open_readonly_query_connection, read_privacy_migration_state,
};

use crate::cli_context::write_text_stdout;
use crate::doctor_probes::{
    ClientHookDiagnostic, DaemonDiagnostic, SqliteGuardDiagnostic, inspect_daemon_health,
    inspect_single_client_health, inspect_sqlite_guard,
};
use crate::legacy_cmds::collect_isolation_report_with_extras;
use crate::query_cmds::{has_flag, parse_memory_profile_flag, write_json_stdout};
use crate::setup_paths::{SetupResolvedPaths, resolve_setup_paths};

#[derive(Debug, Serialize)]
pub(crate) struct DoctorReport {
    pub overall_ok: bool,
    pub critical_issues: Vec<String>,
    pub warnings: Vec<String>,
    pub db_path: String,
    pub runtime_dir: String,
    pub socket_path: String,
    pub host_sources: HostSourcesDiagnostic,
    pub storage_isolation: IsolationDiagnostic,
    pub privacy_migration: PrivacyMigrationDiagnostic,
    pub daemon: DaemonDiagnostic,
    pub clients: Vec<ClientHookDiagnostic>,
    pub sqlite_guard: SqliteGuardDiagnostic,
}

#[derive(Debug, Serialize)]
pub(crate) struct HostSourcesDiagnostic {
    pub codex_dirs: usize,
    pub claude_dirs: usize,
    pub cursor_dbs: usize,
    pub cursor_transcript_dirs: usize,
    pub opencode_dbs: usize,
    pub total_sources: usize,
    pub skipped_symlinks: usize,
}

#[derive(Debug, Serialize)]
pub(crate) struct IsolationDiagnostic {
    pub db_exists: bool,
    pub isolated: bool,
    pub conflict_count: usize,
}

#[derive(Debug, Serialize)]
pub(crate) struct PrivacyMigrationDiagnostic {
    pub db_exists: bool,
    pub policy_migrated: bool,
    pub exclusions_imported: usize,
    pub tombstones_imported: usize,
    pub migrated_at: i64,
}

pub(crate) fn run_doctor(flags: &[OsString]) -> Result<(), RsvuError> {
    if crate::cli_help::has_help_flag(flags) {
        return crate::cli_help::write_doctor_help();
    }
    let paths = resolve_setup_paths(flags, false)?;
    let profile = parse_memory_profile_flag(flags)?;
    let require_daemon = has_flag(flags, "--require-daemon");
    let strict = has_flag(flags, "--strict");
    let verify_nomem = has_flag(flags, "--verify-nomem-guard");
    let json_mode = has_flag(flags, "--json");

    let report = collect_doctor_report(&paths, profile, require_daemon, verify_nomem)?;
    if json_mode {
        write_json_stdout(&report)?;
    } else {
        write_text_stdout(&format_doctor_human(&report))?;
    }

    if !report.critical_issues.is_empty() || (strict && !report.warnings.is_empty()) {
        let reason = report
            .critical_issues
            .first()
            .or_else(|| report.warnings.first())
            .cloned()
            .unwrap_or_else(|| "doctor checks reported health failures".to_owned());
        return Err(RsvuError::SelfCheckFailed(reason));
    }
    Ok(())
}

pub(crate) fn collect_doctor_report(
    paths: &SetupResolvedPaths,
    profile: MemoryBudgetProfile,
    require_daemon: bool,
    verify_nomem: bool,
) -> Result<DoctorReport, RsvuError> {
    let mut critical_issues = Vec::new();
    let mut warnings = Vec::new();

    // 1. Host history sources availability.
    let discovered = discover_host_sources(&paths.discovery_roots, None);
    let total_sources = discovered.codex_dirs.len()
        + discovered.claude_dirs.len()
        + discovered.cursor_dbs.len()
        + discovered.cursor_transcript_dirs.len()
        + discovered.opencode_dbs.len();
    if discovered.skipped_symlinks > 0 {
        warnings.push(format!(
            "skipped {} symlinked host source entries during discovery",
            discovered.skipped_symlinks
        ));
    }
    if total_sources == 0 {
        warnings.push("no upstream host session sources discovered under target roots".to_owned());
    }
    let host_sources = HostSourcesDiagnostic {
        codex_dirs: discovered.codex_dirs.len(),
        claude_dirs: discovered.claude_dirs.len(),
        cursor_dbs: discovered.cursor_dbs.len(),
        cursor_transcript_dirs: discovered.cursor_transcript_dirs.len(),
        opencode_dbs: discovered.opencode_dbs.len(),
        total_sources,
        skipped_symlinks: discovered.skipped_symlinks,
    };

    // 2. Physical storage isolation check against legacy deja directories.
    let mut iso_extras: Vec<(&str, &std::path::Path)> =
        vec![("rsvu_backup_root", paths.backup_root.as_path())];
    for (client, dir) in &paths.client_dirs {
        iso_extras.push((client.isolation_role(), dir.as_path()));
    }
    let iso = collect_isolation_report_with_extras(
        &paths.db_path,
        Some(&paths.runtime_dir),
        paths.legacy_cfg_dir.as_deref(),
        paths.legacy_data_dir.as_deref(),
        &paths.legacy_idx_roots,
        &iso_extras,
    )?;
    if !iso.isolated {
        critical_issues.push(format!(
            "storage isolation violation: {} overlap(s) with legacy deja directories",
            iso.conflicts.len()
        ));
    }
    let db_exists = paths.db_path.is_file();
    let storage_isolation = IsolationDiagnostic {
        db_exists,
        isolated: iso.isolated,
        conflict_count: iso.conflicts.len(),
    };

    // 3. Privacy migration lock state & DB WAL mode.
    let mut journal_mode = None;
    let privacy_migration = if db_exists {
        match open_readonly_query_connection(&paths.db_path, 4096, 500) {
            Ok(conn) => {
                journal_mode = conn
                    .query_row("PRAGMA journal_mode", [], |r| r.get::<_, String>(0))
                    .ok();
                if journal_mode.as_deref() != Some("wal") {
                    warnings.push(format!(
                        "expected SQLite WAL journal_mode, found {:?}",
                        journal_mode
                    ));
                }
                match read_privacy_migration_state(&conn) {
                    Ok(st) => {
                        if !st.policy_migrated {
                            warnings.push(
                                "privacy policy is not marked migrated (`migrate-legacy-policy` pending)"
                                    .to_owned(),
                            );
                        }
                        PrivacyMigrationDiagnostic {
                            db_exists: true,
                            policy_migrated: st.policy_migrated,
                            exclusions_imported: st.exclusions_imported,
                            tombstones_imported: st.tombstones_imported,
                            migrated_at: st.migrated_at,
                        }
                    }
                    Err(e) => {
                        critical_issues
                            .push(format!("failed reading privacy migration state: {e}"));
                        PrivacyMigrationDiagnostic {
                            db_exists: true,
                            policy_migrated: false,
                            exclusions_imported: 0,
                            tombstones_imported: 0,
                            migrated_at: 0,
                        }
                    }
                }
            }
            Err(e) => {
                critical_issues.push(format!("failed opening readonly DB check: {e}"));
                PrivacyMigrationDiagnostic {
                    db_exists: true,
                    policy_migrated: false,
                    exclusions_imported: 0,
                    tombstones_imported: 0,
                    migrated_at: 0,
                }
            }
        }
    } else {
        warnings
            .push("rsvu database does not exist yet (run `rsvu setup` or `init-db`)".to_owned());
        PrivacyMigrationDiagnostic {
            db_exists: false,
            policy_migrated: false,
            exclusions_imported: 0,
            tombstones_imported: 0,
            migrated_at: 0,
        }
    };

    // 4. Daemon connectivity & kernel footprint check.
    let daemon = inspect_daemon_health(
        &paths.socket_path,
        &paths.db_path,
        require_daemon,
        &mut critical_issues,
        &mut warnings,
    );

    // 5. Four-client single-hook exclusivity check.
    let mut clients = Vec::with_capacity(paths.client_dirs.len());
    for (client, dir) in &paths.client_dirs {
        clients.push(inspect_single_client_health(
            *client,
            dir,
            &mut critical_issues,
            &mut warnings,
        ));
    }

    // 6. SQLite hard heap limit guard & compile flags.
    let sqlite_guard =
        inspect_sqlite_guard(profile, journal_mode, verify_nomem, &mut critical_issues)?;

    Ok(DoctorReport {
        overall_ok: critical_issues.is_empty(),
        critical_issues,
        warnings,
        db_path: paths.db_path.to_string_lossy().into_owned(),
        runtime_dir: paths.runtime_dir.to_string_lossy().into_owned(),
        socket_path: paths.socket_path.to_string_lossy().into_owned(),
        host_sources,
        storage_isolation,
        privacy_migration,
        daemon,
        clients,
        sqlite_guard,
    })
}

fn format_doctor_human(r: &DoctorReport) -> String {
    let mut out = String::new();
    out.push_str(&format!(
        "rsvu doctor: status={}\n",
        if r.overall_ok { "OK" } else { "FAILED" }
    ));
    out.push_str(&format!(
        "  [1/6] hosts: codex={} claude={} cursor_db={} cursor_dirs={} opencode_db={} (total={})\n",
        r.host_sources.codex_dirs,
        r.host_sources.claude_dirs,
        r.host_sources.cursor_dbs,
        r.host_sources.cursor_transcript_dirs,
        r.host_sources.opencode_dbs,
        r.host_sources.total_sources
    ));
    out.push_str(&format!(
        "  [2/6] isolation: isolated={} conflicts={} db_exists={}\n",
        r.storage_isolation.isolated,
        r.storage_isolation.conflict_count,
        r.storage_isolation.db_exists
    ));
    out.push_str(&format!(
        "  [3/6] privacy_migration: policy_migrated={} rules={} tombstones={}\n",
        r.privacy_migration.policy_migrated,
        r.privacy_migration.exclusions_imported,
        r.privacy_migration.tombstones_imported
    ));
    out.push_str(&format!(
        "  [4/6] daemon: status={} pid={:?} footprint_bytes={:?} rss_bytes={:?}\n",
        r.daemon.status, r.daemon.server_pid, r.daemon.physical_footprint_bytes, r.daemon.rss_bytes
    ));
    out.push_str("  [5/6] clients:\n");
    for c in &r.clients {
        let guidance_tag = match c.audit.as_ref().map(|a| a.rsvu_guidance_active) {
            Some(true) => " (guidance=active)",
            Some(false) if c.status == "rsvu_only" => " (guidance=absent)",
            _ => "",
        };
        out.push_str(&format!(
            "        - {}: {}{guidance_tag}\n",
            c.client, c.status
        ));
    }
    out.push_str(&format!(
        "  [6/6] sqlite_guard: profile={} fts5={} mem_mgmt={} hard_heap_limit64={} B\n",
        r.sqlite_guard.memory_profile,
        r.sqlite_guard.fts5_enabled,
        r.sqlite_guard.memory_management_enabled,
        r.sqlite_guard.heap.hard_limit_bytes
    ));
    for issue in &r.critical_issues {
        out.push_str(&format!("  CRITICAL: {issue}\n"));
    }
    for warn in &r.warnings {
        out.push_str(&format!("  WARN: {warn}\n"));
    }
    out
}
