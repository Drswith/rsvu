//! CLI handlers for `check-isolation`, `inventory-legacy`, `migrate-legacy-policy`,
//! and `import-legacy-assets` (`DRS-208`).

use serde::Serialize;
use std::collections::BTreeSet;
use std::env;
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use rsvu_core::{RsvuError, sha256_parts};
use rsvu_experience::{
    LegacyAssetImportReport, import_legacy_notes_jsonl, import_legacy_repo_memory_jsonl,
    migrate_legacy_privacy_and_purge,
};
use rsvu_ingest::{
    ExclusionPolicy, Redactor, collect_legacy_privacy_bundle, inventory_legacy_clone,
    load_effective_exclusion_policy,
};
use rsvu_ipc::RuntimePaths;
use rsvu_storage::{
    ExclusionRuleKind, ForgottenSessionRecord, PersistedExclusionRule, StoragePool,
};

use crate::path_guard::resolve_path_strict;
use crate::query_cmds::{
    has_flag, is_boolean_flag, open_pool_with_budget, parse_memory_profile_flag, parse_path_flag,
    write_json_stdout,
};

#[derive(Debug, Serialize)]
pub(crate) struct IsolationConflict {
    target_role: String,
    target_path: String,
    legacy_role: String,
    legacy_path: String,
}

#[derive(Debug, Serialize)]
pub(crate) struct IsolationReport {
    pub isolated: bool,
    pub targets: Vec<(String, String)>,
    pub legacy_roots: Vec<(String, String)>,
    pub conflicts: Vec<IsolationConflict>,
}

#[derive(Debug, Serialize)]
pub(crate) struct MigratePolicyReport {
    pub policy_migrated: bool,
    pub migrated_at: i64,
    pub legacy_config_sha256: String,
    pub rules_persisted: usize,
    pub tombstones_persisted: usize,
    pub purged_existing_messages: usize,
    pub exclude_projects: Vec<String>,
    pub exclude_harnesses: Vec<String>,
}

#[derive(Debug, Serialize)]
pub(crate) struct ImportAssetsCliReport {
    pub notes_report: LegacyAssetImportReport,
    pub repo_memory_report: LegacyAssetImportReport,
}

pub(crate) fn run_check_isolation(flags: &[OsString]) -> Result<(), RsvuError> {
    let raw_db = parse_path_flag(flags, "--db").ok_or_else(|| RsvuError::InvalidDomainValue {
        field: "--db",
        reason: "missing required --db <PATH> argument".to_owned(),
    })?;
    let report = collect_isolation_report(
        &raw_db,
        parse_path_flag(flags, "--runtime-dir").as_deref(),
        parse_path_flag(flags, "--legacy-config-dir").as_deref(),
        parse_path_flag(flags, "--legacy-data-dir").as_deref(),
        parse_path_flag(flags, "--legacy-index-dir").as_deref(),
    )?;
    write_json_stdout(&report)?;
    if !report.isolated {
        return Err(RsvuError::InvalidDomainValue {
            field: "isolation",
            reason: "target rsvu directory overlaps legacy deja storage".to_owned(),
        });
    }
    Ok(())
}

pub(crate) fn collect_isolation_report(
    raw_db: &Path,
    rt_override: Option<&Path>,
    legacy_cfg: Option<&Path>,
    legacy_data: Option<&Path>,
    legacy_idx: Option<&Path>,
) -> Result<IsolationReport, RsvuError> {
    let idx_roots: Vec<PathBuf> = legacy_idx.into_iter().map(Path::to_path_buf).collect();
    collect_isolation_report_with_extras(
        raw_db,
        rt_override,
        legacy_cfg,
        legacy_data,
        &idx_roots,
        &[],
    )
}

pub(crate) fn collect_isolation_report_with_extras(
    raw_db: &Path,
    rt_override: Option<&Path>,
    legacy_cfg: Option<&Path>,
    legacy_data: Option<&Path>,
    legacy_idx_roots: &[PathBuf],
    extra_targets: &[(&str, &Path)],
) -> Result<IsolationReport, RsvuError> {
    let db_resolved = resolve_path_strict("--db", raw_db)?;
    let db_dir = db_resolved
        .parent()
        .map(Path::to_path_buf)
        .unwrap_or_else(|| db_resolved.clone());

    let runtime_paths = RuntimePaths::resolve(rt_override)?;
    let rt_resolved = resolve_path_strict("--runtime-dir", &runtime_paths.runtime_dir)?;

    let mut targets = vec![
        ("rsvu_db".to_owned(), db_resolved),
        ("rsvu_db_dir".to_owned(), db_dir),
        ("rsvu_runtime_dir".to_owned(), rt_resolved),
    ];
    for (role, raw_path) in extra_targets {
        let resolved = resolve_path_strict("--backup-root", raw_path)?;
        targets.push(((*role).to_owned(), resolved));
    }

    let mut legacy_candidates: Vec<(String, PathBuf)> = Vec::new();
    if let Some(p) = legacy_cfg {
        legacy_candidates.push(("legacy_config".to_owned(), p.to_path_buf()));
    } else if let Some(p) = default_legacy_config_dir() {
        legacy_candidates.push(("legacy_config".to_owned(), p));
    }
    if let Some(p) = legacy_data {
        legacy_candidates.push(("legacy_data".to_owned(), p.to_path_buf()));
    } else if let Some(p) = default_legacy_data_dir() {
        legacy_candidates.push(("legacy_data".to_owned(), p));
    }
    if !legacy_idx_roots.is_empty() {
        for (idx, p) in legacy_idx_roots.iter().enumerate() {
            legacy_candidates.push((format!("legacy_index_{idx}"), p.clone()));
        }
    } else {
        for (idx, p) in default_legacy_index_dirs().into_iter().enumerate() {
            legacy_candidates.push((format!("legacy_index_{idx}"), p));
        }
    }

    let mut legacy_resolved = Vec::new();
    for (role, raw) in legacy_candidates {
        let canon = resolve_path_strict("legacy_dir", &raw)?;
        legacy_resolved.push((role, canon));
    }

    let mut conflicts = Vec::new();
    for (t_role, t_path) in &targets {
        for (l_role, l_path) in &legacy_resolved {
            if t_path == l_path || t_path.starts_with(l_path) || l_path.starts_with(t_path) {
                conflicts.push(IsolationConflict {
                    target_role: t_role.clone(),
                    target_path: t_path.to_string_lossy().into_owned(),
                    legacy_role: l_role.clone(),
                    legacy_path: l_path.to_string_lossy().into_owned(),
                });
            }
        }
    }

    Ok(IsolationReport {
        isolated: conflicts.is_empty(),
        targets: targets
            .drain(..)
            .map(|(r, p)| (r, p.to_string_lossy().into_owned()))
            .collect(),
        legacy_roots: legacy_resolved
            .into_iter()
            .map(|(r, p)| (r, p.to_string_lossy().into_owned()))
            .collect(),
        conflicts,
    })
}

pub(crate) fn run_inventory_legacy(flags: &[OsString]) -> Result<(), RsvuError> {
    let raw_cfg = parse_path_flag(flags, "--legacy-config-dir");
    let raw_data = parse_path_flag(flags, "--legacy-data-dir");
    let raw_idx = parse_path_flag(flags, "--legacy-index-dir");
    let use_defaults = raw_cfg.is_none() && raw_data.is_none() && raw_idx.is_none();
    let cfg_dir = if use_defaults {
        default_legacy_config_dir()
    } else {
        raw_cfg
    };
    let data_dir = if use_defaults {
        default_legacy_data_dir()
    } else {
        raw_data
    };
    let idx_dir = if use_defaults {
        default_legacy_index_dirs().into_iter().find(|p| p.exists())
    } else {
        raw_idx
    };
    let repos = parse_repeated_path_flags(flags, "--repo");
    let report = inventory_legacy_clone(
        cfg_dir.as_deref(),
        data_dir.as_deref(),
        idx_dir.as_deref(),
        &repos,
        now_unix_secs(),
    )?;
    write_json_stdout(&report)
}

pub(crate) fn run_migrate_legacy_policy(
    db_path: &Path,
    flags: &[OsString],
) -> Result<(), RsvuError> {
    let profile = parse_memory_profile_flag(flags)?;
    let pool = open_pool_with_budget(db_path, profile.budget())?;
    let raw_cfg = parse_path_flag(flags, "--legacy-config-dir");
    let raw_idx = parse_path_flag(flags, "--legacy-index-dir");
    let use_defaults = raw_cfg.is_none() && raw_idx.is_none();
    let cfg_dir = if use_defaults {
        default_legacy_config_dir()
    } else {
        raw_cfg
    };
    let idx_dir = if use_defaults {
        default_legacy_index_dirs().into_iter().find(|p| p.exists())
    } else {
        raw_idx
    };
    let extra_prefixes = parse_repeated_path_flags(flags, "--extra-exclude-prefix");
    let extra_harnesses = parse_repeated_str_flags(flags, "--extra-exclude-harness");
    let extra_forget = parse_repeated_str_flags(flags, "--extra-forget");
    let rep = execute_migrate_legacy_policy(
        &pool,
        cfg_dir.as_deref(),
        idx_dir.as_deref(),
        &extra_prefixes,
        &extra_harnesses,
        &extra_forget,
    )?;
    write_json_stdout(&rep)
}

pub(crate) fn execute_migrate_legacy_policy(
    pool: &StoragePool,
    cfg_dir: Option<&Path>,
    idx_dir: Option<&Path>,
    extra_prefixes: &[PathBuf],
    extra_harnesses: &[String],
    extra_forget: &[String],
) -> Result<MigratePolicyReport, RsvuError> {
    let now_unix = now_unix_secs();
    let (mut bundle, cfg_summary) = collect_legacy_privacy_bundle(cfg_dir, idx_dir, now_unix)?;

    for (idx, p) in extra_prefixes.iter().enumerate() {
        let pat = p.to_string_lossy().into_owned();
        if !pat.trim().is_empty() {
            bundle.exclusion_rules.push(PersistedExclusionRule {
                rule_id: format!("cli-extra-prefix-{idx}"),
                rule_kind: ExclusionRuleKind::Prefix,
                pattern: pat,
                origin: "cli_extra".to_owned(),
                created_at: now_unix,
            });
        }
    }
    for (idx, h) in extra_harnesses.iter().enumerate() {
        let pat = h.trim().to_ascii_lowercase();
        if !pat.is_empty() {
            bundle.exclusion_rules.push(PersistedExclusionRule {
                rule_id: format!("cli-extra-harness-{idx}"),
                rule_kind: ExclusionRuleKind::Harness,
                pattern: pat,
                origin: "cli_extra".to_owned(),
                created_at: now_unix,
            });
        }
    }
    for spec in extra_forget {
        let (host, sid) = match spec.split_once(':') {
            Some((h, s)) if !h.trim().is_empty() && !s.trim().is_empty() => {
                (h.trim().to_ascii_lowercase(), s.trim().to_owned())
            }
            _ => ("*".to_owned(), spec.trim().to_owned()),
        };
        if !sid.is_empty() {
            bundle.tombstones.push(ForgottenSessionRecord {
                host,
                session_id: sid,
                source_hint: "cli_extra".to_owned(),
                origin: "cli_extra".to_owned(),
                forgotten_at: now_unix,
            });
        }
    }

    let final_sha = compute_rules_sha(
        &bundle.legacy_config_sha256,
        &bundle.exclusion_rules,
        &bundle.tombstones,
    );
    let (state, purged) = migrate_legacy_privacy_and_purge(
        pool,
        &bundle.exclusion_rules,
        &bundle.tombstones,
        &final_sha,
        now_unix,
    )?;

    Ok(MigratePolicyReport {
        policy_migrated: state.policy_migrated,
        migrated_at: state.migrated_at,
        legacy_config_sha256: state.legacy_config_sha256,
        rules_persisted: state.exclusions_imported,
        tombstones_persisted: state.tombstones_imported,
        purged_existing_messages: purged,
        exclude_projects: cfg_summary.exclude_projects,
        exclude_harnesses: cfg_summary.exclude_harnesses,
    })
}

pub(crate) fn run_import_legacy_assets(
    db_path: &Path,
    flags: &[OsString],
) -> Result<(), RsvuError> {
    let profile = parse_memory_profile_flag(flags)?;
    let pool = open_pool_with_budget(db_path, profile.budget())?;
    let require_migrated = has_flag(flags, "--require-migrated-policy");
    let exclusion = load_effective_exclusion_policy(&pool, require_migrated)?;
    let redactor = Redactor::new_default()?;

    let notes_path = parse_path_flag(flags, "--notes-file")
        .or_else(|| parse_path_flag(flags, "--legacy-data-dir").map(|dir| dir.join("notes.jsonl")));
    let repos = parse_repeated_path_flags(flags, "--repo");
    let rep =
        execute_import_legacy_assets(&pool, &exclusion, &redactor, notes_path.as_deref(), &repos)?;
    write_json_stdout(&rep)
}

pub(crate) fn execute_import_legacy_assets(
    pool: &StoragePool,
    exclusion: &ExclusionPolicy,
    redactor: &Redactor,
    notes_path: Option<&Path>,
    repos: &[PathBuf],
) -> Result<ImportAssetsCliReport, RsvuError> {
    let now_unix = now_unix_secs();
    let notes_report = match notes_path {
        Some(p) => import_legacy_notes_jsonl(pool, p, exclusion, redactor, now_unix)?,
        None => LegacyAssetImportReport::default(),
    };

    let repo_memory_report = if repos.is_empty() {
        LegacyAssetImportReport::default()
    } else {
        import_legacy_repo_memory_jsonl(pool, repos, exclusion, redactor, now_unix)?
    };

    Ok(ImportAssetsCliReport {
        notes_report,
        repo_memory_report,
    })
}

pub(crate) fn parse_repeated_path_flags(args: &[OsString], target: &str) -> Vec<PathBuf> {
    parse_repeated_os_flags(args, target)
        .into_iter()
        .map(PathBuf::from)
        .collect()
}

pub(crate) fn parse_repeated_str_flags(args: &[OsString], target: &str) -> Vec<String> {
    parse_repeated_os_flags(args, target)
        .into_iter()
        .filter_map(|v| v.to_str().map(str::to_owned))
        .collect()
}

fn parse_repeated_os_flags(args: &[OsString], target: &str) -> Vec<OsString> {
    let mut out = Vec::new();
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
            if tok == target
                && let Some(val) = args.get(i + 1)
            {
                out.push(val.clone());
            }
            i += 2;
        } else {
            i += 1;
        }
    }
    out
}

pub(crate) fn default_legacy_config_dir() -> Option<PathBuf> {
    if let Some(xdg) = env::var_os("XDG_CONFIG_HOME").filter(|v| !v.is_empty()) {
        return Some(PathBuf::from(xdg).join("deja"));
    }
    env::var_os("HOME").map(|h| PathBuf::from(h).join(".config").join("deja"))
}

pub(crate) fn default_legacy_data_dir() -> Option<PathBuf> {
    if let Some(xdg) = env::var_os("XDG_DATA_HOME").filter(|v| !v.is_empty()) {
        return Some(PathBuf::from(xdg).join("deja"));
    }
    env::var_os("HOME").map(|h| PathBuf::from(h).join(".local").join("share").join("deja"))
}

pub(crate) fn default_legacy_index_dirs() -> Vec<PathBuf> {
    let mut seen = BTreeSet::new();
    let mut out = Vec::new();
    if let Some(xdg) = env::var_os("XDG_CACHE_HOME").filter(|v| !v.is_empty()) {
        let p = PathBuf::from(xdg).join("deja");
        if seen.insert(p.clone()) {
            out.push(p);
        }
    }
    if let Some(home) = env::var_os("HOME") {
        let h = PathBuf::from(home);
        for sub in ["deja", "deja-vu"] {
            let p = h.join(".cache").join(sub);
            if seen.insert(p.clone()) {
                out.push(p);
            }
        }
    }
    out
}

fn compute_rules_sha(
    base: &str,
    rules: &[PersistedExclusionRule],
    tombstones: &[ForgottenSessionRecord],
) -> String {
    let mut parts: Vec<&[u8]> = Vec::with_capacity(1 + rules.len() * 2 + tombstones.len() * 2);
    parts.push(base.as_bytes());
    for r in rules {
        parts.push(r.rule_id.as_bytes());
        parts.push(r.pattern.as_bytes());
    }
    for t in tombstones {
        parts.push(t.host.as_bytes());
        parts.push(t.session_id.as_bytes());
    }
    sha256_parts(&parts)
}

fn now_unix_secs() -> i64 {
    i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_secs()),
    )
    .unwrap_or(0)
}
