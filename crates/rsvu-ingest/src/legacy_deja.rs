//! Pure safe offline read-only parser and inventory builder for legacy `déjà vu` clones (`DRS-208`).

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

use rsvu_core::RsvuError;
use rsvu_storage::{ExclusionRuleKind, ForgottenSessionRecord, PersistedExclusionRule};

pub use crate::legacy_sessions_bin::{LegacySessionMetaSummary, parse_legacy_sessions_bin};

const DEFAULT_DEJA_IGNORE: &str = "*/.claude/jobs/*";

/// Subset of legacy `~/.config/deja/config.toml` relevant to exclusions and asset paths.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct LegacyConfigSummary {
    /// Configured `index.dir` / `dir` if explicitly set.
    pub index_dir: Option<String>,
    /// Configured `index.policy_file` / `policy_file` if explicitly set.
    pub policy_file: Option<String>,
    /// Configured `index.notes_file` / `notes_file` if explicitly set.
    pub notes_file: Option<String>,
    /// Excluded project names/patterns (`exclude_projects`).
    pub exclude_projects: Vec<String>,
    /// Excluded harness identifiers (`exclude_harnesses`).
    pub exclude_harnesses: Vec<String>,
}

/// Extracted privacy rules and tombstones ready for migration into `rsvu` SQLite (`DRS-208`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LegacyPrivacyBundle {
    /// Persisted exclusion rules converted from `config.toml` + `policy.json`.
    pub exclusion_rules: Vec<PersistedExclusionRule>,
    /// Deduplicated forgotten tombstones merged from `~/.config/deja/tombstones` and index mirror.
    pub tombstones: Vec<ForgottenSessionRecord>,
    /// Deterministic SHA-256 hex digest over normalized migrated policy inputs.
    pub legacy_config_sha256: String,
}

/// Strictly redacted inventory report of legacy `déjà vu` exclusive assets (`DRS-208`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LegacyInventoryReport {
    /// Total sessions cataloged in legacy `sessions.bin` (0 if absent).
    pub total_indexed_sessions: usize,
    /// Sessions whose underlying raw log/DB source file no longer exists on disk (log-less orphans).
    pub orphan_sessions_total: usize,
    /// Orphan session counts broken down by harness (`codex`, `claude`, `opencode`, etc.).
    pub orphan_sessions_by_harness: BTreeMap<String, usize>,
    /// Sessions whose raw source still exists and can be re-ingested directly.
    pub recoverable_sessions_total: usize,
    /// User manual/promoted notes parsed from `notes.jsonl` (never outputs raw text).
    pub personal_notes_count: usize,
    /// Repository-scoped explicit `.deja/memory.jsonl` files discovered under scanned repo roots.
    pub repo_memory_files_count: usize,
    /// Total explicit entries across discovered `.deja/memory.jsonl` files.
    pub repo_memory_entries_count: usize,
    /// Total repository `.deja/notes.jsonl` notes discovered under scanned repo roots.
    pub repo_notes_entries_count: usize,
    /// Migrated exclusion rule count (patterns from `config.toml` + `policy.json`).
    pub exclusion_rules_count: usize,
    /// Migrated deduplicated forgotten tombstone count.
    pub forgotten_tombstones_count: usize,
    /// Non-sensitive parsed config summary (`exclude_projects` & `exclude_harnesses`).
    pub config_summary: LegacyConfigSummary,
    /// Deterministic SHA-256 of legacy policy inputs.
    pub legacy_policy_sha256: String,
    /// Recommended disposition per exclusive asset class.
    pub disposition_plan: BTreeMap<String, String>,
}

/// Parses `[index]` / top-level `config.toml` settings from legacy `deja` without mutating files.
#[must_use]
pub fn parse_legacy_config_toml(raw: &str) -> LegacyConfigSummary {
    let mut out = LegacyConfigSummary::default();
    let mut section = String::new();
    let lines: Vec<&str> = raw.lines().collect();
    let mut idx = 0_usize;

    while idx < lines.len() {
        let line = strip_toml_comment(lines[idx]).trim();
        idx += 1;
        if line.is_empty() {
            continue;
        }
        if line.starts_with('[') && line.ends_with(']') {
            section = line[1..line.len() - 1].trim().to_ascii_lowercase();
            continue;
        }
        let Some((k_raw, v_start)) = line.split_once('=') else {
            continue;
        };
        let key = k_raw.trim().to_ascii_lowercase();
        let allow_section = section.is_empty() || section == "index" || section == "hooks";
        if !allow_section {
            continue;
        }

        let mut val_buf = v_start.trim().to_owned();
        if val_buf.starts_with('[') && !val_buf.contains(']') {
            while idx < lines.len() {
                let next = strip_toml_comment(lines[idx]).trim();
                idx += 1;
                val_buf.push(' ');
                val_buf.push_str(next);
                if next.contains(']') {
                    break;
                }
            }
        }

        match (section.as_str(), key.as_str()) {
            ("" | "index", "dir") => out.index_dir = unquote_toml_str(&val_buf),
            ("" | "index", "policy_file") => out.policy_file = unquote_toml_str(&val_buf),
            ("" | "index", "notes_file") => out.notes_file = unquote_toml_str(&val_buf),
            ("" | "index", "exclude_projects") => out.exclude_projects = parse_toml_array(&val_buf),
            ("" | "index", "exclude_harnesses") => {
                out.exclude_harnesses = parse_toml_array(&val_buf);
            }
            _ => {}
        }
    }
    out
}

/// Parses `ignore` glob patterns from legacy `policy.json` (returns default `["*/.claude/jobs/*"]` when empty/absent).
pub fn parse_legacy_policy_json(raw: Option<&str>) -> Result<Vec<String>, RsvuError> {
    let Some(content) = raw.filter(|s| !s.trim().is_empty()) else {
        return Ok(vec![DEFAULT_DEJA_IGNORE.to_owned()]);
    };
    let v: serde_json::Value = serde_json::from_str(content).map_err(|e| RsvuError::Storage {
        category: "legacy_policy_json",
        detail: format!("invalid legacy policy.json: {e}"),
    })?;
    let mut ignores: Vec<String> = v
        .get("ignore")
        .and_then(|arr| arr.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|x| x.as_str().map(str::trim))
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default();
    if ignores.is_empty() {
        ignores.push(DEFAULT_DEJA_IGNORE.to_owned());
    }
    Ok(ignores)
}

/// Parses `tombstones` lines (`harness:session_id` or bare `session_id` -> `host = "*"`).
#[must_use]
pub fn parse_legacy_tombstones(raw: &str, now_unix: i64) -> Vec<ForgottenSessionRecord> {
    let mut dedup: BTreeSet<(String, String)> = BTreeSet::new();
    for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let (host, sid) = match trimmed.split_once(':') {
            Some((h, s)) if !h.trim().is_empty() && !s.trim().is_empty() => {
                (h.trim().to_ascii_lowercase(), s.trim().to_owned())
            }
            _ => ("*".to_owned(), trimmed.to_owned()),
        };
        dedup.insert((host, sid));
    }
    dedup
        .into_iter()
        .map(|(host, session_id)| ForgottenSessionRecord {
            host,
            session_id,
            source_hint: "legacy_tombstones".to_owned(),
            origin: "legacy_migration".to_owned(),
            forgotten_at: now_unix,
        })
        .collect()
}

/// Extracts exclusions & merged tombstones from cloned legacy config/index directories.
pub fn collect_legacy_privacy_bundle(
    legacy_config_dir: Option<&Path>,
    legacy_index_dir: Option<&Path>,
    now_unix: i64,
) -> Result<(LegacyPrivacyBundle, LegacyConfigSummary), RsvuError> {
    let cfg_raw = legacy_config_dir
        .map(|d| d.join("config.toml"))
        .filter(|p| p.is_file())
        .map(fs::read_to_string)
        .transpose()
        .map_err(|e| RsvuError::Storage {
            category: "legacy_config_read",
            detail: e.kind().to_string(),
        })?;
    let cfg_summary = cfg_raw
        .as_deref()
        .map(parse_legacy_config_toml)
        .unwrap_or_default();

    let policy_raw = legacy_config_dir
        .map(|d| d.join("policy.json"))
        .filter(|p| p.is_file())
        .map(fs::read_to_string)
        .transpose()
        .map_err(|e| RsvuError::Storage {
            category: "legacy_policy_read",
            detail: e.kind().to_string(),
        })?;
    let ignore_globs = parse_legacy_policy_json(policy_raw.as_deref())?;

    let mut rules: Vec<PersistedExclusionRule> = Vec::new();
    for (idx, pat) in ignore_globs.into_iter().enumerate() {
        rules.push(PersistedExclusionRule {
            rule_id: format!("legacy:glob:{idx}"),
            rule_kind: ExclusionRuleKind::Glob,
            pattern: pat,
            origin: "legacy_migration".to_owned(),
            created_at: now_unix,
        });
    }
    for (idx, h) in cfg_summary.exclude_harnesses.iter().enumerate() {
        rules.push(PersistedExclusionRule {
            rule_id: format!("legacy:harness:{idx}"),
            rule_kind: ExclusionRuleKind::Harness,
            pattern: h.clone(),
            origin: "legacy_migration".to_owned(),
            created_at: now_unix,
        });
    }
    for (idx, p) in cfg_summary.exclude_projects.iter().enumerate() {
        rules.push(PersistedExclusionRule {
            rule_id: format!("legacy:project:{idx}"),
            rule_kind: ExclusionRuleKind::Project,
            pattern: p.clone(),
            origin: "legacy_migration".to_owned(),
            created_at: now_unix,
        });
    }

    let resolved_idx_dir = legacy_index_dir.map(resolve_legacy_index_bundle_dir);
    let mut merged_tombstones: BTreeMap<(String, String), ForgottenSessionRecord> = BTreeMap::new();
    for path in [
        legacy_config_dir.map(|d| d.join("tombstones")),
        resolved_idx_dir.as_deref().map(|d| d.join("tombstones")),
    ]
    .into_iter()
    .flatten()
    {
        if path.is_file() {
            let txt = fs::read_to_string(&path).map_err(|e| RsvuError::Storage {
                category: "legacy_tombstone_read",
                detail: e.kind().to_string(),
            })?;
            for rec in parse_legacy_tombstones(&txt, now_unix) {
                merged_tombstones.insert((rec.host.clone(), rec.session_id.clone()), rec);
            }
        }
    }
    let tombstones: Vec<ForgottenSessionRecord> = merged_tombstones.into_values().collect();

    let mut hasher = Sha256::new();
    for r in &rules {
        hasher.update(r.rule_id.as_bytes());
        hasher.update(b"|");
        hasher.update(r.rule_kind.as_str().as_bytes());
        hasher.update(b"|");
        hasher.update(r.pattern.as_bytes());
        hasher.update(b"\n");
    }
    for t in &tombstones {
        hasher.update(t.host.as_bytes());
        hasher.update(b":");
        hasher.update(t.session_id.as_bytes());
        hasher.update(b"\n");
    }
    let sha = crate::codex_parser::hex_digest(hasher);

    Ok((
        LegacyPrivacyBundle {
            exclusion_rules: rules,
            tombstones,
            legacy_config_sha256: sha,
        },
        cfg_summary,
    ))
}

/// Runs a pure read-only offline inventory across cloned legacy directories and optional git repo roots.
pub fn inventory_legacy_clone(
    legacy_config_dir: Option<&Path>,
    legacy_data_dir: Option<&Path>,
    legacy_index_dir: Option<&Path>,
    repo_roots: &[PathBuf],
    now_unix: i64,
) -> Result<LegacyInventoryReport, RsvuError> {
    let (bundle, cfg_summary) =
        collect_legacy_privacy_bundle(legacy_config_dir, legacy_index_dir, now_unix)?;

    let mut total_indexed = 0_usize;
    let mut orphan_total = 0_usize;
    let mut recoverable_total = 0_usize;
    let mut orphan_by_harness: BTreeMap<String, usize> = BTreeMap::new();

    if let Some(idx_dir) = legacy_index_dir {
        let bundle_dir = resolve_legacy_index_bundle_dir(idx_dir);
        let bin_path = bundle_dir.join("sessions.bin");
        if bin_path.is_file() {
            let bytes = fs::read(&bin_path).map_err(|e| RsvuError::Storage {
                category: "legacy_sessions_read",
                detail: e.kind().to_string(),
            })?;
            let metas = parse_legacy_sessions_bin(&bytes)?;
            total_indexed = metas.len();
            for m in metas {
                let raw_path = m.source_path.trim();
                let exists = !raw_path.is_empty()
                    && !raw_path.contains("://")
                    && Path::new(raw_path).exists();
                if exists {
                    recoverable_total += 1;
                } else {
                    orphan_total += 1;
                    let key = if m.harness.trim().is_empty() {
                        "unknown".to_owned()
                    } else {
                        m.harness.to_ascii_lowercase()
                    };
                    *orphan_by_harness.entry(key).or_insert(0) += 1;
                }
            }
        }
    }

    let personal_notes_count = legacy_data_dir
        .map(|d| d.join("notes.jsonl"))
        .filter(|p| p.is_file())
        .map(count_nonempty_jsonl_lines)
        .transpose()?
        .unwrap_or(0);

    let mut repo_memory_files_count = 0_usize;
    let mut repo_memory_entries_count = 0_usize;
    let mut repo_notes_entries_count = 0_usize;
    for root in repo_roots {
        let mem_file = root.join(".deja/memory.jsonl");
        if mem_file.is_file() {
            repo_memory_files_count += 1;
            repo_memory_entries_count += count_nonempty_jsonl_lines(&mem_file)?;
        }
        let r_notes = root.join(".deja/notes.jsonl");
        if r_notes.is_file() {
            repo_notes_entries_count += count_nonempty_jsonl_lines(&r_notes)?;
        }
    }

    let mut disposition_plan = BTreeMap::new();
    disposition_plan.insert(
        "orphan_logless_sessions".to_owned(),
        "retain_legacy_cow_readonly_fallback".to_owned(),
    );
    disposition_plan.insert(
        "manual_and_promoted_notes".to_owned(),
        "import_redacted_into_rsvu_with_provenance".to_owned(),
    );
    disposition_plan.insert(
        "explicit_repo_memory".to_owned(),
        "import_redacted_as_repo_confirmed_decisions".to_owned(),
    );
    disposition_plan.insert(
        "exclusions_and_tombstones".to_owned(),
        "migrate_and_lock_before_source_ingestion".to_owned(),
    );

    Ok(LegacyInventoryReport {
        total_indexed_sessions: total_indexed,
        orphan_sessions_total: orphan_total,
        orphan_sessions_by_harness: orphan_by_harness,
        recoverable_sessions_total: recoverable_total,
        personal_notes_count,
        repo_memory_files_count,
        repo_memory_entries_count,
        repo_notes_entries_count,
        exclusion_rules_count: bundle.exclusion_rules.len(),
        forgotten_tombstones_count: bundle.tombstones.len(),
        config_summary: cfg_summary,
        legacy_policy_sha256: bundle.legacy_config_sha256,
        disposition_plan,
    })
}

fn count_nonempty_jsonl_lines(path: impl AsRef<Path>) -> Result<usize, RsvuError> {
    let raw = fs::read_to_string(path).map_err(|e| RsvuError::Storage {
        category: "legacy_jsonl_read",
        detail: e.kind().to_string(),
    })?;
    Ok(raw
        .lines()
        .filter(|l| {
            let t = l.trim();
            !t.is_empty() && serde_json::from_str::<serde_json::Value>(t).is_ok()
        })
        .count())
}

fn resolve_legacy_index_bundle_dir(idx_dir: &Path) -> PathBuf {
    if idx_dir.join("sessions.bin").is_file() || idx_dir.join("tombstones").is_file() {
        return idx_dir.to_path_buf();
    }
    let mut best: Option<(u64, PathBuf)> = None;
    if let Ok(entries) = fs::read_dir(idx_dir) {
        for entry in entries.flatten() {
            let p = entry.path();
            if !p.is_dir() || !p.join("sessions.bin").is_file() {
                continue;
            }
            if let Some(name) = p.file_name().and_then(|n| n.to_str())
                && let Some(ver_str) = name
                    .strip_prefix("index-v")
                    .and_then(|s| s.strip_suffix(".db"))
                && let Ok(ver) = ver_str.parse::<u64>()
                && best.as_ref().is_none_or(|(cur, _)| ver > *cur)
            {
                best = Some((ver, p));
            }
        }
    }
    if let Some((_, best_dir)) = best {
        return best_dir;
    }
    let plain = idx_dir.join("index.db");
    if plain.join("sessions.bin").is_file() {
        return plain;
    }
    idx_dir.to_path_buf()
}

fn strip_toml_comment(line: &str) -> &str {
    let mut in_single = false;
    let mut in_double = false;
    let mut escape = false;
    for (idx, ch) in line.char_indices() {
        if escape {
            escape = false;
            continue;
        }
        if in_double && ch == '\\' {
            escape = true;
            continue;
        }
        if ch == '"' && !in_single {
            in_double = !in_double;
        } else if ch == '\'' && !in_double {
            in_single = !in_single;
        } else if ch == '#' && !in_single && !in_double {
            return &line[..idx];
        }
    }
    line
}

fn unquote_toml_str(raw: &str) -> Option<String> {
    let t = raw.trim();
    if let Some(inner) = t.strip_prefix('"').and_then(|s| s.strip_suffix('"')) {
        return Some(inner.replace("\\\"", "\"").replace("\\\\", "\\"));
    }
    if let Some(inner) = t.strip_prefix('\'').and_then(|s| s.strip_suffix('\'')) {
        return Some(inner.to_owned());
    }
    None
}

fn parse_toml_array(raw: &str) -> Vec<String> {
    let Some(start) = raw.find('[') else {
        return Vec::new();
    };
    let Some(end) = raw.rfind(']') else {
        return Vec::new();
    };
    if end <= start {
        return Vec::new();
    }
    raw[start + 1..end]
        .split(',')
        .filter_map(unquote_toml_str)
        .filter(|s| !s.trim().is_empty())
        .collect()
}
