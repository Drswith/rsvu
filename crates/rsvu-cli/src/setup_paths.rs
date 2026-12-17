//! Shared path, home-sandbox isolation, and client resolution for `rsvu setup` and `rsvu doctor` (`DRS-216`).

use std::collections::BTreeSet;
use std::env;
use std::ffi::OsString;
use std::fs;
use std::path::{Path, PathBuf};

use rsvu_core::{RsvuError, sha256_parts};
use rsvu_ingest::HostDiscoveryRoots;
use rsvu_ipc::RuntimePaths;

use crate::cutover_transform::ClientKind;
use crate::legacy_cmds::{
    default_legacy_config_dir, default_legacy_data_dir, default_legacy_index_dirs,
    parse_repeated_path_flags, parse_repeated_str_flags,
};
use crate::path_guard::resolve_path_strict;
use crate::query_cmds::{parse_path_flag, parse_str_flag};

#[derive(Debug, Clone)]
pub(crate) struct SetupResolvedPaths {
    pub explicit_home_dir: Option<PathBuf>,
    pub db_path: PathBuf,
    pub runtime_dir: PathBuf,
    pub socket_path: PathBuf,
    pub backup_root: PathBuf,
    pub rsvu_bin: PathBuf,
    pub discovery_roots: HostDiscoveryRoots,
    pub source_overrides: Vec<(&'static str, PathBuf)>,
    pub legacy_cfg_dir: Option<PathBuf>,
    pub legacy_data_dir: Option<PathBuf>,
    pub legacy_idx_dir: Option<PathBuf>,
    pub legacy_idx_roots: Vec<PathBuf>,
    pub client_dirs: Vec<(ClientKind, PathBuf)>,
    pub extra_repos: Vec<PathBuf>,
}

impl SetupResolvedPaths {
    pub(crate) fn client_dir(&self, client: ClientKind) -> Option<&Path> {
        self.client_dirs
            .iter()
            .find(|(c, _)| *c == client)
            .map(|(_, p)| p.as_path())
    }

    pub(crate) fn backup_dir_for(&self, client: ClientKind) -> PathBuf {
        self.backup_root.join(client.as_str())
    }
}

pub(crate) fn resolve_setup_paths(
    flags: &[OsString],
    require_executable_bin: bool,
) -> Result<SetupResolvedPaths, RsvuError> {
    let explicit_home = parse_abs_opt(flags, "--home-dir")?;
    let effective_home = explicit_home.clone().or_else(|| {
        env::var_os("HOME")
            .filter(|v| !v.is_empty())
            .map(PathBuf::from)
    });

    let db_path = if let Some(explicit) = parse_abs_opt(flags, "--db")? {
        explicit
    } else if explicit_home.is_none()
        && let Some(env_db) = env::var_os("RSVU_DB").filter(|v| !v.is_empty())
    {
        PathBuf::from(env_db)
    } else if explicit_home.is_none()
        && let Some(xdg) = env::var_os("XDG_DATA_HOME").filter(|v| !v.is_empty())
    {
        PathBuf::from(xdg).join("rsvu/rsvu.db")
    } else if let Some(home) = effective_home.as_ref() {
        default_rsvu_db_under_home(home)
    } else {
        return Err(RsvuError::InvalidDomainValue {
            field: "--db",
            reason: "cannot resolve default rsvu DB path without HOME or --db".to_owned(),
        });
    };

    let runtime_dir = if let Some(explicit_rt) = parse_abs_opt(flags, "--runtime-dir")? {
        explicit_rt
    } else if let Some(home) = explicit_home.as_ref() {
        default_rsvu_runtime_under_home(home)
    } else {
        RuntimePaths::resolve(None)?.runtime_dir
    };

    let socket_path = if let Some(sock) = parse_abs_opt(flags, "--socket")? {
        sock
    } else {
        RuntimePaths::resolve(Some(&runtime_dir))?.socket_path
    };

    let backup_root = if let Some(explicit_bak) = parse_abs_opt(flags, "--backup-root")? {
        explicit_bak
    } else {
        let parent = db_path
            .parent()
            .map(Path::to_path_buf)
            .unwrap_or_else(|| PathBuf::from("."));
        parent.join("cutover-backups")
    };

    let rsvu_bin = match parse_abs_opt(flags, "--rsvu-bin")? {
        Some(p) => {
            if require_executable_bin && !p.is_file() {
                return Err(RsvuError::InvalidDomainValue {
                    field: "--rsvu-bin",
                    reason: "--rsvu-bin must point to an existing binary file".to_owned(),
                });
            }
            p
        }
        None => env::current_exe().map_err(|e| RsvuError::Storage {
            category: "resolve_rsvu_bin",
            detail: e.kind().to_string(),
        })?,
    };

    let mut discovery_roots = match explicit_home.as_ref() {
        Some(home) => HostDiscoveryRoots::from_home(home.clone()),
        None => HostDiscoveryRoots::from_env(),
    };
    let source_overrides = parse_source_watch_overrides(flags)?;
    for (watch_flag, path) in &source_overrides {
        match *watch_flag {
            "--watch-codex-dir" => discovery_roots.codex_dir = Some(path.clone()),
            "--watch-claude-dir" => discovery_roots.claude_dir = Some(path.clone()),
            "--watch-cursor-db" => discovery_roots.cursor_db = Some(path.clone()),
            "--watch-cursor-dir" => discovery_roots.cursor_transcript_dirs = vec![path.clone()],
            "--watch-opencode-db" => discovery_roots.opencode_db = Some(path.clone()),
            _ => {}
        }
    }

    let (legacy_cfg_dir, legacy_data_dir, legacy_idx_dir, legacy_idx_roots) = resolve_legacy_dirs(
        explicit_home.as_deref(),
        parse_abs_opt(flags, "--legacy-config-dir")?,
        parse_abs_opt(flags, "--legacy-data-dir")?,
        parse_abs_opt(flags, "--legacy-index-dir")?,
    );

    let client_dirs = resolve_client_dirs(flags, effective_home.as_deref())?;
    let extra_repos = parse_repeated_path_flags(flags, "--repo");
    for r in &extra_repos {
        if !r.is_absolute() {
            return Err(RsvuError::InvalidDomainValue {
                field: "--repo",
                reason: "--repo must be an absolute path".to_owned(),
            });
        }
    }

    Ok(SetupResolvedPaths {
        explicit_home_dir: explicit_home,
        db_path,
        runtime_dir,
        socket_path,
        backup_root,
        rsvu_bin,
        discovery_roots,
        source_overrides,
        legacy_cfg_dir,
        legacy_data_dir,
        legacy_idx_dir,
        legacy_idx_roots,
        client_dirs,
        extra_repos,
    })
}

pub(crate) fn parse_selected_clients(
    flags: &[OsString],
) -> Result<Option<Vec<ClientKind>>, RsvuError> {
    let mut selected: Vec<ClientKind> = Vec::new();
    let mut seen_flags = false;

    if let Some(csv) = parse_str_flag(flags, "--clients") {
        seen_flags = true;
        let trimmed = csv.trim();
        if trimmed.eq_ignore_ascii_case("all") {
            return Ok(Some(ClientKind::all().to_vec()));
        }
        if trimmed.is_empty() {
            return Err(RsvuError::InvalidDomainValue {
                field: "--clients",
                reason: "--clients cannot be empty".to_owned(),
            });
        }
        for part in trimmed.split(',').map(str::trim).filter(|s| !s.is_empty()) {
            let kind = ClientKind::parse(part)?;
            if !selected.contains(&kind) {
                selected.push(kind);
            }
        }
    }

    for raw in parse_repeated_str_flags(flags, "--client") {
        seen_flags = true;
        let kind = ClientKind::parse(&raw)?;
        if !selected.contains(&kind) {
            selected.push(kind);
        }
    }

    if !seen_flags {
        return Ok(None);
    }
    if selected.is_empty() {
        return Err(RsvuError::InvalidDomainValue {
            field: "--clients",
            reason: "no valid clients specified".to_owned(),
        });
    }
    Ok(Some(selected))
}

pub(crate) fn parse_source_watch_overrides(
    flags: &[OsString],
) -> Result<Vec<(&'static str, PathBuf)>, RsvuError> {
    const SOURCE_FLAG_MAP: [(&str, &str); 5] = [
        ("--codex-dir", "--watch-codex-dir"),
        ("--claude-dir", "--watch-claude-dir"),
        ("--cursor-db", "--watch-cursor-db"),
        ("--cursor-dir", "--watch-cursor-dir"),
        ("--opencode-db", "--watch-opencode-db"),
    ];
    let mut out = Vec::new();
    for (src_flag, watch_flag) in SOURCE_FLAG_MAP {
        if let Some(path) = parse_abs_opt(flags, src_flag)? {
            out.push((watch_flag, path));
        }
    }
    Ok(out)
}

pub(crate) fn default_rsvu_db_under_home(home: &Path) -> PathBuf {
    if cfg!(target_os = "macos") {
        home.join("Library/Application Support/rsvu/rsvu.db")
    } else {
        home.join(".local/share/rsvu/rsvu.db")
    }
}

pub(crate) fn default_rsvu_runtime_under_home(home: &Path) -> PathBuf {
    let fits_canonical = |cand: &Path| -> bool {
        let resolved =
            resolve_path_strict("--runtime-dir", cand).unwrap_or_else(|_| cand.to_path_buf());
        RuntimePaths::resolve(Some(&resolved)).is_ok()
    };
    let preferred = if cfg!(target_os = "macos") {
        home.join("Library/Caches/rsvu/run")
    } else {
        home.join(".cache/rsvu/run")
    };
    if fits_canonical(&preferred) {
        return preferred;
    }
    let compact = home.join(".rsvu-rt");
    if fits_canonical(&compact) {
        return compact;
    }
    let digest = sha256_parts(&[home.as_os_str().as_encoded_bytes()]);
    let base_tmp = if cfg!(target_os = "macos") && Path::new("/tmp").exists() {
        PathBuf::from("/tmp")
    } else {
        env::temp_dir()
    };
    base_tmp.join(format!("rsvu-rt-{}", &digest[..12]))
}

fn resolve_legacy_dirs(
    explicit_home: Option<&Path>,
    raw_cfg: Option<PathBuf>,
    raw_data: Option<PathBuf>,
    raw_idx: Option<PathBuf>,
) -> (
    Option<PathBuf>,
    Option<PathBuf>,
    Option<PathBuf>,
    Vec<PathBuf>,
) {
    let mut iso_roots = Vec::new();
    let mut seen = BTreeSet::new();
    let mut push_root = |p: PathBuf| {
        if seen.insert(p.clone()) {
            iso_roots.push(p);
        }
    };
    if let Some(ref explicit) = raw_idx {
        push_root(explicit.clone());
    }
    if let Some(home) = explicit_home {
        let cfg = raw_cfg.unwrap_or_else(|| home.join(".config/deja"));
        let data = raw_data.unwrap_or_else(|| home.join(".local/share/deja"));
        let candidates = [home.join(".cache/deja"), home.join(".cache/deja-vu")];
        for c in &candidates {
            push_root(c.clone());
        }
        let idx = raw_idx.unwrap_or_else(|| {
            candidates
                .iter()
                .find(|p| p.exists())
                .cloned()
                .unwrap_or_else(|| home.join(".cache/deja"))
        });
        return (Some(cfg), Some(data), Some(idx), iso_roots);
    }
    let cfg = raw_cfg.or_else(default_legacy_config_dir);
    let data = raw_data.or_else(default_legacy_data_dir);
    let candidates = default_legacy_index_dirs();
    for c in &candidates {
        push_root(c.clone());
    }
    let idx = raw_idx.or_else(|| {
        candidates
            .iter()
            .find(|p| p.exists())
            .cloned()
            .or_else(|| candidates.into_iter().next())
    });
    (cfg, data, idx, iso_roots)
}

fn resolve_client_dirs(
    flags: &[OsString],
    home: Option<&Path>,
) -> Result<Vec<(ClientKind, PathBuf)>, RsvuError> {
    let codex = parse_abs_opt(flags, "--codex-client-dir")?.or_else(|| {
        if parse_path_flag(flags, "--home-dir").is_none()
            && let Some(codex_home) = env::var_os("CODEX_HOME").filter(|v| !v.is_empty())
        {
            return Some(PathBuf::from(codex_home));
        }
        home.map(|h| h.join(".codex"))
    });
    let cursor =
        parse_abs_opt(flags, "--cursor-client-dir")?.or_else(|| home.map(|h| h.join(".cursor")));
    let claude =
        parse_abs_opt(flags, "--claude-client-dir")?.or_else(|| home.map(|h| h.join(".claude")));
    let opencode = parse_abs_opt(flags, "--opencode-client-dir")?
        .or_else(|| home.map(|h| h.join(".config/opencode")));
    let grok = parse_abs_opt(flags, "--grok-client-dir")?.or_else(|| {
        if parse_path_flag(flags, "--home-dir").is_none()
            && let Some(grok_home) = env::var_os("GROK_HOME").filter(|v| !v.is_empty())
        {
            return Some(PathBuf::from(grok_home));
        }
        home.map(|h| h.join(".grok"))
    });

    let mut out = Vec::with_capacity(5);
    if let Some(p) = codex {
        out.push((ClientKind::Codex, p));
    }
    if let Some(p) = cursor {
        out.push((ClientKind::Cursor, p));
    }
    if let Some(p) = claude {
        out.push((ClientKind::ClaudeCode, p));
    }
    if let Some(p) = opencode {
        out.push((ClientKind::Opencode, p));
    }
    if let Some(p) = grok {
        out.push((ClientKind::Grok, p));
    }
    Ok(out)
}

pub(crate) fn detect_clients_with_backups(backup_root: &Path) -> Vec<ClientKind> {
    let mut out = Vec::new();
    for client in ClientKind::all() {
        if backup_root
            .join(client.as_str())
            .join("manifest.sha256.json")
            .is_file()
        {
            out.push(client);
        }
    }
    out
}

pub(crate) fn detect_present_client_dirs(paths: &SetupResolvedPaths) -> Vec<ClientKind> {
    let mut seen = BTreeSet::new();
    let mut out = Vec::new();
    for (client, dir) in &paths.client_dirs {
        if fs::symlink_metadata(dir).is_ok() && seen.insert(client.as_str()) {
            out.push(*client);
        }
    }
    out
}

pub(crate) fn parse_abs_opt(
    flags: &[OsString],
    field: &'static str,
) -> Result<Option<PathBuf>, RsvuError> {
    let Some(p) = parse_path_flag(flags, field) else {
        return Ok(None);
    };
    if !p.is_absolute() {
        return Err(RsvuError::InvalidDomainValue {
            field,
            reason: format!("{field} must be an absolute path"),
        });
    }
    Ok(Some(p))
}
