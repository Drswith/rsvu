//! Automatic multi-host history source discovery (`DRS-214`).

use serde::Serialize;
use std::collections::BTreeSet;
use std::env;
use std::fs;
use std::path::{Path, PathBuf};

use rsvu_core::RsvuError;

/// Maximum directory recursion depth when scanning host transcript trees.
pub const MAX_DISCOVERY_DIR_DEPTH: usize = 16;

/// Supported upstream AI coding host categories.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum HostKind {
    /// OpenAI Codex CLI (`~/.codex/sessions`).
    Codex,
    /// Cursor IDE SQLite (`state.vscdb`) and CLI agent transcripts (`~/.cursor`).
    Cursor,
    /// Anthropic Claude Code (`~/.claude/projects`).
    ClaudeCode,
    /// OpenCode (`~/.local/share/opencode/opencode.db`).
    Opencode,
}

impl HostKind {
    /// Parses a host flag string (`codex`, `cursor`, `claude`, `claude-code`, `opencode`).
    ///
    /// # Examples
    /// ```
    /// use rsvu_ingest::HostKind;
    /// assert_eq!(HostKind::parse("claude").unwrap(), HostKind::ClaudeCode);
    /// assert_eq!(HostKind::parse("codex").unwrap(), HostKind::Codex);
    /// ```
    pub fn parse(raw: &str) -> Result<Self, RsvuError> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "codex" => Ok(Self::Codex),
            "cursor" => Ok(Self::Cursor),
            "claude" | "claude-code" => Ok(Self::ClaudeCode),
            "opencode" => Ok(Self::Opencode),
            other => Err(RsvuError::InvalidDomainValue {
                field: "--host",
                reason: format!("unknown host '{other}', expected codex|cursor|claude|opencode"),
            }),
        }
    }

    /// Returns normalized host identifier string matching `HOST` constants.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Codex => "codex",
            Self::Cursor => "cursor",
            Self::ClaudeCode => "claude-code",
            Self::Opencode => "opencode",
        }
    }

    /// Returns all four supported hosts in deterministic sync order.
    #[must_use]
    pub const fn all() -> [Self; 4] {
        [Self::Codex, Self::ClaudeCode, Self::Cursor, Self::Opencode]
    }
}

/// Configured candidate locations for automatic multi-host history discovery.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HostDiscoveryRoots {
    /// Optional base home directory used to derive standard host locations.
    pub home_dir: Option<PathBuf>,
    /// Codex CLI sessions directory (default `$CODEX_HOME/sessions` or `~/.codex/sessions`).
    pub codex_dir: Option<PathBuf>,
    /// Claude Code projects root directory (default `~/.claude/projects`).
    pub claude_dir: Option<PathBuf>,
    /// Cursor IDE `state.vscdb` SQLite path.
    pub cursor_db: Option<PathBuf>,
    /// Cursor CLI transcript root directories (e.g. `~/.cursor/projects`, `~/.cursor/transcripts`).
    pub cursor_transcript_dirs: Vec<PathBuf>,
    /// OpenCode SQLite path (default `~/.local/share/opencode/opencode.db`).
    pub opencode_db: Option<PathBuf>,
}

impl HostDiscoveryRoots {
    /// Builds standard host candidate locations relative to `home`.
    ///
    /// # Examples
    /// ```
    /// use std::path::PathBuf;
    /// use rsvu_ingest::HostDiscoveryRoots;
    /// let roots = HostDiscoveryRoots::from_home(PathBuf::from("/tmp/fake-home"));
    /// assert_eq!(roots.claude_dir, Some(PathBuf::from("/tmp/fake-home/.claude/projects")));
    /// ```
    #[must_use]
    pub fn from_home(home: PathBuf) -> Self {
        let cursor_db = if cfg!(target_os = "macos") {
            home.join("Library/Application Support/Cursor/User/globalStorage/state.vscdb")
        } else {
            home.join(".config/Cursor/User/globalStorage/state.vscdb")
        };
        Self {
            codex_dir: Some(home.join(".codex/sessions")),
            claude_dir: Some(home.join(".claude/projects")),
            cursor_db: Some(cursor_db),
            cursor_transcript_dirs: vec![
                home.join(".cursor/projects"),
                home.join(".cursor/transcripts"),
            ],
            opencode_db: Some(home.join(".local/share/opencode/opencode.db")),
            home_dir: Some(home),
        }
    }

    /// Builds standard host candidate locations from `HOME` and optional `CODEX_HOME`.
    #[must_use]
    pub fn from_env() -> Self {
        let mut roots = env::var_os("HOME")
            .filter(|v| !v.is_empty())
            .map(PathBuf::from)
            .map_or_else(Self::default, Self::from_home);
        if let Some(codex_home) = env::var_os("CODEX_HOME").filter(|v| !v.is_empty()) {
            let p = PathBuf::from(codex_home);
            if p.is_absolute() {
                roots.codex_dir = Some(p.join("sessions"));
            }
        }
        roots
    }
}

/// Read-only discovery output containing canonicalized existing host sources.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DiscoveredSources {
    /// Discovered Codex CLI session directories.
    pub codex_dirs: Vec<PathBuf>,
    /// Discovered Claude Code project root directories.
    pub claude_dirs: Vec<PathBuf>,
    /// Discovered Cursor `state.vscdb` SQLite files.
    pub cursor_dbs: Vec<PathBuf>,
    /// Discovered Cursor CLI transcript directories.
    pub cursor_transcript_dirs: Vec<PathBuf>,
    /// Discovered OpenCode SQLite files.
    pub opencode_dbs: Vec<PathBuf>,
    /// Number of candidate roots skipped because they were symlinks.
    pub skipped_symlinks: usize,
}

impl DiscoveredSources {
    /// Total number of discovered host roots/databases across all categories.
    #[must_use]
    pub fn total_sources(&self) -> usize {
        self.codex_dirs.len()
            + self.claude_dirs.len()
            + self.cursor_dbs.len()
            + self.cursor_transcript_dirs.len()
            + self.opencode_dbs.len()
    }
}

/// Probes existing non-symlink host sources without creating directories or opening databases.
#[must_use]
pub fn discover_host_sources(
    roots: &HostDiscoveryRoots,
    host_filter: Option<&BTreeSet<HostKind>>,
) -> DiscoveredSources {
    let mut out = DiscoveredSources::default();
    let wants = |kind: HostKind| host_filter.is_none_or(|f| f.contains(&kind));

    if wants(HostKind::Codex)
        && let Some(dir) = roots.codex_dir.as_deref()
        && let Some(canon) = probe_real_dir(dir, &mut out.skipped_symlinks)
    {
        out.codex_dirs.push(canon);
    }
    if wants(HostKind::ClaudeCode)
        && let Some(dir) = roots.claude_dir.as_deref()
        && let Some(canon) = probe_real_dir(dir, &mut out.skipped_symlinks)
    {
        out.claude_dirs.push(canon);
    }
    if wants(HostKind::Cursor) {
        if let Some(db) = roots.cursor_db.as_deref()
            && let Some(canon) = probe_real_file(db, &mut out.skipped_symlinks)
        {
            out.cursor_dbs.push(canon);
        }
        let mut seen = BTreeSet::new();
        for dir in &roots.cursor_transcript_dirs {
            if let Some(canon) = probe_real_dir(dir, &mut out.skipped_symlinks)
                && seen.insert(canon.clone())
            {
                out.cursor_transcript_dirs.push(canon);
            }
        }
    }
    if wants(HostKind::Opencode)
        && let Some(db) = roots.opencode_db.as_deref()
        && let Some(canon) = probe_real_file(db, &mut out.skipped_symlinks)
    {
        out.opencode_dbs.push(canon);
    }
    out
}

fn probe_real_dir(path: &Path, skipped_symlinks: &mut usize) -> Option<PathBuf> {
    if !path.is_absolute() {
        return None;
    }
    let meta = fs::symlink_metadata(path).ok()?;
    if meta.file_type().is_symlink() {
        *skipped_symlinks += 1;
        return None;
    }
    if !meta.is_dir() {
        return None;
    }
    fs::canonicalize(path).ok()
}

fn probe_real_file(path: &Path, skipped_symlinks: &mut usize) -> Option<PathBuf> {
    if !path.is_absolute() {
        return None;
    }
    let meta = fs::symlink_metadata(path).ok()?;
    if meta.file_type().is_symlink() {
        *skipped_symlinks += 1;
        return None;
    }
    if !meta.is_file() {
        return None;
    }
    fs::canonicalize(path).ok()
}

/// Recursively collects `.jsonl` files under `root` while rejecting symlinks at every level.
pub fn collect_jsonl_files_safe(root: &Path, max_depth: usize) -> Result<Vec<PathBuf>, RsvuError> {
    let mut out = Vec::new();
    collect_jsonl_recursive(root, 0, max_depth, &mut out)?;
    out.sort();
    out.dedup();
    Ok(out)
}

fn collect_jsonl_recursive(
    dir: &Path,
    depth: usize,
    max_depth: usize,
    out: &mut Vec<PathBuf>,
) -> Result<(), RsvuError> {
    if depth > max_depth {
        return Ok(());
    }
    let entries = fs::read_dir(dir).map_err(|e| RsvuError::Storage {
        category: "ingest_dir_read",
        detail: e.kind().to_string(),
    })?;
    for entry_res in entries {
        let entry = entry_res.map_err(|e| RsvuError::Storage {
            category: "ingest_dir_entry",
            detail: e.kind().to_string(),
        })?;
        let path = entry.path();
        let Ok(meta) = fs::symlink_metadata(&path) else {
            continue;
        };
        if meta.file_type().is_symlink() {
            continue;
        }
        if meta.is_dir() {
            collect_jsonl_recursive(&path, depth + 1, max_depth, out)?;
        } else if meta.is_file() && path.extension().is_some_and(|e| e == "jsonl") {
            out.push(path);
        }
    }
    Ok(())
}

/// Collects Cursor CLI transcript `.jsonl` files under `~/.cursor/projects/*/agent-transcripts`
/// or a direct transcript directory, rejecting all symlinks.
pub fn collect_cursor_transcript_files_safe(
    root: &Path,
    max_depth: usize,
) -> Result<Vec<PathBuf>, RsvuError> {
    if root.file_name().and_then(|n| n.to_str()) != Some("projects") {
        return collect_jsonl_files_safe(root, max_depth);
    }
    let mut out = Vec::new();
    let entries = fs::read_dir(root).map_err(|e| RsvuError::Storage {
        category: "ingest_dir_read",
        detail: e.kind().to_string(),
    })?;
    for entry_res in entries {
        let entry = entry_res.map_err(|e| RsvuError::Storage {
            category: "ingest_dir_entry",
            detail: e.kind().to_string(),
        })?;
        let proj_dir = entry.path();
        let Ok(meta) = fs::symlink_metadata(&proj_dir) else {
            continue;
        };
        if meta.file_type().is_symlink() || !meta.is_dir() {
            continue;
        }
        let transcripts_dir = proj_dir.join("agent-transcripts");
        let Ok(t_meta) = fs::symlink_metadata(&transcripts_dir) else {
            continue;
        };
        if t_meta.file_type().is_symlink() || !t_meta.is_dir() {
            continue;
        }
        collect_jsonl_recursive(&transcripts_dir, 0, max_depth, &mut out)?;
    }
    out.sort();
    out.dedup();
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::symlink;

    #[test]
    fn host_kind_parses_aliases_and_rejects_invalid() -> Result<(), Box<dyn std::error::Error>> {
        assert_eq!(HostKind::parse("codex")?, HostKind::Codex);
        assert_eq!(HostKind::parse("Cursor")?, HostKind::Cursor);
        assert_eq!(HostKind::parse("claude")?, HostKind::ClaudeCode);
        assert_eq!(HostKind::parse("claude-code")?, HostKind::ClaudeCode);
        assert_eq!(HostKind::parse("opencode")?, HostKind::Opencode);
        assert!(HostKind::parse("unknown").is_err());
        Ok(())
    }

    #[test]
    fn discovery_finds_four_hosts_and_rejects_symlinks() -> Result<(), Box<dyn std::error::Error>> {
        let tmp = tempfile::tempdir()?;
        let home = tmp.path().join("home");
        let codex_dir = home.join(".codex/sessions");
        let claude_dir = home.join(".claude/projects");
        let cursor_projects = home.join(".cursor/projects");
        let opencode_db = home.join(".local/share/opencode/opencode.db");
        fs::create_dir_all(&codex_dir)?;
        fs::create_dir_all(&claude_dir)?;
        fs::create_dir_all(&cursor_projects)?;
        if let Some(p) = opencode_db.parent() {
            fs::create_dir_all(p)?;
        }
        fs::write(&opencode_db, b"")?;

        let real_outside = tmp.path().join("outside");
        fs::create_dir_all(&real_outside)?;
        let link_transcripts = home.join(".cursor/transcripts");
        symlink(&real_outside, &link_transcripts)?;

        let mut roots = HostDiscoveryRoots::from_home(home);
        let cursor_db = roots.cursor_db.clone().ok_or("missing cursor_db")?;
        if let Some(p) = cursor_db.parent() {
            fs::create_dir_all(p)?;
        }
        fs::write(&cursor_db, b"")?;
        let discovered = discover_host_sources(&roots, None);
        assert_eq!(discovered.codex_dirs.len(), 1);
        assert_eq!(discovered.claude_dirs.len(), 1);
        assert_eq!(discovered.cursor_dbs.len(), 1);
        assert_eq!(discovered.cursor_transcript_dirs.len(), 1);
        assert_eq!(discovered.opencode_dbs.len(), 1);
        assert_eq!(discovered.skipped_symlinks, 1);

        let mut filter = BTreeSet::new();
        filter.insert(HostKind::ClaudeCode);
        let filtered = discover_host_sources(&roots, Some(&filter));
        assert_eq!(filtered.claude_dirs.len(), 1);
        assert!(filtered.codex_dirs.is_empty());
        assert!(filtered.cursor_dbs.is_empty());
        assert!(filtered.opencode_dbs.is_empty());

        roots.codex_dir = Some(real_outside);
        assert_eq!(discover_host_sources(&roots, None).codex_dirs.len(), 1);
        Ok(())
    }
}
