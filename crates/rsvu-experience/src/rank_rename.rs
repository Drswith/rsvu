//! Fast, zero-walk Hook target checker and TTL-cached worktree symbol migration detector (`DRS-289`).

use std::collections::{HashMap, HashSet};
use std::fs;
use std::io;
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use rsvu_core::ResolvedScope;

use crate::model::RecalledDecision;
use crate::rank_guards::derive_canonical_worktree_root;
use crate::rank_rename_index::{
    FileSymbolSet, MAX_MIGRATION_FILES_SCANNED, SOURCE_EXTENSIONS, best_matching_target,
    build_file_symbol_set, collect_bounded_source_files, extract_fingerprint_symbols,
};

const MAX_HOOK_PROMPT_TARGET_FILES: usize = 4;
const INDEX_CACHE_TTL: Duration = Duration::from_secs(5);
const MAX_CACHED_WORKTREES: usize = 8;

/// Verified live-worktree symbol relocation from a missing `path:<old_path>` anchor to `new_path`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RenameMigration {
    pub old_path: String,
    pub new_path: String,
}

struct CachedWorktreeSymbols {
    canon_root: PathBuf,
    built_at: Instant,
    files: Arc<Vec<FileSymbolSet>>,
}

static WORKTREE_SYMBOL_CACHE: OnceLock<Mutex<Vec<CachedWorktreeSymbols>>> = OnceLock::new();

/// Per-request Hook context guaranteeing zero recursive directory scans on the `hook-prompt` path.
pub(crate) struct HookRenameContext {
    canon_root: Option<PathBuf>,
    prompt_targets: Vec<FileSymbolSet>,
    missing_cache: HashMap<String, MissingAnchorState>,
    populated_dir_cache: HashMap<PathBuf, bool>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum MissingAnchorState {
    LiveRegularFile,
    MissingInPopulatedDir,
    MissingPath,
    Unverifiable,
}

impl HookRenameContext {
    /// Builds a zero-walk Hook context by inspecting only concrete relative file paths (`<= 4`)
    /// explicitly mentioned in `raw_prompt`.
    #[must_use]
    pub(crate) fn for_prompt(cwd: &Path, scope: &ResolvedScope, raw_prompt: &str) -> Self {
        let canon_root = derive_canonical_worktree_root(cwd, scope);
        let mut prompt_targets = Vec::new();
        if let Some(ref root) = canon_root {
            let mut seen_paths = HashSet::new();
            for rel in extract_prompt_rel_paths(raw_prompt) {
                if seen_paths.insert(rel.clone())
                    && let Some(full) = resolve_live_file_under_root(root, &rel)
                    && let Some(sym_set) = build_file_symbol_set(&full, &rel)
                {
                    prompt_targets.push(sym_set);
                    if prompt_targets.len() >= MAX_HOOK_PROMPT_TARGET_FILES {
                        break;
                    }
                }
            }
        }
        Self {
            canon_root,
            prompt_targets,
            missing_cache: HashMap::new(),
            populated_dir_cache: HashMap::new(),
        }
    }

    /// Classifies `old_rel` against the canonical worktree root with memoized parent-dir checks.
    pub(crate) fn anchor_state(&mut self, old_rel: &str) -> MissingAnchorState {
        let trimmed = old_rel.trim();
        if trimmed.is_empty() || trimmed.ends_with('/') {
            return MissingAnchorState::Unverifiable;
        }
        if let Some(&cached) = self.missing_cache.get(trimmed) {
            return cached;
        }
        let Some(root) = self.canon_root.clone() else {
            return MissingAnchorState::Unverifiable;
        };
        let state = classify_path_under_root(&root, trimmed, &mut self.populated_dir_cache);
        self.missing_cache.insert(trimmed.to_owned(), state);
        state
    }

    /// Checks in RAM first whether any prompt-referenced file contains `dec`'s fingerprint symbols,
    /// performing zero filesystem syscalls for non-matching stale anchors.
    pub(crate) fn detect_hook_migration(
        &mut self,
        dec: &RecalledDecision,
    ) -> Option<RenameMigration> {
        if self.prompt_targets.is_empty() {
            return None;
        }
        let old_rel = dec
            .topic_key
            .as_ref()?
            .as_str()
            .strip_prefix("path:")?
            .trim();
        if old_rel.is_empty() || old_rel.ends_with('/') {
            return None;
        }
        let symbols = extract_fingerprint_symbols(&dec.summary_text, old_rel);
        if symbols.is_empty() {
            return None;
        }
        let mig = best_matching_target(old_rel, &symbols, &self.prompt_targets)?;
        match self.anchor_state(old_rel) {
            MissingAnchorState::MissingInPopulatedDir | MissingAnchorState::MissingPath => {
                Some(mig)
            }
            MissingAnchorState::LiveRegularFile | MissingAnchorState::Unverifiable => None,
        }
    }
}

/// Cached migration lookup for active queries (`QueryMode::ActiveQuery` and `rsvu recall`).
#[must_use]
pub(crate) fn detect_path_rename_migration_cached(
    cwd: &Path,
    scope: &ResolvedScope,
    dec: &RecalledDecision,
) -> Option<RenameMigration> {
    let old_rel = dec
        .topic_key
        .as_ref()?
        .as_str()
        .strip_prefix("path:")?
        .trim();
    if old_rel.is_empty() || old_rel.ends_with('/') {
        return None;
    }
    let canon_root = derive_canonical_worktree_root(cwd, scope)?;
    let mut dir_cache = HashMap::new();
    match classify_path_under_root(&canon_root, old_rel, &mut dir_cache) {
        MissingAnchorState::LiveRegularFile | MissingAnchorState::Unverifiable => return None,
        MissingAnchorState::MissingInPopulatedDir | MissingAnchorState::MissingPath => {}
    }
    let symbols = extract_fingerprint_symbols(&dec.summary_text, old_rel);
    if symbols.is_empty() {
        return None;
    }
    let files = load_or_build_worktree_index(&canon_root);
    best_matching_target(old_rel, &symbols, &files)
}

fn load_or_build_worktree_index(canon_root: &Path) -> Arc<Vec<FileSymbolSet>> {
    let mutex = WORKTREE_SYMBOL_CACHE.get_or_init(|| Mutex::new(Vec::new()));
    let now = Instant::now();
    if let Ok(mut guard) = mutex.lock() {
        guard.retain(|entry| now.saturating_duration_since(entry.built_at) <= INDEX_CACHE_TTL);
        if let Some(hit) = guard.iter().find(|e| e.canon_root == canon_root) {
            return Arc::clone(&hit.files);
        }
    }

    let mut candidates = Vec::new();
    collect_bounded_source_files(canon_root, canon_root, 0, &mut candidates);
    candidates.sort_by(|a, b| a.0.len().cmp(&b.0.len()).then_with(|| a.0.cmp(&b.0)));

    let mut indexed = Vec::new();
    for (rel, full) in candidates.into_iter().take(MAX_MIGRATION_FILES_SCANNED) {
        if let Some(set) = build_file_symbol_set(&full, &rel) {
            indexed.push(set);
        }
    }
    let shared = Arc::new(indexed);
    if let Ok(mut guard) = mutex.lock() {
        guard.retain(|e| e.canon_root != canon_root);
        if guard.len() >= MAX_CACHED_WORKTREES {
            guard.remove(0);
        }
        guard.push(CachedWorktreeSymbols {
            canon_root: canon_root.to_path_buf(),
            built_at: Instant::now(),
            files: Arc::clone(&shared),
        });
    }
    shared
}

fn extract_prompt_rel_paths(raw_prompt: &str) -> Vec<String> {
    let mut out = Vec::new();
    for raw in raw_prompt.split(|c: char| {
        c.is_whitespace()
            || matches!(
                c,
                '`' | '"' | '\'' | '(' | ')' | '[' | ']' | '，' | '。' | '：'
            )
    }) {
        let tok = raw
            .trim_start_matches("path:")
            .trim_matches([',', '.', ';', ':']);
        if tok.contains('/')
            && !tok.starts_with('/')
            && let Some((_, ext)) = tok.rsplit_once('.')
            && SOURCE_EXTENSIONS
                .iter()
                .any(|s| s.eq_ignore_ascii_case(ext))
        {
            out.push(tok.to_owned());
        }
    }
    out
}

fn resolve_live_file_under_root(canon_root: &Path, rel_path: &str) -> Option<PathBuf> {
    let mut cur = canon_root.to_path_buf();
    for comp in Path::new(rel_path).components() {
        match comp {
            Component::Normal(seg) if !seg.is_empty() => {
                cur.push(seg);
                let meta = fs::symlink_metadata(&cur).ok()?;
                if meta.file_type().is_symlink() {
                    return None;
                }
            }
            _ => return None,
        }
    }
    let canon = fs::canonicalize(&cur).ok()?;
    (canon.starts_with(canon_root) && canon.is_file()).then_some(canon)
}

fn classify_path_under_root(
    canon_root: &Path,
    rel_path: &str,
    dir_cache: &mut HashMap<PathBuf, bool>,
) -> MissingAnchorState {
    if rel_path.ends_with('/') {
        return MissingAnchorState::Unverifiable;
    }
    let mut segs = Vec::new();
    for comp in Path::new(rel_path).components() {
        match comp {
            Component::Normal(seg) if !seg.is_empty() => segs.push(seg),
            _ => return MissingAnchorState::Unverifiable,
        }
    }
    if segs.is_empty() {
        return MissingAnchorState::Unverifiable;
    }
    let mut cur = canon_root.to_path_buf();
    let last_idx = segs.len() - 1;
    for (idx, seg) in segs.into_iter().enumerate() {
        let parent = cur.clone();
        cur.push(seg);
        match fs::symlink_metadata(&cur) {
            Ok(meta) => {
                if meta.file_type().is_symlink() {
                    return MissingAnchorState::Unverifiable;
                }
            }
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                if idx == last_idx && parent != canon_root {
                    let populated = *dir_cache.entry(parent.clone()).or_insert_with(|| {
                        fs::read_dir(&parent).ok().is_some_and(|entries| {
                            entries.flatten().any(|ent| {
                                ent.file_type()
                                    .is_ok_and(|ft| !ft.is_symlink() && ft.is_file())
                            })
                        })
                    });
                    if populated {
                        return MissingAnchorState::MissingInPopulatedDir;
                    }
                }
                return MissingAnchorState::MissingPath;
            }
            Err(_) => return MissingAnchorState::Unverifiable,
        }
    }
    match fs::canonicalize(&cur) {
        Ok(c) if c.starts_with(canon_root) => MissingAnchorState::LiveRegularFile,
        _ => MissingAnchorState::Unverifiable,
    }
}
