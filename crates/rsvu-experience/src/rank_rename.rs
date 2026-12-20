//! Bounded, symlink-safe path + symbol/content fingerprint migration detector (`DRS-289`).
//!
//! When an observation anchored on `path:<old_rel_path>` points to a file that no longer exists
//! in the live worktree, scans bounded non-symlink live source files for surviving code symbols
//! (`camelCase` / `snake_case` / backticked identifiers) from the rule. If relocated to a unique
//! live file `<new_rel_path>`, remaps relevance scoring and annotates `[migrated: old -> new]`.

use std::collections::HashSet;
use std::fs::{self, File};
use std::io::Read;
use std::path::{Path, PathBuf};

use rsvu_core::ResolvedScope;

use crate::model::RecalledDecision;
use crate::rank_guards::{
    ContainedFileResolution, derive_canonical_worktree_root, resolve_contained_worktree_file,
};
use crate::rank_subject::strip_source_comments;

const MAX_MIGRATION_FILES_SCANNED: usize = 128;
const MAX_MIGRATION_FILE_BYTES: u64 = 128 * 1024;
const MAX_DIR_DEPTH: usize = 6;

const SKIPPED_DIRS: &[&str] = &[
    ".git",
    "target",
    "node_modules",
    ".venv",
    "venv",
    "dist",
    "build",
    ".next",
    "__pycache__",
];

const SOURCE_EXTENSIONS: &[&str] = &[
    "rs", "ts", "tsx", "js", "jsx", "py", "go", "java", "kt", "rb", "c", "cc", "cpp", "h", "toml",
    "yaml", "yml", "sql",
];

const CODE_STOPWORDS: &[&str] = &[
    "return",
    "const",
    "async",
    "await",
    "struct",
    "class",
    "public",
    "private",
    "export",
    "import",
    "default",
    "string",
    "number",
    "boolean",
    "option",
    "result",
    "error",
    "config",
    "Confirmed",
    "OBSERVED",
];

/// Verified live-worktree symbol relocation from a missing `path:<old_path>` anchor to `new_path`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RenameMigration {
    pub old_path: String,
    pub new_path: String,
}

/// Detects whether a missing `path:<old>` decision's code symbols migrated to a live worktree file.
#[must_use]
pub(crate) fn detect_path_rename_migration(
    cwd: &Path,
    scope: &ResolvedScope,
    dec: &RecalledDecision,
) -> Option<RenameMigration> {
    let tk = dec.topic_key.as_ref()?;
    let old_rel = tk.as_str().strip_prefix("path:")?.trim();
    if old_rel.is_empty() {
        return None;
    }
    match resolve_contained_worktree_file(cwd, scope, old_rel) {
        ContainedFileResolution::RegularFile(_) | ContainedFileResolution::Unverifiable => {
            return None;
        }
        ContainedFileResolution::MissingInPopulatedDir | ContainedFileResolution::MissingPath => {}
    }

    let symbols = extract_fingerprint_symbols(&dec.summary_text, old_rel);
    if symbols.is_empty() {
        return None;
    }

    let canon_root = derive_canonical_worktree_root(cwd, scope)?;
    let mut candidates = Vec::new();
    collect_bounded_source_files(&canon_root, &canon_root, 0, &mut candidates);

    let old_ext = old_rel.rsplit_once('.').map(|(_, e)| e).unwrap_or("");
    candidates.sort_by_key(|(rel, _)| {
        let same_ext = rel.rsplit_once('.').map(|(_, e)| e) == Some(old_ext);
        let shared_dir = old_rel
            .rsplit_once('/')
            .is_some_and(|(d, _)| rel.starts_with(d));
        (!shared_dir, !same_ext, rel.len())
    });

    let norm_symbols: Vec<(String, String)> = symbols
        .iter()
        .map(|s| (s.clone(), normalize_ident_alnum(s)))
        .collect();

    let mut best: Option<(String, i32)> = None;
    let mut runner_up_score = 0_i32;

    for (rel_path, full_path) in candidates.into_iter().take(MAX_MIGRATION_FILES_SCANNED) {
        if rel_path == old_rel {
            continue;
        }
        let Some(code_only) = read_stripped_code(&full_path, &rel_path) else {
            continue;
        };
        let file_idents = collect_file_identifiers(&code_only);
        if file_idents.is_empty() {
            continue;
        }
        let file_norm: HashSet<String> = file_idents
            .iter()
            .map(|id| normalize_ident_alnum(id))
            .collect();

        let mut file_score = 0_i32;
        for (exact_sym, norm_sym) in &norm_symbols {
            if file_idents.contains(exact_sym.as_str()) {
                file_score += 4;
            } else if norm_sym.len() >= 5 && file_norm.contains(norm_sym) {
                file_score += 3;
            }
        }
        if file_score <= 0 {
            continue;
        }
        match &best {
            None => best = Some((rel_path, file_score)),
            Some((_, best_score)) if file_score > *best_score => {
                runner_up_score = *best_score;
                best = Some((rel_path, file_score));
            }
            Some(_) => {
                if file_score > runner_up_score {
                    runner_up_score = file_score;
                }
            }
        }
    }

    let (best_rel, best_score) = best?;
    if best_score >= 3 && best_score > runner_up_score {
        Some(RenameMigration {
            old_path: old_rel.to_owned(),
            new_path: best_rel,
        })
    } else {
        None
    }
}

fn extract_fingerprint_symbols(summary_text: &str, old_rel: &str) -> Vec<String> {
    let mut path_parts: HashSet<String> = HashSet::new();
    path_parts.insert(old_rel.to_lowercase());
    for seg in old_rel.split(['/', '.', '-', '_']) {
        if !seg.is_empty() {
            path_parts.insert(seg.to_lowercase());
        }
    }

    let mut out = Vec::new();
    let mut seen = HashSet::new();

    let mut tick_iter = summary_text.split('`');
    let _ = tick_iter.next();
    while let Some(code_span) = tick_iter.next() {
        for tok in code_span.split(|c: char| !c.is_ascii_alphanumeric() && c != '_') {
            if is_distinctive_symbol(tok, &path_parts, true) && seen.insert(tok.to_owned()) {
                out.push(tok.to_owned());
            }
        }
        let _ = tick_iter.next();
    }

    for tok in summary_text.split(|c: char| !c.is_ascii_alphanumeric() && c != '_') {
        if is_distinctive_symbol(tok, &path_parts, false) && seen.insert(tok.to_owned()) {
            out.push(tok.to_owned());
        }
    }
    out
}

fn is_distinctive_symbol(tok: &str, path_parts: &HashSet<String>, from_backticks: bool) -> bool {
    let min_len = if from_backticks { 4 } else { 5 };
    if tok.len() < min_len || !tok.chars().any(|c| c.is_ascii_alphabetic()) {
        return false;
    }
    let lower = tok.to_ascii_lowercase();
    if path_parts.contains(&lower) || CODE_STOPWORDS.iter().any(|w| w.eq_ignore_ascii_case(tok)) {
        return false;
    }
    let has_underscore = tok.contains('_');
    let has_mixed_case =
        tok.chars().any(|c| c.is_ascii_lowercase()) && tok.chars().any(|c| c.is_ascii_uppercase());
    let is_screaming = tok.len() >= 6
        && tok
            .chars()
            .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_');
    has_underscore || has_mixed_case || is_screaming || (from_backticks && tok.len() >= 5)
}

fn normalize_ident_alnum(s: &str) -> String {
    s.chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .map(|c| c.to_ascii_lowercase())
        .collect()
}

fn collect_file_identifiers(code_only: &str) -> HashSet<&str> {
    code_only
        .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
        .filter(|t| t.len() >= 4 && t.chars().any(|c| c.is_ascii_alphabetic()))
        .collect()
}

fn read_stripped_code(path: &Path, rel_path: &str) -> Option<String> {
    let meta = fs::symlink_metadata(path).ok()?;
    if meta.file_type().is_symlink() || !meta.is_file() || meta.len() > MAX_MIGRATION_FILE_BYTES {
        return None;
    }
    let file = File::open(path).ok()?;
    let mut buf = Vec::with_capacity(usize::try_from(meta.len()).unwrap_or(1024));
    file.take(MAX_MIGRATION_FILE_BYTES + 1)
        .read_to_end(&mut buf)
        .ok()?;
    let src = std::str::from_utf8(&buf).ok()?;
    Some(strip_source_comments(src, rel_path))
}

fn collect_bounded_source_files(
    canon_root: &Path,
    dir: &Path,
    depth: usize,
    out: &mut Vec<(String, PathBuf)>,
) {
    if depth > MAX_DIR_DEPTH || out.len() >= MAX_MIGRATION_FILES_SCANNED * 2 {
        return;
    }
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    let mut sorted_entries: Vec<_> = entries.flatten().collect();
    sorted_entries.sort_by_key(|e| e.file_name());

    for ent in sorted_entries {
        if out.len() >= MAX_MIGRATION_FILES_SCANNED * 2 {
            break;
        }
        let Ok(ft) = ent.file_type() else {
            continue;
        };
        if ft.is_symlink() {
            continue;
        }
        let name = ent.file_name();
        let name_str = name.to_string_lossy();
        if name_str.starts_with('.') || SKIPPED_DIRS.contains(&name_str.as_ref()) {
            continue;
        }
        let path = ent.path();
        if ft.is_dir() {
            collect_bounded_source_files(canon_root, &path, depth + 1, out);
        } else if ft.is_file() {
            let ext_ok = path
                .extension()
                .and_then(|e| e.to_str())
                .is_some_and(|e| SOURCE_EXTENSIONS.iter().any(|s| s.eq_ignore_ascii_case(e)));
            if !ext_ok {
                continue;
            }
            let Ok(canon_file) = fs::canonicalize(&path) else {
                continue;
            };
            if !canon_file.starts_with(canon_root) {
                continue;
            }
            if let Ok(rel) = canon_file.strip_prefix(canon_root) {
                let rel_slash = rel
                    .components()
                    .map(|c| c.as_os_str().to_string_lossy().into_owned())
                    .collect::<Vec<_>>()
                    .join("/");
                if !rel_slash.is_empty() {
                    out.push((rel_slash, canon_file));
                }
            }
        }
    }
}
