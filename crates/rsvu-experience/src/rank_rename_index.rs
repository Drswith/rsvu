//! File symbol indexing and bounded worktree scanner for rename-migration detection (`DRS-289`).

use std::collections::HashSet;
use std::fs::{self, File};
use std::io::Read;
use std::path::{Path, PathBuf};

use crate::rank_rename::RenameMigration;
use crate::rank_subject::strip_source_comments;

pub(crate) const MAX_MIGRATION_FILES_SCANNED: usize = 128;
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

pub(crate) const SOURCE_EXTENSIONS: &[&str] = &[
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

#[derive(Clone)]
pub(crate) struct FileSymbolSet {
    pub rel_path: String,
    pub exact_idents: HashSet<String>,
    pub norm_idents: HashSet<String>,
}

pub(crate) fn best_matching_target(
    old_rel: &str,
    symbols: &[String],
    targets: &[FileSymbolSet],
) -> Option<RenameMigration> {
    let norm_symbols: Vec<(&str, String)> = symbols
        .iter()
        .map(|s| (s.as_str(), normalize_ident_alnum(s)))
        .collect();
    let mut best: Option<(&str, i32)> = None;
    let mut runner_up = 0_i32;

    for f in targets {
        if f.rel_path == old_rel {
            continue;
        }
        let mut score = 0_i32;
        for (exact, norm) in &norm_symbols {
            if f.exact_idents.contains(*exact) {
                score += 4;
            } else if norm.len() >= 5 && f.norm_idents.contains(norm) {
                score += 3;
            }
        }
        if score <= 0 {
            continue;
        }
        match best {
            None => best = Some((f.rel_path.as_str(), score)),
            Some((_, b_score)) if score > b_score => {
                runner_up = b_score;
                best = Some((f.rel_path.as_str(), score));
            }
            Some(_) if score > runner_up => runner_up = score,
            Some(_) => {}
        }
    }
    let (best_rel, best_score) = best?;
    (best_score >= 3 && best_score > runner_up).then(|| RenameMigration {
        old_path: old_rel.to_owned(),
        new_path: best_rel.to_owned(),
    })
}

pub(crate) fn extract_fingerprint_symbols(summary_text: &str, old_rel: &str) -> Vec<String> {
    let mut path_parts: HashSet<String> = HashSet::from([old_rel.to_lowercase()]);
    for seg in old_rel.split(['/', '.', '-', '_']) {
        if !seg.is_empty() {
            path_parts.insert(seg.to_lowercase());
        }
    }
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    let mut tick_iter = summary_text.split('`');
    let _ = tick_iter.next();
    while let Some(span) = tick_iter.next() {
        for tok in span.split(|c: char| !c.is_ascii_alphanumeric() && c != '_') {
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

fn is_distinctive_symbol(tok: &str, path_parts: &HashSet<String>, in_ticks: bool) -> bool {
    let min_len = if in_ticks { 4 } else { 5 };
    if tok.len() < min_len || !tok.chars().any(|c| c.is_ascii_alphabetic()) {
        return false;
    }
    if path_parts.contains(&tok.to_ascii_lowercase())
        || CODE_STOPWORDS.iter().any(|w| w.eq_ignore_ascii_case(tok))
    {
        return false;
    }
    let mixed =
        tok.chars().any(|c| c.is_ascii_lowercase()) && tok.chars().any(|c| c.is_ascii_uppercase());
    let screaming = tok.len() >= 6
        && tok
            .chars()
            .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_');
    tok.contains('_') || mixed || screaming || (in_ticks && tok.len() >= 5)
}

fn normalize_ident_alnum(s: &str) -> String {
    s.chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .map(|c| c.to_ascii_lowercase())
        .collect()
}

pub(crate) fn build_file_symbol_set(path: &Path, rel_path: &str) -> Option<FileSymbolSet> {
    let meta = fs::symlink_metadata(path).ok()?;
    if meta.file_type().is_symlink() || !meta.is_file() || meta.len() > MAX_MIGRATION_FILE_BYTES {
        return None;
    }
    let mut buf = Vec::with_capacity(usize::try_from(meta.len()).unwrap_or(1024));
    File::open(path)
        .ok()?
        .take(MAX_MIGRATION_FILE_BYTES + 1)
        .read_to_end(&mut buf)
        .ok()?;
    let code_only = strip_source_comments(std::str::from_utf8(&buf).ok()?, rel_path);
    let mut exact_idents = HashSet::new();
    let mut norm_idents = HashSet::new();
    for tok in code_only.split(|c: char| !c.is_ascii_alphanumeric() && c != '_') {
        if tok.len() >= 4 && tok.chars().any(|c| c.is_ascii_alphabetic()) {
            exact_idents.insert(tok.to_owned());
            norm_idents.insert(normalize_ident_alnum(tok));
        }
    }
    (!exact_idents.is_empty()).then_some(FileSymbolSet {
        rel_path: rel_path.to_owned(),
        exact_idents,
        norm_idents,
    })
}

pub(crate) fn collect_bounded_source_files(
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
    let mut sorted: Vec<_> = entries.flatten().collect();
    sorted.sort_by_key(|e| e.file_name());
    for ent in sorted {
        if out.len() >= MAX_MIGRATION_FILES_SCANNED * 2 {
            break;
        }
        let Ok(ft) = ent.file_type() else { continue };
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
        } else if ft.is_file()
            && path
                .extension()
                .and_then(|e| e.to_str())
                .is_some_and(|e| SOURCE_EXTENSIONS.iter().any(|s| s.eq_ignore_ascii_case(e)))
            && let Ok(canon_file) = fs::canonicalize(&path)
            && canon_file.starts_with(canon_root)
            && let Ok(rel) = canon_file.strip_prefix(canon_root)
        {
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
