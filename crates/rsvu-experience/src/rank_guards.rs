//! Benign comment-edit suppression, live-workspace zombie symbol/file checks, and tight-budget formatting.

use std::fs::{self, File};
use std::io::{self, Read};
use std::path::{Component, Path, PathBuf};

use rsvu_core::ResolvedScope;

use crate::model::{CandidatePolarity, ConfirmationState, RecalledDecision};
use crate::promote_store::is_user_confirmed_decision;
use crate::rank_rename::detect_path_rename_migration;
use crate::rank_subject::{extract_retention_code_symbols, strip_source_comments};
use crate::recall_format::civil_from_days;

const MAX_WORKSPACE_FILE_CHECK_BYTES: u64 = 256 * 1024;
const SECS_PER_DAY: i64 = 86_400;

fn strip_non_logic_disclaimer_clauses(prompt_lower: &str) -> String {
    let mut kept = Vec::new();
    for raw_clause in prompt_lower.split([',', '，', ';', '；', '。', '.', '!', '！', '\n']) {
        let trimmed = raw_clause.trim();
        if trimmed.is_empty() {
            continue;
        }
        if trimmed.starts_with("别碰")
            || trimmed.starts_with("不要碰")
            || trimmed.starts_with("不碰")
            || trimmed.starts_with("不改")
            || trimmed.starts_with("不要改")
            || trimmed.starts_with("不动")
            || trimmed.starts_with("without touching")
            || trimmed.starts_with("without changing")
            || trimmed.starts_with("do not touch")
        {
            continue;
        }
        for splitter in [" without touching ", " without changing ", " do not touch "] {
            if let Some((head, _)) = trimmed.split_once(splitter) {
                kept.push(head);
                return kept.join(" ");
            }
        }
        kept.push(trimmed);
    }
    kept.join(" ")
}

const COMMENT_ONLY_NEGATIONS: &[&str] = &[
    "不是只改",
    "不只是改",
    "并非只改",
    "不止改",
    "不只是注释",
    "除了注释",
    "not only ",
    "not just ",
    "more than comment",
];

const SUBSTANTIVE_CHANGE_MARKERS: &[&str] = &[
    "还要",
    "同时",
    "顺便",
    "并且",
    "以及",
    "新增",
    "增加",
    "实现",
    "重构",
    "优化",
    "迁移",
    "删除",
    "移除",
    "鉴权",
    "路由",
    "中间件",
    "接口",
    "字段",
    "事务",
    "并发",
    "幂等",
    "签名",
    "余额",
    "退款",
    "结算",
    "限流",
    " and ",
    " also ",
    "change ",
    "update ",
    "refactor",
    "implement",
    "add ",
    "remove ",
    "delete ",
    "auth",
    "middleware",
    "endpoint",
    "handler",
    "schema",
    "token",
    "query",
    "logic",
];

/// Returns true when a prompt explicitly limits work to fixing comment/doc typos without touching logic,
/// rejecting negated or mixed requests that also ask for code/logic modifications.
pub(crate) fn is_benign_non_logic_edit_prompt(prompt_lower: &str) -> bool {
    if COMMENT_ONLY_NEGATIONS
        .iter()
        .any(|neg| prompt_lower.contains(neg))
    {
        return false;
    }
    let mentions_comment = prompt_lower.contains("注释") || prompt_lower.contains("comment");
    let mentions_trivial_scope = prompt_lower.contains("只改")
        || prompt_lower.contains("仅改")
        || prompt_lower.contains("错别字")
        || prompt_lower.contains("拼写")
        || prompt_lower.contains("typo")
        || prompt_lower.contains("only fix");
    let has_comment_cue = mentions_comment && mentions_trivial_scope;
    if !has_comment_cue {
        return false;
    }
    let scrubbed = strip_non_logic_disclaimer_clauses(prompt_lower);
    !SUBSTANTIVE_CHANGE_MARKERS
        .iter()
        .any(|m| scrubbed.contains(m))
}

pub(crate) enum ContainedFileResolution {
    RegularFile(PathBuf),
    MissingInPopulatedDir,
    MissingPath,
    Unverifiable,
}

/// Returns true when an active `Adopt` rule mandates retaining specific `snake_case` or `camelCase`
/// symbols (or an entire file) inside a `path:` file strictly contained in the caller's canonical
/// worktree, the symbols have NOT migrated to another live file, and either:
/// - the file exists and none of the referenced symbols survive in non-comment code, or
/// - the file itself was deleted from an existing, populated non-symlink module directory.
pub(crate) fn is_stale_deleted_symbol_retention_rule(
    cwd: &Path,
    scope: &ResolvedScope,
    dec: &RecalledDecision,
) -> bool {
    if dec.polarity != CandidatePolarity::Adopt {
        return false;
    }
    let Some(tk) = dec.topic_key.as_ref() else {
        return false;
    };
    let Some(rel_path) = tk.as_str().strip_prefix("path:") else {
        return false;
    };
    let low = dec.summary_text.to_lowercase();
    let mandates_retention = [
        "必须保留",
        "保留 ",
        "只改 ",
        "must keep",
        "must retain",
        "only modify ",
    ]
    .iter()
    .any(|m| low.contains(m));
    if !mandates_retention {
        return false;
    }

    let referenced_symbols = extract_retention_code_symbols(&dec.summary_text, rel_path);

    match resolve_contained_worktree_file(cwd, scope, rel_path) {
        ContainedFileResolution::Unverifiable | ContainedFileResolution::MissingPath => false,
        ContainedFileResolution::MissingInPopulatedDir => {
            detect_path_rename_migration(cwd, scope, dec).is_none()
        }
        ContainedFileResolution::RegularFile(file_path) => {
            if referenced_symbols.is_empty() {
                return false;
            }
            let Ok(meta) = fs::symlink_metadata(&file_path) else {
                return false;
            };
            if meta.file_type().is_symlink()
                || !meta.is_file()
                || meta.len() > MAX_WORKSPACE_FILE_CHECK_BYTES
            {
                return false;
            }
            let Ok(file) = File::open(&file_path) else {
                return false;
            };
            let mut buf = Vec::with_capacity(usize::try_from(meta.len()).unwrap_or(1024));
            if file
                .take(MAX_WORKSPACE_FILE_CHECK_BYTES + 1)
                .read_to_end(&mut buf)
                .is_err()
            {
                return false;
            }
            let Ok(src_text) = std::str::from_utf8(&buf) else {
                return false;
            };
            let code_only = strip_source_comments(src_text, rel_path);
            referenced_symbols
                .iter()
                .all(|sym| !code_only.contains(sym))
        }
    }
}

pub(crate) fn resolve_contained_worktree_file(
    cwd: &Path,
    scope: &ResolvedScope,
    rel_path: &str,
) -> ContainedFileResolution {
    let trimmed = rel_path.trim();
    if trimmed.is_empty() {
        return ContainedFileResolution::Unverifiable;
    }
    let rel = Path::new(trimmed);
    let mut normal_segments = Vec::new();
    for comp in rel.components() {
        match comp {
            Component::Normal(seg) if !seg.is_empty() => normal_segments.push(seg),
            _ => return ContainedFileResolution::Unverifiable,
        }
    }
    if normal_segments.is_empty() {
        return ContainedFileResolution::Unverifiable;
    }

    let Some(canon_root) = derive_canonical_worktree_root(cwd, scope) else {
        return ContainedFileResolution::Unverifiable;
    };
    let mut cur = canon_root.clone();
    let last_idx = normal_segments.len() - 1;
    for (idx, seg) in normal_segments.into_iter().enumerate() {
        let parent_dir = cur.clone();
        cur.push(seg);
        match fs::symlink_metadata(&cur) {
            Ok(meta) => {
                if meta.file_type().is_symlink() {
                    return ContainedFileResolution::Unverifiable;
                }
            }
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                if idx == last_idx
                    && parent_dir != canon_root
                    && dir_has_regular_source_sibling(&parent_dir, &canon_root)
                {
                    return ContainedFileResolution::MissingInPopulatedDir;
                }
                return ContainedFileResolution::MissingPath;
            }
            Err(_) => return ContainedFileResolution::Unverifiable,
        }
    }
    let Ok(canon_target) = fs::canonicalize(&cur) else {
        return ContainedFileResolution::Unverifiable;
    };
    if canon_target.starts_with(&canon_root) {
        ContainedFileResolution::RegularFile(canon_target)
    } else {
        ContainedFileResolution::Unverifiable
    }
}

fn dir_has_regular_source_sibling(dir: &Path, canon_root: &Path) -> bool {
    let Ok(canon_dir) = fs::canonicalize(dir) else {
        return false;
    };
    if !canon_dir.starts_with(canon_root) {
        return false;
    }
    let Ok(entries) = fs::read_dir(&canon_dir) else {
        return false;
    };
    for ent in entries.flatten() {
        if let Ok(ft) = ent.file_type()
            && !ft.is_symlink()
            && ft.is_file()
        {
            return true;
        }
    }
    false
}

pub(crate) fn derive_canonical_worktree_root(cwd: &Path, scope: &ResolvedScope) -> Option<PathBuf> {
    let mut root = fs::canonicalize(cwd).ok()?;
    if let Some(sub) = scope.subpath.as_deref() {
        for _ in sub.split('/').filter(|s| !s.is_empty()) {
            root = root.parent()?.to_path_buf();
        }
    }
    fs::canonicalize(root).ok()
}

/// Computes the visible Hook tag for a decision, reserving `CONFIRMED RULE` / `CONFIRMED AVOID`
/// strictly for user-authored or user-promoted entries (`rsvu note` / `rsvu promote` / imported notes).
#[must_use]
pub(crate) fn format_visible_hook_tag(item: &RecalledDecision) -> String {
    let user_confirmed =
        item.confirmation == ConfirmationState::Confirmed && is_user_confirmed_decision(item);
    if user_confirmed {
        return match item.polarity {
            CandidatePolarity::Adopt => "CONFIRMED RULE".to_owned(),
            CandidatePolarity::Abandon => "CONFIRMED AVOID".to_owned(),
        };
    }
    let base = match (item.confirmation, item.polarity) {
        (_, CandidatePolarity::Adopt) => "OBSERVED",
        (ConfirmationState::Confirmed, CandidatePolarity::Abandon) => "OBSERVED AVOID",
        (ConfirmationState::Inferred, CandidatePolarity::Abandon) => "CAUTION",
    };
    let ts = item.evidence.first().map_or(0, |e| e.created_at);
    if ts > 0 {
        let (y, m, d) = civil_from_days(ts.div_euclid(SECS_PER_DAY));
        format!("{base} {y:04}-{m:02}-{d:02}")
    } else {
        base.to_owned()
    }
}

/// Formats a single decision line under tight `--max-chars` budgets without silently dropping Top-1 to 0 bytes.
pub(crate) fn format_compact_top1_line(
    item: &RecalledDecision,
    max_chars: usize,
) -> Option<String> {
    let ev = item.evidence.first()?;
    let tag = format_visible_hook_tag(item);
    let full_src = format!(
        " (source: {}:{}/{} #off={})\n",
        ev.host,
        ev.source_id.as_str(),
        ev.session_id.as_str(),
        ev.evidence_offset.as_u64()
    );
    let prefix = format!("- [{tag}] ");
    let overhead = prefix.chars().count() + full_src.chars().count();
    if overhead + item.summary_text.chars().count() <= max_chars {
        return Some(format!("{prefix}{}{full_src}", item.summary_text));
    }
    if max_chars < overhead + 5 {
        return None;
    }
    let body_budget = max_chars.saturating_sub(overhead + 1);
    let clipped: String = item.summary_text.chars().take(body_budget).collect();
    Some(format!("{prefix}{clipped}…{full_src}"))
}
