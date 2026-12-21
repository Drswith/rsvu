//! Benign comment-edit suppression, live-workspace zombie symbol/file checks, and tight-budget formatting.

use std::fs::{self, File};
use std::io::{self, Read};
use std::path::{Component, Path, PathBuf};

use rsvu_core::ResolvedScope;

use crate::model::{CandidatePolarity, ConfirmationState, RecalledDecision};
use crate::promote_store::is_user_confirmed_decision;
use crate::rank_rename::{HookRenameContext, MissingAnchorState};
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
        let is_cjk_disclaimer = (trimmed.starts_with('别') || trimmed.starts_with('不'))
            && trimmed
                .chars()
                .take(4)
                .any(|c| matches!(c, '碰' | '改' | '动'));
        if is_cjk_disclaimer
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

fn has_positional_or_negated_comment_ref(prompt_lower: &str) -> bool {
    if [
        "不是只",
        "不只是",
        "并非只",
        "不止",
        "除了注释",
        "not only ",
        "not just ",
        "more than comment",
        "below comment",
        "below the comment",
        "after comment",
        "after the comment",
        "above comment",
        "above the comment",
        "under the comment",
    ]
    .iter()
    .any(|neg| prompt_lower.contains(neg))
    {
        return true;
    }
    for (pos, _) in prompt_lower.match_indices("注释") {
        let after = prompt_lower[pos + "注释".len()..].trim_start();
        if after.starts_with(['下', '上', '后', '前', '旁', '内']) || after.starts_with("附近")
        {
            return true;
        }
    }
    false
}

#[rustfmt::skip]
const SUBSTANTIVE_CHANGE_MARKERS: &[&str] = &[
    "还要", "同时", "顺便", "并且", "新增", "实现", "重构", "迁移", "删除", "函数", "方法", "变量",
    "结构体", "分支", "返回值", "异常",
    " and ", " also ", "change ", "update ", "refactor", "implement", "add ", "remove ", "delete ",
    "function", "method", "variable", "struct", "return ", "branch", "auth", "middleware",
    "endpoint", "handler", "schema", "token", "query", "logic",
];

/// Returns true strictly when a prompt restricts editing to comment/spelling typos without touching code/logic,
/// rejecting positional references (e.g. `"注释下面那段函数"`) and mixed logic changes.
pub(crate) fn is_benign_non_logic_edit_prompt(prompt_lower: &str) -> bool {
    if has_positional_or_negated_comment_ref(prompt_lower) {
        return false;
    }
    let has_explicit_typo = prompt_lower.contains("错别字")
        || prompt_lower.contains("拼写")
        || prompt_lower.contains("typo");
    let has_comment_word = prompt_lower.contains("注释") || prompt_lower.contains("comment");
    let has_narrow_edit = prompt_lower.contains("只改注释")
        || prompt_lower.contains("仅改注释")
        || prompt_lower.contains("only fix comment")
        || prompt_lower.contains("only edit comment")
        || (has_comment_word && has_explicit_typo);
    if !has_narrow_edit {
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

/// Suppresses active `Adopt` rules mandating retention of deleted symbols or deleted module files
/// when verified absent from the caller's live worktree without triggering any directory walk.
pub(crate) fn is_stale_deleted_symbol_retention_rule_with_ctx(
    cwd: &Path,
    scope: &ResolvedScope,
    dec: &RecalledDecision,
    hook_ctx: &mut HookRenameContext,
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

    match hook_ctx.anchor_state(rel_path) {
        MissingAnchorState::Unverifiable | MissingAnchorState::MissingPath => false,
        MissingAnchorState::MissingInPopulatedDir => true,
        MissingAnchorState::LiveRegularFile => {
            let referenced_symbols = extract_retention_code_symbols(&dec.summary_text, rel_path);
            if referenced_symbols.is_empty() {
                return false;
            }
            let ContainedFileResolution::RegularFile(file_path) =
                resolve_contained_worktree_file(cwd, scope, rel_path)
            else {
                return false;
            };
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
