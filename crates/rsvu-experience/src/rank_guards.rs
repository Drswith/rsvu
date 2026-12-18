//! Benign comment-edit suppression, live-workspace zombie symbol checks, and tight-budget formatting.

use std::fs::{self, File};
use std::io::Read;
use std::path::{Component, Path, PathBuf};

use rsvu_core::ResolvedScope;

use crate::model::{CandidatePolarity, ConfirmationState, RecalledDecision};

const MAX_WORKSPACE_FILE_CHECK_BYTES: u64 = 256 * 1024;

const BENIGN_COMMENT_ONLY_CUES: &[&str] = &[
    "只改注释",
    "仅改注释",
    "注释错别字",
    "拼写注释",
    "typo in comment",
    "comment typo",
];

const BENIGN_NON_LOGIC_GUARDS: &[&str] = &[
    "别碰任何业务逻辑",
    "别碰业务逻辑",
    "别碰任何逻辑",
    "别碰逻辑",
    "不改任何逻辑",
    "不改业务逻辑",
    "不改逻辑",
    "不要改逻辑",
    "without touching logic",
    "without changing logic",
    "do not touch logic",
];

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
    let has_comment_cue = BENIGN_COMMENT_ONLY_CUES
        .iter()
        .any(|cue| prompt_lower.contains(cue))
        || ((prompt_lower.contains("只改") || prompt_lower.contains("only fix"))
            && (prompt_lower.contains("注释") || prompt_lower.contains("comment"))
            && (prompt_lower.contains("错别字") || prompt_lower.contains("typo")));
    if !has_comment_cue {
        return false;
    }
    let mut scrubbed = prompt_lower.to_owned();
    for guard in BENIGN_NON_LOGIC_GUARDS {
        scrubbed = scrubbed.replace(guard, " ");
    }
    !SUBSTANTIVE_CHANGE_MARKERS
        .iter()
        .any(|m| scrubbed.contains(m))
}

/// Returns true when an active `Adopt` rule mandates retaining a specific `snake_case` symbol in a
/// `path:` file strictly contained inside the caller's canonical worktree and that file no longer
/// contains the symbol.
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
    let mandates_retention = ["必须保留", "保留 ", "must keep", "must retain"]
        .iter()
        .any(|m| low.contains(m));
    if !mandates_retention {
        return false;
    }

    let referenced_symbols: Vec<&str> = dec
        .summary_text
        .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
        .filter(|tok| {
            tok.len() >= 8
                && tok.contains('_')
                && tok.chars().any(|c| c.is_ascii_alphabetic())
                && !rel_path.contains(tok)
        })
        .collect();
    if referenced_symbols.is_empty() {
        return false;
    }

    let Some(file_path) = resolve_contained_worktree_file(cwd, scope, rel_path) else {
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
    referenced_symbols.iter().all(|sym| !src_text.contains(sym))
}

fn resolve_contained_worktree_file(
    cwd: &Path,
    scope: &ResolvedScope,
    rel_path: &str,
) -> Option<PathBuf> {
    let trimmed = rel_path.trim();
    if trimmed.is_empty() {
        return None;
    }
    let rel = Path::new(trimmed);
    let mut normal_segments = Vec::new();
    for comp in rel.components() {
        match comp {
            Component::Normal(seg) if !seg.is_empty() => normal_segments.push(seg),
            _ => return None,
        }
    }
    if normal_segments.is_empty() {
        return None;
    }

    let canon_root = derive_canonical_worktree_root(cwd, scope)?;
    let mut cur = canon_root.clone();
    for seg in normal_segments {
        cur.push(seg);
        let meta = fs::symlink_metadata(&cur).ok()?;
        if meta.file_type().is_symlink() {
            return None;
        }
    }
    let canon_target = fs::canonicalize(&cur).ok()?;
    canon_target
        .starts_with(&canon_root)
        .then_some(canon_target)
}

fn derive_canonical_worktree_root(cwd: &Path, scope: &ResolvedScope) -> Option<PathBuf> {
    let mut root = fs::canonicalize(cwd).ok()?;
    if let Some(sub) = scope.subpath.as_deref() {
        for _ in sub.split('/').filter(|s| !s.is_empty()) {
            root = root.parent()?.to_path_buf();
        }
    }
    fs::canonicalize(root).ok()
}

/// Bridges compound engineering symptom descriptions to architectural mechanism terms when at least
/// one lexical overlap span already exists (`independent_spans >= 1`).
pub(crate) fn symptom_mechanism_bridge_bonus(
    prompt_lower: &str,
    summary_lower: &str,
    independent_spans: usize,
) -> i32 {
    if independent_spans == 0 {
        return 0;
    }
    let auth_drop_symptom = ["掉线", "踢回", "退出登录", "logged out", "kicked to login"]
        .iter()
        .any(|k| prompt_lower.contains(k));
    let auth_refresh_mech = ["刷新令牌", "鉴权", "互斥", "refresh token", "mutex"]
        .iter()
        .any(|k| summary_lower.contains(k));
    if auth_drop_symptom && auth_refresh_mech {
        return 12;
    }

    let hang_symptom = ["卡死", "卡住", "无响应", "deadlock", "stuck"]
        .iter()
        .any(|k| prompt_lower.contains(k));
    let lock_mech = ["死锁", "持锁", "连接锁", ".await"]
        .iter()
        .any(|k| summary_lower.contains(k));
    if hang_symptom && lock_mech {
        return 12;
    }
    0
}

/// Formats a single decision line under tight `--max-chars` budgets without silently dropping Top-1 to 0 bytes.
pub(crate) fn format_compact_top1_line(
    item: &RecalledDecision,
    max_chars: usize,
) -> Option<String> {
    let ev = item.evidence.first()?;
    let tag = match (item.confirmation, item.polarity) {
        (ConfirmationState::Confirmed, CandidatePolarity::Adopt) => "CONFIRMED RULE",
        (ConfirmationState::Confirmed, CandidatePolarity::Abandon) => "CONFIRMED AVOID",
        (ConfirmationState::Inferred, CandidatePolarity::Adopt) => "EXPERIENCE",
        (ConfirmationState::Inferred, CandidatePolarity::Abandon) => "CAUTION",
    };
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
