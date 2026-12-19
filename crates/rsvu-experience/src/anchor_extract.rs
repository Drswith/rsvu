//! Deterministic `TopicKey` structural anchor extraction, relocation detection, and command helpers.

use rsvu_core::{AnchorKind, TopicKey};

use crate::analyzer::TurnActionInput;

const FILE_DELETION_CUES: &[&str] = &[
    "整个删了",
    "删掉了",
    "全删了",
    "已删除",
    "删除了",
    "已移除",
    "废弃了",
    " was deleted",
    " is deleted",
    " was removed",
    " removed ",
];

const FILE_RELOCATION_CUES: &[&str] = &[
    "搬到",
    "迁到",
    "迁移到",
    "迁移至",
    "移到",
    "改到",
    "挪到",
    "moved to ",
    "migrated to ",
    "relocated to ",
];

/// Detects explicit cross-file deletion + relocation statements (e.g. `"core/refund.rs 整个删了，roundDue 搬到 ledger/dust.rs"`),
/// returning `(old_path_topic, new_path_topic)`.
#[must_use]
pub(crate) fn extract_relocation_paths(text: &str) -> Option<(TopicKey, TopicKey)> {
    let lower = text.to_lowercase();
    if !FILE_DELETION_CUES.iter().any(|c| lower.contains(c))
        || !FILE_RELOCATION_CUES.iter().any(|c| lower.contains(c))
    {
        return None;
    }
    let delimiters = |c: char| {
        c.is_whitespace()
            || matches!(
                c,
                '[' | ']'
                    | '('
                    | ')'
                    | '`'
                    | '"'
                    | '\''
                    | '，'
                    | '。'
                    | '；'
                    | '（'
                    | '）'
                    | '、'
                    | '：'
            )
    };
    let mut paths: Vec<&str> = Vec::new();
    for raw_tok in text.split(delimiters) {
        let tok = raw_tok
            .trim_start_matches([',', ';'])
            .trim_end_matches([',', '.', ';', ':', '：']);
        if looks_like_rel_file_path(tok) && !paths.contains(&tok) {
            paths.push(tok);
        }
    }
    if paths.len() < 2 {
        return None;
    }
    let old_tk = TopicKey::new(AnchorKind::RelPath, paths[0]).ok()?;
    let new_tk = TopicKey::new(AnchorKind::RelPath, paths[1]).ok()?;
    (old_tk != new_tk).then_some((old_tk, new_tk))
}

/// Extracts a deterministic `TopicKey` strictly from explicit structural anchors (`DRS-193` §4).
#[must_use]
pub fn extract_deterministic_topic_key(
    text: &str,
    actions: &[TurnActionInput],
) -> Option<TopicKey> {
    let delimiters = |c: char| {
        c.is_whitespace()
            || matches!(
                c,
                '[' | ']'
                    | '('
                    | ')'
                    | '`'
                    | '"'
                    | '\''
                    | '，'
                    | '。'
                    | '；'
                    | '（'
                    | '）'
                    | '、'
                    | '：'
            )
    };
    for raw_tok in text.split(delimiters) {
        let tok = raw_tok
            .trim_start_matches([',', ';'])
            .trim_end_matches([',', '.', ';', ':', '：']);
        if let Some(k) = parse_prefixed_anchor(tok) {
            return Some(k);
        }
    }

    if let Some((_, new_tk)) = extract_relocation_paths(text) {
        return Some(new_tk);
    }

    for raw_tok in text.split(delimiters) {
        let tok = raw_tok
            .trim_start_matches([',', ';'])
            .trim_end_matches([',', '.', ';', ':', '：']);
        if looks_like_rel_file_path(tok)
            && let Ok(k) = TopicKey::new(AnchorKind::RelPath, tok)
        {
            return Some(k);
        }
        if looks_like_error_code(tok)
            && let Ok(k) = TopicKey::new(AnchorKind::ErrorCode, tok)
        {
            return Some(k);
        }
        if tok.matches('_').count() >= 2
            && is_code_symbol_identifier(tok)
            && let Ok(k) = TopicKey::new(AnchorKind::Symbol, tok)
        {
            return Some(k);
        }
    }

    for act in actions {
        if let Some(rel) = act.rel_path.as_deref()
            && let Ok(k) = TopicKey::new(AnchorKind::RelPath, rel)
        {
            return Some(k);
        }
    }

    let mut parts = text.split('`');
    let _ = parts.next();
    while let Some(code_span) = parts.next() {
        let trimmed = code_span.trim();
        if let Some(k) = parse_prefixed_anchor(trimmed) {
            return Some(k);
        }
        if is_config_identifier(trimmed) {
            if let Ok(k) = TopicKey::new(AnchorKind::ConfigKey, trimmed) {
                return Some(k);
            }
        } else if is_code_symbol_identifier(trimmed)
            && let Ok(k) = TopicKey::new(AnchorKind::Symbol, trimmed)
        {
            return Some(k);
        }
        let _ = parts.next();
    }

    None
}

const ANAPHOR_CUES: &[&str] = &[
    "方案 a",
    "方案a",
    "方案 b",
    "方案b",
    "方案 x",
    "方案x",
    "该方案",
    "上述方案",
    "这个方案",
    "旧方案",
];

/// Resolves a deterministic `TopicKey` from a recent predecessor turn when the current turn uses
/// an explicit anaphor (`方案 A`, `该方案`) alongside shared domain terminology within `max_span`.
pub(crate) fn resolve_anaphor_topic_key(
    preceding_turns: &[crate::analyzer::TurnInput],
    current_seq: rsvu_core::TurnSeq,
    current_text: &str,
    max_span: u32,
    allow_qa_link: bool,
) -> Option<TopicKey> {
    let cur_lower = current_text.to_lowercase();
    let has_anaphor = ANAPHOR_CUES.iter().any(|c| cur_lower.contains(c));
    if !has_anaphor && !allow_qa_link {
        return None;
    }
    let eff_span = if has_anaphor {
        max_span
    } else {
        max_span.min(2)
    };
    for prev in preceding_turns.iter().rev() {
        if current_seq.as_u32().saturating_sub(prev.turn_seq.as_u32()) > eff_span {
            break;
        }
        if !has_anaphor
            && !(prev.role == "assistant"
                || prev.redacted_content.trim_end().ends_with('？')
                || prev.redacted_content.trim_end().ends_with('?'))
        {
            continue;
        }
        let Some(tk) = extract_deterministic_topic_key(&prev.redacted_content, &prev.actions)
        else {
            continue;
        };
        let prev_lower = prev.redacted_content.to_lowercase();
        if shares_technical_cue(&cur_lower, &prev_lower) {
            return Some(tk);
        }
    }
    None
}

/// Returns the first CamelCase symbol mentioned in an immediately related Q&A predecessor turn.
pub(crate) fn find_related_qa_symbol(
    preceding_turns: &[crate::analyzer::TurnInput],
    current_seq: rsvu_core::TurnSeq,
    current_text: &str,
    max_span: u32,
) -> Option<String> {
    let cur_lower = current_text.to_lowercase();
    for prev in preceding_turns.iter().rev() {
        if current_seq.as_u32().saturating_sub(prev.turn_seq.as_u32()) > max_span.min(2) {
            break;
        }
        let prev_lower = prev.redacted_content.to_lowercase();
        if !shares_technical_cue(&cur_lower, &prev_lower) {
            continue;
        }
        for tok in prev
            .redacted_content
            .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
        {
            if tok.len() >= 8
                && tok.chars().any(|c| c.is_ascii_lowercase())
                && tok.chars().filter(|c| c.is_ascii_uppercase()).count() >= 2
                && !current_text.contains(tok)
            {
                return Some(tok.to_owned());
            }
        }
    }
    None
}

fn shares_technical_cue(a_lower: &str, b_lower: &str) -> bool {
    for tok in a_lower.split(|c: char| !c.is_ascii_alphanumeric() && c != '_') {
        if tok.len() >= 3 && !matches!(tok, "for" | "the" | "and" | "not") && b_lower.contains(tok)
        {
            return true;
        }
    }
    let cur_cjk: Vec<char> = a_lower
        .chars()
        .filter(|c| ('\u{4E00}'..='\u{9FFF}').contains(c))
        .collect();
    for pair in cur_cjk.windows(2) {
        let bigram: String = pair.iter().collect();
        if !matches!(
            bigram.as_str(),
            "方案"
                | "暂时"
                | "采用"
                | "放弃"
                | "使用"
                | "问题"
                | "同步"
                | "写入"
                | "改用"
                | "确认"
                | "怎么"
                | "如何"
        ) && b_lower.contains(&bigram)
        {
            return true;
        }
    }
    false
}

pub(crate) fn parse_prefixed_anchor(tok: &str) -> Option<TopicKey> {
    if let Some(rest) = tok.strip_prefix("rule:") {
        return TopicKey::new(AnchorKind::RuleId, rest).ok();
    }
    if let Some(rest) = tok.strip_prefix("path:") {
        return TopicKey::new(AnchorKind::RelPath, rest).ok();
    }
    if let Some(rest) = tok.strip_prefix("cfg:") {
        return TopicKey::new(AnchorKind::ConfigKey, rest).ok();
    }
    if let Some(rest) = tok.strip_prefix("sym:") {
        return TopicKey::new(AnchorKind::Symbol, rest).ok();
    }
    if let Some(rest) = tok.strip_prefix("cmd:") {
        return TopicKey::new(AnchorKind::Command, rest).ok();
    }
    if let Some(rest) = tok.strip_prefix("err:") {
        return TopicKey::new(AnchorKind::ErrorCode, rest).ok();
    }
    None
}

fn looks_like_error_code(tok: &str) -> bool {
    (tok.starts_with("E_") || tok.starts_with("SQLITE_")) && is_config_identifier(tok)
}

fn looks_like_rel_file_path(tok: &str) -> bool {
    if tok.starts_with("http://") || tok.starts_with("https://") || tok.starts_with('/') {
        return false;
    }
    let Some((_, ext)) = tok.rsplit_once('.') else {
        return false;
    };
    tok.contains('/')
        && matches!(
            ext,
            "rs" | "toml"
                | "json"
                | "jsonl"
                | "sql"
                | "ts"
                | "tsx"
                | "js"
                | "go"
                | "py"
                | "md"
                | "yaml"
                | "yml"
                | "cc"
                | "cpp"
                | "c"
                | "h"
        )
}

fn is_config_identifier(s: &str) -> bool {
    s.len() >= 4
        && !s.contains(' ')
        && s.chars()
            .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_')
        && s.chars().any(|c| c.is_ascii_uppercase())
}

fn is_code_symbol_identifier(s: &str) -> bool {
    if s.len() < 3 || s.contains(' ') {
        return false;
    }
    let valid_chars = s
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == ':');
    let has_structure = s.contains('_')
        || s.contains("::")
        || (s.chars().any(|c| c.is_ascii_lowercase()) && s.chars().any(|c| c.is_ascii_uppercase()));
    valid_chars && has_structure
}

pub(crate) fn canonical_command_head(cmd: &str) -> &str {
    let trimmed = cmd.trim();
    let mut iter = trimmed.split_whitespace();
    let Some(first) = iter.next() else {
        return "";
    };
    if (first == "cargo" || first == "git")
        && let Some(sub) = iter.next()
    {
        let mut end_offset = (sub.as_ptr() as usize)
            .saturating_sub(trimmed.as_ptr() as usize)
            .saturating_add(sub.len());
        if first == "cargo"
            && matches!(sub, "test" | "bench")
            && let Some(target_arg) = iter.next()
            && !target_arg.starts_with('-')
            && target_arg
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | ':' | '/' | '.' | '-'))
        {
            let target_end = (target_arg.as_ptr() as usize)
                .saturating_sub(trimmed.as_ptr() as usize)
                .saturating_add(target_arg.len());
            if target_end <= trimmed.len() {
                end_offset = target_end;
            }
        }
        if end_offset <= trimmed.len() {
            return &trimmed[..end_offset];
        }
    }
    first
}

const DIRECTIVE_CLAIM_CUES: &[&str] = &[
    "确认：",
    "确认:",
    "确认规则",
    "拍板",
    "必须",
    "严禁",
    "禁止",
    "不允许",
    "不要用",
    "一律",
    "统一以",
    "统一使用",
    "统一用",
    "彻底删",
    "正式恢复",
    "恢复使用",
    "放弃方案",
    "定位到",
    "死锁根因",
    "root cause",
    "let's go with",
    "settled on",
    "revert to",
    "do not use",
    "always use",
    "must always",
];

pub(crate) fn compact_claim(text: &str) -> String {
    let collapsed: String = text
        .chars()
        .map(|c| if c == '\n' || c == '\r' { ' ' } else { c })
        .collect();
    let trimmed = collapsed.trim();
    if trimmed.chars().count() <= 200 {
        return trimmed.to_owned();
    }

    let clauses: Vec<&str> = text
        .split(['\n', '\r', '。', '；'])
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect();
    if clauses.len() >= 2 {
        let directive_clauses: Vec<&str> = clauses
            .iter()
            .copied()
            .filter(|cl| {
                let low = cl.to_lowercase();
                DIRECTIVE_CLAIM_CUES.iter().any(|cue| low.contains(cue))
            })
            .collect();
        if !directive_clauses.is_empty() && directive_clauses.len() < clauses.len() {
            let joined = directive_clauses.join("。");
            let count = joined.chars().count();
            if count <= 210 {
                return joined;
            }
            let skip = count.saturating_sub(210);
            return joined
                .chars()
                .skip(skip)
                .collect::<String>()
                .trim()
                .to_owned();
        }
    }

    trimmed
        .chars()
        .take(220)
        .collect::<String>()
        .trim()
        .to_owned()
}
