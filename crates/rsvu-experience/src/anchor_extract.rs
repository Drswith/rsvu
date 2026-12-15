//! Deterministic `TopicKey` structural anchor extraction and command normalization helpers.

use rsvu_core::{AnchorKind, TopicKey};

use crate::analyzer::TurnActionInput;

/// Extracts a deterministic `TopicKey` strictly from explicit structural anchors (`DRS-193` §4).
#[must_use]
pub fn extract_deterministic_topic_key(
    text: &str,
    actions: &[TurnActionInput],
) -> Option<TopicKey> {
    for raw_tok in text.split(|c: char| {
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
    }) {
        let tok = raw_tok
            .trim_start_matches([',', ';'])
            .trim_end_matches([',', '.', ';', ':', '：']);
        if let Some(k) = parse_prefixed_anchor(tok) {
            return Some(k);
        }
        if looks_like_rel_file_path(tok)
            && let Ok(k) = TopicKey::new(AnchorKind::RelPath, tok)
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
) -> Option<TopicKey> {
    let cur_lower = current_text.to_lowercase();
    if !ANAPHOR_CUES.iter().any(|c| cur_lower.contains(c)) {
        return None;
    }
    for prev in preceding_turns.iter().rev() {
        if current_seq.as_u32().saturating_sub(prev.turn_seq.as_u32()) > max_span {
            break;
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
            "方案" | "暂时" | "采用" | "放弃" | "使用" | "问题" | "同步" | "写入" | "改用"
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
    None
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
        let end_offset = (sub.as_ptr() as usize)
            .saturating_sub(trimmed.as_ptr() as usize)
            .saturating_add(sub.len());
        if end_offset <= trimmed.len() {
            return &trimmed[..end_offset];
        }
    }
    first
}

pub(crate) fn compact_claim(text: &str) -> String {
    let single_line: String = text
        .chars()
        .map(|c| if c == '\n' || c == '\r' { ' ' } else { c })
        .take(220)
        .collect();
    single_line.trim().to_owned()
}
