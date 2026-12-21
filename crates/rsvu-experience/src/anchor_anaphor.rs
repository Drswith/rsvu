//! Bounded sliding-window anaphor and Q&A predecessor topic linking (`DRS-199` / `DRS-289`).

use rsvu_core::{TopicKey, TurnSeq};

use crate::analyzer::TurnInput;
use crate::anchor_extract::extract_deterministic_topic_key;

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
    preceding_turns: &[TurnInput],
    current_seq: TurnSeq,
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
    preceding_turns: &[TurnInput],
    current_seq: TurnSeq,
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
