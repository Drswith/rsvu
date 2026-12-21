//! Unnumbered colloquial proposal/confirmation and multi-revision settlement resolvers.
//!
//! All lookbacks strictly enforce `cur_seq.saturating_sub(prev.turn_seq.as_u32()) <= max_span`
//! to preserve the `AGENTS.md` §4.3 prefix-freeze sliding-window equivalence invariant.

use rsvu_core::TopicKey;

use crate::TurnInput;
use crate::anchor_extract::extract_deterministic_topic_key;

const INQUIRY_OR_NEGATION_GUARDS: &[&str] = &[
    "do not",
    "don't",
    "dont",
    "never",
    "not ",
    "explain",
    "describe",
    "compare",
    "why ",
    "what if",
    "不要",
    "别",
    "不选",
    "不用",
    "不采用",
    "不是",
    "解释",
    "说明",
    "对比",
    "比较",
    "如果",
];

const SHORT_DEFAULT_CONFIRMATIONS: &[&str] = &[
    "就它",
    "就这个",
    "就这套",
    "就按这个",
    "就走这个",
    "按这个来",
    "yup",
    "yep",
    "that one",
    "go with that",
    "make that default",
];

const PROPOSAL_DEFAULT_CUES: &[&str] = &[
    "当默认",
    "作为默认",
    "设为默认",
    "默认走",
    "默认用",
    "as default",
    "by default",
    "default to ",
];

const LATTER_CUES: &[&str] = &[
    "后面那个",
    "后一个",
    "选后者",
    "用后者",
    "按后者",
    "the latter",
    "the second one",
];

const FORMER_CUES: &[&str] = &[
    "前面那个",
    "前一个",
    "选前者",
    "用前者",
    "按前者",
    "the former",
    "the first one",
];

const REVISION_FINALIZE_CUES: &[&str] = &[
    "定了",
    "敲定了",
    "定下来了",
    "还是选",
    "还是按",
    "还是用",
    "settled on",
];

fn has_enduring_artifact_adoption_cue(lower: &str) -> bool {
    let has_future_quantifier =
        lower.contains("往后") || lower.contains("以后") || lower.contains("统一");
    let has_deictic_ref = lower.contains("照这份")
        || lower.contains("照这版")
        || lower.contains("按这份")
        || lower.contains("按这版");
    (has_future_quantifier && has_deictic_ref)
        || lower.contains("照这份出")
        || lower.contains("use this version going forward")
        || lower.contains("standardize on this")
}

/// Resolves unnumbered colloquial proposal confirmations, binary `"或者"` alternatives,
/// enduring artifact adoptions, and same-window schedule/choice settlements.
pub(crate) fn resolve_colloquial_unnumbered_choice(
    turns: &[TurnInput],
    idx: usize,
    text: &str,
    max_span: u32,
) -> Option<(Option<TopicKey>, String)> {
    let trimmed = text.trim();
    if trimmed.is_empty() || trimmed.ends_with('?') || trimmed.ends_with('？') {
        return None;
    }
    let lower = trimmed.to_lowercase();
    if INQUIRY_OR_NEGATION_GUARDS.iter().any(|g| lower.contains(g)) {
        return None;
    }

    if let Some(res) = resolve_enduring_artifact_adoption(turns, idx, trimmed, &lower, max_span) {
        return Some(res);
    }
    if let Some(res) = resolve_default_proposal_confirmation(turns, idx, trimmed, &lower, max_span)
    {
        return Some(res);
    }
    if let Some(res) = resolve_unnumbered_binary_alternative(turns, idx, trimmed, &lower, max_span)
    {
        return Some(res);
    }
    resolve_revision_settlement_with_subject(turns, idx, trimmed, &lower, max_span)
}

fn resolve_enduring_artifact_adoption(
    turns: &[TurnInput],
    idx: usize,
    text: &str,
    lower: &str,
    max_span: u32,
) -> Option<(Option<TopicKey>, String)> {
    if !has_enduring_artifact_adoption_cue(lower) {
        return None;
    }
    let cur_seq = turns[idx].turn_seq.as_u32();
    let eff_span = max_span.min(3);
    let mut parts: Vec<String> = Vec::new();
    let mut tk = extract_deterministic_topic_key(text, &turns[idx].actions);

    for prev in turns[..idx].iter().rev() {
        if cur_seq.saturating_sub(prev.turn_seq.as_u32()) > eff_span {
            break;
        }
        if prev.role != "assistant" && prev.role != "user" {
            continue;
        }
        let p_trim = prev.redacted_content.trim();
        if p_trim.is_empty() || p_trim.ends_with('?') || p_trim.ends_with('？') {
            continue;
        }
        if tk.is_none() {
            tk = extract_deterministic_topic_key(p_trim, &prev.actions);
        }
        if prev.role == "assistant"
            || p_trim.contains("那就")
            || p_trim.contains("改成")
            || p_trim.contains("按 ")
        {
            parts.push(p_trim.trim_end_matches(['。', '.']).to_owned());
            if parts.len() >= 2 {
                break;
            }
        }
    }
    if parts.is_empty() {
        return None;
    }
    parts.reverse();
    let mut summary = format!("已拍板采用：{}（{}）", parts.join("；"), text);
    if let Some(subj) = find_recent_topic_subject(turns, idx, max_span)
        && !summary.contains(&subj)
    {
        summary = format!("[{subj}] {summary}");
    }
    Some((tk, summary))
}

fn resolve_default_proposal_confirmation(
    turns: &[TurnInput],
    idx: usize,
    text: &str,
    lower: &str,
    max_span: u32,
) -> Option<(Option<TopicKey>, String)> {
    let is_short_confirm = text.chars().count() <= 28
        && SHORT_DEFAULT_CONFIRMATIONS
            .iter()
            .any(|m| lower.contains(m));
    if !is_short_confirm {
        return None;
    }
    let cur_seq = turns[idx].turn_seq.as_u32();
    for prev in turns[..idx].iter().rev() {
        if cur_seq.saturating_sub(prev.turn_seq.as_u32()) > max_span.min(2) {
            break;
        }
        if prev.role != "assistant" {
            continue;
        }
        let p_trim = prev.redacted_content.trim();
        let p_low = p_trim.to_lowercase();
        let is_default_q = (p_trim.ends_with('?') || p_trim.ends_with('？'))
            && PROPOSAL_DEFAULT_CUES.iter().any(|c| p_low.contains(c));
        if !is_default_q {
            continue;
        }
        let clean_prop = p_trim.trim_end_matches(['?', '？', '。', '.']).trim();
        if clean_prop.chars().count() < 4 {
            continue;
        }
        let tk = extract_deterministic_topic_key(text, &turns[idx].actions)
            .or_else(|| extract_deterministic_topic_key(clean_prop, &prev.actions));
        let mut summary = format!("已拍板采用：{clean_prop}");
        if let Some(subj) = find_recent_topic_subject(turns, idx, max_span)
            && !summary.contains(&subj)
        {
            summary = format!("已拍板采用：{subj} {clean_prop}");
        }
        return Some((tk, summary));
    }
    None
}

fn resolve_unnumbered_binary_alternative(
    turns: &[TurnInput],
    idx: usize,
    text: &str,
    lower: &str,
    max_span: u32,
) -> Option<(Option<TopicKey>, String)> {
    let pick_latter = LATTER_CUES.iter().any(|c| lower.contains(c));
    let pick_former = FORMER_CUES.iter().any(|c| lower.contains(c));
    if pick_latter == pick_former {
        return None;
    }
    let cur_seq = turns[idx].turn_seq.as_u32();
    for prev in turns[..idx].iter().rev() {
        if cur_seq.saturating_sub(prev.turn_seq.as_u32()) > max_span.min(2) {
            break;
        }
        if prev.role != "assistant" {
            continue;
        }
        let asst = prev.redacted_content.trim();
        for sep in ["或者", "还是", " or "] {
            if let Some((left, right)) = asst.split_once(sep) {
                let chosen_raw = if pick_latter { right } else { left };
                let chosen = chosen_raw
                    .trim()
                    .trim_start_matches(['，', ',', '：', ':'])
                    .trim_end_matches(['。', '.', '？', '?'])
                    .trim();
                if chosen.chars().count() < 4 {
                    continue;
                }
                let tk = extract_deterministic_topic_key(text, &turns[idx].actions)
                    .or_else(|| extract_deterministic_topic_key(chosen, &[]));
                let mut summary = format!("已拍板采用：{chosen}");
                if let Some(subj) = find_recent_topic_subject(turns, idx, max_span)
                    && !summary.contains(&subj)
                {
                    summary = format!("已拍板采用：{subj} {chosen}");
                }
                return Some((tk, summary));
            }
        }
    }
    None
}

fn resolve_revision_settlement_with_subject(
    turns: &[TurnInput],
    idx: usize,
    text: &str,
    lower: &str,
    max_span: u32,
) -> Option<(Option<TopicKey>, String)> {
    if !REVISION_FINALIZE_CUES.iter().any(|c| lower.contains(c)) {
        return None;
    }
    let subj = find_recent_topic_subject(turns, idx, max_span)?;
    let tk = extract_deterministic_topic_key(text, &turns[idx].actions);
    let summary = if text.contains(&subj) {
        text.to_owned()
    } else {
        format!("[{subj}] {text}")
    };
    Some((tk, summary))
}

fn find_recent_topic_subject(turns: &[TurnInput], idx: usize, max_span: u32) -> Option<String> {
    let cur_seq = turns[idx].turn_seq.as_u32();
    const PIVOTS: &[&str] = &[
        "现在是",
        "目前是",
        "默认",
        "统一",
        "挪到",
        "挪",
        "改到",
        "改成",
        "定在",
    ];
    for prev in turns[..idx].iter().rev() {
        if cur_seq.saturating_sub(prev.turn_seq.as_u32()) > max_span {
            break;
        }
        if prev.role != "user" {
            continue;
        }
        let body = prev.redacted_content.trim();
        for &piv in PIVOTS {
            if let Some(pos) = body.find(piv) {
                let before = &body[..pos];
                let clause = before
                    .rsplit(['，', ',', '。', '；', ';'])
                    .next()
                    .unwrap_or(before)
                    .trim();
                let char_len = clause.chars().count();
                if (2..=20).contains(&char_len) {
                    return Some(clause.to_owned());
                }
            }
        }
    }
    None
}
