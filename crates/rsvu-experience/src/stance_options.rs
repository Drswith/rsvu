//! Multi-turn numbered (`1..=10`) and lettered (`A..=H`) option selection resolver (`DRS-227` / `DRS-289`).

use rsvu_core::TopicKey;

use crate::TurnInput;
use crate::anchor_extract::extract_deterministic_topic_key;
use crate::stance_options_letter::{
    OPT_LETTERS, extract_clause_letter_mask, extract_lettered_option_clause,
};

const ZH_NUMERALS: [char; 10] = ['一', '二', '三', '四', '五', '六', '七', '八', '九', '十'];
const EN_ORDINALS: [&str; 10] = [
    "first", "second", "third", "fourth", "fifth", "sixth", "seventh", "eighth", "ninth", "tenth",
];

#[derive(Clone, Copy)]
enum ChosenOption {
    Number(usize),
    Letter(usize),
}

/// Resolves a colloquial multi-turn option selection (`1..=10` or `A..=H`) against a recent
/// assistant proposal within `max_span`.
pub(crate) fn resolve_colloquial_option_choice(
    turns: &[TurnInput],
    idx: usize,
    text: &str,
    max_span: u32,
) -> Option<(Option<TopicKey>, String)> {
    let chosen = parse_unambiguous_affirmative_option(text)?;
    let cur_seq = turns[idx].turn_seq.as_u32();
    for prev in turns[..idx].iter().rev() {
        if cur_seq.saturating_sub(prev.turn_seq.as_u32()) > max_span.min(3) {
            break;
        }
        if prev.role != "assistant" {
            continue;
        }
        let extracted = match chosen {
            ChosenOption::Number(n) => extract_numbered_option_clause(&prev.redacted_content, n),
            ChosenOption::Letter(li) => extract_lettered_option_clause(&prev.redacted_content, li),
        };
        if let Some((preamble, clause)) = extracted {
            let tk = extract_deterministic_topic_key(text, &turns[idx].actions)
                .or_else(|| extract_deterministic_topic_key(&clause, &[]))
                .or_else(|| {
                    (!preamble.trim().is_empty())
                        .then(|| extract_deterministic_topic_key(preamble, &prev.actions))
                        .flatten()
                });
            return Some((tk, format!("已拍板采用：{clause}")));
        }
    }
    None
}

fn is_cjk_number_continuation(ch: char) -> bool {
    matches!(
        ch,
        '十' | '百' | '零' | '一' | '二' | '三' | '四' | '五' | '六' | '七' | '八' | '九'
    )
}

pub(crate) fn find_bounded_marker_pos(text: &str, marker: &str) -> Option<usize> {
    let last_ch = marker.chars().last()?;
    for (pos, _) in text.match_indices(marker) {
        let after = &text[pos + marker.len()..];
        let next_ch = after.chars().next();
        if last_ch.is_ascii_digit() && next_ch.is_some_and(|c| c.is_ascii_digit()) {
            continue;
        }
        if last_ch.is_ascii_alphabetic() && next_ch.is_some_and(|c| c.is_ascii_alphanumeric()) {
            continue;
        }
        if ZH_NUMERALS.iter().any(|&z| marker.ends_with(z))
            && next_ch.is_some_and(is_cjk_number_continuation)
        {
            continue;
        }
        return Some(pos);
    }
    None
}

fn parse_leading_index_1_to_10(s: &str) -> Option<(usize, &str)> {
    let trimmed = s.trim_start();
    let digits: String = trimmed.chars().take_while(|c| c.is_ascii_digit()).collect();
    if !digits.is_empty() {
        let num = digits.parse::<usize>().ok()?;
        return (1..=10)
            .contains(&num)
            .then_some((num, &trimmed[digits.len()..]));
    }
    for (i, &zh) in ZH_NUMERALS.iter().enumerate() {
        if let Some(rest) = trimmed.strip_prefix(zh)
            && !rest.chars().next().is_some_and(is_cjk_number_continuation)
        {
            return Some((i + 1, rest));
        }
    }
    None
}

fn extract_clause_number_mask(clause: &str) -> u16 {
    let mut mask = 0_u16;
    const ZH_VERBS: &[&str] = &["按", "选", "用", "采用", "定", "就", "走", ""];
    const ZH_DEICTICS: &[&str] = &["", "刚才", "上面", "前面", "你说的"];
    const ZH_CLASSIFIERS: &[char] = &['种', '个', '套', '条', '项'];

    for &verb in ZH_VERBS {
        for &deic in ZH_DEICTICS {
            let need_affirm = verb.is_empty() && deic.is_empty();
            let p_di = format!("{verb}{deic}第");
            for (pos, _) in clause.match_indices(&p_di) {
                let rest = &clause[pos + p_di.len()..];
                if let Some((num, after_num)) = parse_leading_index_1_to_10(rest) {
                    let after_trim = after_num.trim_start();
                    let has_clf = ZH_CLASSIFIERS.iter().any(|&c| after_trim.starts_with(c));
                    let has_affirm = ["就行", "就可以", "吧", "好了", "方案"]
                        .iter()
                        .any(|a| after_trim.contains(a));
                    if has_clf && (!need_affirm || has_affirm) {
                        mask |= 1_u16 << num;
                    }
                }
            }
            if !verb.is_empty() || !deic.is_empty() {
                let p_plan = format!("{verb}{deic}方案");
                for (pos, _) in clause.match_indices(&p_plan) {
                    let rest = &clause[pos + p_plan.len()..];
                    if let Some((num, _)) = parse_leading_index_1_to_10(rest) {
                        mask |= 1_u16 << num;
                    }
                }
            }
        }
    }

    const EN_VERBS: &[&str] = &[
        "go with ",
        "use ",
        "pick ",
        "choose ",
        "select ",
        "adopt ",
        "let's do ",
        "take ",
    ];
    for &ev in EN_VERBS {
        for (pos, _) in clause.match_indices(ev) {
            let rest = clause[pos + ev.len()..].trim_start();
            if let Some(after_opt) = rest.strip_prefix("option ")
                && let Some((num, _)) = parse_leading_index_1_to_10(after_opt)
            {
                mask |= 1_u16 << num;
            }
            if let Some(after_the) = rest.strip_prefix("the ") {
                for (i, &ord) in EN_ORDINALS.iter().enumerate() {
                    if let Some(tail) = after_the.strip_prefix(ord)
                        && (tail.starts_with(" option")
                            || tail.starts_with(" one")
                            || tail.starts_with(" approach")
                            || tail.trim().is_empty())
                    {
                        mask |= 1_u16 << (i + 1);
                    }
                }
            }
        }
    }
    mask
}

fn parse_unambiguous_affirmative_option(text: &str) -> Option<ChosenOption> {
    const CLAUSE_NEGATIONS: &[&str] = &[
        "do not",
        "don't",
        "dont",
        "never",
        "not ",
        "avoid",
        "reject",
        "skip",
        "drop",
        "不要",
        "别",
        "不选",
        "不用",
        "不采用",
        "不按",
        "放弃",
        "排除",
        "否决",
    ];
    const CLAUSE_INQUIRY_OR_COMPARE: &[&str] = &[
        "explain",
        "describe",
        "clarify",
        "compare",
        "elaborate",
        "tell me",
        "what about",
        "how does",
        "how would",
        "why ",
        "more detail",
        "pros and cons",
        "difference between",
        "解释",
        "说明",
        "介绍",
        "展开讲",
        "详细讲",
        "对比",
        "比较",
        "区别",
        "优缺点",
    ];

    let trimmed = text.trim();
    if trimmed.ends_with('?') || trimmed.ends_with('？') {
        return None;
    }
    let mut normalized = trimmed.to_lowercase();
    if CLAUSE_INQUIRY_OR_COMPARE
        .iter()
        .any(|q| normalized.contains(q))
    {
        return None;
    }
    for contrast in [" instead of ", " rather than ", " 而不是", " 而非"] {
        normalized = normalized.replace(contrast, "; do not ");
    }
    for sep in [". ", "!\n", "! "] {
        normalized = normalized.replace(sep, "; ");
    }

    let mut num_mask = 0_u16;
    let mut let_mask = 0_u16;
    for raw_clause in normalized.split([',', '，', ';', '；', '。', '\n', '\r', '！']) {
        let clause = raw_clause.trim();
        if clause.is_empty() || CLAUSE_NEGATIONS.iter().any(|n| clause.contains(n)) {
            continue;
        }
        num_mask |= extract_clause_number_mask(clause);
        let_mask |= extract_clause_letter_mask(clause);
    }

    if num_mask.count_ones() == 1 {
        let idx = num_mask.trailing_zeros() as usize;
        if (1..=10).contains(&idx) {
            return Some(ChosenOption::Number(idx));
        }
    }
    if num_mask == 0 && let_mask.count_ones() == 1 {
        let idx = let_mask.trailing_zeros() as usize;
        if idx < OPT_LETTERS.len() {
            return Some(ChosenOption::Letter(idx));
        }
    }
    None
}

fn option_markers_for(n: usize) -> Vec<String> {
    let zh = ZH_NUMERALS[n - 1];
    vec![
        format!("第{zh}种"),
        format!("第{zh}个"),
        format!("第{zh}套"),
        format!("第{n}种"),
        format!("第{n}个"),
        format!("第 {n} 种"),
        format!("第 {n} 个"),
        format!("方案{zh}"),
        format!("方案 {zh}"),
        format!("方案{n}"),
        format!("方案 {n}"),
        format!("Option {n}"),
        format!("option {n}"),
    ]
}

pub(crate) fn find_markdown_list_item_pos(
    text: &str,
    prefixes: &[String],
    digit_guard: bool,
) -> Option<usize> {
    let mut offset = 0_usize;
    for raw_line in text.split_inclusive('\n') {
        let ws_bytes = raw_line.len() - raw_line.trim_start().len();
        let trimmed = &raw_line[ws_bytes..];
        let body = trimmed
            .strip_prefix("- ")
            .or_else(|| trimmed.strip_prefix("* "))
            .unwrap_or(trimmed);
        let clean = body.strip_prefix("**").unwrap_or(body);
        let delta = ws_bytes + (trimmed.len() - clean.len());
        for p in prefixes {
            if let Some(after) = clean.strip_prefix(p.as_str()) {
                let after_bold = after.strip_prefix("**").unwrap_or(after);
                let bad_next = if digit_guard {
                    after_bold
                        .chars()
                        .next()
                        .is_some_and(|c| c.is_ascii_digit())
                } else {
                    after_bold
                        .chars()
                        .next()
                        .is_some_and(|c| c.is_ascii_alphanumeric())
                };
                if !bad_next {
                    return Some(offset + delta);
                }
            }
        }
        offset += raw_line.len();
    }
    None
}

fn find_option_start(text: &str, n: usize) -> Option<usize> {
    let inline = option_markers_for(n)
        .into_iter()
        .filter_map(|m| find_bounded_marker_pos(text, &m))
        .min();
    let list_p = [
        format!("{n}."),
        format!("{n})"),
        format!("({n})"),
        format!("{n}、"),
    ];
    match (inline, find_markdown_list_item_pos(text, &list_p, true)) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (Some(a), None) => Some(a),
        (None, Some(b)) => Some(b),
        (None, None) => None,
    }
}

fn extract_numbered_option_clause(asst_text: &str, option_num: usize) -> Option<(&str, String)> {
    if !(1..=10).contains(&option_num) {
        return None;
    }
    let preamble_end = (1..=10)
        .filter_map(|n| find_option_start(asst_text, n))
        .min()
        .unwrap_or(0);
    let start = find_option_start(asst_text, option_num)?;
    let tail = &asst_text[start..];
    let mut end = tail.len();
    for stop in ['。', '；', '\n', '\r'] {
        if let Some(pos) = tail.find(stop) {
            end = end.min(pos);
        }
    }
    for next_n in (option_num + 1)..=10 {
        if let Some(pos) = find_option_start(tail, next_n)
            && pos > 0
        {
            end = end.min(pos);
        }
    }
    for rec in ["推荐第", "建议选第", "I recommend "] {
        if let Some(pos) = tail.find(rec)
            && pos > 0
        {
            end = end.min(pos);
        }
    }
    let cleaned = tail[..end]
        .trim()
        .trim_end_matches(['，', ',', ';', '；', '.']);
    (cleaned.chars().count() >= 4).then(|| (&asst_text[..preamble_end], cleaned.to_owned()))
}
