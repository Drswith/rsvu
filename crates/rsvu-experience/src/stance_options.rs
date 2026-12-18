//! Colloquial multi-turn numbered option selection resolver (`DRS-227`).

use rsvu_core::TopicKey;

use crate::TurnInput;
use crate::anchor_extract::extract_deterministic_topic_key;

/// Resolves a colloquial multi-turn option selection (e.g. `"按第二种改吧"`, `"选方案一"`, `"go with option 2"`)
/// against the immediately preceding assistant proposal within `max_span`, rejecting negated or ambiguous mentions.
pub(crate) fn resolve_colloquial_option_choice(
    turns: &[TurnInput],
    idx: usize,
    text: &str,
    max_span: u32,
) -> Option<(Option<TopicKey>, String)> {
    let chosen_idx = parse_unambiguous_affirmative_option(text)?;

    let cur_seq = turns[idx].turn_seq.as_u32();
    for prev in turns[..idx].iter().rev() {
        if cur_seq.saturating_sub(prev.turn_seq.as_u32()) > max_span.min(3) {
            break;
        }
        if prev.role != "assistant" {
            continue;
        }
        if let Some((preamble, clause)) =
            extract_numbered_option_clause(&prev.redacted_content, chosen_idx)
        {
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

fn contains_bounded_option_phrase(haystack: &str, needle: &str) -> bool {
    let Some(last_ch) = needle.chars().last() else {
        return false;
    };
    for (pos, _) in haystack.match_indices(needle) {
        let after = &haystack[pos + needle.len()..];
        let next_ch = after.chars().next();
        if last_ch.is_ascii_digit() && next_ch.is_some_and(|c| c.is_ascii_digit()) {
            continue;
        }
        if matches!(last_ch, '一' | '二' | '三')
            && next_ch.is_some_and(|c| {
                matches!(
                    c,
                    '十' | '百'
                        | '零'
                        | '一'
                        | '二'
                        | '三'
                        | '四'
                        | '五'
                        | '六'
                        | '七'
                        | '八'
                        | '九'
                )
            })
        {
            continue;
        }
        return true;
    }
    false
}

fn has_unsupported_option_ordinal(clause: &str) -> bool {
    const UNSUPPORTED_WORDS: &[&str] = &[
        "第三种",
        "第四种",
        "第五种",
        "第六种",
        "第七种",
        "第八种",
        "第九种",
        "第十种",
        "方案三",
        "方案四",
        "方案五",
        "方案六",
        "方案七",
        "方案八",
        "方案九",
        "方案十",
        "third option",
        "fourth option",
        "fifth option",
        "sixth option",
    ];
    if UNSUPPORTED_WORDS.iter().any(|w| clause.contains(w)) {
        return true;
    }
    for prefix in ["option ", "方案", "第"] {
        for (pos, _) in clause.match_indices(prefix) {
            let rest = clause[pos + prefix.len()..].trim_start();
            let digits: String = rest.chars().take_while(|c| c.is_ascii_digit()).collect();
            if !digits.is_empty()
                && let Ok(num) = digits.parse::<u32>()
                && num != 1
                && num != 2
            {
                return true;
            }
        }
    }
    false
}

fn parse_unambiguous_affirmative_option(text: &str) -> Option<usize> {
    const OPT1_AFFIRM: &[&str] = &[
        "按第一种",
        "选第一种",
        "用第一种",
        "采用第一种",
        "定第一种",
        "就第一种",
        "按方案一",
        "选方案一",
        "用方案一",
        "采用方案一",
        "定方案一",
        "就方案一",
        "按方案1",
        "选方案1",
        "用方案1",
        "采用方案1",
        "go with option 1",
        "use option 1",
        "pick option 1",
        "choose option 1",
        "select option 1",
        "adopt option 1",
        "let's do option 1",
        "go with the first option",
        "use the first option",
        "pick the first option",
        "choose the first option",
        "select the first option",
        "adopt the first option",
    ];
    const OPT2_AFFIRM: &[&str] = &[
        "按第二种",
        "选第二种",
        "用第二种",
        "采用第二种",
        "定第二种",
        "就第二种",
        "按方案二",
        "选方案二",
        "用方案二",
        "采用方案二",
        "定方案二",
        "就方案二",
        "按方案2",
        "选方案2",
        "用方案2",
        "采用方案2",
        "go with option 2",
        "use option 2",
        "pick option 2",
        "choose option 2",
        "select option 2",
        "adopt option 2",
        "let's do option 2",
        "go with the second option",
        "use the second option",
        "pick the second option",
        "choose the second option",
        "select the second option",
        "adopt the second option",
    ];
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

    let mut normalized = text.to_lowercase();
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

    let mut chosen_mask = 0_u8;
    for raw_clause in normalized.split([',', '，', ';', '；', '。', '\n', '\r', '！']) {
        let clause = raw_clause.trim();
        if clause.is_empty() || CLAUSE_NEGATIONS.iter().any(|n| clause.contains(n)) {
            continue;
        }
        if has_unsupported_option_ordinal(clause) {
            chosen_mask |= 0b100;
        }
        if OPT1_AFFIRM
            .iter()
            .any(|m| contains_bounded_option_phrase(clause, m))
        {
            chosen_mask |= 0b001;
        }
        if OPT2_AFFIRM
            .iter()
            .any(|m| contains_bounded_option_phrase(clause, m))
        {
            chosen_mask |= 0b010;
        }
    }

    match chosen_mask {
        0b001 => Some(1),
        0b010 => Some(2),
        _ => None,
    }
}

fn find_bounded_marker_pos(text: &str, marker: &str) -> Option<usize> {
    let last_ch = marker.chars().last()?;
    for (pos, _) in text.match_indices(marker) {
        let after = &text[pos + marker.len()..];
        let next_ch = after.chars().next();
        if last_ch.is_ascii_digit() && next_ch.is_some_and(|c| c.is_ascii_digit()) {
            continue;
        }
        if matches!(last_ch, '一' | '二' | '三')
            && next_ch.is_some_and(|c| {
                matches!(
                    c,
                    '十' | '百'
                        | '零'
                        | '一'
                        | '二'
                        | '三'
                        | '四'
                        | '五'
                        | '六'
                        | '七'
                        | '八'
                        | '九'
                )
            })
        {
            continue;
        }
        return Some(pos);
    }
    None
}

fn extract_numbered_option_clause(asst_text: &str, option_num: usize) -> Option<(&str, String)> {
    const ALL_FIRST_MARKERS: &[&str] = &[
        "第一种",
        "方案一",
        "方案1",
        "Option 1",
        "option 1",
        "第二种",
        "方案二",
        "方案2",
        "Option 2",
        "option 2",
    ];
    let markers: &[&str] = if option_num == 1 {
        &["第一种", "方案一", "方案1", "Option 1", "option 1"]
    } else {
        &["第二种", "方案二", "方案2", "Option 2", "option 2"]
    };
    let next_markers: &[&str] = if option_num == 1 {
        &[
            "第二种",
            "方案二",
            "方案2",
            "Option 2",
            "option 2",
            "第三种",
            "方案三",
            "方案3",
            "Option 3",
            "option 3",
            "推荐第",
        ]
    } else {
        &[
            "第三种",
            "方案三",
            "方案3",
            "Option 3",
            "option 3",
            "第四种",
            "方案四",
            "方案4",
            "Option 4",
            "option 4",
            "推荐第",
        ]
    };

    let preamble_end = ALL_FIRST_MARKERS
        .iter()
        .filter_map(|m| find_bounded_marker_pos(asst_text, m))
        .min()
        .unwrap_or(0);
    let preamble = &asst_text[..preamble_end];

    let start = markers
        .iter()
        .filter_map(|m| find_bounded_marker_pos(asst_text, m))
        .min()?;
    let tail = &asst_text[start..];
    let mut end = tail.len();
    for stop in ['。', '；', '\n', '\r'] {
        if let Some(pos) = tail.find(stop) {
            end = end.min(pos);
        }
    }
    for nm in next_markers {
        if let Some(pos) = find_bounded_marker_pos(tail, nm)
            && pos > 0
        {
            end = end.min(pos);
        }
    }
    let cleaned = tail[..end]
        .trim()
        .trim_end_matches(['，', ',', ';', '；', '.']);
    (cleaned.chars().count() >= 6).then(|| (preamble, cleaned.to_owned()))
}
