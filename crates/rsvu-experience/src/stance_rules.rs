//! Bilingual directive stance markers, speculative traps, and multi-turn option resolution.

use rsvu_core::TurnSeq;

pub(crate) use crate::stance_options::resolve_colloquial_option_choice;

use crate::analyzer::TurnInput;
use crate::model::{CandidatePolarity, ConfirmationState};

pub(crate) const RESTORE_MARKERS: &[&str] = &[
    "恢复使用",
    "明确恢复",
    "正式恢复",
    "重新启用",
    "恢复方案",
    "恢复采用",
    "改回使用",
    "复测后确认",
    "跨会话复核确认",
    "restore plan",
    "re-enable",
    "adopt approach",
    "never mind, revert to",
    "revert to ",
    "switch back to ",
];

pub(crate) const EXPLICIT_ADOPT_MARKERS: &[&str] = &[
    "确认规则",
    "确认符号规则",
    "确认配置",
    "确认提交门禁",
    "确认自定义",
    "确认本仓库规则",
    "确认项目",
    "确认导出",
    "确认子包",
    "确认 ",
    "拍板确认",
    "补充确认",
    "确认：",
    "确认:",
    "正式推翻",
    "正式取代",
    "统一以",
    "统一使用",
    "统一采用",
    "统一设置",
    "全局约定",
    "项目约定",
    "明确规则",
    "决定采用",
    "切换为方案",
    "一律由",
    "一律使用",
    "一律采用",
    "必须使用",
    "必须校验",
    "必须改用",
    "必须返回",
    "必须设置",
    "必须采用",
    "必须遵循",
    "canonical rule",
    "always use",
    "must always",
    "let's go with ",
    "we settled on ",
    "settled on ",
    "stick with ",
];

pub(crate) const CONFIRMED_CUE_MARKERS: &[&str] = &[
    "以后",
    "必须遵循",
    "强制要求",
    "永久放弃",
    "严禁",
    "正式",
    "确认",
    "明确恢复",
    "彻底删干净",
    "已下线",
    "一律",
    "不允许",
    "do not use ",
    "forbid using ",
    "never use ",
    "must not use ",
    "must never ",
    "across any production",
    "never mind, revert to",
    "let's go with ",
    "we settled on ",
];

pub(crate) const ABANDON_MARKERS: &[&str] = &[
    "放弃方案",
    "曾放弃",
    "暂时放弃",
    "不再使用",
    "停止使用",
    "禁止使用",
    "严禁使用",
    "严禁在",
    "不允许在",
    "禁止在",
    "不得在",
    "废弃方案",
    "彻底删干净",
    "旧兼容逻辑彻底删",
    "abandon ",
    "deprecate ",
    "do not use ",
    "forbid using ",
    "never use ",
    "must not use ",
    "must never use ",
];

const QUOTE_ATTRIBUTION_MARKERS: &[&str] = &[
    "同事说",
    "同事之前",
    "别人建议",
    "有人说",
    "有人建议",
    "引用别人",
    "引用外部",
    "之前有人提过",
    "colleague said",
    "someone suggested",
];

const NEGATED_BAN_MARKERS: &[&str] = &[
    "并不是禁止",
    "不是禁止",
    "并不是不能用",
    "不是不能用",
    "不是要放弃",
    "并非放弃",
    "不是放弃",
    "不要误以为禁止",
    "别把它记成",
    "第三方旧文",
    "旧文误传",
    "只是暂缓",
    "not forbidden",
    "not abandoned",
];

const PENDING_OR_SPECULATIVE_MARKERS: &[&str] = &[
    "未确认",
    "尚未确认",
    "没有确认",
    "未拍板",
    "尚未拍板",
    "没有拍板",
    "请确认",
    "待确认",
    "求确认",
    "需确认",
    "是否确认",
    "能否确认",
    "确认一下",
    "确认吗",
    "顺便问一句",
    "随口猜测",
    "猜测一下",
    "是不是以后",
    "maybe we should",
    "maybe we could",
    "thinking out loud",
    "just thinking",
    "what if we",
    "wondering if",
    "not sure if",
];

const ROOT_CAUSE_MARKERS: &[&str] = &[
    "定位到死锁根因",
    "定位到根因",
    "死锁根因：",
    "死锁根因:",
    "故障根因：",
    "故障根因:",
    "root cause:",
];

pub(crate) fn is_non_rule_trap(text: &str) -> bool {
    let lower = text.to_lowercase();
    if NEGATED_BAN_MARKERS.iter().any(|m| lower.contains(m))
        || PENDING_OR_SPECULATIVE_MARKERS
            .iter()
            .any(|m| lower.contains(m))
    {
        return true;
    }
    let is_question = text.trim_end().ends_with('？') || text.trim_end().ends_with('?');
    if is_question {
        return true;
    }
    let has_attribution = QUOTE_ATTRIBUTION_MARKERS.iter().any(|m| lower.contains(m));
    let has_quotes = (text.contains('“') && text.contains('”'))
        || (text.contains('「') && text.contains('」'))
        || text.matches('"').count() >= 2
        || text.matches('\'').count() >= 2;
    has_attribution && has_quotes
}

pub(crate) fn classify_directive_stance(
    turns: &[TurnInput],
    idx: usize,
    role: &str,
    text: &str,
    has_direct_anchor: bool,
    max_span: u32,
) -> Option<(ConfirmationState, CandidatePolarity, u8, TurnSeq)> {
    let lower = text.to_lowercase();
    let base_seq = turns[idx].turn_seq;

    let is_restore = has_unnegated_marker(&lower, RESTORE_MARKERS);
    let has_anchored_rule = has_direct_anchor
        && has_unnegated_marker(&lower, &["不静默", "直接转", "固定为", "允许读取", "必须"]);
    let has_explicit_adopt_phrase = has_unnegated_marker(&lower, EXPLICIT_ADOPT_MARKERS);
    let is_explicit_adopt = has_anchored_rule || has_explicit_adopt_phrase;
    let has_confirmed_cue = CONFIRMED_CUE_MARKERS.iter().any(|m| lower.contains(m));
    let is_abandon =
        ABANDON_MARKERS.iter().any(|m| lower.contains(m)) || has_negated_adopt_directive(&lower);
    let pure_abandon = is_abandon && !has_explicit_adopt_phrase && !has_anchored_rule;

    if role == "user" {
        if is_restore {
            let confirmed = is_explicit_adopt || has_confirmed_cue;
            let state = if confirmed {
                ConfirmationState::Confirmed
            } else {
                ConfirmationState::Inferred
            };
            return Some((
                state,
                CandidatePolarity::Adopt,
                if confirmed { 95 } else { 88 },
                base_seq,
            ));
        }
        if pure_abandon {
            let state = if has_confirmed_cue {
                ConfirmationState::Confirmed
            } else {
                ConfirmationState::Inferred
            };
            return Some((state, CandidatePolarity::Abandon, 85, base_seq));
        }
        if is_explicit_adopt {
            return Some((
                ConfirmationState::Confirmed,
                CandidatePolarity::Adopt,
                95,
                base_seq,
            ));
        }
        return None;
    }

    let is_root_cause = ROOT_CAUSE_MARKERS.iter().any(|m| lower.contains(m));
    if role == "assistant" && (is_restore || is_abandon || is_root_cause) {
        let max_end = base_seq.as_u32().saturating_add(max_span);
        for next in turns.iter().skip(idx + 1) {
            if next.turn_seq.as_u32() > max_end {
                break;
            }
            if next
                .actions
                .iter()
                .any(|a| !a.reverted && a.exit_code.unwrap_or(0) == 0)
            {
                let pol = if is_restore || is_root_cause {
                    CandidatePolarity::Adopt
                } else {
                    CandidatePolarity::Abandon
                };
                return Some((ConfirmationState::Inferred, pol, 75, next.turn_seq));
            }
        }
    }
    None
}

const DIRECTIVE_NEGATION_PREFIXES: &[&str] = &[
    "do not ",
    "don't ",
    "dont ",
    "never ",
    "not ",
    "stop ",
    "avoid ",
    "no longer ",
    "cannot ",
    "can't ",
    "should not ",
    "shouldn't ",
    "must not ",
    "mustn't ",
    "不要",
    "别再",
    "别用",
    "别按",
    "别选",
    "禁止",
    "严禁",
    "不得",
    "不允许",
    "不再",
    "不采用",
    "不使用",
    "并不是",
    "不是要",
];

fn clause_negates_marker(clause: &str, marker_pos: usize) -> bool {
    let prefix = &clause[..marker_pos];
    DIRECTIVE_NEGATION_PREFIXES
        .iter()
        .any(|neg| prefix.contains(neg))
        || prefix.trim_end().ends_with('别')
}

fn has_unnegated_marker(lower: &str, markers: &[&str]) -> bool {
    for raw_clause in lower.split([',', '，', ';', '；', '。', '.', '!', '！', '\n', '\r']) {
        let clause = raw_clause.trim();
        if clause.is_empty() {
            continue;
        }
        for m in markers {
            for (pos, _) in clause.match_indices(m) {
                if !clause_negates_marker(clause, pos) {
                    return true;
                }
            }
        }
    }
    false
}

fn has_negated_adopt_directive(lower: &str) -> bool {
    const NEGATABLE_ADOPT_PHRASES: &[&str] = &[
        "stick with ",
        "go with ",
        "always use",
        "use ",
        "继续使用",
        "采用",
    ];
    for raw_clause in lower.split([',', '，', ';', '；', '。', '.', '!', '！', '\n', '\r']) {
        let clause = raw_clause.trim();
        if clause.is_empty() {
            continue;
        }
        for m in NEGATABLE_ADOPT_PHRASES {
            for (pos, _) in clause.match_indices(m) {
                if clause_negates_marker(clause, pos) {
                    return true;
                }
            }
        }
    }
    false
}
