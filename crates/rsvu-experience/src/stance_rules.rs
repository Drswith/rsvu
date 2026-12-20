//! Bilingual directive stance markers, speculative traps, and structural modality integration.

use rsvu_core::TurnSeq;

pub(crate) use crate::stance_colloquial::resolve_colloquial_unnumbered_choice;
pub(crate) use crate::stance_options::resolve_colloquial_option_choice;

use crate::analyzer::TurnInput;
use crate::model::{CandidatePolarity, ConfirmationState};
use crate::stance_modality::{
    has_hedging_or_deferred_decision, has_implicit_replacement_directive,
    has_interrogative_confirm_check, has_schedule_shift_verb, is_one_shot_ephemeral_bypass,
    is_scoped_exception_claim, is_time_or_condition_bounded,
};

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
    "revert to ",
    "switch back to ",
];

pub(crate) const EXPLICIT_ADOPT_MARKERS: &[&str] = &[
    "全局约定",
    "项目约定",
    "明确规则",
    "决定采用",
    "切换为方案",
    "正式推翻",
    "正式取代",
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
    "强制要求",
    "永久放弃",
    "严禁",
    "禁止",
    "不要用",
    "正式",
    "确认",
    "明确恢复",
    "彻底删",
    "已下线",
    "一律",
    "统一",
    "不允许",
    "do not use ",
    "forbid using ",
    "never use ",
    "must not use ",
    "must never ",
    "revert to ",
    "let's go with ",
    "we settled on ",
];

pub(crate) const ABANDON_MARKERS: &[&str] = &[
    "放弃方案",
    "曾放弃",
    "暂时放弃",
    "不再使用",
    "停止使用",
    "禁止用",
    "禁止使用",
    "禁止在",
    "严禁",
    "不要用",
    "不要使用",
    "不得",
    "不允许",
    "废弃方案",
    "彻底删",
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
    "不是禁止",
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
    "没有确认",
    "未拍板",
    "没有拍板",
    "请确认",
    "待确认",
    "求确认",
    "需确认",
    "是否确认",
    "能否确认",
    "确认吗",
    "顺便问一句",
    "随口猜测",
    "猜测一下",
    "是不是以后",
    "把草案写成",
    "写成草案",
    "草案：",
    "草案:",
    "如果改成",
    "要是改成",
    "maybe we should",
    "maybe we could",
    "thinking out loud",
    "just thinking",
    "what if we",
    "wondering if",
    "not sure if",
];

const ROOT_CAUSE_MARKERS: &[&str] = &["定位到", "根因：", "根因:", "故障根因", "root cause:"];

pub(crate) fn is_temporary_exception(text: &str) -> bool {
    is_one_shot_ephemeral_bypass(text)
}

pub(crate) fn is_non_rule_trap(text: &str) -> bool {
    let lower = text.to_lowercase();
    if NEGATED_BAN_MARKERS.iter().any(|m| lower.contains(m))
        || PENDING_OR_SPECULATIVE_MARKERS
            .iter()
            .any(|m| lower.contains(m))
        || has_interrogative_confirm_check(text)
        || has_hedging_or_deferred_decision(text)
    {
        return true;
    }
    let trimmed = text.trim_end();
    if trimmed.ends_with('？') || trimmed.ends_with('?') {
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
    if is_temporary_exception(text) {
        return None;
    }
    let lower = text.to_lowercase();
    let base_seq = turns[idx].turn_seq;
    let downgrade_to_inferred =
        is_time_or_condition_bounded(text) || is_scoped_exception_claim(text);

    let is_restore = has_unnegated_marker(&lower, RESTORE_MARKERS);
    let has_anchored_rule = has_direct_anchor
        && (has_unnegated_marker(
            &lower,
            &[
                "不静默",
                "直接转",
                "固定为",
                "允许读取",
                "必须",
                "从这儿进",
                "由此进入",
                "搬到",
                "迁移到",
            ],
        ) || has_exclusive_scope_constraint(&lower));
    let has_explicit_adopt_phrase = has_unnegated_marker(&lower, EXPLICIT_ADOPT_MARKERS)
        || has_structural_cjk_directive(&lower)
        || has_schedule_shift_verb(&lower)
        || (role == "user" && has_normative_user_must(&lower));
    let has_implicit_replace =
        role == "user" && has_implicit_replacement_directive(&lower, clause_negates_marker);
    let has_scoped_exception = role == "user"
        && is_scoped_exception_claim(text)
        && text.chars().count() >= 6
        && !is_non_rule_trap(text);
    let is_explicit_adopt = has_anchored_rule || has_explicit_adopt_phrase;
    let has_confirmed_cue = CONFIRMED_CUE_MARKERS.iter().any(|m| lower.contains(m));
    let is_abandon =
        ABANDON_MARKERS.iter().any(|m| lower.contains(m)) || has_negated_adopt_directive(&lower);
    let pure_abandon =
        is_abandon && !has_explicit_adopt_phrase && !has_anchored_rule && !has_implicit_replace;

    if role == "user" {
        if is_restore {
            let confirmed = (is_explicit_adopt || has_confirmed_cue) && !downgrade_to_inferred;
            let state = if confirmed {
                ConfirmationState::Confirmed
            } else {
                ConfirmationState::Inferred
            };
            return Some((
                state,
                CandidatePolarity::Adopt,
                if confirmed { 95 } else { 86 },
                base_seq,
            ));
        }
        if pure_abandon {
            let state = if has_confirmed_cue && !downgrade_to_inferred {
                ConfirmationState::Confirmed
            } else {
                ConfirmationState::Inferred
            };
            return Some((state, CandidatePolarity::Abandon, 85, base_seq));
        }
        if is_explicit_adopt || has_implicit_replace || has_scoped_exception {
            let state = if downgrade_to_inferred {
                ConfirmationState::Inferred
            } else {
                ConfirmationState::Confirmed
            };
            let conf = if state == ConfirmationState::Confirmed {
                95
            } else {
                84
            };
            return Some((state, CandidatePolarity::Adopt, conf, base_seq));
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

fn has_exclusive_scope_constraint(lower: &str) -> bool {
    (lower.contains("只改") || lower.contains("仅改"))
        && (lower.contains("其他") || lower.contains("别的"))
        && (lower.contains('别') || lower.contains("不要") || lower.contains("不得"))
}

/// Structural CJK quantifier/confirmation predicate replacing enumerated verb combinations
/// (`确认*`, `统一*`, `一律*`, `默认*`).
fn has_structural_cjk_directive(lower: &str) -> bool {
    for raw_clause in lower.split([',', '，', ';', '；', '。', '.', '!', '！', '\n', '\r']) {
        let clause = raw_clause.trim();
        if clause.is_empty() {
            continue;
        }
        for (pos, _) in clause.match_indices("确认") {
            if clause_negates_marker(clause, pos) {
                continue;
            }
            let tail = clause[pos + "确认".len()..].trim_start();
            if !tail.is_empty()
                && !tail.starts_with('吗')
                && !tail.starts_with('么')
                && !tail.starts_with('？')
                && !tail.starts_with('?')
            {
                return true;
            }
        }
        for quant in ["统一", "一律", "默认"] {
            for (pos, _) in clause.match_indices(quant) {
                if clause_negates_marker(clause, pos) {
                    continue;
                }
                let tail = clause[pos + quant.len()..].trim_start();
                let starts_predicate = tail.chars().next().is_some_and(|ch| {
                    matches!(
                        ch,
                        '以' | '用'
                            | '走'
                            | '为'
                            | '按'
                            | '由'
                            | '放'
                            | '在'
                            | '设'
                            | '采'
                            | '使'
                            | '保'
                            | '返'
                            | '校'
                            | '改'
                            | '落'
                            | '开'
                            | '关'
                            | '挂'
                    )
                });
                if starts_predicate && tail.chars().count() >= 2 {
                    return true;
                }
            }
        }
    }
    false
}

fn has_normative_user_must(lower: &str) -> bool {
    const NON_NORMATIVE_MUST_TAILS: &[&str] = &["得走", "先走", "承认", "得说", "吐槽"];
    for raw_clause in lower.split([',', '，', ';', '；', '。', '.', '!', '！', '\n', '\r']) {
        let clause = raw_clause.trim();
        for (pos, _) in clause.match_indices("必须") {
            if clause_negates_marker(clause, pos) {
                continue;
            }
            let tail = clause[pos + "必须".len()..].trim_start();
            if tail.chars().count() >= 2
                && !NON_NORMATIVE_MUST_TAILS.iter().any(|t| tail.starts_with(t))
            {
                return true;
            }
        }
    }
    false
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

pub(crate) fn clause_negates_marker(clause: &str, marker_pos: usize) -> bool {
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
