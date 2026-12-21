//! Bilingual directive stance markers, speculative traps, and structural modality integration (`DRS-289`).

use rsvu_core::TurnSeq;

pub(crate) use crate::stance_cjk::clause_negates_marker;
pub(crate) use crate::stance_colloquial::resolve_colloquial_unnumbered_choice;
pub(crate) use crate::stance_options::resolve_colloquial_option_choice;

use crate::analyzer::TurnInput;
use crate::model::{CandidatePolarity, ConfirmationState};
use crate::stance_cjk::{
    has_negated_adopt_directive, has_negated_cjk_quantifier, has_normative_user_must,
    has_structural_cjk_directive, has_unnegated_marker,
};
use crate::stance_modality::{
    has_hedging_or_deferred_decision, has_implicit_replacement_directive, has_schedule_shift_verb,
    has_unmarked_interrogative_clause, is_one_shot_ephemeral_bypass, is_scoped_exception_claim,
    is_time_or_condition_bounded,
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
    "do not touch ",
    "never touch ",
    "do not modify ",
    "never modify ",
    "hands off ",
    "stay out of ",
    "keep out of ",
    "let's not ",
    "lets not ",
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
    "禁止",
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
    "do not touch ",
    "don't touch ",
    "never touch ",
    "do not modify ",
    "don't modify ",
    "never modify ",
    "hands off ",
    "stay out of ",
    "keep out of ",
    "decided against ",
    "rule out ",
];

const QUOTE_ATTRIBUTION_MARKERS: &[&str] = &[
    "同事说",
    "同事之前",
    "别人建议",
    "有人说",
    "有人建议",
    "引用",
    "之前有人提过",
    "colleague said",
    "someone suggested",
];

const NEGATED_BAN_MARKERS: &[&str] = &[
    "不是禁止",
    "不是不能用",
    "并非放弃",
    "不是放弃",
    "不是要放弃",
    "别把它记成",
    "旧文",
    "只是暂缓",
    "not forbidden",
    "not abandoned",
];

const PENDING_OR_SPECULATIVE_MARKERS: &[&str] = &[
    "未拍板",
    "没有拍板",
    "确认吗",
    "顺便问一句",
    "猜测",
    "是不是以后",
    "草案",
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

fn has_unconfirmed_prefix_on_confirm(lower: &str) -> bool {
    for (pos, _) in lower.match_indices("确认") {
        if lower[..pos]
            .chars()
            .last()
            .is_some_and(|c| matches!(c, '未' | '没' | '有' | '请' | '待' | '求' | '需' | '否'))
        {
            return true;
        }
    }
    false
}

pub(crate) fn is_non_rule_trap(text: &str) -> bool {
    let lower = text.to_lowercase();
    if NEGATED_BAN_MARKERS.iter().any(|m| lower.contains(m))
        || PENDING_OR_SPECULATIVE_MARKERS
            .iter()
            .any(|m| lower.contains(m))
        || has_unconfirmed_prefix_on_confirm(&lower)
        || has_unmarked_interrogative_clause(text)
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
        ) || has_exclusive_scope_constraint(&lower)
            || has_english_boundary_keep_untouched(&lower));
    let has_explicit_adopt_phrase = has_unnegated_marker(&lower, EXPLICIT_ADOPT_MARKERS)
        || has_structural_cjk_directive(&lower)
        || has_schedule_shift_verb(&lower)
        || (role == "user" && has_normative_user_must(&lower));
    let has_implicit_replace =
        role == "user" && has_implicit_replacement_directive(&lower, clause_negates_marker);
    let has_carveout_adopt = role == "user" && has_exemption_carveout_directive(&lower);
    let is_explicit_adopt = has_anchored_rule || has_explicit_adopt_phrase;
    let is_tentative_abandon = ["暂时放弃", "曾放弃"].iter().any(|t| lower.contains(t));
    let has_confirmed_cue = CONFIRMED_CUE_MARKERS.iter().any(|m| lower.contains(m))
        || (has_direct_anchor
            && !is_tentative_abandon
            && ABANDON_MARKERS.iter().any(|m| lower.contains(m)));
    let is_abandon = ABANDON_MARKERS.iter().any(|m| lower.contains(m))
        || has_negated_adopt_directive(&lower, has_direct_anchor)
        || has_negated_cjk_quantifier(&lower);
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
                if confirmed { 85 } else { 78 },
                base_seq,
            ));
        }
        if pure_abandon {
            let state = if has_confirmed_cue && !downgrade_to_inferred {
                ConfirmationState::Confirmed
            } else {
                ConfirmationState::Inferred
            };
            return Some((
                state,
                CandidatePolarity::Abandon,
                if state == ConfirmationState::Confirmed {
                    84
                } else {
                    78
                },
                base_seq,
            ));
        }
        if is_explicit_adopt || has_implicit_replace || has_carveout_adopt {
            let state = if downgrade_to_inferred {
                ConfirmationState::Inferred
            } else {
                ConfirmationState::Confirmed
            };
            let conf = if state == ConfirmationState::Confirmed {
                84
            } else {
                78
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

fn has_english_boundary_keep_untouched(lower: &str) -> bool {
    lower.contains("leave ") && (lower.contains(" untouched") || lower.contains(" alone"))
}

fn has_exemption_carveout_directive(lower: &str) -> bool {
    is_scoped_exception_claim(lower)
        && [
            "豁免",
            "免除",
            "跳过",
            "放行",
            "无需",
            "不校验",
            "exempt from ",
            "is exempt",
            "are exempt",
        ]
        .iter()
        .any(|v| lower.contains(v))
}
