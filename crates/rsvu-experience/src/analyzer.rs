//! Pure-safe deterministic candidate extractor and noise filter (`DRS-199`).

use rsvu_core::{AnchorKind, ByteOffset, MessageId, RuleVersion, TopicKey, TurnSeq};

use crate::anchor_extract::{
    canonical_command_head, compact_claim, extract_deterministic_topic_key,
    resolve_anaphor_topic_key,
};
use crate::model::{CandidatePolarity, ConfirmationState, ExtractedCandidate, WindowBudget};

/// Structured action attached to a turn read from `actions`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TurnActionInput {
    /// Turn sequence of the action.
    pub turn_seq: TurnSeq,
    /// Stable action identifier (used when synthesizing evidence on command-only turns).
    pub action_id: String,
    /// `"edit"` or `"command"`.
    pub action_kind: String,
    /// Optional repository-relative path.
    pub rel_path: Option<String>,
    /// Optional command string or binary name.
    pub command_name: Option<String>,
    /// Optional exit status (`0` = success).
    pub exit_code: Option<i32>,
    /// True if this file edit was reverted.
    pub reverted: bool,
    /// Byte offset of this action record in the source file.
    pub evidence_offset: ByteOffset,
    /// Unix timestamp of this action record.
    pub created_at: i64,
}

/// Structured message + actions slice read from SQLite for window analysis.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TurnInput {
    /// Stable message identifier (or synthetic action turn ID for action-only turns).
    pub message_id: MessageId,
    /// Monotonic turn sequence.
    pub turn_seq: TurnSeq,
    /// Speaker role (`"user"`, `"assistant"`, `"tool"`, `"system"`).
    pub role: String,
    /// Redacted message body (tool outputs bounded via `truncate_tool_output`).
    pub redacted_content: String,
    /// Byte offset in upstream JSONL source.
    pub byte_offset: ByteOffset,
    /// Unix timestamp in seconds.
    pub created_at: i64,
    /// Coding actions recorded at this turn.
    pub actions: Vec<TurnActionInput>,
}

const RESTORE_MARKERS: &[&str] = &[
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
];

const EXPLICIT_ADOPT_MARKERS: &[&str] = &[
    "确认规则",
    "确认符号规则",
    "确认配置",
    "确认提交门禁",
    "确认自定义",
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
    "canonical rule",
    "always use",
    "must always",
];

const CONFIRMED_CUE_MARKERS: &[&str] = &[
    "以后",
    "必须遵循",
    "强制要求",
    "永久放弃",
    "严禁",
    "正式",
    "确认",
];

const ABANDON_MARKERS: &[&str] = &[
    "放弃方案",
    "曾放弃",
    "暂时放弃",
    "不再使用",
    "停止使用",
    "禁止使用",
    "严禁使用",
    "废弃方案",
    "abandon ",
    "deprecate ",
    "do not use ",
    "forbid using ",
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
];

/// Deterministically truncates oversized tool outputs to `max_bytes` (50% head + 50% tail on UTF-8 boundaries).
///
/// # Examples
/// ```
/// use rsvu_experience::truncate_tool_output;
/// let long = "a".repeat(200);
/// let short = truncate_tool_output(&long, 64);
/// assert!(short.len() <= 85);
/// assert!(short.contains("[...truncated...]"));
/// ```
#[must_use]
pub fn truncate_tool_output(raw: &str, max_bytes: usize) -> String {
    if raw.len() <= max_bytes || max_bytes < 32 {
        return raw.to_owned();
    }
    let half = max_bytes / 2;
    let mut head_end = half;
    while head_end > 0 && !raw.is_char_boundary(head_end) {
        head_end -= 1;
    }
    let mut tail_start = raw.len().saturating_sub(half);
    while tail_start < raw.len() && !raw.is_char_boundary(tail_start) {
        tail_start += 1;
    }
    format!(
        "{}[...truncated...]{}",
        &raw[..head_end],
        &raw[tail_start..]
    )
}

/// Extracts experience candidates for turns with `turn_seq >= emit_from_seq`.
///
/// `turns` may include lookahead turns up to `latest_seq` so multi-turn command retries and
/// edit reverts within `budget.max_candidate_span_turns` are resolved accurately.
///
/// # Examples
/// ```
/// use rsvu_core::{ByteOffset, MessageId, RuleVersion, TurnSeq};
/// use rsvu_experience::{analyze_turn_slice, TurnInput, WindowBudget};
/// # fn main() -> Result<(), rsvu_core::RsvuError> {
/// let routine = TurnInput {
///     message_id: MessageId::parse("m1")?,
///     turn_seq: TurnSeq::new(1),
///     role: "user".to_owned(),
///     redacted_content: "把订单状态改为待验证".to_owned(),
///     byte_offset: ByteOffset::new(0),
///     created_at: 1_700_000_000,
///     actions: Vec::new(),
/// };
/// let out = analyze_turn_slice(&[routine], TurnSeq::new(1), RuleVersion::new(1)?, WindowBudget::default());
/// assert!(out.is_empty(), "routine state mutation must not emit an abandonment candidate");
/// # Ok(())
/// # }
/// ```
#[must_use]
pub fn analyze_turn_slice(
    turns: &[TurnInput],
    emit_from_seq: TurnSeq,
    rule_version: RuleVersion,
    budget: WindowBudget,
) -> Vec<ExtractedCandidate> {
    let mut out = Vec::new();

    for (idx, turn) in turns.iter().enumerate() {
        if turn.turn_seq < emit_from_seq || turn.role == "system" {
            continue;
        }

        if let Some(cmd_cand) = evaluate_command_actions(
            turns,
            idx,
            turn,
            rule_version,
            budget.max_candidate_span_turns,
        ) {
            out.push(cmd_cand);
        }

        let bounded_body = if turn.role == "tool" {
            truncate_tool_output(&turn.redacted_content, budget.max_tool_output_bytes)
        } else {
            turn.redacted_content.clone()
        };

        let stripped = strip_markdown_blockquotes(&bounded_body);
        if stripped.trim().is_empty()
            || is_non_rule_trap(&stripped)
            || has_reverted_edit_in_span(turns, idx, budget.max_candidate_span_turns)
        {
            continue;
        }

        let Some((confirmation, polarity, confidence, end_seq)) = classify_directive_stance(
            turns,
            idx,
            &turn.role,
            &stripped,
            budget.max_candidate_span_turns,
        ) else {
            continue;
        };

        let topic_key = extract_deterministic_topic_key(&stripped, &turn.actions).or_else(|| {
            resolve_anaphor_topic_key(
                &turns[..idx],
                turn.turn_seq,
                &stripped,
                budget.max_candidate_span_turns,
            )
        });

        out.push(ExtractedCandidate {
            turn_seq: turn.turn_seq,
            end_turn_seq: end_seq,
            message_id: turn.message_id.clone(),
            evidence_offset: turn.byte_offset,
            rule_version,
            confirmation,
            polarity,
            confidence,
            topic_key,
            claim_text: compact_claim(&stripped),
            created_at: turn.created_at,
        });
    }

    out
}

fn strip_markdown_blockquotes(text: &str) -> String {
    text.lines()
        .filter(|line| !line.trim_start().starts_with('>'))
        .collect::<Vec<_>>()
        .join("\n")
}

fn is_non_rule_trap(text: &str) -> bool {
    let lower = text.to_lowercase();
    if NEGATED_BAN_MARKERS.iter().any(|m| lower.contains(m))
        || PENDING_OR_SPECULATIVE_MARKERS
            .iter()
            .any(|m| lower.contains(m))
    {
        return true;
    }
    let is_question = text.trim_end().ends_with('？') || text.trim_end().ends_with('?');
    if is_question
        && !EXPLICIT_ADOPT_MARKERS.iter().any(|m| lower.contains(m))
        && !RESTORE_MARKERS.iter().any(|m| lower.contains(m))
    {
        return true;
    }
    let has_attribution = QUOTE_ATTRIBUTION_MARKERS.iter().any(|m| lower.contains(m));
    let has_quotes = (text.contains('“') && text.contains('”'))
        || (text.contains('「') && text.contains('」'))
        || text.matches('"').count() >= 2
        || text.matches('\'').count() >= 2;
    has_attribution && has_quotes
}

fn classify_directive_stance(
    turns: &[TurnInput],
    idx: usize,
    role: &str,
    text: &str,
    max_span: u32,
) -> Option<(ConfirmationState, CandidatePolarity, u8, TurnSeq)> {
    let lower = text.to_lowercase();
    let base_seq = turns[idx].turn_seq;

    let is_restore = RESTORE_MARKERS.iter().any(|m| lower.contains(m));
    let is_explicit_adopt = EXPLICIT_ADOPT_MARKERS.iter().any(|m| lower.contains(m));
    let has_confirmed_cue = CONFIRMED_CUE_MARKERS.iter().any(|m| lower.contains(m));
    let is_abandon = ABANDON_MARKERS.iter().any(|m| lower.contains(m));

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
        if is_explicit_adopt {
            return Some((
                ConfirmationState::Confirmed,
                CandidatePolarity::Adopt,
                95,
                base_seq,
            ));
        }
        if is_abandon {
            let state = if has_confirmed_cue {
                ConfirmationState::Confirmed
            } else {
                ConfirmationState::Inferred
            };
            return Some((state, CandidatePolarity::Abandon, 85, base_seq));
        }
        return None;
    }

    if role == "assistant" && (is_restore || is_abandon) {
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
                let pol = if is_restore {
                    CandidatePolarity::Adopt
                } else {
                    CandidatePolarity::Abandon
                };
                return Some((ConfirmationState::Inferred, pol, 70, next.turn_seq));
            }
        }
    }
    None
}

fn evaluate_command_actions(
    turns: &[TurnInput],
    idx: usize,
    turn: &TurnInput,
    rule_version: RuleVersion,
    max_span: u32,
) -> Option<ExtractedCandidate> {
    let max_end = turn.turn_seq.as_u32().saturating_add(max_span);
    for (act_idx, act) in turn.actions.iter().enumerate() {
        if act.action_kind != "command" || act.exit_code.is_none_or(|c| c == 0) {
            continue;
        }
        let code = act.exit_code.unwrap_or(1);
        let cmd_base = act
            .command_name
            .as_deref()
            .map(canonical_command_head)
            .unwrap_or("");
        if cmd_base.is_empty() {
            continue;
        }

        let is_retry_ok = |later: &TurnActionInput| {
            later.action_kind == "command"
                && later.exit_code == Some(0)
                && later
                    .command_name
                    .as_deref()
                    .is_some_and(|c| canonical_command_head(c) == cmd_base)
        };
        if turn.actions[act_idx + 1..].iter().any(is_retry_ok)
            || turns
                .iter()
                .skip(idx + 1)
                .take_while(|t| t.turn_seq.as_u32() <= max_end)
                .flat_map(|t| t.actions.iter())
                .any(is_retry_ok)
        {
            continue;
        }

        return Some(ExtractedCandidate {
            turn_seq: turn.turn_seq,
            end_turn_seq: turn.turn_seq,
            message_id: turn.message_id.clone(),
            evidence_offset: act.evidence_offset,
            rule_version,
            confirmation: ConfirmationState::Inferred,
            polarity: CandidatePolarity::Abandon,
            confidence: 55,
            topic_key: TopicKey::new(AnchorKind::Command, cmd_base).ok(),
            claim_text: format!("命令 `{cmd_base}` 持续退出码 {code} 失败，尚未重试通过"),
            created_at: act.created_at,
        });
    }
    None
}

fn has_reverted_edit_in_span(turns: &[TurnInput], idx: usize, max_span: u32) -> bool {
    let base_turn = &turns[idx];
    if base_turn.actions.iter().any(|a| a.reverted) {
        return true;
    }
    let edited_paths: Vec<&str> = base_turn
        .actions
        .iter()
        .filter(|a| a.action_kind == "edit")
        .filter_map(|a| a.rel_path.as_deref())
        .collect();
    if edited_paths.is_empty() {
        return false;
    }
    let max_end = base_turn.turn_seq.as_u32().saturating_add(max_span);
    turns
        .iter()
        .skip(idx + 1)
        .take_while(|t| t.turn_seq.as_u32() <= max_end)
        .flat_map(|t| t.actions.iter())
        .any(|later| {
            later.reverted
                && later
                    .rel_path
                    .as_deref()
                    .is_some_and(|p| edited_paths.contains(&p))
        })
}
