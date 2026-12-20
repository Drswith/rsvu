//! Pure-safe deterministic candidate extractor and noise filter (`DRS-199` / `DRS-289`).

use rsvu_core::{ByteOffset, MessageId, RuleVersion, TurnSeq};

use crate::action_eval::{evaluate_command_actions, has_reverted_edit_in_span};
use crate::anchor_extract::{
    compact_claim, extract_deterministic_topic_key, find_related_qa_symbol,
    resolve_anaphor_topic_key,
};
use crate::model::{CandidatePolarity, ConfirmationState, ExtractedCandidate, WindowBudget};
use crate::stance_modality::{is_scoped_exception_claim, is_time_or_condition_bounded};
use crate::stance_rules::{
    classify_directive_stance, is_non_rule_trap, is_temporary_exception,
    resolve_colloquial_option_choice, resolve_colloquial_unnumbered_choice,
};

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

        out.extend(evaluate_command_actions(
            turns,
            idx,
            turn,
            rule_version,
            budget.effective_action_horizon_turns(),
        ));

        let bounded_body = if turn.role == "tool" {
            truncate_tool_output(&turn.redacted_content, budget.max_tool_output_bytes)
        } else {
            turn.redacted_content.clone()
        };

        let stripped = strip_markdown_blockquotes(&bounded_body);
        if stripped.trim().is_empty()
            || is_non_rule_trap(&stripped)
            || is_temporary_exception(&stripped)
            || has_reverted_edit_in_span(turns, idx, budget.max_candidate_span_turns)
        {
            continue;
        }

        if turn.role == "user"
            && let Some((opt_topic, opt_claim)) = resolve_colloquial_option_choice(
                turns,
                idx,
                &stripped,
                budget.max_candidate_span_turns,
            )
            .or_else(|| {
                resolve_colloquial_unnumbered_choice(
                    turns,
                    idx,
                    &stripped,
                    budget.max_candidate_span_turns,
                )
            })
        {
            let bounded = is_time_or_condition_bounded(&stripped)
                || is_time_or_condition_bounded(&opt_claim)
                || is_scoped_exception_claim(&stripped);
            out.push(ExtractedCandidate {
                turn_seq: turn.turn_seq,
                end_turn_seq: turn.turn_seq,
                message_id: turn.message_id.clone(),
                evidence_offset: turn.byte_offset,
                rule_version,
                confirmation: if bounded {
                    ConfirmationState::Inferred
                } else {
                    ConfirmationState::Confirmed
                },
                polarity: CandidatePolarity::Adopt,
                confidence: if bounded { 84 } else { 92 },
                topic_key: opt_topic,
                claim_text: compact_claim(&opt_claim),
                created_at: turn.created_at,
            });
            continue;
        }

        let direct_topic = extract_deterministic_topic_key(&stripped, &turn.actions);
        let Some((confirmation, polarity, confidence, end_seq)) = classify_directive_stance(
            turns,
            idx,
            &turn.role,
            &stripped,
            direct_topic.is_some(),
            budget.max_candidate_span_turns,
        ) else {
            continue;
        };

        let qa_linked = direct_topic.is_none();
        let topic_key = direct_topic.or_else(|| {
            resolve_anaphor_topic_key(
                &turns[..idx],
                turn.turn_seq,
                &stripped,
                budget.max_candidate_span_turns,
                confirmation == ConfirmationState::Confirmed,
            )
        });
        let mut claim_text = compact_claim(&stripped);
        if qa_linked
            && topic_key.is_some()
            && confirmation == ConfirmationState::Confirmed
            && let Some(sym) = find_related_qa_symbol(
                &turns[..idx],
                turn.turn_seq,
                &stripped,
                budget.max_candidate_span_turns,
            )
        {
            claim_text = format!("[{sym}] {claim_text}");
        }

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
            claim_text,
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
