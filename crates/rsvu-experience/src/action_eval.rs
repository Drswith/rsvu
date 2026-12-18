//! Multi-turn command retry and reverted-edit suppression evaluators (`DRS-199`).

use rsvu_core::{AnchorKind, RuleVersion, TopicKey};

use crate::analyzer::{TurnActionInput, TurnInput};
use crate::anchor_extract::canonical_command_head;
use crate::model::{CandidatePolarity, ConfirmationState, ExtractedCandidate};

pub(crate) fn evaluate_command_actions(
    turns: &[TurnInput],
    idx: usize,
    turn: &TurnInput,
    rule_version: RuleVersion,
    retry_span: u32,
) -> Vec<ExtractedCandidate> {
    let retry_horizon = turn.turn_seq.as_u32().saturating_add(retry_span);
    let mut emitted = Vec::new();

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
                .take_while(|t| t.turn_seq.as_u32() <= retry_horizon)
                .flat_map(|t| t.actions.iter())
                .any(is_retry_ok)
        {
            continue;
        }

        emitted.push(ExtractedCandidate {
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
    emitted
}

pub(crate) fn has_reverted_edit_in_span(turns: &[TurnInput], idx: usize, max_span: u32) -> bool {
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
