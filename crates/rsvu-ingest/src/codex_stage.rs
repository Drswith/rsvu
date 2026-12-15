//! Event-to-staged-record conversion helpers for streaming Codex JSONL ingestion.

use std::path::{Path, PathBuf};

use rsvu_core::{
    ByteOffset, MessageId, ResolvedScope, RsvuError, SessionId, TurnSeq, resolve_scope,
};
use rsvu_storage::{ActionExitUpdate, StagedAction, StagedMessage, StagedSession};

use crate::codex_parser::{
    ParsedCodexEvent, build_compact_summary, extract_action_details, hash_message_fields,
    remap_cwd_path,
};
use crate::{ExclusionDecision, ExclusionPolicy, Redactor};

pub(crate) struct ActiveStreamState {
    pub session_id: SessionId,
    pub scope: ResolvedScope,
    pub turn_seq: u32,
}

#[derive(Default)]
pub(crate) struct StagedChunk {
    pub sessions: Vec<StagedSession>,
    pub messages: Vec<StagedMessage>,
    pub actions: Vec<StagedAction>,
    pub action_exits: Vec<ActionExitUpdate>,
    pub end_offset: u64,
    pub end_hash_hex: String,
}

pub(crate) struct StageContext<'a> {
    pub default_scope: &'a ResolvedScope,
    pub exclusion: &'a ExclusionPolicy,
    pub redactor: &'a Redactor,
    pub now_unix: i64,
    pub path_prefix_remap: Option<&'a (PathBuf, PathBuf)>,
}

pub(crate) fn apply_parsed_event(
    ev: ParsedCodexEvent,
    line_offset: u64,
    line_len: u64,
    ctx: &StageContext<'_>,
    state: &mut ActiveStreamState,
    active_excluded: &mut bool,
    chunk: &mut StagedChunk,
) -> Result<(), RsvuError> {
    match ev {
        ParsedCodexEvent::SessionMeta {
            session_id,
            cwd,
            timestamp,
        } => {
            *active_excluded = cwd.as_deref().is_some_and(|raw| {
                let mapped = remap_cwd_path(raw, ctx.path_prefix_remap);
                matches!(
                    ctx.exclusion.evaluate(Path::new(""), Some(&mapped)),
                    ExclusionDecision::Excluded { .. }
                )
            });
            if *active_excluded {
                return Ok(());
            }
            state.session_id = SessionId::parse(&session_id)?;
            state.turn_seq = 0;
            if let Some(raw_cwd) = cwd.as_deref() {
                let mapped = remap_cwd_path(raw_cwd, ctx.path_prefix_remap);
                state.scope = resolve_scope(&mapped).unwrap_or_else(|_| ctx.default_scope.clone());
            }
            chunk.sessions.push(StagedSession {
                session_id: state.session_id.clone(),
                repo_id: state.scope.repo_id.clone(),
                worktree_id: state.scope.worktree_id.clone(),
                subpath: state.scope.subpath.clone(),
                timestamp,
            });
        }
        ParsedCodexEvent::Message {
            session_id,
            message_id,
            turn_seq,
            role,
            cwd,
            timestamp,
            content,
            inline_action,
        } => {
            if let Some(raw_cwd) = cwd.as_deref() {
                let mapped = remap_cwd_path(raw_cwd, ctx.path_prefix_remap);
                if matches!(
                    ctx.exclusion.evaluate(Path::new(""), Some(&mapped)),
                    ExclusionDecision::Excluded { .. }
                ) {
                    return Ok(());
                }
                if let Ok(resolved) = resolve_scope(&mapped) {
                    state.scope = resolved;
                }
            } else if *active_excluded {
                return Ok(());
            }

            if ctx
                .exclusion
                .contains_excluded_path_reference(&content)
                .is_some()
            {
                return Ok(());
            }

            let sid = match session_id.as_deref() {
                Some(s) => {
                    let parsed_sid = SessionId::parse(s)?;
                    if parsed_sid != state.session_id {
                        state.session_id = parsed_sid.clone();
                        state.turn_seq = 0;
                    }
                    parsed_sid
                }
                None => state.session_id.clone(),
            };
            let turn = match turn_seq {
                Some(explicit) => {
                    state.turn_seq = state.turn_seq.max(explicit);
                    TurnSeq::new(explicit)
                }
                None => {
                    if role == "user" || state.turn_seq == 0 {
                        state.turn_seq = state.turn_seq.saturating_add(1);
                    }
                    TurnSeq::new(state.turn_seq)
                }
            };
            let fallback_mid = format!("off-{line_offset}");
            let mid = MessageId::parse(message_id.as_deref().unwrap_or(&fallback_mid))?;
            let (redacted_cow, _) = ctx.redactor.redact(&content);
            let redacted_content = redacted_cow.into_owned();
            let summary = build_compact_summary(&redacted_content, 240);
            let content_hash = hash_message_fields(&role, turn.as_u32(), &redacted_content);
            let created_at = timestamp.unwrap_or(ctx.now_unix);

            if let Some(act) = inline_action {
                let action_id = act.id.unwrap_or_else(|| format!("act-{line_offset}"));
                let clean_cmd = act.command.map(|c| ctx.redactor.redact(&c).0.into_owned());
                chunk.actions.push(StagedAction {
                    session_id: sid.clone(),
                    action_id,
                    repo_id: state.scope.repo_id.clone(),
                    worktree_id: state.scope.worktree_id.clone(),
                    turn_seq: turn,
                    action_kind: act.kind,
                    rel_path: act.rel_path,
                    command_name: clean_cmd,
                    exit_code: act.exit_code,
                    reverted: act.reverted,
                    evidence_offset: ByteOffset::new(line_offset),
                    created_at,
                });
            }

            chunk.messages.push(StagedMessage {
                session_id: sid,
                message_id: mid,
                repo_id: state.scope.repo_id.clone(),
                worktree_id: state.scope.worktree_id.clone(),
                subpath: state.scope.subpath.clone(),
                turn_seq: turn,
                role,
                created_at,
                byte_offset: ByteOffset::new(line_offset),
                byte_len: line_len,
                content_hash,
                redacted_content,
                summary,
            });
        }
        ParsedCodexEvent::FunctionCall {
            call_id,
            name,
            arguments,
            timestamp,
        } => {
            if *active_excluded
                || ctx
                    .exclusion
                    .contains_excluded_path_reference(&arguments)
                    .is_some()
            {
                return Ok(());
            }
            if state.turn_seq == 0 {
                state.turn_seq = 1;
            }
            let (kind, rel_path, cmd_raw) = extract_action_details(&name, &arguments);
            let command_name = cmd_raw.map(|c| ctx.redactor.redact(&c).0.into_owned());
            chunk.actions.push(StagedAction {
                session_id: state.session_id.clone(),
                action_id: call_id,
                repo_id: state.scope.repo_id.clone(),
                worktree_id: state.scope.worktree_id.clone(),
                turn_seq: TurnSeq::new(state.turn_seq),
                action_kind: kind,
                rel_path,
                command_name,
                exit_code: None,
                reverted: false,
                evidence_offset: ByteOffset::new(line_offset),
                created_at: timestamp.unwrap_or(ctx.now_unix),
            });
        }
        ParsedCodexEvent::FunctionCallOutput {
            id,
            call_id,
            output,
            exit_code,
            timestamp,
        } => {
            if *active_excluded
                || ctx
                    .exclusion
                    .contains_excluded_path_reference(&output)
                    .is_some()
            {
                return Ok(());
            }
            if state.turn_seq == 0 {
                state.turn_seq = 1;
            }
            let turn = TurnSeq::new(state.turn_seq);
            let mid = MessageId::parse(&id)?;
            let (redacted_cow, _) = ctx.redactor.redact(&output);
            let redacted_content = redacted_cow.into_owned();
            let summary = build_compact_summary(&redacted_content, 240);
            let content_hash = hash_message_fields("tool", turn.as_u32(), &redacted_content);

            if let Some(code) = exit_code {
                if let Some(act) = chunk
                    .actions
                    .iter_mut()
                    .find(|a| a.session_id == state.session_id && a.action_id == call_id)
                {
                    act.exit_code = Some(code);
                } else {
                    chunk.action_exits.push(ActionExitUpdate {
                        session_id: state.session_id.clone(),
                        action_id: call_id,
                        exit_code: code,
                    });
                }
            }

            chunk.messages.push(StagedMessage {
                session_id: state.session_id.clone(),
                message_id: mid,
                repo_id: state.scope.repo_id.clone(),
                worktree_id: state.scope.worktree_id.clone(),
                subpath: state.scope.subpath.clone(),
                turn_seq: turn,
                role: "tool".to_owned(),
                created_at: timestamp.unwrap_or(ctx.now_unix),
                byte_offset: ByteOffset::new(line_offset),
                byte_len: line_len,
                content_hash,
                redacted_content,
                summary,
            });
        }
        ParsedCodexEvent::Ignored => {}
    }
    Ok(())
}
