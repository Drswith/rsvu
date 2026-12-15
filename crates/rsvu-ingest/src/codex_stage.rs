//! Event-to-staged-delta conversion with fail-closed cwd scoping and path/action exclusions.

use std::path::{Path, PathBuf};

use rsvu_core::{
    ByteOffset, MessageId, ResolvedScope, RsvuError, SessionId, TurnSeq, resolve_scope,
};
use rsvu_storage::{ActionExitUpdate, StagedAction, StagedMessage, StagedSession};

use crate::codex_parser::{
    ParsedCodexEvent, build_compact_summary, extract_action_details, hash_message_fields,
    remap_cwd_path,
};
use crate::codex_state::{
    ActiveStreamState, EventStateDelta, is_excluded_call_id, record_excluded_call_id,
    record_excluded_inline_action,
};
use crate::{ExclusionDecision, ExclusionPolicy, Redactor};

pub(crate) struct EventDelta {
    pub sessions: Vec<StagedSession>,
    pub messages: Vec<StagedMessage>,
    pub actions: Vec<StagedAction>,
    pub action_exits: Vec<ActionExitUpdate>,
    pub state_deltas: Vec<EventStateDelta>,
    pub end_offset: u64,
    pub end_hash_hex: String,
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn apply_parsed_line_events(
    events: Vec<ParsedCodexEvent>,
    line_offset: u64,
    line_len: u64,
    end_offset: u64,
    end_hash_hex: String,
    ctx: &StageContext<'_>,
    state: &mut ActiveStreamState,
) -> Result<EventDelta, RsvuError> {
    let mut combined = EventDelta {
        sessions: Vec::new(),
        messages: Vec::new(),
        actions: Vec::new(),
        action_exits: Vec::new(),
        state_deltas: Vec::new(),
        end_offset,
        end_hash_hex: end_hash_hex.clone(),
    };
    for ev in events {
        let mut part = apply_parsed_event(
            ev,
            line_offset,
            line_len,
            end_offset,
            end_hash_hex.clone(),
            ctx,
            state,
        )?;
        combined.sessions.append(&mut part.sessions);
        combined.messages.append(&mut part.messages);
        combined.actions.append(&mut part.actions);
        combined.action_exits.append(&mut part.action_exits);
        combined.state_deltas.append(&mut part.state_deltas);
    }
    Ok(combined)
}

pub(crate) struct StageContext<'a> {
    pub default_scope: &'a ResolvedScope,
    pub default_workdir: Option<&'a Path>,
    pub default_excluded: bool,
    pub exclusion: &'a ExclusionPolicy,
    pub redactor: &'a Redactor,
    pub now_unix: i64,
    pub path_prefix_remap: Option<&'a (PathBuf, PathBuf)>,
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn apply_parsed_event(
    ev: ParsedCodexEvent,
    line_offset: u64,
    line_len: u64,
    end_offset: u64,
    end_hash_hex: String,
    ctx: &StageContext<'_>,
    state: &mut ActiveStreamState,
) -> Result<EventDelta, RsvuError> {
    let mut delta = EventDelta {
        sessions: Vec::new(),
        messages: Vec::new(),
        actions: Vec::new(),
        action_exits: Vec::new(),
        state_deltas: Vec::new(),
        end_offset,
        end_hash_hex,
    };

    match ev {
        ParsedCodexEvent::SessionMeta {
            session_id,
            cwd,
            timestamp,
        } => {
            let new_sid = SessionId::parse(&session_id)?;
            let (_switched, was_known) = state.switch_to_session(
                new_sid,
                ctx.default_scope,
                ctx.default_workdir,
                ctx.default_excluded,
            );
            if was_known && state.excluded {
                set_state_delta(&mut delta, state, None);
                return Ok(delta);
            }

            match cwd.as_deref().filter(|s| !s.trim().is_empty()) {
                Some(raw_cwd) => {
                    let mapped = remap_cwd_path(raw_cwd, ctx.path_prefix_remap);
                    if !mapped.is_absolute()
                        || matches!(
                            ctx.exclusion.evaluate(Path::new(""), Some(&mapped)),
                            ExclusionDecision::Excluded { .. }
                        )
                    {
                        state.excluded = true;
                        state.workdir = None;
                        state.save_active_session();
                        set_state_delta(&mut delta, state, None);
                        return Ok(delta);
                    }
                    match resolve_scope(&mapped) {
                        Ok(resolved) => {
                            state.scope = resolved;
                            state.workdir = Some(mapped);
                            state.excluded = false;
                        }
                        Err(_) => {
                            state.excluded = true;
                            state.workdir = None;
                            state.save_active_session();
                            set_state_delta(&mut delta, state, None);
                            return Ok(delta);
                        }
                    }
                }
                None => {
                    if state.excluded {
                        state.save_active_session();
                        set_state_delta(&mut delta, state, None);
                        return Ok(delta);
                    }
                }
            }
            state.save_active_session();

            delta.sessions.push(StagedSession {
                session_id: state.session_id.clone(),
                repo_id: state.scope.repo_id.clone(),
                worktree_id: state.scope.worktree_id.clone(),
                subpath: state.scope.subpath.clone(),
                timestamp,
            });
            set_state_delta(&mut delta, state, None);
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
            let Some(guard) =
                apply_session_and_cwd(session_id.as_deref(), cwd.as_deref(), ctx, state)?
            else {
                let added = record_excluded_inline_action(state, inline_action.as_ref());
                set_state_delta(&mut delta, state, added);
                return Ok(delta);
            };
            let sid = state.session_id.clone();
            let active_base = guard.workdir.as_deref();

            if ctx
                .exclusion
                .contains_excluded_path_reference_with_base(&content, active_base)
                .is_some()
            {
                let added = record_excluded_inline_action(state, inline_action.as_ref());
                set_state_delta(&mut delta, state, added);
                return Ok(delta);
            }
            if let Some(act) = &inline_action
                && is_action_excluded(
                    ctx.exclusion,
                    active_base,
                    act.rel_path.as_deref(),
                    act.command.as_deref(),
                )
            {
                let added = record_excluded_inline_action(state, inline_action.as_ref());
                set_state_delta(&mut delta, state, added);
                return Ok(delta);
            }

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
                let clean_rel_path = act.rel_path.map(|p| ctx.redactor.redact(&p).0.into_owned());
                let clean_cmd = act.command.map(|c| ctx.redactor.redact(&c).0.into_owned());
                delta.actions.push(StagedAction {
                    session_id: sid.clone(),
                    action_id,
                    repo_id: guard.scope.repo_id.clone(),
                    worktree_id: guard.scope.worktree_id.clone(),
                    turn_seq: turn,
                    action_kind: act.kind,
                    rel_path: clean_rel_path,
                    command_name: clean_cmd,
                    exit_code: act.exit_code,
                    reverted: act.reverted,
                    evidence_offset: ByteOffset::new(line_offset),
                    created_at,
                });
            }

            delta.messages.push(StagedMessage {
                session_id: sid,
                message_id: mid,
                repo_id: guard.scope.repo_id,
                worktree_id: guard.scope.worktree_id,
                subpath: guard.scope.subpath,
                turn_seq: turn,
                role,
                created_at,
                byte_offset: ByteOffset::new(line_offset),
                byte_len: line_len,
                content_hash,
                redacted_content,
                summary,
            });
            set_state_delta(&mut delta, state, None);
        }
        ParsedCodexEvent::FunctionCall {
            session_id,
            cwd,
            call_id,
            name,
            arguments,
            timestamp,
        } => {
            let Some(guard) =
                apply_session_and_cwd(session_id.as_deref(), cwd.as_deref(), ctx, state)?
            else {
                let added = record_excluded_call_id(state, &call_id);
                set_state_delta(&mut delta, state, added);
                return Ok(delta);
            };
            let base = guard.workdir.as_deref();
            if ctx
                .exclusion
                .contains_excluded_path_reference_with_base(&arguments, base)
                .is_some()
            {
                let added = record_excluded_call_id(state, &call_id);
                set_state_delta(&mut delta, state, added);
                return Ok(delta);
            }
            let (kind, rel_path, cmd_raw) = extract_action_details(&name, &arguments);
            if is_action_excluded(ctx.exclusion, base, rel_path.as_deref(), cmd_raw.as_deref()) {
                let added = record_excluded_call_id(state, &call_id);
                set_state_delta(&mut delta, state, added);
                return Ok(delta);
            }
            if state.turn_seq == 0 {
                state.turn_seq = 1;
            }
            let clean_rel_path = rel_path.map(|p| ctx.redactor.redact(&p).0.into_owned());
            let command_name = cmd_raw.map(|c| ctx.redactor.redact(&c).0.into_owned());
            delta.actions.push(StagedAction {
                session_id: state.session_id.clone(),
                action_id: call_id,
                repo_id: guard.scope.repo_id,
                worktree_id: guard.scope.worktree_id,
                turn_seq: TurnSeq::new(state.turn_seq),
                action_kind: kind,
                rel_path: clean_rel_path,
                command_name,
                exit_code: None,
                reverted: false,
                evidence_offset: ByteOffset::new(line_offset),
                created_at: timestamp.unwrap_or(ctx.now_unix),
            });
            set_state_delta(&mut delta, state, None);
        }
        ParsedCodexEvent::FunctionCallOutput {
            session_id,
            cwd,
            id,
            call_id,
            output,
            exit_code,
            timestamp,
        } => {
            let Some(guard) =
                apply_session_and_cwd(session_id.as_deref(), cwd.as_deref(), ctx, state)?
            else {
                set_state_delta(&mut delta, state, None);
                return Ok(delta);
            };
            if is_excluded_call_id(state, &call_id)
                || ctx
                    .exclusion
                    .contains_excluded_path_reference_with_base(&output, guard.workdir.as_deref())
                    .is_some()
            {
                set_state_delta(&mut delta, state, None);
                return Ok(delta);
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
                delta.action_exits.push(ActionExitUpdate {
                    session_id: state.session_id.clone(),
                    action_id: call_id,
                    exit_code: code,
                });
            }

            delta.messages.push(StagedMessage {
                session_id: state.session_id.clone(),
                message_id: mid,
                repo_id: guard.scope.repo_id,
                worktree_id: guard.scope.worktree_id,
                subpath: guard.scope.subpath,
                turn_seq: turn,
                role: "tool".to_owned(),
                created_at: timestamp.unwrap_or(ctx.now_unix),
                byte_offset: ByteOffset::new(line_offset),
                byte_len: line_len,
                content_hash,
                redacted_content,
                summary,
            });
            set_state_delta(&mut delta, state, None);
        }
        ParsedCodexEvent::TurnContext { session_id, cwd } => {
            let _ = apply_session_and_cwd(session_id.as_deref(), cwd.as_deref(), ctx, state)?;
            set_state_delta(&mut delta, state, None);
        }
        ParsedCodexEvent::Ignored => {}
    }

    Ok(delta)
}

fn set_state_delta(
    delta: &mut EventDelta,
    state: &ActiveStreamState,
    added_excluded_call_key: Option<String>,
) {
    delta.state_deltas.push(EventStateDelta {
        active_session_id: state.session_id.clone(),
        active_context: state.active_context(),
        added_excluded_call_key,
    });
}

struct EventScopeGuard {
    scope: ResolvedScope,
    workdir: Option<PathBuf>,
}

fn apply_session_and_cwd(
    session_id: Option<&str>,
    cwd: Option<&str>,
    ctx: &StageContext<'_>,
    state: &mut ActiveStreamState,
) -> Result<Option<EventScopeGuard>, RsvuError> {
    let (_switched, was_known) = match session_id {
        Some(s) => state.switch_to_session(
            SessionId::parse(s)?,
            ctx.default_scope,
            ctx.default_workdir,
            ctx.default_excluded,
        ),
        None => (false, true),
    };

    // Protect existing/re-entered excluded sessions regardless of inline `cwd`.
    if was_known && state.excluded {
        return Ok(None);
    }

    match cwd.filter(|s| !s.trim().is_empty()) {
        Some(raw_cwd) => {
            let mapped = remap_cwd_path(raw_cwd, ctx.path_prefix_remap);
            if !mapped.is_absolute()
                || matches!(
                    ctx.exclusion.evaluate(Path::new(""), Some(&mapped)),
                    ExclusionDecision::Excluded { .. }
                )
            {
                state.excluded = true;
                state.workdir = None;
                state.save_active_session();
                return Ok(None);
            }
            let Ok(resolved) = resolve_scope(&mapped) else {
                state.excluded = true;
                state.workdir = None;
                state.save_active_session();
                return Ok(None);
            };
            state.excluded = false;
            state.scope = resolved.clone();
            state.workdir = Some(mapped.clone());
            state.save_active_session();
            Ok(Some(EventScopeGuard {
                scope: resolved,
                workdir: Some(mapped),
            }))
        }
        None => {
            state.save_active_session();
            if state.excluded {
                return Ok(None);
            }
            Ok(Some(EventScopeGuard {
                scope: state.scope.clone(),
                workdir: state.workdir.clone(),
            }))
        }
    }
}

fn is_action_excluded(
    exclusion: &ExclusionPolicy,
    base_dir: Option<&Path>,
    rel_path: Option<&str>,
    command: Option<&str>,
) -> bool {
    if let Some(p) = rel_path
        && (exclusion
            .evaluate_path_with_base(Path::new(p), base_dir)
            .is_some()
            || exclusion
                .contains_excluded_path_reference_with_base(p, base_dir)
                .is_some())
    {
        return true;
    }
    if let Some(cmd) = command
        && exclusion
            .contains_excluded_path_reference_with_base(cmd, base_dir)
            .is_some()
    {
        return true;
    }
    false
}
