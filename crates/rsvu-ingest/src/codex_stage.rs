//! Event-to-staged-delta conversion with fail-closed cwd scoping and path/action exclusions.

use std::path::{Path, PathBuf};

use rsvu_core::{
    ByteOffset, MessageId, ResolvedScope, RsvuError, SessionId, TurnSeq, resolve_scope,
};
use rsvu_storage::{
    ActionExitUpdate, PersistedIngestState, StagedAction, StagedMessage, StagedSession,
};

use crate::codex_parser::{
    ParsedCodexEvent, build_compact_summary, extract_action_details, hash_message_fields,
    remap_cwd_path,
};
use crate::{ExclusionDecision, ExclusionPolicy, Redactor};

pub(crate) struct ActiveStreamState {
    pub session_id: SessionId,
    pub scope: ResolvedScope,
    pub workdir: Option<PathBuf>,
    pub turn_seq: u32,
    pub excluded: bool,
    pub excluded_call_ids: Vec<String>,
}

impl ActiveStreamState {
    pub fn snapshot(&self, reconciling: bool) -> PersistedIngestState {
        PersistedIngestState {
            state_schema: crate::codex_batch::CODEX_PARSER_VERSION,
            active_session_id: self.session_id.as_str().to_owned(),
            active_repo_id: self.scope.repo_id.as_str().to_owned(),
            active_worktree_id: self.scope.worktree_id.as_str().to_owned(),
            active_subpath: self.scope.subpath.clone(),
            active_is_git: self.scope.is_git,
            active_workdir: self
                .workdir
                .as_ref()
                .map(|p| p.to_string_lossy().into_owned()),
            active_turn_seq: self.turn_seq,
            active_excluded: self.excluded,
            excluded_call_ids: self.excluded_call_ids.clone(),
            reconciling,
        }
    }
}

pub(crate) struct EventDelta {
    pub session: Option<StagedSession>,
    pub message: Option<StagedMessage>,
    pub action: Option<StagedAction>,
    pub action_exit: Option<ActionExitUpdate>,
    pub state_after: PersistedIngestState,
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
        session: None,
        message: None,
        action: None,
        action_exit: None,
        state_after: state.snapshot(false),
        end_offset,
        end_hash_hex,
    };

    match ev {
        ParsedCodexEvent::SessionMeta {
            session_id,
            cwd,
            timestamp,
        } => {
            state.session_id = SessionId::parse(&session_id)?;
            state.scope = ctx.default_scope.clone();
            state.workdir = None;
            state.turn_seq = 0;
            state.excluded = false;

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
                        delta.state_after = state.snapshot(false);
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
                            delta.state_after = state.snapshot(false);
                            return Ok(delta);
                        }
                    }
                }
                None => {
                    state.scope = ctx.default_scope.clone();
                    state.workdir = None;
                    state.excluded = false;
                }
            }

            delta.session = Some(StagedSession {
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
            let Some(guard) =
                apply_session_and_cwd(session_id.as_deref(), cwd.as_deref(), ctx, state)?
            else {
                record_excluded_inline_action(state, inline_action.as_ref());
                delta.state_after = state.snapshot(false);
                return Ok(delta);
            };
            let sid = state.session_id.clone();
            let active_base = guard.workdir.as_deref();

            if ctx
                .exclusion
                .contains_excluded_path_reference_with_base(&content, active_base)
                .is_some()
            {
                record_excluded_inline_action(state, inline_action.as_ref());
                delta.state_after = state.snapshot(false);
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
                record_excluded_inline_action(state, inline_action.as_ref());
                delta.state_after = state.snapshot(false);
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
                delta.action = Some(StagedAction {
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

            delta.message = Some(StagedMessage {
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
                record_excluded_call_id(state, &call_id);
                delta.state_after = state.snapshot(false);
                return Ok(delta);
            };
            let base = guard.workdir.as_deref();
            if ctx
                .exclusion
                .contains_excluded_path_reference_with_base(&arguments, base)
                .is_some()
            {
                record_excluded_call_id(state, &call_id);
                delta.state_after = state.snapshot(false);
                return Ok(delta);
            }
            let (kind, rel_path, cmd_raw) = extract_action_details(&name, &arguments);
            if is_action_excluded(ctx.exclusion, base, rel_path.as_deref(), cmd_raw.as_deref()) {
                record_excluded_call_id(state, &call_id);
                delta.state_after = state.snapshot(false);
                return Ok(delta);
            }
            if state.turn_seq == 0 {
                state.turn_seq = 1;
            }
            let clean_rel_path = rel_path.map(|p| ctx.redactor.redact(&p).0.into_owned());
            let command_name = cmd_raw.map(|c| ctx.redactor.redact(&c).0.into_owned());
            delta.action = Some(StagedAction {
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
                delta.state_after = state.snapshot(false);
                return Ok(delta);
            };
            if is_excluded_call_id(state, &call_id)
                || ctx
                    .exclusion
                    .contains_excluded_path_reference_with_base(&output, guard.workdir.as_deref())
                    .is_some()
            {
                delta.state_after = state.snapshot(false);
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
                delta.action_exit = Some(ActionExitUpdate {
                    session_id: state.session_id.clone(),
                    action_id: call_id,
                    exit_code: code,
                });
            }

            delta.message = Some(StagedMessage {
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
        }
        ParsedCodexEvent::Ignored => {}
    }

    delta.state_after = state.snapshot(false);
    Ok(delta)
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
    let switched_session = match session_id {
        Some(s) => {
            let parsed_sid = SessionId::parse(s)?;
            let diff = parsed_sid != state.session_id;
            if diff {
                state.session_id = parsed_sid;
                state.scope = ctx.default_scope.clone();
                state.turn_seq = 0;
                state.workdir = None;
                state.excluded = false;
            }
            diff
        }
        None => false,
    };

    // Never allow an already-excluded session to bypass exclusion via inline `cwd`.
    if !switched_session && state.excluded {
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
                if switched_session {
                    state.excluded = true;
                    state.workdir = None;
                }
                return Ok(None);
            }
            let Ok(resolved) = resolve_scope(&mapped) else {
                if switched_session {
                    state.excluded = true;
                    state.workdir = None;
                }
                return Ok(None);
            };
            state.excluded = false;
            state.scope = resolved.clone();
            state.workdir = Some(mapped.clone());
            Ok(Some(EventScopeGuard {
                scope: resolved,
                workdir: Some(mapped),
            }))
        }
        None => {
            if switched_session {
                state.excluded = false;
            }
            Ok(Some(EventScopeGuard {
                scope: state.scope.clone(),
                workdir: state.workdir.clone(),
            }))
        }
    }
}

fn record_excluded_inline_action(
    state: &mut ActiveStreamState,
    inline_action: Option<&crate::codex_parser::InlineAction>,
) {
    if let Some(id) = inline_action.and_then(|a| a.id.as_deref()) {
        record_excluded_call_id(state, id);
    }
}

fn scoped_call_key(session_id: &SessionId, call_id: &str) -> String {
    format!("{}\x1f{call_id}", session_id.as_str())
}

fn record_excluded_call_id(state: &mut ActiveStreamState, call_id: &str) {
    if call_id.trim().is_empty() {
        return;
    }
    let key = scoped_call_key(&state.session_id, call_id);
    if !state
        .excluded_call_ids
        .iter()
        .any(|existing| existing == &key)
    {
        state.excluded_call_ids.push(key);
    }
}

fn is_excluded_call_id(state: &ActiveStreamState, call_id: &str) -> bool {
    if call_id.trim().is_empty() {
        return false;
    }
    let key = scoped_call_key(&state.session_id, call_id);
    state
        .excluded_call_ids
        .iter()
        .any(|existing| existing == &key)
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
