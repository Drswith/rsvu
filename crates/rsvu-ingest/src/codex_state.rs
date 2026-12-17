//! Validated stream state management, per-session context persistence, and O(1) state deltas.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use rsvu_core::{RepoId, ResolvedScope, RsvuError, SessionId, WorktreeId};
use rsvu_storage::{PersistedIngestState, PersistedSessionState};

use crate::codex_batch::CODEX_PARSER_VERSION;
use crate::codex_parser::InlineAction;
use crate::{ExclusionDecision, ExclusionPolicy};

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SessionContext {
    pub scope: ResolvedScope,
    pub workdir: Option<PathBuf>,
    pub turn_seq: u32,
    pub excluded: bool,
}

#[derive(Debug, Clone)]
pub(crate) struct EventStateDelta {
    pub active_session_id: SessionId,
    pub active_context: SessionContext,
    pub added_excluded_call_key: Option<String>,
}

impl SessionContext {
    fn to_persisted(&self) -> PersistedSessionState {
        PersistedSessionState {
            repo_id: self.scope.repo_id.as_str().to_owned(),
            worktree_id: self.scope.worktree_id.as_str().to_owned(),
            subpath: self.scope.subpath.clone(),
            is_git: self.scope.is_git,
            workdir: self
                .workdir
                .as_ref()
                .map(|p| p.to_string_lossy().into_owned()),
            turn_seq: self.turn_seq,
            excluded: self.excluded,
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct ActiveStreamState {
    pub session_id: SessionId,
    pub scope: ResolvedScope,
    pub workdir: Option<PathBuf>,
    pub default_workdir: Option<PathBuf>,
    pub default_excluded: bool,
    pub turn_seq: u32,
    pub excluded: bool,
    pub sessions: BTreeMap<String, SessionContext>,
    pub exclusion_fingerprint: String,
    pub excluded_call_ids: Vec<String>,
}

impl ActiveStreamState {
    pub fn fresh(
        default_scope: &ResolvedScope,
        default_workdir: Option<&Path>,
        default_excluded: bool,
        exclusion_fingerprint: String,
        default_session_id: Option<&SessionId>,
    ) -> Result<Self, RsvuError> {
        let session_id = match default_session_id {
            Some(sid) => sid.clone(),
            None => SessionId::parse("codex-default")?,
        };
        Ok(Self {
            session_id,
            scope: default_scope.clone(),
            workdir: default_workdir.map(Path::to_path_buf),
            default_workdir: default_workdir.map(Path::to_path_buf),
            default_excluded,
            turn_seq: 0,
            excluded: default_excluded,
            sessions: BTreeMap::new(),
            exclusion_fingerprint,
            excluded_call_ids: Vec::new(),
        })
    }

    pub fn excluded_source(
        default_scope: &ResolvedScope,
        exclusion_fingerprint: String,
    ) -> Result<Self, RsvuError> {
        let mut s = Self::fresh(default_scope, None, true, exclusion_fingerprint, None)?;
        s.save_active_session();
        Ok(s)
    }

    pub fn active_context(&self) -> SessionContext {
        SessionContext {
            scope: self.scope.clone(),
            workdir: self.workdir.clone(),
            turn_seq: self.turn_seq,
            excluded: self.excluded,
        }
    }

    pub fn save_active_session(&mut self) {
        if self.is_untouched_default() && !self.sessions.contains_key(self.session_id.as_str()) {
            return;
        }
        self.sessions
            .insert(self.session_id.as_str().to_owned(), self.active_context());
    }

    pub fn apply_state_delta(&mut self, delta: &EventStateDelta) {
        if delta.active_session_id != self.session_id {
            self.save_active_session();
        }
        self.session_id = delta.active_session_id.clone();
        self.scope = delta.active_context.scope.clone();
        self.workdir = delta.active_context.workdir.clone();
        self.turn_seq = delta.active_context.turn_seq;
        self.excluded = delta.active_context.excluded;
        self.save_active_session();
        if let Some(key) = &delta.added_excluded_call_key
            && !self
                .excluded_call_ids
                .iter()
                .any(|existing| existing == key)
        {
            self.excluded_call_ids.push(key.clone());
        }
    }

    pub fn switch_to_session(
        &mut self,
        next_sid: SessionId,
        default_scope: &ResolvedScope,
        default_workdir: Option<&Path>,
        default_excluded: bool,
    ) -> (bool, bool) {
        if next_sid == self.session_id {
            return (false, true);
        }
        self.save_active_session();
        if let Some(existing) = self.sessions.get(next_sid.as_str()).cloned() {
            self.session_id = next_sid;
            self.scope = existing.scope;
            self.workdir = existing.workdir;
            self.turn_seq = existing.turn_seq;
            self.excluded = existing.excluded;
            (true, true)
        } else {
            self.session_id = next_sid;
            self.scope = default_scope.clone();
            self.workdir = default_workdir.map(Path::to_path_buf);
            self.turn_seq = 0;
            self.excluded = default_excluded;
            (true, false)
        }
    }

    pub fn snapshot(&self, reconciling: bool) -> PersistedIngestState {
        let mut sessions = BTreeMap::new();
        for (sid, ctx) in &self.sessions {
            sessions.insert(sid.clone(), ctx.to_persisted());
        }
        if !self.is_untouched_default() || sessions.contains_key(self.session_id.as_str()) {
            sessions.insert(
                self.session_id.as_str().to_owned(),
                SessionContext {
                    scope: self.scope.clone(),
                    workdir: self.workdir.clone(),
                    turn_seq: self.turn_seq,
                    excluded: self.excluded,
                }
                .to_persisted(),
            );
        }

        PersistedIngestState {
            state_schema: CODEX_PARSER_VERSION,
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
            sessions,
            exclusion_fingerprint: self.exclusion_fingerprint.clone(),
            excluded_call_ids: self.excluded_call_ids.clone(),
            default_workdir: self
                .default_workdir
                .as_ref()
                .map(|p| p.to_string_lossy().into_owned()),
            default_excluded: self.default_excluded,
            reconciling,
        }
    }

    fn is_untouched_default(&self) -> bool {
        self.session_id.as_str() == "codex-default"
            && self.turn_seq == 0
            && !self.excluded
            && self.workdir.is_none()
    }
}

pub(crate) fn scoped_call_key(session_id: &SessionId, call_id: &str) -> String {
    format!("{}\x1f{call_id}", session_id.as_str())
}

pub(crate) fn record_excluded_call_id(
    state: &mut ActiveStreamState,
    call_id: &str,
) -> Option<String> {
    if call_id.trim().is_empty() {
        return None;
    }
    let key = scoped_call_key(&state.session_id, call_id);
    if !state
        .excluded_call_ids
        .iter()
        .any(|existing| existing == &key)
    {
        state.excluded_call_ids.push(key.clone());
        return Some(key);
    }
    None
}

pub(crate) fn is_excluded_call_id(state: &ActiveStreamState, call_id: &str) -> bool {
    if call_id.trim().is_empty() {
        return false;
    }
    let key = scoped_call_key(&state.session_id, call_id);
    state
        .excluded_call_ids
        .iter()
        .any(|existing| existing == &key)
}

pub(crate) fn record_excluded_inline_action(
    state: &mut ActiveStreamState,
    inline_action: Option<&InlineAction>,
) -> Option<String> {
    inline_action
        .and_then(|a| a.id.as_deref())
        .and_then(|id| record_excluded_call_id(state, id))
}

pub(crate) fn parse_validated_snapshot(raw: &str) -> Option<PersistedIngestState> {
    let val: serde_json::Value = serde_json::from_str(raw).ok()?;
    let obj = val.as_object()?;
    if !obj.contains_key("active_workdir")
        || !obj.contains_key("excluded_call_ids")
        || !obj.contains_key("sessions")
        || !obj.contains_key("exclusion_fingerprint")
        || !obj.contains_key("default_workdir")
        || !obj.contains_key("default_excluded")
    {
        return None;
    }
    let sessions_obj = obj.get("sessions")?.as_object()?;
    for session_val in sessions_obj.values() {
        let sess_obj = session_val.as_object()?;
        if !sess_obj.contains_key("workdir") {
            return None;
        }
    }
    let state: PersistedIngestState = serde_json::from_value(val).ok()?;
    if state.state_schema != CODEX_PARSER_VERSION {
        return None;
    }
    Some(state)
}

pub(crate) fn restore_active_state(
    p: PersistedIngestState,
    default_scope: &ResolvedScope,
    default_workdir: Option<&Path>,
    default_excluded: bool,
    exclusion: &ExclusionPolicy,
) -> Result<ActiveStreamState, RsvuError> {
    if p.exclusion_fingerprint != exclusion.policy_fingerprint() {
        return Err(RsvuError::Storage {
            category: "invalid_cursor",
            detail: "exclusion policy changed since cursor commit".to_owned(),
        });
    }
    let persisted_default_wd =
        validate_optional_abs_path(p.default_workdir, "persisted default_workdir")?;
    if persisted_default_wd.as_deref() != default_workdir || p.default_excluded != default_excluded
    {
        return Err(RsvuError::Storage {
            category: "invalid_cursor",
            detail: "default workspace context changed since cursor commit".to_owned(),
        });
    }
    let workdir = validate_optional_abs_path(p.active_workdir, "persisted active_workdir")?;
    if !p.active_excluded
        && (workdir.is_none() && default_excluded
            || workdir.as_ref().is_some_and(|wd| {
                matches!(
                    exclusion.evaluate(Path::new(""), Some(wd)),
                    ExclusionDecision::Excluded { .. }
                )
            }))
    {
        return Err(RsvuError::Storage {
            category: "invalid_cursor",
            detail: "restored active workdir is now excluded".to_owned(),
        });
    }
    for entry in &p.excluded_call_ids {
        let Some((sid, cid)) = entry.split_once('\x1f') else {
            return Err(RsvuError::Storage {
                category: "invalid_cursor",
                detail: "malformed excluded_call_ids entry".to_owned(),
            });
        };
        let _ = SessionId::parse(sid)?;
        if cid.trim().is_empty() {
            return Err(RsvuError::Storage {
                category: "invalid_cursor",
                detail: "empty call_id in excluded_call_ids".to_owned(),
            });
        }
    }

    let mut sessions = BTreeMap::new();
    for (sid_str, ps) in p.sessions {
        let sid = SessionId::parse(&sid_str)?;
        let scope = ResolvedScope {
            repo_id: RepoId::parse(&ps.repo_id)?,
            worktree_id: WorktreeId::parse(&ps.worktree_id)?,
            subpath: ps.subpath,
            is_git: ps.is_git,
        };
        let sess_workdir = validate_optional_abs_path(ps.workdir, "persisted session workdir")?;
        if !ps.excluded
            && (sess_workdir.is_none() && default_excluded
                || sess_workdir.as_ref().is_some_and(|wd| {
                    matches!(
                        exclusion.evaluate(Path::new(""), Some(wd)),
                        ExclusionDecision::Excluded { .. }
                    )
                }))
        {
            return Err(RsvuError::Storage {
                category: "invalid_cursor",
                detail: "restored session workdir is now excluded".to_owned(),
            });
        }
        sessions.insert(
            sid.as_str().to_owned(),
            SessionContext {
                scope,
                workdir: sess_workdir,
                turn_seq: ps.turn_seq,
                excluded: ps.excluded,
            },
        );
    }

    let active_sid = SessionId::parse(&p.active_session_id)?;
    let active_scope = ResolvedScope {
        repo_id: RepoId::parse(&p.active_repo_id)?,
        worktree_id: WorktreeId::parse(&p.active_worktree_id)?,
        subpath: p.active_subpath,
        is_git: p.active_is_git,
    };

    match sessions.get(active_sid.as_str()) {
        Some(sess) => {
            if sess.scope != active_scope
                || sess.workdir != workdir
                || sess.turn_seq != p.active_turn_seq
                || sess.excluded != p.active_excluded
            {
                return Err(RsvuError::Storage {
                    category: "invalid_cursor",
                    detail: "active cursor state disagrees with sessions entry".to_owned(),
                });
            }
        }
        None => {
            if !(active_sid.as_str() == "codex-default"
                && active_scope == *default_scope
                && workdir.as_deref() == default_workdir
                && p.active_excluded == default_excluded
                && p.active_turn_seq == 0)
            {
                return Err(RsvuError::Storage {
                    category: "invalid_cursor",
                    detail: "active session missing from sessions map or default scope mismatch"
                        .to_owned(),
                });
            }
        }
    }

    Ok(ActiveStreamState {
        session_id: active_sid,
        scope: active_scope,
        workdir,
        default_workdir: persisted_default_wd,
        default_excluded: p.default_excluded,
        turn_seq: p.active_turn_seq,
        excluded: p.active_excluded,
        sessions,
        exclusion_fingerprint: p.exclusion_fingerprint,
        excluded_call_ids: p.excluded_call_ids,
    })
}

fn validate_optional_abs_path(
    opt: Option<String>,
    label: &str,
) -> Result<Option<PathBuf>, RsvuError> {
    match opt {
        Some(raw) => {
            let path = PathBuf::from(&raw);
            if raw.trim().is_empty() || !Path::new(&raw).is_absolute() {
                return Err(RsvuError::Storage {
                    category: "invalid_cursor",
                    detail: format!("{label} must be absolute"),
                });
            }
            Ok(Some(path))
        }
        None => Ok(None),
    }
}
