//! Session/cwd scope guard and path exclusion checks shared across streaming JSONL stage events.

use std::path::{Path, PathBuf};

use rsvu_core::{ResolvedScope, RsvuError, SessionId, resolve_scope};

use crate::ExclusionDecision;
use crate::ExclusionPolicy;
use crate::codex_parser::remap_cwd_path;
use crate::codex_stage::StageContext;
use crate::codex_state::ActiveStreamState;

pub(crate) struct EventScopeGuard {
    pub scope: ResolvedScope,
    pub workdir: Option<PathBuf>,
}

pub(crate) fn apply_session_and_cwd(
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

    // Protect existing/re-entered excluded sessions and forgotten/excluded-harness identities.
    if (was_known && state.excluded)
        || ctx
            .exclusion
            .evaluate_source_identity(ctx.host, Some(state.session_id.as_str()))
            .is_some()
    {
        state.excluded = true;
        state.workdir = None;
        state.save_active_session();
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

pub(crate) fn is_action_excluded(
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
