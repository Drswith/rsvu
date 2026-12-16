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
            let Ok(resolved) = resolve_mapped_scope(&mapped, ctx) else {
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

pub(crate) fn resolve_mapped_scope(
    mapped: &Path,
    ctx: &StageContext<'_>,
) -> Result<ResolvedScope, RsvuError> {
    if !ctx.default_excluded && ctx.default_workdir == Some(mapped) {
        return Ok(ctx.default_scope.clone());
    }
    resolve_scope(mapped)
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ExclusionPolicy, Redactor};

    #[test]
    fn resolve_mapped_scope_reuses_default_scope_without_recomputing_and_falls_back_otherwise()
    -> Result<(), Box<dyn std::error::Error>> {
        let tmp = tempfile::tempdir()?;
        let real_repo = tmp.path().join("real-repo");
        std::fs::create_dir_all(real_repo.join(".git"))?;
        let other_dir = tmp.path().join("other-dir");
        std::fs::create_dir_all(&other_dir)?;

        let default_scope = resolve_scope(&real_repo)?;
        let default_workdir = tmp.path().join("virtual-matching-cwd");
        let exclusion = ExclusionPolicy::default();
        let redactor = Redactor::new_default()?;

        let ctx = StageContext {
            host: "codex",
            default_scope: &default_scope,
            default_workdir: Some(default_workdir.as_path()),
            default_excluded: false,
            exclusion: &exclusion,
            redactor: &redactor,
            now_unix: 0,
            path_prefix_remap: None,
        };

        // Matching non-excluded default_workdir returns default_scope without filesystem lookup.
        let reused = resolve_mapped_scope(&default_workdir, &ctx)?;
        assert_eq!(reused, default_scope);

        // Different existing directory falls back to resolve_scope(mapped).
        let fallback_other = resolve_mapped_scope(&other_dir, &ctx)?;
        assert_eq!(fallback_other, resolve_scope(&other_dir)?);
        assert_ne!(fallback_other.repo_id, default_scope.repo_id);

        // When default_excluded is true, even a matching path must not blindly reuse default_scope.
        let excluded_ctx = StageContext {
            default_excluded: true,
            ..ctx
        };
        let err = resolve_mapped_scope(&default_workdir, &excluded_ctx);
        assert!(err.is_err());

        Ok(())
    }
}
