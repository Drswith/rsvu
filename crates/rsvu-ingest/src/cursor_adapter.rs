//! Pure safe Cursor `cursorDiskKV` pre-read and fail-closed redaction staging adapter (`DRS-205`).

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use rsvu_core::{RsvuError, TurnSeq, resolve_scope};
use rsvu_storage::{
    BackupFallbackPolicy, ExternalKvPrefixQuery, ExternalOpenConfig, ExternalRow,
    ExternalSyncDeferReason, ExternalTableSpec, SqlKeyValue, StagedAction, StagedMessage,
    StoragePool, read_external_kv_prefix_rows,
};

use crate::codex_parser::{build_compact_summary, hash_message_fields, remap_cwd_path};
use crate::cursor_parser::{
    CURSOR_HOST, CursorComposerMeta, ParsedCursorBubble, cursor_evidence_offset,
    normalize_rel_path, parse_cursor_composer_json, parse_cursor_composer_pk,
};
use crate::{ExclusionDecision, ExclusionPolicy, Redactor, StageSkipReason};

/// Configuration options controlling Cursor external SQLite sync, path remapping, and batch bounds.
#[derive(Debug, Clone)]
pub struct CursorIngestOptions {
    /// Fallback workspace directory used when a Cursor bubble or composer omits path metadata.
    pub default_workdir: Option<PathBuf>,
    /// Optional `(from_prefix, to_prefix)` path remap applied before scope resolution.
    pub path_prefix_remap: Option<(PathBuf, PathBuf)>,
    /// Target external table specification (defaults to `cursorDiskKV(key -> value)`).
    pub table_spec: ExternalTableSpec,
    /// Bounded read-only open, batch, and cold-fallback policy.
    pub open_config: ExternalOpenConfig,
}

impl Default for CursorIngestOptions {
    fn default() -> Self {
        Self {
            default_workdir: None,
            path_prefix_remap: None,
            table_spec: ExternalTableSpec::MonotonicPkWithFingerprint {
                table: "cursorDiskKV".to_owned(),
                pk_col: "key".to_owned(),
                payload_cols: vec!["value".to_owned()],
            },
            open_config: ExternalOpenConfig {
                busy_timeout_ms: 50,
                max_batch_rows: 128,
                max_batch_bytes: 2 * 1024 * 1024,
                slot_acquire_timeout: Duration::from_millis(500),
                inter_batch_pause_ms: 0,
                backup_policy: BackupFallbackPolicy::default(),
            },
        }
    }
}

/// Pre-loads `composerData:<composerId>` workspace metadata using bounded short read-only
/// transactions before scanning `bubbleId:` entries (since `"bubbleId:" < "composerData:"`).
///
/// Propagates transient external lock/budget defers as `Ok(Err(reason))` so callers defer safely
/// rather than falsely continuing with empty composer metadata.
pub fn load_cursor_composer_meta_short_tx(
    pool: &StoragePool,
    ext_db_path: &Path,
    cfg: &ExternalOpenConfig,
) -> Result<Result<BTreeMap<String, CursorComposerMeta>, ExternalSyncDeferReason>, RsvuError> {
    let query = ExternalKvPrefixQuery {
        table: "cursorDiskKV",
        pk_col: "key",
        val_col: "value",
        lower_inclusive: "composerData:",
        upper_exclusive: "composerData;",
    };
    let rows = match read_external_kv_prefix_rows(pool, ext_db_path, &query, cfg)? {
        Ok(rows) => rows,
        Err(reason) => return Ok(Err(reason)),
    };
    let mut meta_map = BTreeMap::new();
    for row in rows {
        let SqlKeyValue::Text(ref k) = row.pk else {
            continue;
        };
        if let Some(cid) = parse_cursor_composer_pk(k)
            && let Some(val) = row.fields.first().and_then(|v| v.as_deref())
            && let Some(parsed) = parse_cursor_composer_json(val)
        {
            meta_map.insert(cid, parsed);
        }
    }
    Ok(Ok(meta_map))
}

/// Loads all `bubbleId:<composer_id>:*` rows for one mutated composer via bounded short read-only
/// transactions (with non-WAL cold snapshot fallback), propagating `Busy` / budget defers instead
/// of silently truncating or returning empty results.
pub fn load_composer_bubbles_short_tx(
    pool: &StoragePool,
    ext_db_path: &Path,
    cfg: &ExternalOpenConfig,
    composer_id: &str,
) -> Result<Result<Vec<ExternalRow>, ExternalSyncDeferReason>, RsvuError> {
    let prefix = format!("bubbleId:{composer_id}:");
    let upper = format!("bubbleId:{composer_id};");
    let query = ExternalKvPrefixQuery {
        table: "cursorDiskKV",
        pk_col: "key",
        val_col: "value",
        lower_inclusive: &prefix,
        upper_exclusive: &upper,
    };
    read_external_kv_prefix_rows(pool, ext_db_path, &query, cfg)
}

/// Evaluates exclusion rules, resolves `(RepoId, WorktreeId)`, redacts sensitive credentials,
/// and converts a parsed Cursor bubble into [`StagedMessage`] + [`StagedAction`] records.
///
/// Returns `Ok(None)` when the workspace path or referenced text hits an exclusion policy or
/// cannot be safely scope-resolved (`AGENTS.md` §1.2 & §1.4 fail-closed guarantee).
#[allow(clippy::too_many_arguments)]
pub fn stage_cursor_bubble(
    pk: &str,
    bubble: &ParsedCursorBubble,
    composer_meta: Option<&CursorComposerMeta>,
    opts: &CursorIngestOptions,
    exclusion: &ExclusionPolicy,
    redactor: &Redactor,
    fallback_turn_seq: u32,
) -> Result<Option<(StagedMessage, Vec<StagedAction>)>, RsvuError> {
    Ok(stage_cursor_bubble_classified(
        pk,
        bubble,
        composer_meta,
        opts,
        exclusion,
        redactor,
        fallback_turn_seq,
    )?
    .ok())
}

/// Evaluates exclusion rules and scope resolution with explicit [`StageSkipReason`] classification.
#[allow(clippy::too_many_arguments)]
pub fn stage_cursor_bubble_classified(
    pk: &str,
    bubble: &ParsedCursorBubble,
    composer_meta: Option<&CursorComposerMeta>,
    opts: &CursorIngestOptions,
    exclusion: &ExclusionPolicy,
    redactor: &Redactor,
    fallback_turn_seq: u32,
) -> Result<Result<(StagedMessage, Vec<StagedAction>), StageSkipReason>, RsvuError> {
    if exclusion
        .evaluate_source_identity(CURSOR_HOST, Some(bubble.session_id.as_str()))
        .is_some()
    {
        return Ok(Err(StageSkipReason::ExcludedByPolicy));
    }
    let raw_workdir = bubble
        .workdir_hint
        .as_deref()
        .or_else(|| composer_meta.and_then(|m| m.workspace_path.as_deref()))
        .or(opts.default_workdir.as_deref());
    let Some(wd) = raw_workdir else {
        return Ok(Err(StageSkipReason::UnresolvableScope));
    };

    let effective_workdir = remap_cwd_path(&wd.to_string_lossy(), opts.path_prefix_remap.as_ref());
    if !effective_workdir.is_absolute() {
        return Ok(Err(StageSkipReason::UnresolvableScope));
    }
    if matches!(
        exclusion.evaluate(Path::new(""), Some(&effective_workdir)),
        ExclusionDecision::Excluded { .. }
    ) {
        return Ok(Err(StageSkipReason::ExcludedByPolicy));
    }
    let Ok(scope) = resolve_scope(&effective_workdir) else {
        return Ok(Err(StageSkipReason::UnresolvableScope));
    };
    if exclusion
        .contains_excluded_path_reference_with_base(&bubble.raw_text, Some(&effective_workdir))
        .is_some()
    {
        return Ok(Err(StageSkipReason::ExcludedByPolicy));
    }

    let turn_seq_num = bubble
        .turn_seq_hint
        .or_else(|| {
            composer_meta.and_then(|m| {
                m.bubble_order
                    .iter()
                    .position(|id| id == bubble.message_id.as_str())
                    .and_then(|pos| u32::try_from(pos).ok())
            })
        })
        .unwrap_or(fallback_turn_seq);
    let turn_seq = TurnSeq::new(turn_seq_num);

    let (redacted_cow, _) = redactor.redact(&bubble.raw_text);
    let redacted_content = redacted_cow.into_owned();
    let byte_offset = cursor_evidence_offset(pk);
    let summary = build_compact_summary(&redacted_content, 160);
    let content_hash = hash_message_fields(&bubble.role, turn_seq_num, &redacted_content);

    let worktree_root = derive_worktree_root(&effective_workdir, scope.subpath.as_deref());
    let msg = StagedMessage {
        session_id: bubble.session_id.clone(),
        message_id: bubble.message_id.clone(),
        repo_id: scope.repo_id.clone(),
        worktree_id: scope.worktree_id.clone(),
        subpath: scope.subpath,
        turn_seq,
        role: bubble.role.clone(),
        created_at: bubble.created_at,
        byte_offset,
        byte_len: u64::try_from(redacted_content.len()).unwrap_or(0),
        content_hash,
        redacted_content,
        summary,
    };

    let mut staged_actions = Vec::new();
    for act in &bubble.actions {
        if let Some(ref p) = act.rel_path {
            let mapped_p = remap_cwd_path(p, opts.path_prefix_remap.as_ref());
            if exclusion
                .evaluate_path_with_base(&mapped_p, Some(&effective_workdir))
                .is_some()
            {
                continue;
            }
        }
        let cmd_redacted = act.command_name.as_deref().and_then(|cmd| {
            if exclusion
                .contains_excluded_path_reference_with_base(cmd, Some(&effective_workdir))
                .is_some()
            {
                None
            } else {
                Some(redactor.redact(cmd).0.into_owned())
            }
        });
        if act.action_kind == "command" && cmd_redacted.is_none() {
            continue;
        }
        let rel_path = act.rel_path.as_deref().map(|p| {
            let mapped = remap_cwd_path(p, opts.path_prefix_remap.as_ref());
            normalize_rel_path(&mapped.to_string_lossy(), &worktree_root)
        });
        staged_actions.push(StagedAction {
            session_id: bubble.session_id.clone(),
            action_id: act.action_id.clone(),
            repo_id: scope.repo_id.clone(),
            worktree_id: scope.worktree_id.clone(),
            turn_seq,
            action_kind: act.action_kind.clone(),
            rel_path,
            command_name: cmd_redacted,
            exit_code: act.exit_code,
            reverted: act.reverted,
            evidence_offset: byte_offset,
            created_at: bubble.created_at,
        });
    }

    Ok(Ok((msg, staged_actions)))
}

fn derive_worktree_root(effective_workdir: &Path, subpath: Option<&str>) -> PathBuf {
    let mut root = effective_workdir.to_path_buf();
    if let Some(sp) = subpath {
        for _ in Path::new(sp).components() {
            let _ = root.pop();
        }
    }
    root
}
