//! Streaming bounded-memory OpenCode SQLite readers and fail-closed part staging (`DRS-206`).

use std::path::{Path, PathBuf};
use std::time::Duration;

use rsvu_core::{MessageId, RsvuError, TurnSeq, resolve_scope};
use rsvu_storage::{
    BackupFallbackPolicy, ExternalOpenConfig, ExternalRow, ExternalSyncOutcome,
    ExternalTableReadQuery, ExternalTableSpec, SqlKeyValue, StagedAction, StagedMessage,
    StoragePool, stream_external_table_pages,
};

use crate::codex_parser::{build_compact_summary, hash_message_fields, remap_cwd_path};
use crate::codex_tool_parse::{MAX_STORED_TOOL_OUTPUT_BYTES, bound_tool_output_utf8};
use crate::cursor_parser::{decode_workspace_path, normalize_rel_path};
use crate::opencode_parser::{
    OPENCODE_HOST, OpencodeMessageMeta, OpencodeProjectMeta, OpencodeSessionMeta,
    ParsedOpencodePart, normalize_unix_seconds, opencode_evidence_offset,
    parse_opencode_message_meta,
};
use crate::{ExclusionDecision, ExclusionPolicy, Redactor, StageSkipReason};

/// Configuration options controlling OpenCode external SQLite sync, path remapping, and batch bounds.
#[derive(Debug, Clone)]
pub struct OpencodeIngestOptions {
    /// Fallback workspace directory used when OpenCode `project`/`session`/`message` omit paths.
    pub default_workdir: Option<PathBuf>,
    /// Optional `(from_prefix, to_prefix)` path remap applied before scope resolution.
    pub path_prefix_remap: Option<(PathBuf, PathBuf)>,
    /// Target external table specification (defaults to `part(id -> [message_id, session_id, time_created, data])`).
    pub table_spec: ExternalTableSpec,
    /// Bounded read-only open, batch, and cold-fallback policy.
    pub open_config: ExternalOpenConfig,
}

impl Default for OpencodeIngestOptions {
    fn default() -> Self {
        Self {
            default_workdir: None,
            path_prefix_remap: None,
            table_spec: ExternalTableSpec::MonotonicPkWithFingerprint {
                table: "part".to_owned(),
                pk_col: "id".to_owned(),
                payload_cols: vec![
                    "message_id".to_owned(),
                    "session_id".to_owned(),
                    "time_created".to_owned(),
                    "data".to_owned(),
                ],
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

/// Streams bounded pages of `project` rows from an OpenCode SQLite DB without full-table buffering.
pub fn stream_opencode_projects_short_tx<F>(
    pool: &StoragePool,
    ext_db_path: &Path,
    cfg: &ExternalOpenConfig,
    mut on_page: F,
) -> Result<ExternalSyncOutcome, RsvuError>
where
    F: FnMut(Vec<OpencodeProjectMeta>) -> Result<(), RsvuError>,
{
    stream_external_table_pages(
        pool,
        ext_db_path,
        &ExternalTableReadQuery {
            table: "project",
            pk_col: "id",
            payload_cols: &["worktree"],
            eq_filter: None,
        },
        cfg,
        |rows| {
            let mut page = Vec::with_capacity(rows.len());
            for row in rows {
                let SqlKeyValue::Text(pid) = row.pk else {
                    continue;
                };
                let worktree = row
                    .fields
                    .first()
                    .and_then(|v| v.as_deref())
                    .and_then(decode_workspace_path);
                page.push(OpencodeProjectMeta {
                    project_id: pid,
                    worktree,
                });
            }
            on_page(page)
        },
    )
}

/// Streams bounded pages of `session` rows from an OpenCode SQLite DB without full-table buffering.
pub fn stream_opencode_sessions_short_tx<F>(
    pool: &StoragePool,
    ext_db_path: &Path,
    cfg: &ExternalOpenConfig,
    mut on_page: F,
) -> Result<ExternalSyncOutcome, RsvuError>
where
    F: FnMut(Vec<OpencodeSessionMeta>) -> Result<(), RsvuError>,
{
    stream_external_table_pages(
        pool,
        ext_db_path,
        &ExternalTableReadQuery {
            table: "session",
            pk_col: "id",
            payload_cols: &["project_id", "directory", "time_created"],
            eq_filter: None,
        },
        cfg,
        |rows| {
            let mut page = Vec::with_capacity(rows.len());
            for row in rows {
                let SqlKeyValue::Text(sid) = row.pk else {
                    continue;
                };
                let project_id = row
                    .fields
                    .first()
                    .and_then(|v| v.as_deref())
                    .filter(|s| !s.trim().is_empty())
                    .map(str::to_owned);
                let directory = row
                    .fields
                    .get(1)
                    .and_then(|v| v.as_deref())
                    .and_then(decode_workspace_path);
                let time_created = row
                    .fields
                    .get(2)
                    .and_then(|v| v.as_deref())
                    .and_then(|s| s.parse::<i64>().ok())
                    .map(normalize_unix_seconds);
                page.push(OpencodeSessionMeta {
                    session_id: sid,
                    project_id,
                    directory,
                    time_created,
                });
            }
            on_page(page)
        },
    )
}

/// Streams bounded pages of `message` metadata rows from an OpenCode SQLite DB without retaining
/// all message records in RAM.
pub fn stream_opencode_messages_short_tx<F>(
    pool: &StoragePool,
    ext_db_path: &Path,
    cfg: &ExternalOpenConfig,
    mut on_page: F,
) -> Result<ExternalSyncOutcome, RsvuError>
where
    F: FnMut(Vec<OpencodeMessageMeta>) -> Result<(), RsvuError>,
{
    stream_external_table_pages(
        pool,
        ext_db_path,
        &ExternalTableReadQuery {
            table: "message",
            pk_col: "id",
            payload_cols: &["session_id", "time_created", "data"],
            eq_filter: None,
        },
        cfg,
        |rows| {
            let mut page = Vec::with_capacity(rows.len());
            for row in rows {
                let SqlKeyValue::Text(mid) = row.pk else {
                    continue;
                };
                let Some(sid) = row
                    .fields
                    .first()
                    .and_then(|v| v.as_deref())
                    .filter(|s| !s.trim().is_empty())
                else {
                    continue;
                };
                let time_raw = row
                    .fields
                    .get(1)
                    .and_then(|v| v.as_deref())
                    .and_then(|s| s.parse::<i64>().ok());
                let data = row.fields.get(2).and_then(|v| v.as_deref()).unwrap_or("{}");
                page.push(parse_opencode_message_meta(
                    mid,
                    sid.to_owned(),
                    time_raw,
                    data,
                ));
            }
            on_page(page)
        },
    )
}

/// Streams bounded pages of `part` rows belonging to one OpenCode session, propagating
/// external lock or backup-budget defers cleanly.
pub fn stream_opencode_session_parts_short_tx<F>(
    pool: &StoragePool,
    ext_db_path: &Path,
    cfg: &ExternalOpenConfig,
    session_id: &str,
    on_page: F,
) -> Result<ExternalSyncOutcome, RsvuError>
where
    F: FnMut(Vec<ExternalRow>) -> Result<(), RsvuError>,
{
    stream_external_table_pages(
        pool,
        ext_db_path,
        &ExternalTableReadQuery {
            table: "part",
            pk_col: "id",
            payload_cols: &["message_id", "session_id", "time_created", "data"],
            eq_filter: Some(("session_id", session_id)),
        },
        cfg,
        on_page,
    )
}

/// Returns `true` if `workdir` (or its remapped path under `opts.path_prefix_remap`) matches `exclusion`.
pub fn is_opencode_workdir_excluded(
    workdir: Option<&Path>,
    opts: &OpencodeIngestOptions,
    exclusion: &ExclusionPolicy,
) -> bool {
    let Some(raw) = workdir else {
        return false;
    };
    if matches!(
        exclusion.evaluate(Path::new(""), Some(raw)),
        ExclusionDecision::Excluded { .. }
    ) {
        return true;
    }
    let mapped = remap_cwd_path(&raw.to_string_lossy(), opts.path_prefix_remap.as_ref());
    matches!(
        exclusion.evaluate(Path::new(""), Some(&mapped)),
        ExclusionDecision::Excluded { .. }
    )
}

/// Evaluates exclusion rules (including non-mutating read tool input paths), resolves
/// `(RepoId, WorktreeId)`, redacts credentials, and stages an OpenCode `part`.
pub fn stage_opencode_part(
    parsed: &ParsedOpencodePart,
    opts: &OpencodeIngestOptions,
    exclusion: &ExclusionPolicy,
    redactor: &Redactor,
    turn_seq: u32,
) -> Result<Option<(StagedMessage, Vec<StagedAction>)>, RsvuError> {
    Ok(stage_opencode_part_classified(parsed, opts, exclusion, redactor, turn_seq)?.ok())
}

/// Evaluates exclusion rules and scope resolution with explicit [`StageSkipReason`] classification.
pub fn stage_opencode_part_classified(
    parsed: &ParsedOpencodePart,
    opts: &OpencodeIngestOptions,
    exclusion: &ExclusionPolicy,
    redactor: &Redactor,
    turn_seq: u32,
) -> Result<Result<(StagedMessage, Vec<StagedAction>), StageSkipReason>, RsvuError> {
    if exclusion
        .evaluate_source_identity(OPENCODE_HOST, Some(parsed.session_id.as_str()))
        .is_some()
    {
        return Ok(Err(StageSkipReason::ExcludedByPolicy));
    }
    let raw_dir = parsed
        .workdir_hint
        .as_deref()
        .or(opts.default_workdir.as_deref());
    let Some(dir_path) = raw_dir else {
        return Ok(Err(StageSkipReason::UnresolvableScope));
    };
    let mapped_dir = remap_cwd_path(&dir_path.to_string_lossy(), opts.path_prefix_remap.as_ref());
    if !mapped_dir.is_absolute() {
        return Ok(Err(StageSkipReason::UnresolvableScope));
    }
    if matches!(
        exclusion.evaluate(Path::new(""), Some(&mapped_dir)),
        ExclusionDecision::Excluded { .. }
    ) {
        return Ok(Err(StageSkipReason::ExcludedByPolicy));
    }
    let Ok(scope) = resolve_scope(&mapped_dir) else {
        return Ok(Err(StageSkipReason::UnresolvableScope));
    };
    let base_dir = Some(mapped_dir.as_path());
    if exclusion
        .contains_excluded_path_reference_with_base(&parsed.raw_text, base_dir)
        .is_some()
    {
        return Ok(Err(StageSkipReason::ExcludedByPolicy));
    }
    for candidate in &parsed.check_paths {
        if exclusion
            .evaluate_path_with_base(Path::new(candidate), base_dir)
            .is_some()
            || exclusion
                .contains_excluded_path_reference_with_base(candidate, base_dir)
                .is_some()
        {
            return Ok(Err(StageSkipReason::ExcludedByPolicy));
        }
    }
    for act in &parsed.actions {
        if let Some(ref p) = act.rel_path
            && (exclusion
                .evaluate_path_with_base(Path::new(p), base_dir)
                .is_some()
                || exclusion
                    .contains_excluded_path_reference_with_base(p, base_dir)
                    .is_some())
        {
            return Ok(Err(StageSkipReason::ExcludedByPolicy));
        }
        if let Some(ref cmd) = act.command_name
            && exclusion
                .contains_excluded_path_reference_with_base(cmd, base_dir)
                .is_some()
        {
            return Ok(Err(StageSkipReason::ExcludedByPolicy));
        }
    }

    let message_id = MessageId::parse(&parsed.part_id)?;
    let turn = TurnSeq::new(turn_seq);
    let offset = opencode_evidence_offset(&parsed.part_id);
    let (redacted_cow, _) = redactor.redact(&parsed.raw_text);
    let redacted_content = if parsed.role == "tool" {
        bound_tool_output_utf8(redacted_cow.as_ref(), MAX_STORED_TOOL_OUTPUT_BYTES)
    } else {
        redacted_cow.into_owned()
    };
    let summary = build_compact_summary(&redacted_content, 240);
    let content_hash = hash_message_fields(&parsed.role, turn.as_u32(), &redacted_content);

    let staged_msg = StagedMessage {
        session_id: parsed.session_id.clone(),
        message_id,
        repo_id: scope.repo_id.clone(),
        worktree_id: scope.worktree_id.clone(),
        subpath: scope.subpath,
        turn_seq: turn,
        role: parsed.role.clone(),
        created_at: parsed.created_at,
        byte_offset: offset,
        byte_len: u64::try_from(parsed.raw_text.len()).unwrap_or(u64::MAX),
        content_hash,
        redacted_content,
        summary,
    };

    let staged_acts = parsed
        .actions
        .iter()
        .map(|a| StagedAction {
            session_id: parsed.session_id.clone(),
            action_id: a.action_id.clone(),
            repo_id: scope.repo_id.clone(),
            worktree_id: scope.worktree_id.clone(),
            turn_seq: turn,
            action_kind: a.action_kind.clone(),
            rel_path: a
                .rel_path
                .as_deref()
                .map(|p| normalize_rel_path(p, &mapped_dir))
                .map(|p| redactor.redact(&p).0.into_owned()),
            command_name: a
                .command_name
                .as_deref()
                .map(|c| redactor.redact(c).0.into_owned()),
            exit_code: a.exit_code,
            reverted: a.reverted,
            evidence_offset: offset,
            created_at: parsed.created_at,
        })
        .collect();

    Ok(Ok((staged_msg, staged_acts)))
}
