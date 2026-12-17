//! Cursor CLI JSONL transcript incremental ingestion adapter (`DRS-214`).

use std::path::Path;

use rsvu_core::{ResolvedScope, RsvuError, SourceId};
use rsvu_storage::StoragePool;

use crate::claude_parser::parse_claude_code_line;
use crate::codex_batch::{DefaultCommitHook, IngestCommitHook, JsonlDialect};
use crate::codex_jsonl::{FileIngestOutcome, IngestOptions};
use crate::cursor_parser::CURSOR_HOST;
use crate::jsonl_stream::ingest_jsonl_file_with_dialect;
use crate::{ExclusionPolicy, Redactor};

/// Cursor CLI JSONL transcript parser version; bumping triggers source reconciliation.
pub const CURSOR_JSONL_PARSER_VERSION: u32 = 1;

/// Incrementally ingests or reconciles a Cursor CLI JSONL transcript file with custom options.
///
/// # Examples
/// ```no_run
/// use std::path::Path;
/// use rsvu_core::{SourceId, resolve_scope};
/// use rsvu_ingest::{
///     ExclusionPolicy, IngestOptions, Redactor, ingest_cursor_jsonl_file_with_options,
/// };
/// use rsvu_storage::{MemoryBudget, StoragePool};
/// # fn run() -> Result<(), rsvu_core::RsvuError> {
/// let pool = StoragePool::open(Path::new("/tmp/rsvu.db"), MemoryBudget::default())?;
/// let scope = resolve_scope(Path::new("/tmp/repo"))?;
/// let _out = ingest_cursor_jsonl_file_with_options(
///     &pool,
///     Path::new("/tmp/cursor-transcript.jsonl"),
///     &SourceId::parse("cursor-dir-src")?,
///     &scope,
///     &ExclusionPolicy::with_standard_defaults(),
///     &Redactor::new_default()?,
///     1_765_500_000,
///     &IngestOptions::default(),
/// )?;
/// # Ok(())
/// # }
/// ```
#[allow(clippy::too_many_arguments)]
pub fn ingest_cursor_jsonl_file_with_options(
    pool: &StoragePool,
    jsonl_path: &Path,
    source_id: &SourceId,
    default_scope: &ResolvedScope,
    exclusion: &ExclusionPolicy,
    redactor: &Redactor,
    now_unix: i64,
    opts: &IngestOptions,
) -> Result<FileIngestOutcome, RsvuError> {
    let mut hook = DefaultCommitHook;
    ingest_cursor_jsonl_file_with_hook(
        pool,
        jsonl_path,
        source_id,
        default_scope,
        exclusion,
        redactor,
        now_unix,
        opts,
        &mut hook,
    )
}

/// Incrementally ingests or reconciles a Cursor CLI JSONL transcript file with an atomic commit hook.
#[allow(clippy::too_many_arguments)]
pub fn ingest_cursor_jsonl_file_with_hook(
    pool: &StoragePool,
    jsonl_path: &Path,
    source_id: &SourceId,
    default_scope: &ResolvedScope,
    exclusion: &ExclusionPolicy,
    redactor: &Redactor,
    now_unix: i64,
    opts: &IngestOptions,
    hook: &mut dyn IngestCommitHook,
) -> Result<FileIngestOutcome, RsvuError> {
    let dialect = JsonlDialect {
        host: CURSOR_HOST,
        parser_version: CURSOR_JSONL_PARSER_VERSION,
        parse_line: parse_claude_code_line,
    };
    ingest_jsonl_file_with_dialect(
        pool,
        dialect,
        jsonl_path,
        source_id,
        default_scope,
        exclusion,
        redactor,
        now_unix,
        opts,
        hook,
    )
}
