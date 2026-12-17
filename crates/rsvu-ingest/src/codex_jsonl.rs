//! Streaming `ByteOffset` incremental reader and crash-safe reconciler for Codex JSONL files.

use std::path::{Path, PathBuf};

use rsvu_core::{ByteOffset, ResolvedScope, RsvuError, SessionId, SourceId};
use rsvu_storage::{IngestCommitReport, StoragePool};

use crate::codex_batch::{
    CODEX_HOST, CODEX_PARSER_VERSION as BATCH_PARSER_VERSION, DefaultCommitHook, IngestCommitHook,
    JsonlDialect,
};
use crate::codex_parser::parse_codex_line;
use crate::jsonl_stream::ingest_jsonl_file_with_dialect;
use crate::{ExclusionPolicy, Redactor};

/// Current Codex JSONL parser schema version; bumping triggers automatic full reconciliation.
pub const CODEX_PARSER_VERSION: u32 = BATCH_PARSER_VERSION;

/// Reason why a candidate external record was skipped during fail-closed staging.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StageSkipReason {
    /// Skipped because an exclusion rule, forgotten session, or sensitive path check matched.
    ExcludedByPolicy,
    /// Skipped because its workspace path was missing, relative, or unresolvable on disk.
    UnresolvableScope,
}

/// Fault-injection hook used by integration tests to simulate crashes or transient OOMs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum IngestFaultHook {
    /// Normal uninterrupted execution.
    #[default]
    None,
    /// Abort immediately after flushing the first intermediate batch of a full reconciliation.
    AbortAfterFirstReconcileBatch,
    /// Abort immediately after all reconciliation batches are staged, before `purge_source_rows_except`.
    AbortBeforeReconcilePurge,
    /// Simulate a single `SQLITE_NOMEM` on the first multi-event flush to exercise recursive halving.
    InjectSingleBatchNoMemOnce,
}

/// Runtime tuning options for [`ingest_codex_jsonl_file_with_options`] and other JSONL adapters.
#[derive(Debug, Clone)]
pub struct IngestOptions {
    /// Maximum complete messages staged before flushing an atomic transaction batch.
    pub batch_size: usize,
    /// Maximum input bytes staged before flushing an atomic transaction batch.
    pub max_batch_bytes: usize,
    /// Optional explicit workspace directory associated with `default_scope` for cwd-less sessions.
    pub default_workdir: Option<PathBuf>,
    /// Optional `(logical_prefix, physical_prefix)` remap applied to record `cwd` before scope resolution.
    pub path_prefix_remap: Option<(PathBuf, PathBuf)>,
    /// Optional explicit session ID fallback when records do not carry an inline `sessionId`.
    pub default_session_id: Option<SessionId>,
    /// Crash/OOM simulation hook (defaults to [`IngestFaultHook::None`]).
    pub fault_hook: IngestFaultHook,
}

impl Default for IngestOptions {
    fn default() -> Self {
        Self {
            batch_size: 256,
            max_batch_bytes: 256 * 1024,
            default_workdir: None,
            path_prefix_remap: None,
            default_session_id: None,
            fault_hook: IngestFaultHook::None,
        }
    }
}

/// Summary of a single JSONL file ingestion pass.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileIngestOutcome {
    /// True if skipped by `ExclusionPolicy` before persistence.
    pub excluded: bool,
    /// True if file truncation, replacement, edit, or parser upgrade triggered full reconciliation.
    pub reconciled: bool,
    /// Final durably committed complete-line byte offset.
    pub committed_offset: ByteOffset,
    /// Trailing incomplete bytes left for the next append pass.
    pub pending_incomplete_bytes: usize,
    /// Row mutation and version-bump statistics.
    pub commit: IngestCommitReport,
}

/// Incrementally ingests or reconciles a Codex JSONL file into `pool` with default options.
pub fn ingest_codex_jsonl_file(
    pool: &StoragePool,
    jsonl_path: &Path,
    source_id: &SourceId,
    default_scope: &ResolvedScope,
    exclusion: &ExclusionPolicy,
    redactor: &Redactor,
    now_unix: i64,
) -> Result<FileIngestOutcome, RsvuError> {
    ingest_codex_jsonl_file_with_options(
        pool,
        jsonl_path,
        source_id,
        default_scope,
        exclusion,
        redactor,
        now_unix,
        &IngestOptions::default(),
    )
}

/// Incrementally ingests or reconciles a Codex JSONL file with custom batch, remap, and test options.
#[allow(clippy::too_many_arguments)]
pub fn ingest_codex_jsonl_file_with_options(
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
    ingest_codex_jsonl_file_with_hook(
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

/// Incrementally ingests or reconciles a Codex JSONL file with an atomic caller commit hook.
#[allow(clippy::too_many_arguments)]
pub fn ingest_codex_jsonl_file_with_hook(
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
        host: CODEX_HOST,
        parser_version: CODEX_PARSER_VERSION,
        parse_line: |line, off, now| Ok(vec![parse_codex_line(line, off, now)?]),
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
