//! Atomic single-transaction Codex JSONL ingestion + sliding-window extraction hook (`DRS-199`).

use rusqlite::TransactionBehavior;
use std::collections::{BTreeSet, HashSet};
use std::path::Path;

use rsvu_core::{ResolvedScope, RsvuError, RuleVersion, SourceId};
use rsvu_ingest::{
    CLAUDE_CODE_HOST, CURSOR_HOST, ExclusionPolicy, FileIngestOutcome, IngestCommitHook,
    IngestOptions, OPENCODE_HOST, Redactor, ingest_claude_code_jsonl_file_with_hook,
    ingest_codex_jsonl_file_with_hook, ingest_cursor_jsonl_file_with_hook,
    ingest_opencode_jsonl_file_with_hook,
};
use rsvu_storage::{
    IngestCommitReport, SourceBatch, SourceCursor, StoragePool, apply_purge_source_rows_in_tx,
};

pub(crate) use crate::codex_extract_drain::drain_deferred_sessions_segmented;
use crate::model::{
    CodexExperienceIngestReport, DEFAULT_RULE_VERSION_NUM, IngestExtractMode, WindowBudget,
    WindowExtractReport,
};
use crate::topic_merge::map_tx_err;
use crate::window_sql::{
    apply_version_bumps_in_tx, collect_source_candidate_topics, reconcile_orphaned_topics_in_tx,
};
use crate::window_tx::apply_ingest_and_experience_in_tx;

const CODEX_HOST: &str = "codex";

struct ExperienceCommitHook {
    mode: IngestExtractMode,
    budget: WindowBudget,
    rule_version: RuleVersion,
    windows: Vec<WindowExtractReport>,
}

impl IngestCommitHook for ExperienceCommitHook {
    fn commit_batch(
        &mut self,
        pool: &StoragePool,
        host: &str,
        source_id: &SourceId,
        batch: &SourceBatch<'_>,
    ) -> Result<IngestCommitReport, RsvuError> {
        let (ingest_report, mut reps) = pool.with_writer(|conn| {
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(map_tx_err)?;
            let out = apply_ingest_and_experience_in_tx(
                &tx,
                host,
                source_id,
                batch,
                self.mode,
                self.budget,
                self.rule_version,
            )?;
            tx.commit().map_err(map_tx_err)?;
            Ok(out)
        })?;
        self.windows.append(&mut reps);
        Ok(ingest_report)
    }

    fn purge_except(
        &mut self,
        pool: &StoragePool,
        host: &str,
        source_id: &SourceId,
        keep_sessions: &HashSet<String>,
        keep_messages: &HashSet<(String, String)>,
        keep_actions: &HashSet<(String, String)>,
        final_cursor: &SourceCursor,
        now_unix: i64,
    ) -> Result<(usize, usize), RsvuError> {
        pool.with_writer(|conn| {
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(map_tx_err)?;
            let pre_topics = collect_source_candidate_topics(&tx, host, source_id)?;
            let (deleted, mut local_bumped) = apply_purge_source_rows_in_tx(
                &tx,
                host,
                source_id,
                keep_sessions,
                keep_messages,
                keep_actions,
                final_cursor,
                now_unix,
                true,
            )?;
            let mut shared_bumped = BTreeSet::new();
            reconcile_orphaned_topics_in_tx(
                &tx,
                &pre_topics,
                &mut shared_bumped,
                &mut local_bumped,
            )?;
            apply_version_bumps_in_tx(&tx, &shared_bumped, &local_bumped)?;
            let bumped = local_bumped.len();
            tx.commit().map_err(map_tx_err)?;
            Ok((deleted, bumped))
        })
    }
}

/// Atomically ingests a Codex JSONL file and updates prefix-frozen candidates and merged decisions
/// inside the exact same SQLite commit transactions as `source_progress`.
#[allow(clippy::too_many_arguments)]
pub fn ingest_codex_file_and_extract(
    pool: &StoragePool,
    jsonl_path: &Path,
    source_id: &SourceId,
    default_scope: &ResolvedScope,
    exclusion: &ExclusionPolicy,
    redactor: &Redactor,
    now_unix: i64,
    options: &IngestOptions,
    mode: IngestExtractMode,
    budget: WindowBudget,
) -> Result<CodexExperienceIngestReport, RsvuError> {
    ingest_jsonl_file_and_extract(
        CODEX_HOST,
        ingest_codex_jsonl_file_with_hook,
        pool,
        jsonl_path,
        source_id,
        default_scope,
        exclusion,
        redactor,
        now_unix,
        options,
        mode,
        budget,
    )
}

/// Atomically ingests a Claude Code JSONL file and updates prefix-frozen experience candidates
/// inside the same SQLite commit transactions as `source_progress`.
#[allow(clippy::too_many_arguments)]
pub fn ingest_claude_code_file_and_extract(
    pool: &StoragePool,
    jsonl_path: &Path,
    source_id: &SourceId,
    default_scope: &ResolvedScope,
    exclusion: &ExclusionPolicy,
    redactor: &Redactor,
    now_unix: i64,
    options: &IngestOptions,
    mode: IngestExtractMode,
    budget: WindowBudget,
) -> Result<CodexExperienceIngestReport, RsvuError> {
    ingest_jsonl_file_and_extract(
        CLAUDE_CODE_HOST,
        ingest_claude_code_jsonl_file_with_hook,
        pool,
        jsonl_path,
        source_id,
        default_scope,
        exclusion,
        redactor,
        now_unix,
        options,
        mode,
        budget,
    )
}

/// Atomically ingests a Cursor CLI JSONL transcript file and updates prefix-frozen experience
/// candidates inside the same SQLite commit transactions as `source_progress`.
#[allow(clippy::too_many_arguments)]
pub fn ingest_cursor_jsonl_file_and_extract(
    pool: &StoragePool,
    jsonl_path: &Path,
    source_id: &SourceId,
    default_scope: &ResolvedScope,
    exclusion: &ExclusionPolicy,
    redactor: &Redactor,
    now_unix: i64,
    options: &IngestOptions,
    mode: IngestExtractMode,
    budget: WindowBudget,
) -> Result<CodexExperienceIngestReport, RsvuError> {
    ingest_jsonl_file_and_extract(
        CURSOR_HOST,
        ingest_cursor_jsonl_file_with_hook,
        pool,
        jsonl_path,
        source_id,
        default_scope,
        exclusion,
        redactor,
        now_unix,
        options,
        mode,
        budget,
    )
}

/// Atomically ingests an OpenCode JSONL stream file and updates prefix-frozen experience
/// candidates inside the same SQLite commit transactions as `source_progress`.
#[allow(clippy::too_many_arguments)]
pub fn ingest_opencode_jsonl_file_and_extract(
    pool: &StoragePool,
    jsonl_path: &Path,
    source_id: &SourceId,
    default_scope: &ResolvedScope,
    exclusion: &ExclusionPolicy,
    redactor: &Redactor,
    now_unix: i64,
    options: &IngestOptions,
    mode: IngestExtractMode,
    budget: WindowBudget,
) -> Result<CodexExperienceIngestReport, RsvuError> {
    ingest_jsonl_file_and_extract(
        OPENCODE_HOST,
        ingest_opencode_jsonl_file_with_hook,
        pool,
        jsonl_path,
        source_id,
        default_scope,
        exclusion,
        redactor,
        now_unix,
        options,
        mode,
        budget,
    )
}

#[allow(clippy::too_many_arguments)]
fn ingest_jsonl_file_and_extract<F>(
    host: &str,
    ingest_fn: F,
    pool: &StoragePool,
    jsonl_path: &Path,
    source_id: &SourceId,
    default_scope: &ResolvedScope,
    exclusion: &ExclusionPolicy,
    redactor: &Redactor,
    now_unix: i64,
    options: &IngestOptions,
    mode: IngestExtractMode,
    budget: WindowBudget,
) -> Result<CodexExperienceIngestReport, RsvuError>
where
    F: FnOnce(
        &StoragePool,
        &Path,
        &SourceId,
        &ResolvedScope,
        &ExclusionPolicy,
        &Redactor,
        i64,
        &IngestOptions,
        &mut dyn IngestCommitHook,
    ) -> Result<FileIngestOutcome, RsvuError>,
{
    let mut effective_opts = options.clone();
    if let IngestExtractMode::OfflineCatchup { segment_turns } = mode {
        let seg = usize::try_from(segment_turns.max(1)).unwrap_or(32);
        effective_opts.batch_size = effective_opts.batch_size.clamp(1, seg);
    }

    let rule_version = RuleVersion::new(DEFAULT_RULE_VERSION_NUM)?;
    let mut hook = ExperienceCommitHook {
        mode,
        budget,
        rule_version,
        windows: Vec::new(),
    };

    let ingest = ingest_fn(
        pool,
        jsonl_path,
        source_id,
        default_scope,
        exclusion,
        redactor,
        now_unix,
        &effective_opts,
        &mut hook,
    )?;

    let ran_batches = !hook.windows.is_empty();
    let mut drained = drain_deferred_sessions_segmented(
        pool,
        host,
        source_id,
        mode,
        budget,
        rule_version,
        ran_batches,
    )?;
    hook.windows.append(&mut drained);

    Ok(CodexExperienceIngestReport::from_outcome(
        &ingest,
        hook.windows,
    ))
}
