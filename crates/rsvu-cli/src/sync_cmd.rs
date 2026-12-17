//! Unified four-host auto-discovery and incremental synchronization (`rsvu sync`, `DRS-214`).

use std::collections::{BTreeSet, HashSet};
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use rsvu_core::{RsvuError, SessionId, SourceId, TurnSeq, sha256_parts};
use rsvu_experience::{
    IngestExtractMode, WindowBudget, ingest_cursor_sqlite_and_extract,
    ingest_opencode_sqlite_and_extract, purge_host_source_prefix_sessions,
};
use rsvu_ingest::{
    CURSOR_HOST, CursorIngestOptions, DiscoveredSources, ExclusionPolicy, HostDiscoveryRoots,
    HostKind, OpencodeIngestOptions, Redactor, discover_host_sources,
    load_effective_exclusion_policy, load_effective_exclusion_policy_on_conn,
};
use rsvu_storage::{ExternalSyncOutcome, StoragePool, open_readonly_query_connection};

use crate::ingest_dir_cmd::{DirectoryIngestConfig, ingest_jsonl_directory, parse_path_remap};
use crate::ingest_dir_scope::JsonlDirHost;
use crate::query_cmds::{
    has_flag, open_pool_with_budget, parse_memory_profile_flag, parse_path_flag, parse_str_flag,
    parse_usize_flag, write_json_stdout,
};
use crate::sync_report::{
    HostSyncSummary, SyncHostsReport, SyncReport, accumulate_dir_sync, execute_dry_run,
    load_covered_cursor_sqlite_sessions, parse_host_filter_flags,
};

const DEFAULT_SEGMENT_TURNS: usize = 32;

pub(crate) struct SyncCliOptions {
    pub(crate) dry_run: bool,
    pub(crate) require_migrated_policy: bool,
    pub(crate) hosts: BTreeSet<HostKind>,
    pub(crate) roots: HostDiscoveryRoots,
    pub(crate) remap: Option<(PathBuf, PathBuf)>,
    pub(crate) max_files: Option<usize>,
    pub(crate) max_batch_bytes: Option<usize>,
    pub(crate) segment_turns: u32,
    pub(crate) budget: WindowBudget,
    pub(crate) mode: IngestExtractMode,
    pub(crate) memory_profile: rsvu_storage::MemoryBudgetProfile,
}

pub(crate) fn run_sync(db_path: &Path, flags: &[OsString]) -> Result<(), RsvuError> {
    let opts = parse_sync_options(flags)?;
    let report = execute_sync_options(db_path, &opts)?;
    write_json_stdout(&report)
}

pub(crate) fn execute_sync_options(
    db_path: &Path,
    opts: &SyncCliOptions,
) -> Result<SyncReport, RsvuError> {
    let started = Instant::now();
    let discovered = discover_host_sources(&opts.roots, Some(&opts.hosts));

    if opts.dry_run {
        let (exclusion, covered_cursor) =
            load_dry_run_context(db_path, opts.require_migrated_policy)?;
        return execute_dry_run(started, opts, &discovered, &exclusion, &covered_cursor);
    }

    let pool = open_pool_with_budget(db_path, opts.memory_profile.budget())?;
    let exclusion = load_effective_exclusion_policy(&pool, opts.require_migrated_policy)?;
    let redactor = Redactor::new_default()?;
    let now_unix = i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_secs()),
    )
    .unwrap_or(0);

    execute_sync(
        started,
        &pool,
        &exclusion,
        &redactor,
        now_unix,
        opts,
        &discovered,
    )
}

fn execute_sync(
    started: Instant,
    pool: &StoragePool,
    exclusion: &ExclusionPolicy,
    redactor: &Redactor,
    now_unix: i64,
    opts: &SyncCliOptions,
    discovered: &DiscoveredSources,
) -> Result<SyncReport, RsvuError> {
    let mut hosts = SyncHostsReport::default();

    for dir in &discovered.codex_dirs {
        let cfg = make_dir_cfg(dir, JsonlDirHost::Codex, opts, None);
        let rep = ingest_jsonl_directory(pool, exclusion, redactor, &cfg)?;
        accumulate_dir_sync(&mut hosts.codex, &rep);
    }
    for dir in &discovered.claude_dirs {
        let cfg = make_dir_cfg(dir, JsonlDirHost::ClaudeCode, opts, None);
        let rep = ingest_jsonl_directory(pool, exclusion, redactor, &cfg)?;
        accumulate_dir_sync(&mut hosts.claude_code, &rep);
    }
    // Sync Cursor SQLite before CLI JSONL transcripts so covered sessions are deduplicated.
    for cursor_db in &discovered.cursor_dbs {
        sync_cursor_db(
            pool,
            cursor_db,
            exclusion,
            redactor,
            now_unix,
            opts,
            &mut hosts.cursor,
        )?;
    }
    if opts.hosts.contains(&HostKind::Cursor)
        && (!discovered.cursor_dbs.is_empty() || !discovered.cursor_transcript_dirs.is_empty())
    {
        let covered_cursor = pool.with_reader(load_covered_cursor_sqlite_sessions)?;
        if !covered_cursor.is_empty() {
            hosts.cursor.messages_deleted += purge_host_source_prefix_sessions(
                pool,
                CURSOR_HOST,
                "cursor-dir-",
                &covered_cursor,
            )?;
        }
        for dir in &discovered.cursor_transcript_dirs {
            let cfg = make_dir_cfg(
                dir,
                JsonlDirHost::CursorTranscript,
                opts,
                Some(&covered_cursor),
            );
            let rep = ingest_jsonl_directory(pool, exclusion, redactor, &cfg)?;
            accumulate_dir_sync(&mut hosts.cursor, &rep);
        }
    }
    for oc_db in &discovered.opencode_dbs {
        sync_opencode_db(
            pool,
            oc_db,
            exclusion,
            redactor,
            now_unix,
            opts,
            &mut hosts.opencode,
        )?;
    }

    let summary_list = [
        &hosts.codex,
        &hosts.claude_code,
        &hosts.cursor,
        &hosts.opencode,
    ];
    let total_discovered = hosts.codex.files_discovered
        + hosts.claude_code.files_discovered
        + hosts.cursor.files_discovered
        + discovered.cursor_dbs.len()
        + discovered.opencode_dbs.len();
    let total_ingested = hosts.codex.files_ingested
        + hosts.claude_code.files_ingested
        + hosts.cursor.files_ingested
        + hosts.cursor.sources_ingested
        + hosts.opencode.sources_ingested;
    let skipped_unresolvable_scope = summary_list
        .iter()
        .map(|s| s.skipped_unresolvable_scope)
        .sum();
    let excluded = summary_list.iter().map(|s| s.excluded).sum();
    let deferred = summary_list.iter().map(|s| s.deferred).sum();
    let messages_upserted = summary_list.iter().map(|s| s.messages_upserted).sum();
    let messages_updated = summary_list.iter().map(|s| s.messages_updated).sum();
    let messages_deleted = summary_list.iter().map(|s| s.messages_deleted).sum();
    let actions_upserted = summary_list.iter().map(|s| s.actions_upserted).sum();
    let windows_extracted = summary_list.iter().map(|s| s.windows_extracted).sum();
    let topics_reconciled = summary_list.iter().map(|s| s.topics_reconciled).sum();

    Ok(SyncReport {
        dry_run: false,
        hosts_requested: opts.hosts.iter().map(|h| h.as_str()).collect(),
        discovered: total_discovered,
        ingested: total_ingested,
        estimated_ingest_sources: total_ingested,
        skipped_unresolvable_scope,
        excluded,
        deferred,
        skipped_symlinks: discovered.skipped_symlinks,
        messages_upserted,
        messages_updated,
        messages_deleted,
        actions_upserted,
        windows_extracted,
        topics_reconciled,
        elapsed_ms: u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
        hosts,
    })
}

fn sync_cursor_db(
    pool: &StoragePool,
    cursor_db: &Path,
    exclusion: &ExclusionPolicy,
    redactor: &Redactor,
    now_unix: i64,
    opts: &SyncCliOptions,
    summary: &mut HostSyncSummary,
) -> Result<(), RsvuError> {
    summary.sources_discovered += 1;
    let source_id = hash_source_id("cursor", cursor_db)?;
    let cursor_opts = CursorIngestOptions {
        default_workdir: None,
        path_prefix_remap: opts.remap.clone(),
        ..CursorIngestOptions::default()
    };
    let rep = ingest_cursor_sqlite_and_extract(
        pool,
        cursor_db,
        &source_id,
        exclusion,
        redactor,
        now_unix,
        &cursor_opts,
        opts.mode,
        opts.budget,
    )?;
    if matches!(rep.outcome, ExternalSyncOutcome::Deferred(_)) {
        summary.deferred += 1;
        return Ok(());
    }
    if matches!(
        rep.external_journal_mode.as_str(),
        "excluded" | "skipped_excluded"
    ) {
        summary.excluded += rep.excluded_records.max(1);
    } else {
        summary.sources_ingested += 1;
        summary.skipped_unresolvable_scope += rep.unresolvable_scope_records;
        summary.excluded += rep
            .excluded_records
            .saturating_sub(rep.unresolvable_scope_records);
    }
    summary.messages_upserted += rep.messages_upserted;
    summary.messages_updated += rep.messages_updated;
    summary.messages_deleted += rep.messages_deleted;
    summary.actions_upserted += rep.actions_upserted;
    summary.windows_extracted += rep.windows.len();
    for w in &rep.windows {
        summary.topics_reconciled += w.topics_reconciled;
    }
    Ok(())
}

fn sync_opencode_db(
    pool: &StoragePool,
    oc_db: &Path,
    exclusion: &ExclusionPolicy,
    redactor: &Redactor,
    now_unix: i64,
    opts: &SyncCliOptions,
    summary: &mut HostSyncSummary,
) -> Result<(), RsvuError> {
    summary.sources_discovered += 1;
    let source_id = hash_source_id("opencode", oc_db)?;
    let oc_opts = OpencodeIngestOptions {
        default_workdir: None,
        path_prefix_remap: opts.remap.clone(),
        ..OpencodeIngestOptions::default()
    };
    let rep = ingest_opencode_sqlite_and_extract(
        pool,
        oc_db,
        &source_id,
        exclusion,
        redactor,
        now_unix,
        &oc_opts,
        opts.mode,
        opts.budget,
    )?;
    if let Some(ver) = rep.detected_schema {
        summary.detected_schema = Some(ver);
    }
    if matches!(rep.outcome, ExternalSyncOutcome::Deferred(_)) {
        summary.deferred += 1;
        return Ok(());
    }
    if matches!(
        rep.external_journal_mode.as_str(),
        "excluded" | "skipped_excluded"
    ) {
        summary.excluded += rep.excluded_records.max(1);
    } else {
        summary.sources_ingested += 1;
        summary.skipped_unresolvable_scope += rep.unresolvable_scope_records;
        summary.excluded += rep
            .excluded_records
            .saturating_sub(rep.unresolvable_scope_records);
    }
    summary.messages_upserted += rep.messages_upserted;
    summary.messages_updated += rep.messages_updated;
    summary.messages_deleted += rep.messages_deleted;
    summary.actions_upserted += rep.actions_upserted;
    summary.windows_extracted += rep.windows.len();
    for w in &rep.windows {
        summary.topics_reconciled += w.topics_reconciled;
    }
    Ok(())
}

fn make_dir_cfg<'a>(
    dir: &'a Path,
    host: JsonlDirHost,
    opts: &'a SyncCliOptions,
    skip_sessions: Option<&'a HashSet<SessionId>>,
) -> DirectoryIngestConfig<'a> {
    DirectoryIngestConfig {
        dir,
        host,
        path_prefix_remap: opts.remap.as_ref(),
        fallback_cwd: None,
        skip_sessions,
        max_files: opts.max_files,
        max_batch_bytes: opts.max_batch_bytes,
        segment_turns: opts.segment_turns,
        budget: opts.budget,
        mode_override: Some(opts.mode),
    }
}

fn load_dry_run_context(
    db_path: &Path,
    require_migrated_policy: bool,
) -> Result<(ExclusionPolicy, HashSet<SessionId>), RsvuError> {
    if db_path.is_file() {
        let conn = open_readonly_query_connection(db_path, 4096, 500)?;
        let policy = load_effective_exclusion_policy_on_conn(&conn, require_migrated_policy)?;
        let covered = load_covered_cursor_sqlite_sessions(&conn)?;
        return Ok((policy, covered));
    }
    if require_migrated_policy {
        return Err(RsvuError::Storage {
            category: "privacy_policy_not_migrated",
            detail: "privacy policy migration must complete (`rsvu migrate-legacy-policy`) before importing production sources".to_owned(),
        });
    }
    Ok((ExclusionPolicy::with_standard_defaults(), HashSet::new()))
}

fn hash_source_id(prefix: &str, canonical_path: &Path) -> Result<SourceId, RsvuError> {
    let digest = sha256_parts(&[canonical_path.as_os_str().as_encoded_bytes()]);
    SourceId::parse(&format!("{prefix}-{}", &digest[..16]))
}

pub(crate) fn parse_sync_options(flags: &[OsString]) -> Result<SyncCliOptions, RsvuError> {
    let dry_run = has_flag(flags, "--dry-run");
    let require_migrated_policy = has_flag(flags, "--require-migrated-policy");
    let hosts = parse_host_filter_flags(flags)?;
    let mut roots = match parse_abs_path_flag(flags, "--home-dir")? {
        Some(home) => HostDiscoveryRoots::from_home(home),
        None => HostDiscoveryRoots::from_env(),
    };
    if let Some(p) = parse_abs_path_flag(flags, "--codex-dir")? {
        roots.codex_dir = Some(p);
    }
    if let Some(p) = parse_abs_path_flag(flags, "--claude-dir")? {
        roots.claude_dir = Some(p);
    }
    if let Some(p) = parse_abs_path_flag(flags, "--cursor-db")? {
        roots.cursor_db = Some(p);
    }
    if let Some(p) = parse_abs_path_flag(flags, "--cursor-dir")? {
        roots.cursor_transcript_dirs = vec![p];
    }
    if let Some(p) = parse_abs_path_flag(flags, "--opencode-db")? {
        roots.opencode_db = Some(p);
    }

    let remap = parse_path_remap(flags)?;
    let max_files = parse_usize_flag(flags, "--max-files");
    let max_batch_bytes = parse_usize_flag(flags, "--max-batch-bytes");
    let segment_turns_usize = parse_usize_flag(flags, "--segment-turns")
        .unwrap_or(DEFAULT_SEGMENT_TURNS)
        .max(1);
    let segment_turns =
        u32::try_from(segment_turns_usize).map_err(|_| RsvuError::InvalidDomainValue {
            field: "--segment-turns",
            reason: "out of range".to_owned(),
        })?;
    let mut budget = WindowBudget::default();
    if let Some(turns) = parse_usize_flag(flags, "--recent-turns") {
        budget.recent_turns = u32::try_from(turns).map_err(|_| RsvuError::InvalidDomainValue {
            field: "--recent-turns",
            reason: "out of range".to_owned(),
        })?;
    }
    let mode = match parse_str_flag(flags, "--mode").as_deref() {
        None | Some("offline") => IngestExtractMode::OfflineCatchup { segment_turns },
        Some("online") => IngestExtractMode::OnlineAppend,
        Some("rebuild") => IngestExtractMode::PrefixPenetratingRecompute {
            from_turn: TurnSeq::new(0),
        },
        Some(other) => {
            return Err(RsvuError::InvalidDomainValue {
                field: "--mode",
                reason: format!("unknown mode '{other}', expected offline|online|rebuild"),
            });
        }
    };
    let memory_profile = parse_memory_profile_flag(flags)?;
    Ok(SyncCliOptions {
        dry_run,
        require_migrated_policy,
        hosts,
        roots,
        remap,
        max_files,
        max_batch_bytes,
        segment_turns,
        budget,
        mode,
        memory_profile,
    })
}

fn parse_abs_path_flag(
    flags: &[OsString],
    field: &'static str,
) -> Result<Option<PathBuf>, RsvuError> {
    let Some(p) = parse_path_flag(flags, field) else {
        return Ok(None);
    };
    if !p.is_absolute() {
        return Err(RsvuError::InvalidDomainValue {
            field,
            reason: format!("{field} must be an absolute path"),
        });
    }
    Ok(Some(p))
}
