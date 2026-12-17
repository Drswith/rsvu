//! Segmented directory ingestion handlers for `rsvu ingest-codex-dir` and `ingest-claude-dir`
//! (`DRS-209`, `DRS-214`).

use serde::Serialize;
use std::collections::{HashMap, HashSet};
use std::ffi::OsString;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use rsvu_core::{ResolvedScope, RsvuError, SessionId, SourceId, resolve_scope, sha256_parts};
use rsvu_experience::{
    IngestExtractMode, WindowBudget, ingest_claude_code_file_and_extract,
    ingest_codex_file_and_extract, ingest_cursor_jsonl_file_and_extract,
};
use rsvu_ingest::{
    ExclusionDecision, ExclusionPolicy, IngestOptions, MAX_DISCOVERY_DIR_DEPTH, Redactor,
    collect_cursor_transcript_files_safe, collect_jsonl_files_safe,
    load_effective_exclusion_policy,
};
use rsvu_storage::StoragePool;

use crate::ingest_dir_scope::{JsonlDirHost, probe_and_resolve_file_scope};
use crate::query_cmds::{
    has_flag, open_pool_with_budget, parse_memory_profile_flag, parse_path_flag, parse_str_flag,
    parse_usize_flag, write_json_stdout,
};

const DEFAULT_SEGMENT_TURNS: usize = 32;

fn is_zero(v: &usize) -> bool {
    *v == 0
}

#[derive(Debug, Default, Serialize)]
pub(crate) struct IngestDirReport {
    pub(crate) files_discovered: usize,
    pub(crate) files_selected: usize,
    pub(crate) files_ingested: usize,
    pub(crate) files_excluded: usize,
    pub(crate) files_skipped_unresolvable_scope: usize,
    #[serde(skip_serializing_if = "is_zero")]
    pub(crate) files_skipped_duplicate: usize,
    pub(crate) messages_upserted: usize,
    pub(crate) messages_deleted: usize,
    pub(crate) actions_upserted: usize,
    pub(crate) windows_extracted: usize,
    pub(crate) topics_reconciled: usize,
    pub(crate) elapsed_ms: u64,
}

pub(crate) struct DirectoryIngestConfig<'a> {
    pub(crate) dir: &'a Path,
    pub(crate) host: JsonlDirHost,
    pub(crate) path_prefix_remap: Option<&'a (PathBuf, PathBuf)>,
    pub(crate) fallback_cwd: Option<&'a (PathBuf, ResolvedScope)>,
    pub(crate) skip_sessions: Option<&'a HashSet<SessionId>>,
    pub(crate) max_files: Option<usize>,
    pub(crate) max_batch_bytes: Option<usize>,
    pub(crate) segment_turns: u32,
    pub(crate) budget: WindowBudget,
    pub(crate) mode_override: Option<IngestExtractMode>,
}

pub(crate) fn run_ingest_codex_dir(db_path: &Path, flags: &[OsString]) -> Result<(), RsvuError> {
    run_ingest_dir_cli(db_path, flags, JsonlDirHost::Codex)
}

pub(crate) fn run_ingest_claude_dir(db_path: &Path, flags: &[OsString]) -> Result<(), RsvuError> {
    run_ingest_dir_cli(db_path, flags, JsonlDirHost::ClaudeCode)
}

fn run_ingest_dir_cli(
    db_path: &Path,
    flags: &[OsString],
    host: JsonlDirHost,
) -> Result<(), RsvuError> {
    let dir = parse_path_flag(flags, "--dir").ok_or_else(|| RsvuError::InvalidDomainValue {
        field: "--dir",
        reason: "missing required --dir <DIR> argument".to_owned(),
    })?;
    let fallback_cwd = parse_fallback_cwd(flags)?;
    let path_prefix_remap = parse_path_remap(flags)?;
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

    let profile = parse_memory_profile_flag(flags)?;
    let pool = open_pool_with_budget(db_path, profile.budget())?;
    let exclusion =
        load_effective_exclusion_policy(&pool, has_flag(flags, "--require-migrated-policy"))?;
    let redactor = Redactor::new_default()?;

    let cfg = DirectoryIngestConfig {
        dir: &dir,
        host,
        path_prefix_remap: path_prefix_remap.as_ref(),
        fallback_cwd: fallback_cwd.as_ref(),
        skip_sessions: None,
        max_files,
        max_batch_bytes,
        segment_turns,
        budget,
        mode_override: None,
    };
    let report = ingest_jsonl_directory(&pool, &exclusion, &redactor, &cfg)?;
    write_json_stdout(&report)
}

pub(crate) fn ingest_jsonl_directory(
    pool: &StoragePool,
    exclusion: &ExclusionPolicy,
    redactor: &Redactor,
    cfg: &DirectoryIngestConfig<'_>,
) -> Result<IngestDirReport, RsvuError> {
    let started = Instant::now();
    let (canon_dir, files, files_discovered) =
        collect_directory_files(cfg.dir, cfg.host, cfg.max_files)?;
    let mut report = IngestDirReport {
        files_discovered,
        files_selected: files.len(),
        ..IngestDirReport::default()
    };

    let now_unix = i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_secs()),
    )
    .unwrap_or(0);
    let extract_mode = cfg
        .mode_override
        .unwrap_or(IngestExtractMode::OfflineCatchup {
            segment_turns: cfg.segment_turns,
        });

    let mut scope_cache: HashMap<PathBuf, Option<ResolvedScope>> = HashMap::new();
    let mut encoded_dir_cache: HashMap<String, Option<PathBuf>> = HashMap::new();
    for path in files {
        let (scope_opt, header_sid) = probe_and_resolve_file_scope(
            &path,
            &canon_dir,
            cfg.host,
            cfg.path_prefix_remap,
            cfg.fallback_cwd,
            &mut scope_cache,
            &mut encoded_dir_cache,
        );
        let default_session_id = if cfg.host == JsonlDirHost::CursorTranscript {
            path.file_stem()
                .and_then(|s| s.to_str())
                .and_then(|s| SessionId::parse(s).ok())
        } else {
            None
        };
        let effective_sid = header_sid.as_ref().or(default_session_id.as_ref());
        if let (Some(skip), Some(sid)) = (cfg.skip_sessions, effective_sid)
            && skip.contains(sid)
        {
            report.files_skipped_duplicate += 1;
            continue;
        }
        let Some((scope, workdir)) = scope_opt else {
            report.files_skipped_unresolvable_scope += 1;
            continue;
        };

        let rel = path.strip_prefix(&canon_dir).unwrap_or(&path);
        let rel_hash = sha256_parts(&[
            canon_dir.to_string_lossy().as_bytes(),
            b"\0",
            rel.to_string_lossy().as_bytes(),
        ]);
        let short_hex: String = rel_hash.chars().take(16).collect();
        let source_id = SourceId::parse(&format!("{}-{short_hex}", cfg.host.source_prefix()))?;

        let mut opts = IngestOptions {
            default_workdir: Some(workdir),
            path_prefix_remap: cfg.path_prefix_remap.cloned(),
            default_session_id,
            ..IngestOptions::default()
        };
        if let Some(bytes) = cfg.max_batch_bytes {
            opts.max_batch_bytes = bytes.max(1024);
        }

        let outcome = match cfg.host {
            JsonlDirHost::Codex => ingest_codex_file_and_extract(
                pool,
                &path,
                &source_id,
                &scope,
                exclusion,
                redactor,
                now_unix,
                &opts,
                extract_mode,
                cfg.budget,
            )?,
            JsonlDirHost::ClaudeCode => ingest_claude_code_file_and_extract(
                pool,
                &path,
                &source_id,
                &scope,
                exclusion,
                redactor,
                now_unix,
                &opts,
                extract_mode,
                cfg.budget,
            )?,
            JsonlDirHost::CursorTranscript => ingest_cursor_jsonl_file_and_extract(
                pool,
                &path,
                &source_id,
                &scope,
                exclusion,
                redactor,
                now_unix,
                &opts,
                extract_mode,
                cfg.budget,
            )?,
        };
        if outcome.excluded {
            report.files_excluded += 1;
        } else {
            report.files_ingested += 1;
        }
        report.messages_upserted += outcome.messages_upserted;
        report.messages_deleted += outcome.messages_deleted;
        report.actions_upserted += outcome.actions_upserted;
        report.windows_extracted += outcome.windows.len();
        for w in &outcome.windows {
            report.topics_reconciled += w.topics_reconciled;
        }
    }

    report.elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
    Ok(report)
}

pub(crate) fn preview_jsonl_directory_scope(
    dir: &Path,
    host: JsonlDirHost,
    exclusion: &ExclusionPolicy,
    remap: Option<&(PathBuf, PathBuf)>,
    fallback_cwd: Option<&(PathBuf, ResolvedScope)>,
    skip_sessions: Option<&HashSet<SessionId>>,
    max_files: Option<usize>,
) -> Result<IngestDirReport, RsvuError> {
    let started = Instant::now();
    let (canon_dir, files, files_discovered) = collect_directory_files(dir, host, max_files)?;
    let mut report = IngestDirReport {
        files_discovered,
        files_selected: files.len(),
        ..IngestDirReport::default()
    };
    let mut scope_cache = HashMap::new();
    let mut encoded_dir_cache = HashMap::new();
    let host_str = match host {
        JsonlDirHost::Codex => "codex",
        JsonlDirHost::ClaudeCode => "claude-code",
        JsonlDirHost::CursorTranscript => "cursor",
    };

    for path in files {
        let (scope_opt, header_sid) = probe_and_resolve_file_scope(
            &path,
            &canon_dir,
            host,
            remap,
            fallback_cwd,
            &mut scope_cache,
            &mut encoded_dir_cache,
        );
        let stem_sid = if host == JsonlDirHost::CursorTranscript {
            path.file_stem()
                .and_then(|s| s.to_str())
                .and_then(|s| SessionId::parse(s).ok())
        } else {
            None
        };
        if let (Some(skip), Some(sid)) = (skip_sessions, header_sid.as_ref().or(stem_sid.as_ref()))
            && skip.contains(sid)
        {
            report.files_skipped_duplicate += 1;
            continue;
        }
        let Some((_scope, workdir)) = scope_opt else {
            report.files_skipped_unresolvable_scope += 1;
            continue;
        };
        let is_excluded = exclusion.evaluate_source_identity(host_str, None).is_some()
            || matches!(
                exclusion.evaluate(&path, Some(&workdir)),
                ExclusionDecision::Excluded { .. }
            );
        if is_excluded {
            report.files_excluded += 1;
        } else {
            report.files_ingested += 1;
        }
    }
    report.elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
    Ok(report)
}

fn collect_directory_files(
    dir: &Path,
    host: JsonlDirHost,
    max_files: Option<usize>,
) -> Result<(PathBuf, Vec<PathBuf>, usize), RsvuError> {
    if !dir.is_absolute() {
        return Err(RsvuError::InvalidDomainValue {
            field: "--dir",
            reason: "--dir must be an absolute path".to_owned(),
        });
    }
    let root_meta = fs::symlink_metadata(dir).map_err(|e| RsvuError::Storage {
        category: "ingest_dir_stat",
        detail: e.kind().to_string(),
    })?;
    if root_meta.file_type().is_symlink() || !root_meta.is_dir() {
        return Err(RsvuError::InvalidDomainValue {
            field: "--dir",
            reason: "--dir must be a real directory, not a symlink".to_owned(),
        });
    }
    let canon_dir = fs::canonicalize(dir).map_err(|e| RsvuError::Storage {
        category: "ingest_dir_canon",
        detail: e.kind().to_string(),
    })?;
    let mut files = match host {
        JsonlDirHost::CursorTranscript => {
            collect_cursor_transcript_files_safe(&canon_dir, MAX_DISCOVERY_DIR_DEPTH)?
        }
        JsonlDirHost::Codex | JsonlDirHost::ClaudeCode => {
            collect_jsonl_files_safe(&canon_dir, MAX_DISCOVERY_DIR_DEPTH)?
        }
    };
    files.sort();
    files.reverse();
    let files_discovered = files.len();
    if let Some(limit) = max_files {
        files.truncate(limit);
    }
    Ok((canon_dir, files, files_discovered))
}

fn parse_fallback_cwd(flags: &[OsString]) -> Result<Option<(PathBuf, ResolvedScope)>, RsvuError> {
    match parse_path_flag(flags, "--cwd") {
        Some(p) => {
            if !p.is_absolute() {
                return Err(RsvuError::InvalidDomainValue {
                    field: "--cwd",
                    reason: "--cwd must be an absolute path".to_owned(),
                });
            }
            let scope = resolve_scope(&p)?;
            Ok(Some((p, scope)))
        }
        None => Ok(None),
    }
}

pub(crate) fn parse_path_remap(
    flags: &[OsString],
) -> Result<Option<(PathBuf, PathBuf)>, RsvuError> {
    match parse_str_flag(flags, "--path-remap") {
        Some(spec) => {
            let (from, to) = spec
                .split_once('=')
                .filter(|(a, b)| !a.is_empty() && !b.is_empty())
                .ok_or_else(|| RsvuError::InvalidDomainValue {
                    field: "--path-remap",
                    reason: "expected <FROM=TO> mapping".to_owned(),
                })?;
            Ok(Some((PathBuf::from(from), PathBuf::from(to))))
        }
        None => Ok(None),
    }
}
