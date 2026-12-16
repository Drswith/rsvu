//! Segmented directory ingestion handler for `rsvu ingest-codex-dir` (`DRS-209`).

use serde::Serialize;
use serde_json::Value;
use std::collections::HashMap;
use std::ffi::OsString;
use std::fs::{self, File};
use std::io::{BufRead, BufReader, Read};
use std::path::{Path, PathBuf};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use rsvu_core::{ResolvedScope, RsvuError, SourceId, resolve_scope, sha256_parts};
use rsvu_experience::{IngestExtractMode, WindowBudget, ingest_codex_file_and_extract};
use rsvu_ingest::{IngestOptions, Redactor, load_effective_exclusion_policy};

use crate::query_cmds::{
    has_flag, open_pool_with_budget, parse_memory_profile_flag, parse_path_flag, parse_str_flag,
    parse_usize_flag, write_json_stdout,
};

const MAX_DIR_DEPTH: usize = 16;
const PROBE_MAX_LINES: usize = 32;
const PROBE_MAX_BYTES: usize = 64 * 1024;
const DEFAULT_SEGMENT_TURNS: usize = 32;

#[derive(Debug, Serialize)]
struct IngestCodexDirReport {
    files_discovered: usize,
    files_selected: usize,
    files_ingested: usize,
    files_excluded: usize,
    files_skipped_unresolvable_scope: usize,
    messages_upserted: usize,
    messages_deleted: usize,
    actions_upserted: usize,
    windows_extracted: usize,
    topics_reconciled: usize,
    elapsed_ms: u64,
}

pub(crate) fn run_ingest_codex_dir(db_path: &Path, flags: &[OsString]) -> Result<(), RsvuError> {
    let started = Instant::now();
    let dir = parse_path_flag(flags, "--dir").ok_or_else(|| RsvuError::InvalidDomainValue {
        field: "--dir",
        reason: "missing required --dir <DIR> argument".to_owned(),
    })?;
    if !dir.is_absolute() {
        return Err(RsvuError::InvalidDomainValue {
            field: "--dir",
            reason: "--dir must be an absolute path".to_owned(),
        });
    }
    let root_meta = fs::symlink_metadata(&dir).map_err(|e| RsvuError::Storage {
        category: "ingest_dir_stat",
        detail: e.kind().to_string(),
    })?;
    if root_meta.file_type().is_symlink() || !root_meta.is_dir() {
        return Err(RsvuError::InvalidDomainValue {
            field: "--dir",
            reason: "--dir must be a real directory, not a symlink".to_owned(),
        });
    }

    let fallback_cwd = match parse_path_flag(flags, "--cwd") {
        Some(p) => {
            if !p.is_absolute() {
                return Err(RsvuError::InvalidDomainValue {
                    field: "--cwd",
                    reason: "--cwd must be an absolute path".to_owned(),
                });
            }
            let scope = resolve_scope(&p)?;
            Some((p, scope))
        }
        None => None,
    };

    let path_prefix_remap = match parse_str_flag(flags, "--path-remap") {
        Some(spec) => {
            let (from, to) = spec
                .split_once('=')
                .filter(|(a, b)| !a.is_empty() && !b.is_empty())
                .ok_or_else(|| RsvuError::InvalidDomainValue {
                    field: "--path-remap",
                    reason: "expected <FROM=TO> mapping".to_owned(),
                })?;
            Some((PathBuf::from(from), PathBuf::from(to)))
        }
        None => None,
    };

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

    let canon_dir = fs::canonicalize(&dir).map_err(|e| RsvuError::Storage {
        category: "ingest_dir_canon",
        detail: e.kind().to_string(),
    })?;
    let mut files = Vec::new();
    collect_jsonl_files(&canon_dir, 0, &mut files)?;
    // Codex logs live under YYYY/MM/DD/rollout-...; reverse lexicographic order prioritizes newest logs cleanly.
    files.sort();
    files.reverse();
    let files_discovered = files.len();
    if let Some(limit) = max_files {
        files.truncate(limit);
    }

    let profile = parse_memory_profile_flag(flags)?;
    let pool = open_pool_with_budget(db_path, profile.budget())?;
    let exclusion =
        load_effective_exclusion_policy(&pool, has_flag(flags, "--require-migrated-policy"))?;
    let redactor = Redactor::new_default()?;
    let now_unix = i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_secs()),
    )
    .unwrap_or(0);

    let mut report = IngestCodexDirReport {
        files_discovered,
        files_selected: files.len(),
        files_ingested: 0,
        files_excluded: 0,
        files_skipped_unresolvable_scope: 0,
        messages_upserted: 0,
        messages_deleted: 0,
        actions_upserted: 0,
        windows_extracted: 0,
        topics_reconciled: 0,
        elapsed_ms: 0,
    };

    let mut scope_cache: HashMap<PathBuf, Option<ResolvedScope>> = HashMap::new();
    for path in files {
        let Some((scope, workdir)) = resolve_file_scope(
            &path,
            path_prefix_remap.as_ref(),
            fallback_cwd.as_ref(),
            &mut scope_cache,
        ) else {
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
        let source_id = SourceId::parse(&format!("codex-dir-{short_hex}"))?;

        let mut opts = IngestOptions {
            default_workdir: Some(workdir),
            path_prefix_remap: path_prefix_remap.clone(),
            ..IngestOptions::default()
        };
        if let Some(bytes) = max_batch_bytes {
            opts.max_batch_bytes = bytes.max(1024);
        }

        let outcome = ingest_codex_file_and_extract(
            &pool,
            &path,
            &source_id,
            &scope,
            &exclusion,
            &redactor,
            now_unix,
            &opts,
            IngestExtractMode::OfflineCatchup { segment_turns },
            budget,
        )?;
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
    write_json_stdout(&report)
}

fn collect_jsonl_files(dir: &Path, depth: usize, out: &mut Vec<PathBuf>) -> Result<(), RsvuError> {
    if depth > MAX_DIR_DEPTH {
        return Ok(());
    }
    let entries = fs::read_dir(dir).map_err(|e| RsvuError::Storage {
        category: "ingest_dir_read",
        detail: e.kind().to_string(),
    })?;
    for entry_res in entries {
        let entry = entry_res.map_err(|e| RsvuError::Storage {
            category: "ingest_dir_entry",
            detail: e.kind().to_string(),
        })?;
        let path = entry.path();
        let Ok(meta) = fs::symlink_metadata(&path) else {
            continue;
        };
        if meta.file_type().is_symlink() {
            continue;
        }
        if meta.is_dir() {
            collect_jsonl_files(&path, depth + 1, out)?;
        } else if meta.is_file() && path.extension().is_some_and(|e| e == "jsonl") {
            out.push(path);
        }
    }
    Ok(())
}

fn resolve_file_scope(
    jsonl_path: &Path,
    remap: Option<&(PathBuf, PathBuf)>,
    fallback: Option<&(PathBuf, ResolvedScope)>,
    scope_cache: &mut HashMap<PathBuf, Option<ResolvedScope>>,
) -> Option<(ResolvedScope, PathBuf)> {
    match probe_jsonl_cwd(jsonl_path) {
        Some(raw_cwd) => {
            let mapped = apply_prefix_remap(&raw_cwd, remap);
            if !mapped.is_absolute() {
                return None;
            }
            let cached = scope_cache
                .entry(mapped.clone())
                .or_insert_with(|| resolve_scope(&mapped).ok());
            let scope = cached.clone()?;
            Some((scope, mapped))
        }
        None => fallback.map(|(p, s)| (s.clone(), p.clone())),
    }
}

fn probe_jsonl_cwd(jsonl_path: &Path) -> Option<String> {
    let file = File::open(jsonl_path).ok()?;
    let bounded = file.take(u64::try_from(PROBE_MAX_BYTES).unwrap_or(65_536));
    let mut reader = BufReader::new(bounded);
    let mut line = String::new();
    for _ in 0..PROBE_MAX_LINES {
        line.clear();
        let n = reader.read_line(&mut line).ok()?;
        if n == 0 {
            break;
        }
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(val) = serde_json::from_str::<Value>(trimmed) else {
            continue;
        };
        if let Some(cwd) = val
            .get("payload")
            .and_then(|p| p.get("cwd"))
            .and_then(Value::as_str)
            .or_else(|| val.get("cwd").and_then(Value::as_str))
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return Some(cwd.to_owned());
        }
    }
    None
}

fn apply_prefix_remap(raw: &str, remap: Option<&(PathBuf, PathBuf)>) -> PathBuf {
    let p = PathBuf::from(raw);
    if let Some((from, to)) = remap
        && let Ok(rel) = p.strip_prefix(from)
    {
        return to.join(rel);
    }
    p
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[test]
    fn resolve_file_scope_caches_resolved_cwd_and_handles_relative_or_missing_cwd()
    -> Result<(), Box<dyn std::error::Error>> {
        let tmp = tempfile::tempdir()?;
        let ws = tmp.path().join("ws-cached");
        fs::create_dir_all(ws.join(".git"))?;
        let fb_dir = tmp.path().join("fallback");
        fs::create_dir_all(&fb_dir)?;
        let fb_scope = resolve_scope(&fb_dir)?;

        let jsonl_a = tmp.path().join("a.jsonl");
        let jsonl_b = tmp.path().join("b.jsonl");
        let jsonl_rel = tmp.path().join("rel.jsonl");
        let jsonl_empty = tmp.path().join("empty.jsonl");

        let meta_line = format!(
            "{{\"type\":\"session_meta\",\"payload\":{{\"cwd\":\"{}\"}}}}\n",
            ws.display()
        );
        fs::write(&jsonl_a, &meta_line)?;
        fs::write(&jsonl_b, &meta_line)?;
        fs::write(
            &jsonl_rel,
            "{\"type\":\"session_meta\",\"payload\":{\"cwd\":\"relative/path\"}}\n",
        )?;
        fs::write(&jsonl_empty, "{\"type\":\"event\"}\n")?;

        let mut cache: HashMap<PathBuf, Option<ResolvedScope>> = HashMap::new();
        let expected_scope = resolve_scope(&ws)?;

        let resolved_a = resolve_file_scope(&jsonl_a, None, None, &mut cache);
        assert_eq!(resolved_a, Some((expected_scope.clone(), ws.clone())));
        assert_eq!(cache.len(), 1);

        // Remove workspace dir from disk: second file with same cwd must still resolve via cache.
        fs::remove_dir_all(&ws)?;
        let resolved_b = resolve_file_scope(&jsonl_b, None, None, &mut cache);
        assert_eq!(resolved_b, Some((expected_scope, ws)));
        assert_eq!(cache.len(), 1);

        // Relative cwd is rejected even when fallback is provided.
        assert_eq!(
            resolve_file_scope(
                &jsonl_rel,
                None,
                Some(&(fb_dir.clone(), fb_scope.clone())),
                &mut cache
            ),
            None
        );

        // Missing cwd returns fallback without polluting cache.
        assert_eq!(
            resolve_file_scope(
                &jsonl_empty,
                None,
                Some(&(fb_dir.clone(), fb_scope.clone())),
                &mut cache
            ),
            Some((fb_scope, fb_dir))
        );
        assert_eq!(cache.len(), 1);

        Ok(())
    }
}
