//! Report structs and dry-run preview builder for `rsvu sync` (`DRS-214`).

use rusqlite::{Connection, params};
use serde::Serialize;
use std::collections::{BTreeSet, HashSet};
use std::ffi::OsString;
use std::path::Path;
use std::time::Instant;

use rsvu_core::{RsvuError, SessionId};
use rsvu_ingest::{
    CURSOR_HOST, DiscoveredSources, ExclusionDecision, ExclusionPolicy, HostKind, OPENCODE_HOST,
    OpencodeSchemaVersion,
};

use crate::ingest_dir_cmd::{IngestDirReport, preview_jsonl_directory_scope};
use crate::ingest_dir_scope::JsonlDirHost;
use crate::query_cmds::is_boolean_flag;
use crate::sync_cmd::SyncCliOptions;

fn is_zero(v: &usize) -> bool {
    *v == 0
}

#[derive(Debug, Default, Serialize)]
pub(crate) struct HostSyncSummary {
    pub(crate) sources_discovered: usize,
    pub(crate) sources_ingested: usize,
    pub(crate) files_discovered: usize,
    pub(crate) files_ingested: usize,
    pub(crate) skipped_unresolvable_scope: usize,
    #[serde(skip_serializing_if = "is_zero")]
    pub(crate) files_skipped_duplicate: usize,
    pub(crate) excluded: usize,
    pub(crate) deferred: usize,
    pub(crate) messages_upserted: usize,
    pub(crate) messages_updated: usize,
    pub(crate) messages_deleted: usize,
    pub(crate) actions_upserted: usize,
    pub(crate) windows_extracted: usize,
    pub(crate) topics_reconciled: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) detected_schema: Option<OpencodeSchemaVersion>,
}

#[derive(Debug, Default, Serialize)]
pub(crate) struct SyncHostsReport {
    pub(crate) codex: HostSyncSummary,
    pub(crate) claude_code: HostSyncSummary,
    pub(crate) cursor: HostSyncSummary,
    pub(crate) opencode: HostSyncSummary,
}

#[derive(Debug, Serialize)]
pub(crate) struct SyncReport {
    pub(crate) dry_run: bool,
    pub(crate) hosts_requested: Vec<&'static str>,
    pub(crate) discovered: usize,
    pub(crate) ingested: usize,
    pub(crate) estimated_ingest_sources: usize,
    pub(crate) skipped_unresolvable_scope: usize,
    pub(crate) excluded: usize,
    pub(crate) deferred: usize,
    pub(crate) skipped_symlinks: usize,
    pub(crate) messages_upserted: usize,
    pub(crate) messages_updated: usize,
    pub(crate) messages_deleted: usize,
    pub(crate) actions_upserted: usize,
    pub(crate) windows_extracted: usize,
    pub(crate) topics_reconciled: usize,
    pub(crate) elapsed_ms: u64,
    pub(crate) hosts: SyncHostsReport,
}

pub(crate) fn execute_dry_run(
    started: Instant,
    opts: &SyncCliOptions,
    discovered: &DiscoveredSources,
    exclusion: &ExclusionPolicy,
    covered_cursor_sessions: &HashSet<SessionId>,
) -> Result<SyncReport, RsvuError> {
    let mut hosts = SyncHostsReport::default();

    for dir in &discovered.codex_dirs {
        let rep = preview_jsonl_directory_scope(
            dir,
            JsonlDirHost::Codex,
            exclusion,
            opts.remap.as_ref(),
            None,
            None,
            opts.max_files,
        )?;
        accumulate_dir_preview(&mut hosts.codex, &rep);
    }
    for dir in &discovered.claude_dirs {
        let rep = preview_jsonl_directory_scope(
            dir,
            JsonlDirHost::ClaudeCode,
            exclusion,
            opts.remap.as_ref(),
            None,
            None,
            opts.max_files,
        )?;
        accumulate_dir_preview(&mut hosts.claude_code, &rep);
    }
    for dir in &discovered.cursor_transcript_dirs {
        let rep = preview_jsonl_directory_scope(
            dir,
            JsonlDirHost::CursorTranscript,
            exclusion,
            opts.remap.as_ref(),
            None,
            Some(covered_cursor_sessions),
            opts.max_files,
        )?;
        accumulate_dir_preview(&mut hosts.cursor, &rep);
    }
    for db in &discovered.cursor_dbs {
        hosts.cursor.sources_discovered += 1;
        if is_sqlite_source_excluded(exclusion, CURSOR_HOST, db) {
            hosts.cursor.excluded += 1;
        }
    }
    for db in &discovered.opencode_dbs {
        hosts.opencode.sources_discovered += 1;
        if is_sqlite_source_excluded(exclusion, OPENCODE_HOST, db) {
            hosts.opencode.excluded += 1;
        }
    }

    let db_estimated = discovered
        .cursor_dbs
        .iter()
        .filter(|p| !is_sqlite_source_excluded(exclusion, CURSOR_HOST, p))
        .count()
        + discovered
            .opencode_dbs
            .iter()
            .filter(|p| !is_sqlite_source_excluded(exclusion, OPENCODE_HOST, p))
            .count();

    let total_discovered = hosts.codex.files_discovered
        + hosts.claude_code.files_discovered
        + hosts.cursor.files_discovered
        + discovered.cursor_dbs.len()
        + discovered.opencode_dbs.len();
    let total_skipped_scope = hosts.codex.skipped_unresolvable_scope
        + hosts.claude_code.skipped_unresolvable_scope
        + hosts.cursor.skipped_unresolvable_scope;
    let total_excluded = hosts.codex.excluded
        + hosts.claude_code.excluded
        + hosts.cursor.excluded
        + hosts.opencode.excluded;
    let file_estimated =
        hosts.codex.files_ingested + hosts.claude_code.files_ingested + hosts.cursor.files_ingested;
    hosts.codex.files_ingested = 0;
    hosts.claude_code.files_ingested = 0;
    hosts.cursor.files_ingested = 0;

    Ok(SyncReport {
        dry_run: true,
        hosts_requested: opts.hosts.iter().map(|h| h.as_str()).collect(),
        discovered: total_discovered,
        ingested: 0,
        estimated_ingest_sources: file_estimated + db_estimated,
        skipped_unresolvable_scope: total_skipped_scope,
        excluded: total_excluded,
        deferred: 0,
        skipped_symlinks: discovered.skipped_symlinks,
        messages_upserted: 0,
        messages_updated: 0,
        messages_deleted: 0,
        actions_upserted: 0,
        windows_extracted: 0,
        topics_reconciled: 0,
        elapsed_ms: u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
        hosts,
    })
}

pub(crate) fn accumulate_dir_preview(summary: &mut HostSyncSummary, rep: &IngestDirReport) {
    summary.sources_discovered += 1;
    summary.files_discovered += rep.files_discovered;
    summary.files_ingested += rep.files_ingested;
    summary.skipped_unresolvable_scope += rep.files_skipped_unresolvable_scope;
    summary.files_skipped_duplicate += rep.files_skipped_duplicate;
    summary.excluded += rep.files_excluded;
}

pub(crate) fn accumulate_dir_sync(summary: &mut HostSyncSummary, rep: &IngestDirReport) {
    summary.sources_discovered += 1;
    summary.sources_ingested += 1;
    summary.files_discovered += rep.files_discovered;
    summary.files_ingested += rep.files_ingested;
    summary.skipped_unresolvable_scope += rep.files_skipped_unresolvable_scope;
    summary.files_skipped_duplicate += rep.files_skipped_duplicate;
    summary.excluded += rep.files_excluded;
    summary.messages_upserted += rep.messages_upserted;
    summary.messages_deleted += rep.messages_deleted;
    summary.actions_upserted += rep.actions_upserted;
    summary.windows_extracted += rep.windows_extracted;
    summary.topics_reconciled += rep.topics_reconciled;
}

pub(crate) fn load_covered_cursor_sqlite_sessions(
    conn: &Connection,
) -> Result<HashSet<SessionId>, RsvuError> {
    let mut st = conn
        .prepare(
            "SELECT DISTINCT session_id FROM sessions
             WHERE host = ?1 AND source_id NOT LIKE 'cursor-dir-%'",
        )
        .map_err(|e| RsvuError::Storage {
            category: "sync_cursor_dedup_query",
            detail: e.to_string(),
        })?;
    let rows = st
        .query_map(params![CURSOR_HOST], |row| row.get::<_, String>(0))
        .map_err(|e| RsvuError::Storage {
            category: "sync_cursor_dedup_rows",
            detail: e.to_string(),
        })?;
    let mut out = HashSet::new();
    for raw in rows {
        let sid_str = raw.map_err(|e| RsvuError::Storage {
            category: "sync_cursor_dedup_row",
            detail: e.to_string(),
        })?;
        if let Ok(sid) = SessionId::parse(&sid_str) {
            out.insert(sid);
        }
    }
    Ok(out)
}

fn is_sqlite_source_excluded(exclusion: &ExclusionPolicy, host: &str, db_path: &Path) -> bool {
    exclusion.evaluate_source_identity(host, None).is_some()
        || matches!(
            exclusion.evaluate(db_path, None),
            ExclusionDecision::Excluded { .. }
        )
}

pub(crate) fn parse_host_filter_flags(flags: &[OsString]) -> Result<BTreeSet<HostKind>, RsvuError> {
    let mut selected = BTreeSet::new();
    let mut i = 0_usize;
    while i < flags.len() {
        let Some(tok) = flags[i].to_str() else {
            i += 1;
            continue;
        };
        if tok == "--" {
            break;
        }
        if is_boolean_flag(tok) {
            i += 1;
            continue;
        }
        if tok == "--host" {
            let val = flags.get(i + 1).and_then(|v| v.to_str()).ok_or_else(|| {
                RsvuError::InvalidDomainValue {
                    field: "--host",
                    reason: "missing value for --host, expected codex|cursor|claude|opencode"
                        .to_owned(),
                }
            })?;
            for part in val.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                selected.insert(HostKind::parse(part)?);
            }
            i += 2;
        } else if tok.starts_with("--") {
            i += 2;
        } else {
            i += 1;
        }
    }
    if selected.is_empty() {
        for host in HostKind::all() {
            selected.insert(host);
        }
    }
    Ok(selected)
}
