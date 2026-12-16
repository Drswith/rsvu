//! Explicit-provenance, redacted import of legacy `déjà vu` manual notes and repo memory (`DRS-208`).

use std::collections::BTreeSet;
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};

use rusqlite::TransactionBehavior;
use serde::Serialize;

use rsvu_core::{RepoId, RsvuError, SourceId, WorktreeId, resolve_scope};
use rsvu_ingest::{ExclusionDecision, ExclusionPolicy, Redactor};
use rsvu_storage::StoragePool;

use crate::legacy_import_sql::{
    ImportedEntry, RawLegacyNote, RawRepoMemoryEntry, short_hex, truncate_chars,
    upsert_imported_entry_in_tx,
};
use crate::privacy::bump_privacy_and_scope_versions;
use crate::topic_merge::map_tx_err;

/// Host identifier attached to messages/decisions imported from legacy `notes.jsonl`.
pub const LEGACY_NOTE_HOST: &str = "legacy-deja-note";
/// Host identifier attached to messages/decisions imported from legacy `.deja/memory.jsonl`.
pub const LEGACY_REPO_MEMORY_HOST: &str = "legacy-deja-repo-memory";

/// Sanitized summary report produced by legacy manual note or repo-memory imports.
#[derive(Debug, Clone, Default, Serialize)]
pub struct LegacyAssetImportReport {
    /// Number of JSONL source files inspected.
    pub files_scanned: usize,
    /// Number of active/confirmed legacy entries imported or refreshed in SQLite.
    pub entries_imported: usize,
    /// Number of entries redacted by [`Redactor`] before persistence.
    pub entries_redacted: usize,
    /// Number of entries dropped by exclusion rules or forgotten session tombstones.
    pub entries_excluded: usize,
    /// Number of inactive entries skipped (e.g. `rejected`, `superseded`, or `stale` notes).
    pub entries_skipped_state: usize,
}

/// Imports active manual notes from `notes_path` (`notes.jsonl`) with explicit `[legacy-note]` provenance.
///
/// Inactive note states (`rejected`, `superseded`, `stale`) are skipped; exclusions, forgotten
/// tombstones, and [`Redactor`] run strictly before persistence.
///
/// # Examples
///
/// ```no_run
/// use std::path::Path;
/// use rsvu_core::RsvuError;
/// use rsvu_experience::import_legacy_notes_jsonl;
/// use rsvu_ingest::{ExclusionPolicy, Redactor};
/// use rsvu_storage::StoragePool;
///
/// fn sync_notes(pool: &StoragePool, notes_path: &Path) -> Result<(), RsvuError> {
///     let rep = import_legacy_notes_jsonl(
///         pool,
///         notes_path,
///         &ExclusionPolicy::with_standard_defaults(),
///         &Redactor::new_default()?,
///         1_741_000_000,
///     )?;
///     let _ = rep.entries_imported;
///     Ok(())
/// }
/// ```
pub fn import_legacy_notes_jsonl(
    pool: &StoragePool,
    notes_path: &Path,
    exclusion: &ExclusionPolicy,
    redactor: &Redactor,
    now_unix: i64,
) -> Result<LegacyAssetImportReport, RsvuError> {
    if !notes_path.exists()
        || exclusion
            .evaluate_source_identity(LEGACY_NOTE_HOST, None)
            .is_some()
        || matches!(
            exclusion.evaluate(notes_path, None),
            ExclusionDecision::Excluded { .. }
        )
    {
        return Ok(LegacyAssetImportReport::default());
    }

    let source_id = SourceId::parse(&format!(
        "legacy-notes-{}",
        short_hex(&notes_path.to_string_lossy())
    ))?;
    let mut rep = LegacyAssetImportReport {
        files_scanned: 1,
        ..LegacyAssetImportReport::default()
    };
    let file = File::open(notes_path).map_err(|e| RsvuError::Storage {
        category: "legacy_notes_open",
        detail: e.kind().to_string(),
    })?;
    let mut reader = BufReader::new(file);
    let mut line = String::new();
    let mut offset = 0_i64;
    let mut line_idx = 0_usize;
    let mut scopes = BTreeSet::new();

    pool.with_writer(|conn| {
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(map_tx_err)?;
        loop {
            line.clear();
            let bytes = reader
                .read_line(&mut line)
                .map_err(|e| RsvuError::Storage {
                    category: "legacy_notes_read",
                    detail: e.kind().to_string(),
                })?;
            if bytes == 0 {
                break;
            }
            let cur_off = offset;
            offset = offset.saturating_add(i64::try_from(bytes).unwrap_or(0));
            line_idx += 1;
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let raw: RawLegacyNote =
                serde_json::from_str(trimmed).map_err(|e| RsvuError::Storage {
                    category: "legacy_notes_parse",
                    detail: format!(
                        "legacy notes.jsonl line {line_idx}: {:?} at col {}",
                        e.classify(),
                        e.column()
                    ),
                })?;
            let state_norm = raw.state.trim().to_ascii_lowercase();
            if matches!(state_norm.as_str(), "rejected" | "superseded" | "stale") {
                rep.entries_skipped_state += 1;
                continue;
            }
            let body_raw = raw.text.trim();
            if body_raw.is_empty() && raw.title.trim().is_empty() {
                continue;
            }
            let linked_sid = raw.session.trim();
            if !linked_sid.is_empty() && exclusion.is_session_forgotten_any_host(linked_sid) {
                rep.entries_excluded += 1;
                continue;
            }

            let (scope_kind, repo_id, worktree_id, subpath, base_dir): (
                &str,
                RepoId,
                WorktreeId,
                Option<String>,
                Option<PathBuf>,
            ) = {
                let proj = raw.project.trim();
                if proj.is_empty() {
                    (
                        "global",
                        RepoId::parse("legacy-global")?,
                        WorktreeId::parse("legacy-global")?,
                        None,
                        None,
                    )
                } else {
                    let proj_path = Path::new(proj);
                    if !proj_path.is_absolute()
                        || matches!(
                            exclusion.evaluate(notes_path, Some(proj_path)),
                            ExclusionDecision::Excluded { .. }
                        )
                    {
                        rep.entries_excluded += 1;
                        continue;
                    }
                    let Ok(resolved) = resolve_scope(proj_path) else {
                        rep.entries_excluded += 1;
                        continue;
                    };
                    (
                        "repo",
                        resolved.repo_id,
                        resolved.worktree_id,
                        resolved.subpath,
                        Some(proj_path.to_path_buf()),
                    )
                }
            };

            if exclusion
                .contains_excluded_path_reference_with_base(body_raw, base_dir.as_deref())
                .is_some()
                || exclusion
                    .contains_excluded_path_reference_with_base(
                        raw.title.trim(),
                        base_dir.as_deref(),
                    )
                    .is_some()
            {
                rep.entries_excluded += 1;
                continue;
            }

            let kind_tag = if raw.kind.trim().is_empty() {
                "note"
            } else {
                raw.kind.trim()
            };
            let title_part = if raw.title.trim().is_empty() {
                String::new()
            } else {
                format!("{}: ", raw.title.trim())
            };
            let raw_joined = format!("[legacy-note][{kind_tag}] {title_part}{body_raw}");
            let (redacted_cow, red_stats) = redactor.redact(&raw_joined);
            let mut full_text = redacted_cow.into_owned();
            let mut extra_redacted = 0_usize;
            if !raw.tags.is_empty() {
                let tags_joined = raw.tags.join(", ");
                let (tags_clean, tags_stats) = redactor.redact(&tags_joined);
                extra_redacted += tags_stats.rules_applied;
                full_text.push_str(&format!("\ntags: {tags_clean}"));
            }
            if !raw.src_ts.is_empty() || !raw.ts.is_empty() {
                let ts_label = if !raw.ts.is_empty() {
                    raw.ts.as_str()
                } else {
                    raw.src_ts.as_str()
                };
                full_text.push_str(&format!("\nlegacy_ts: {ts_label}"));
            }
            if red_stats.rules_applied + extra_redacted > 0 {
                rep.entries_redacted += 1;
            }

            let summary = truncate_chars(&redactor.redact(&raw_joined).0, 220);
            let item_hex = short_hex(&format!(
                "{}|{}|{}|{}",
                raw.ts, raw.project, raw.title, body_raw
            ));
            let dec_id = format!("legacy-note-{item_hex}");
            let sid = format!("legacy-note-session-{}", short_hex(repo_id.as_str()));
            let mid = format!("note-{item_hex}");
            let topic = format!("legacy-note:{item_hex}");

            upsert_imported_entry_in_tx(
                &tx,
                &ImportedEntry {
                    host: LEGACY_NOTE_HOST,
                    source_id: &source_id,
                    session_id: &sid,
                    message_id: &mid,
                    decision_id: &dec_id,
                    topic_key: &topic,
                    scope_kind,
                    repo_id: &repo_id,
                    worktree_id: &worktree_id,
                    subpath: subpath.as_deref(),
                    byte_offset: cur_off,
                    byte_len: i64::try_from(bytes).unwrap_or(0),
                    timestamp: now_unix,
                    redacted_content: &full_text,
                    summary_text: &summary,
                },
            )?;
            scopes.insert((repo_id.as_str().to_owned(), worktree_id.as_str().to_owned()));
            rep.entries_imported += 1;
        }
        if !scopes.is_empty() {
            bump_privacy_and_scope_versions(&tx, &scopes)?;
        }
        tx.commit().map_err(map_tx_err)?;
        Ok(())
    })?;

    Ok(rep)
}

/// Imports team repo memory entries from `<repo>/.deja/memory.jsonl` with `[legacy-repo-memory]` provenance.
pub fn import_legacy_repo_memory_jsonl(
    pool: &StoragePool,
    repo_roots: &[PathBuf],
    exclusion: &ExclusionPolicy,
    redactor: &Redactor,
    now_unix: i64,
) -> Result<LegacyAssetImportReport, RsvuError> {
    if exclusion
        .evaluate_source_identity(LEGACY_REPO_MEMORY_HOST, None)
        .is_some()
    {
        return Ok(LegacyAssetImportReport::default());
    }

    let mut rep = LegacyAssetImportReport::default();

    for root in repo_roots {
        let mem_path = root.join(".deja").join("memory.jsonl");
        if !mem_path.exists() {
            continue;
        }
        if !root.is_absolute()
            || matches!(
                exclusion.evaluate(&mem_path, Some(root)),
                ExclusionDecision::Excluded { .. }
            )
        {
            rep.entries_excluded += 1;
            continue;
        }
        let Ok(scope) = resolve_scope(root) else {
            rep.entries_excluded += 1;
            continue;
        };
        let source_id = SourceId::parse(&format!(
            "legacy-repo-{}",
            short_hex(&mem_path.to_string_lossy())
        ))?;
        rep.files_scanned += 1;

        let file = File::open(&mem_path).map_err(|e| RsvuError::Storage {
            category: "legacy_repo_memory_open",
            detail: e.kind().to_string(),
        })?;
        let mut reader = BufReader::new(file);
        let mut line = String::new();
        let mut offset = 0_i64;
        let mut line_idx = 0_usize;
        let mut file_scopes = BTreeSet::new();

        pool.with_writer(|conn| {
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(map_tx_err)?;
            loop {
                line.clear();
                let bytes = reader
                    .read_line(&mut line)
                    .map_err(|e| RsvuError::Storage {
                        category: "legacy_repo_memory_read",
                        detail: e.kind().to_string(),
                    })?;
                if bytes == 0 {
                    break;
                }
                let cur_off = offset;
                offset = offset.saturating_add(i64::try_from(bytes).unwrap_or(0));
                line_idx += 1;
                let trimmed = line.trim();
                if trimmed.is_empty() {
                    continue;
                }
                let raw: RawRepoMemoryEntry =
                    serde_json::from_str(trimmed).map_err(|e| RsvuError::Storage {
                        category: "legacy_repo_memory_parse",
                        detail: format!(
                            "repo memory line {line_idx}: {:?} at col {}",
                            e.classify(),
                            e.column()
                        ),
                    })?;
                let text_trim = raw.text.trim();
                if text_trim.is_empty() {
                    continue;
                }
                let kind_norm = if raw.kind.trim().is_empty() {
                    "decision".to_owned()
                } else {
                    raw.kind.trim().to_ascii_lowercase()
                };
                if raw
                    .sessions
                    .iter()
                    .any(|s| exclusion.is_session_forgotten_any_host(s))
                {
                    rep.entries_excluded += 1;
                    continue;
                }
                if exclusion
                    .contains_excluded_path_reference_with_base(text_trim, Some(root))
                    .is_some()
                    || raw.files.iter().any(|f| {
                        exclusion
                            .evaluate_path_with_base(Path::new(f), Some(root))
                            .is_some()
                    })
                {
                    rep.entries_excluded += 1;
                    continue;
                }

                let provenance = if kind_norm == "rejected" {
                    "[legacy-repo-memory][rejected-approach]"
                } else {
                    "[legacy-repo-memory]"
                };
                let raw_joined = format!("{provenance}[{kind_norm}] {text_trim}");
                let (redacted_cow, red_stats) = redactor.redact(&raw_joined);
                let mut full_text = redacted_cow.into_owned();
                let mut extra_redacted = 0_usize;
                if !raw.files.is_empty() {
                    let files_joined = raw.files.join(", ");
                    let (files_clean, files_stats) = redactor.redact(&files_joined);
                    extra_redacted += files_stats.rules_applied;
                    full_text.push_str(&format!("\nfiles: {files_clean}"));
                }
                if !raw.commit.is_empty() {
                    full_text.push_str(&format!("\ncommit: {}", raw.commit));
                }
                if !raw.date.is_empty() {
                    full_text.push_str(&format!("\ndate: {}", raw.date));
                }
                if red_stats.rules_applied + extra_redacted > 0 {
                    rep.entries_redacted += 1;
                }

                let summary = truncate_chars(&redactor.redact(&raw_joined).0, 220);
                let item_hex = if raw.id.trim().is_empty() {
                    short_hex(&raw_joined)
                } else {
                    short_hex(raw.id.trim())
                };
                let dec_id = format!("legacy-repo-{item_hex}");
                let sid = format!("legacy-repo-session-{}", short_hex(scope.repo_id.as_str()));
                let mid = format!("repo-{item_hex}");
                let topic = format!("legacy-repo-memory:{item_hex}");

                upsert_imported_entry_in_tx(
                    &tx,
                    &ImportedEntry {
                        host: LEGACY_REPO_MEMORY_HOST,
                        source_id: &source_id,
                        session_id: &sid,
                        message_id: &mid,
                        decision_id: &dec_id,
                        topic_key: &topic,
                        scope_kind: "repo",
                        repo_id: &scope.repo_id,
                        worktree_id: &scope.worktree_id,
                        subpath: scope.subpath.as_deref(),
                        byte_offset: cur_off,
                        byte_len: i64::try_from(bytes).unwrap_or(0),
                        timestamp: now_unix,
                        redacted_content: &full_text,
                        summary_text: &summary,
                    },
                )?;
                file_scopes.insert((
                    scope.repo_id.as_str().to_owned(),
                    scope.worktree_id.as_str().to_owned(),
                ));
                rep.entries_imported += 1;
            }
            if !file_scopes.is_empty() {
                bump_privacy_and_scope_versions(&tx, &file_scopes)?;
            }
            tx.commit().map_err(map_tx_err)?;
            Ok(())
        })?;
    }

    Ok(rep)
}
