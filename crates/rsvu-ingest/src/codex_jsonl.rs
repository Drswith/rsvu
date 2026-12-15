//! Streaming `ByteOffset` incremental reader and anomaly reconciler for Codex JSONL files.

use sha2::{Digest, Sha256};
use std::collections::HashSet;
use std::fs::{self, File};
use std::io::{BufRead, BufReader, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

use rsvu_core::{ByteOffset, ResolvedScope, RsvuError, SessionId, SourceId};
use rsvu_sqlite_ffi::release_reclaimable_memory;
use rsvu_storage::{
    IngestCommitReport, SourceBatch, SourceCursor, StoragePool, commit_source_batch,
    load_source_cursor, load_source_resume_state, purge_source_rows_except,
};

use crate::codex_parser::{hex_digest, parse_codex_line};
use crate::codex_stage::{ActiveStreamState, StageContext, StagedChunk, apply_parsed_event};
use crate::{ExclusionDecision, ExclusionPolicy, Redactor};

/// Current Codex JSONL parser schema version; bumping triggers automatic source reconciliation.
pub const CODEX_PARSER_VERSION: u32 = 1;
const CODEX_HOST: &str = "codex";

/// Runtime tuning options for [`ingest_codex_jsonl_file_with_options`].
#[derive(Debug, Clone)]
pub struct IngestOptions {
    /// Maximum complete messages staged before flushing an atomic transaction batch.
    pub batch_size: usize,
    /// Optional `(logical_prefix, physical_prefix)` remap applied to record `cwd` before scope resolution.
    pub path_prefix_remap: Option<(PathBuf, PathBuf)>,
}

impl Default for IngestOptions {
    fn default() -> Self {
        Self {
            batch_size: 256,
            path_prefix_remap: None,
        }
    }
}

/// Summary of a single Codex JSONL file ingestion pass.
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

struct ReconcileTracker {
    sessions: HashSet<String>,
    messages: HashSet<(String, String)>,
    actions: HashSet<(String, String)>,
}

impl ReconcileTracker {
    fn new() -> Self {
        Self {
            sessions: HashSet::new(),
            messages: HashSet::new(),
            actions: HashSet::new(),
        }
    }

    fn record_chunk(&mut self, chunk: &StagedChunk) {
        for s in &chunk.sessions {
            self.sessions.insert(s.session_id.as_str().to_owned());
        }
        for m in &chunk.messages {
            self.messages.insert((
                m.session_id.as_str().to_owned(),
                m.message_id.as_str().to_owned(),
            ));
        }
        for a in &chunk.actions {
            self.actions
                .insert((a.session_id.as_str().to_owned(), a.action_id.clone()));
        }
    }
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

/// Incrementally ingests or reconciles a Codex JSONL file with custom batch and remap options.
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
    if matches!(
        exclusion.evaluate(jsonl_path, None),
        ExclusionDecision::Excluded { .. }
    ) {
        return Ok(FileIngestOutcome {
            excluded: true,
            reconciled: false,
            committed_offset: ByteOffset::new(0),
            pending_incomplete_bytes: 0,
            commit: IngestCommitReport::default(),
        });
    }

    let meta = fs::metadata(jsonl_path).map_err(|e| RsvuError::Storage {
        category: "jsonl_stat",
        detail: e.kind().to_string(),
    })?;
    let file_len = meta.len();
    let file_identity = compute_file_identity(jsonl_path, &meta);

    let (prev_cursor, resume_opt) = pool.with_reader(|r| {
        let cur = load_source_cursor(r, CODEX_HOST, source_id)?;
        let res = load_source_resume_state(r, CODEX_HOST, source_id)?;
        Ok((cur, res))
    })?;

    let mut file = File::open(jsonl_path).map_err(|e| RsvuError::Storage {
        category: "jsonl_open",
        detail: e.kind().to_string(),
    })?;

    let stage_ctx = StageContext {
        default_scope,
        exclusion,
        redactor,
        now_unix,
        path_prefix_remap: opts.path_prefix_remap.as_ref(),
    };

    if let Some(prev) = &prev_cursor {
        let prev_pos = prev.byte_offset.as_u64();
        if prev.file_identity == file_identity
            && prev.parser_version == CODEX_PARSER_VERSION
            && file_len >= prev_pos
        {
            let (prefix_hash, hasher_at_cursor) = hash_prefix(&mut file, prev_pos)?;
            if prefix_hash == prev.fingerprint {
                if file_len == prev_pos {
                    return Ok(FileIngestOutcome {
                        excluded: false,
                        reconciled: false,
                        committed_offset: prev.byte_offset,
                        pending_incomplete_bytes: 0,
                        commit: IngestCommitReport::default(),
                    });
                }
                let active_state = match resume_opt {
                    Some(res) => ActiveStreamState {
                        session_id: res.session_id,
                        scope: ResolvedScope {
                            repo_id: res.repo_id,
                            worktree_id: res.worktree_id,
                            subpath: res.subpath,
                            is_git: true,
                        },
                        turn_seq: res.last_turn_seq,
                    },
                    None => ActiveStreamState {
                        session_id: SessionId::parse("codex-default")?,
                        scope: default_scope.clone(),
                        turn_seq: 0,
                    },
                };
                return ingest_from_offset(
                    pool,
                    &mut file,
                    source_id,
                    &file_identity,
                    prev_pos,
                    hasher_at_cursor,
                    active_state,
                    &stage_ctx,
                    opts.batch_size,
                    false,
                );
            }
        }
    }

    let fresh_state = ActiveStreamState {
        session_id: SessionId::parse("codex-default")?,
        scope: default_scope.clone(),
        turn_seq: 0,
    };
    ingest_from_offset(
        pool,
        &mut file,
        source_id,
        &file_identity,
        0,
        Sha256::new(),
        fresh_state,
        &stage_ctx,
        opts.batch_size,
        prev_cursor.is_some(),
    )
}

#[allow(clippy::too_many_arguments)]
fn ingest_from_offset(
    pool: &StoragePool,
    file: &mut File,
    source_id: &SourceId,
    file_identity: &str,
    start_offset: u64,
    mut running_hasher: Sha256,
    mut state: ActiveStreamState,
    ctx: &StageContext<'_>,
    batch_size: usize,
    reconcile_full_source: bool,
) -> Result<FileIngestOutcome, RsvuError> {
    file.seek(SeekFrom::Start(start_offset))
        .map_err(|e| RsvuError::Storage {
            category: "jsonl_seek",
            detail: e.kind().to_string(),
        })?;

    let mut reader = BufReader::with_capacity(64 * 1024, file);
    let mut raw_line = Vec::with_capacity(4096);
    let mut cursor_pos = start_offset;
    let mut pending_incomplete_bytes = 0_usize;
    let mut active_excluded = false;

    let batch_limit = batch_size.max(1);
    let mut chunk = StagedChunk::default();
    let mut tracker = reconcile_full_source.then(ReconcileTracker::new);
    let mut total_commit = IngestCommitReport::default();
    let mut committed_any_batch = false;

    loop {
        raw_line.clear();
        let n = reader
            .read_until(b'\n', &mut raw_line)
            .map_err(|e| RsvuError::Storage {
                category: "jsonl_read",
                detail: e.kind().to_string(),
            })?;
        if n == 0 {
            break;
        }
        if raw_line.last().copied() != Some(b'\n') {
            pending_incomplete_bytes = n;
            break;
        }

        let line_offset = cursor_pos;
        let line_len = n as u64;
        running_hasher.update(&raw_line);
        cursor_pos += line_len;

        let trimmed = trim_ascii_line(&raw_line);
        if trimmed.is_empty() {
            continue;
        }

        let ev = parse_codex_line(trimmed, line_offset, ctx.now_unix)?;
        apply_parsed_event(
            ev,
            line_offset,
            line_len,
            ctx,
            &mut state,
            &mut active_excluded,
            &mut chunk,
        )?;

        if chunk.messages.len() >= batch_limit {
            chunk.end_offset = cursor_pos;
            chunk.end_hash_hex = hex_digest(running_hasher.clone());
            if let Some(tr) = tracker.as_mut() {
                tr.record_chunk(&chunk);
            }
            let r = flush_chunk_with_nomem_shrink(
                pool,
                source_id,
                file_identity,
                &chunk,
                ctx.now_unix,
                false,
            )?;
            merge_report(&mut total_commit, r);
            committed_any_batch = true;
            chunk = StagedChunk::default();
        }
    }

    let single_shot_reconcile = reconcile_full_source && !committed_any_batch;
    chunk.end_offset = cursor_pos;
    chunk.end_hash_hex = hex_digest(running_hasher);
    if let Some(tr) = tracker.as_mut() {
        tr.record_chunk(&chunk);
    }

    let r = flush_chunk_with_nomem_shrink(
        pool,
        source_id,
        file_identity,
        &chunk,
        ctx.now_unix,
        single_shot_reconcile,
    )?;
    merge_report(&mut total_commit, r);

    if let Some(tr) = tracker
        && !single_shot_reconcile
    {
        let (deleted, bumped) = pool.with_writer(|w| {
            purge_source_rows_except(
                w,
                CODEX_HOST,
                source_id,
                &tr.sessions,
                &tr.messages,
                &tr.actions,
            )
        })?;
        total_commit.messages_deleted += deleted;
        total_commit.scopes_version_bumped += bumped;
    }

    Ok(FileIngestOutcome {
        excluded: false,
        reconciled: reconcile_full_source,
        committed_offset: ByteOffset::new(cursor_pos),
        pending_incomplete_bytes,
        commit: total_commit,
    })
}

fn flush_chunk_with_nomem_shrink(
    pool: &StoragePool,
    source_id: &SourceId,
    file_identity: &str,
    chunk: &StagedChunk,
    now_unix: i64,
    reconcile_full_source: bool,
) -> Result<IngestCommitReport, RsvuError> {
    let cursor = SourceCursor {
        file_identity: file_identity.to_owned(),
        byte_offset: ByteOffset::new(chunk.end_offset),
        fingerprint: chunk.end_hash_hex.clone(),
        parser_version: CODEX_PARSER_VERSION,
    };

    let res = pool.with_writer(|w| {
        commit_source_batch(
            w,
            CODEX_HOST,
            source_id,
            &SourceBatch {
                sessions: &chunk.sessions,
                messages: &chunk.messages,
                actions: &chunk.actions,
                action_exit_updates: &chunk.action_exits,
                new_cursor: &cursor,
                now_unix,
                reconcile_full_source,
            },
        )
    });

    if let Err(err) = res {
        if !matches!(err, RsvuError::SqliteNoMem { .. }) {
            return Err(err);
        }
        let _ = release_reclaimable_memory(4 * 1024 * 1024);
        return pool.with_writer(|w| {
            commit_source_batch(
                w,
                CODEX_HOST,
                source_id,
                &SourceBatch {
                    sessions: &chunk.sessions,
                    messages: &chunk.messages,
                    actions: &chunk.actions,
                    action_exit_updates: &chunk.action_exits,
                    new_cursor: &cursor,
                    now_unix,
                    reconcile_full_source,
                },
            )
        });
    }
    res
}

fn merge_report(total: &mut IngestCommitReport, add: IngestCommitReport) {
    total.messages_upserted += add.messages_upserted;
    total.messages_unchanged += add.messages_unchanged;
    total.messages_deleted += add.messages_deleted;
    total.actions_upserted += add.actions_upserted;
    total.scopes_version_bumped += add.scopes_version_bumped;
}

fn hash_prefix(file: &mut File, len: u64) -> Result<(String, Sha256), RsvuError> {
    file.seek(SeekFrom::Start(0))
        .map_err(|e| RsvuError::Storage {
            category: "jsonl_seek",
            detail: e.kind().to_string(),
        })?;
    let mut hasher = Sha256::new();
    let mut remaining = len;
    let mut buf = [0_u8; 32 * 1024];
    while remaining > 0 {
        let to_read = usize::try_from(remaining.min(buf.len() as u64)).unwrap_or(buf.len());
        let n = file
            .read(&mut buf[..to_read])
            .map_err(|e| RsvuError::Storage {
                category: "jsonl_prefix_read",
                detail: e.kind().to_string(),
            })?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
        remaining = remaining.saturating_sub(n as u64);
    }
    let hex = hex_digest(hasher.clone());
    Ok((hex, hasher))
}

fn compute_file_identity(path: &Path, meta: &fs::Metadata) -> String {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let _ = path;
        format!("unix:{}:{}", meta.dev(), meta.ino())
    }
    #[cfg(not(unix))]
    {
        let _ = meta;
        let mut h = Sha256::new();
        h.update(path.as_os_str().to_string_lossy().as_bytes());
        format!("path:{}", hex_digest(h))
    }
}

fn trim_ascii_line(bytes: &[u8]) -> &[u8] {
    let mut end = bytes.len();
    while end > 0 && matches!(bytes[end - 1], b'\n' | b'\r' | b' ' | b'\t') {
        end -= 1;
    }
    let mut start = 0;
    while start < end && matches!(bytes[start], b' ' | b'\t') {
        start += 1;
    }
    &bytes[start..end]
}
