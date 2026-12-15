//! Pure safe Cursor `cursorDiskKV` pre-read and fail-closed redaction staging adapter (`DRS-205`).

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use rusqlite::{Connection, params};

use rsvu_core::{RsvuError, TurnSeq, resolve_scope};
use rsvu_storage::{
    BackupFallbackPolicy, ExternalOpenConfig, ExternalRow, ExternalTableSpec, SqlKeyValue,
    StagedAction, StagedMessage, StoragePool, open_external_readonly,
};

use crate::codex_parser::{build_compact_summary, hash_message_fields, remap_cwd_path};
use crate::cursor_parser::{
    CursorComposerMeta, ParsedCursorBubble, cursor_evidence_offset, normalize_rel_path,
    parse_cursor_composer_json, parse_cursor_composer_pk,
};
use crate::{ExclusionDecision, ExclusionPolicy, Redactor};

/// Configuration options controlling Cursor external SQLite sync, path remapping, and batch bounds.
#[derive(Debug, Clone)]
pub struct CursorIngestOptions {
    /// Fallback workspace directory used when a Cursor bubble or composer omits path metadata.
    pub default_workdir: Option<PathBuf>,
    /// Optional `(from_prefix, to_prefix)` path remap applied before scope resolution.
    pub path_prefix_remap: Option<(PathBuf, PathBuf)>,
    /// Target external table specification (defaults to `cursorDiskKV(key -> value)`).
    pub table_spec: ExternalTableSpec,
    /// Bounded read-only open, batch, and cold-fallback policy.
    pub open_config: ExternalOpenConfig,
}

impl Default for CursorIngestOptions {
    fn default() -> Self {
        Self {
            default_workdir: None,
            path_prefix_remap: None,
            table_spec: ExternalTableSpec::MonotonicPkWithFingerprint {
                table: "cursorDiskKV".to_owned(),
                pk_col: "key".to_owned(),
                payload_cols: vec!["value".to_owned()],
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

/// Pre-loads `composerData:<composerId>` workspace metadata using bounded short read-only
/// transactions before scanning `bubbleId:` entries (since `"bubbleId:" < "composerData:"`).
///
/// Gracefully returns an empty map when the table does not use `cursorDiskKV` or read-only
/// pre-load defers, leaving full fallback handling to `sync_external_sqlite_source`.
pub fn load_cursor_composer_meta_short_tx(
    pool: &StoragePool,
    ext_db_path: &Path,
    cfg: &ExternalOpenConfig,
) -> Result<BTreeMap<String, CursorComposerMeta>, RsvuError> {
    let mut meta_map = BTreeMap::new();
    let res = pool.with_external_reader_slot(cfg.slot_acquire_timeout, |reader_cache_kib| {
        let Ok((conn, _journal_mode)) =
            open_external_readonly(ext_db_path, cfg.busy_timeout_ms, reader_cache_kib)
        else {
            return Ok(());
        };
        if !has_cursor_disk_kv_table(&conn) {
            return Ok(());
        }
        let page_limit = i64::try_from(cfg.max_batch_rows.clamp(16, 256)).unwrap_or(128);
        let mut after_key = String::new();
        let deadline = Instant::now() + Duration::from_secs(2);
        while Instant::now() < deadline {
            let page = read_composer_page(&conn, &after_key, page_limit);
            let Ok(rows) = page else {
                break;
            };
            if rows.is_empty() {
                break;
            }
            for (k, v) in rows {
                after_key = k.clone();
                if let Some(cid) = parse_cursor_composer_pk(&k)
                    && let Some(parsed) = parse_cursor_composer_json(&v)
                {
                    meta_map.insert(cid, parsed);
                }
            }
        }
        Ok(())
    });
    match res {
        Ok(()) | Err(RsvuError::SqliteBusy) => Ok(meta_map),
        Err(e) => Err(e),
    }
}

/// Evaluates exclusion rules, resolves `(RepoId, WorktreeId)`, redacts sensitive credentials,
/// and converts a parsed Cursor bubble into [`StagedMessage`] + [`StagedAction`] records.
///
/// Returns `Ok(None)` when the workspace path or referenced text hits an exclusion policy or
/// cannot be safely scope-resolved (`AGENTS.md` §1.2 & §1.4 fail-closed guarantee).
#[allow(clippy::too_many_arguments)]
pub fn stage_cursor_bubble(
    pk: &str,
    bubble: &ParsedCursorBubble,
    composer_meta: Option<&CursorComposerMeta>,
    opts: &CursorIngestOptions,
    exclusion: &ExclusionPolicy,
    redactor: &Redactor,
    fallback_turn_seq: u32,
) -> Result<Option<(StagedMessage, Vec<StagedAction>)>, RsvuError> {
    let raw_workdir = bubble
        .workdir_hint
        .as_deref()
        .or_else(|| composer_meta.and_then(|m| m.workspace_path.as_deref()))
        .or(opts.default_workdir.as_deref());
    let Some(wd) = raw_workdir else {
        return Ok(None);
    };

    let effective_workdir = remap_cwd_path(&wd.to_string_lossy(), opts.path_prefix_remap.as_ref());
    if !effective_workdir.is_absolute() {
        return Ok(None);
    }
    if matches!(
        exclusion.evaluate(Path::new(""), Some(&effective_workdir)),
        ExclusionDecision::Excluded { .. }
    ) {
        return Ok(None);
    }
    let Ok(scope) = resolve_scope(&effective_workdir) else {
        return Ok(None);
    };
    if exclusion
        .contains_excluded_path_reference_with_base(&bubble.raw_text, Some(&effective_workdir))
        .is_some()
    {
        return Ok(None);
    }

    let turn_seq_num = bubble
        .turn_seq_hint
        .or_else(|| {
            composer_meta.and_then(|m| {
                m.bubble_order
                    .iter()
                    .position(|id| id == bubble.message_id.as_str())
                    .and_then(|pos| u32::try_from(pos).ok())
            })
        })
        .unwrap_or(fallback_turn_seq);
    let turn_seq = TurnSeq::new(turn_seq_num);

    let (redacted_cow, _) = redactor.redact(&bubble.raw_text);
    let redacted_content = redacted_cow.into_owned();
    let byte_offset = cursor_evidence_offset(pk);
    let summary = build_compact_summary(&redacted_content, 160);
    let content_hash = hash_message_fields(&bubble.role, turn_seq_num, &redacted_content);

    let worktree_root = derive_worktree_root(&effective_workdir, scope.subpath.as_deref());
    let msg = StagedMessage {
        session_id: bubble.session_id.clone(),
        message_id: bubble.message_id.clone(),
        repo_id: scope.repo_id.clone(),
        worktree_id: scope.worktree_id.clone(),
        subpath: scope.subpath,
        turn_seq,
        role: bubble.role.clone(),
        created_at: bubble.created_at,
        byte_offset,
        byte_len: u64::try_from(redacted_content.len()).unwrap_or(0),
        content_hash,
        redacted_content,
        summary,
    };

    let mut staged_actions = Vec::new();
    for act in &bubble.actions {
        if let Some(ref p) = act.rel_path {
            let mapped_p = remap_cwd_path(p, opts.path_prefix_remap.as_ref());
            if exclusion
                .evaluate_path_with_base(&mapped_p, Some(&effective_workdir))
                .is_some()
            {
                continue;
            }
        }
        let cmd_redacted = act.command_name.as_deref().and_then(|cmd| {
            if exclusion
                .contains_excluded_path_reference_with_base(cmd, Some(&effective_workdir))
                .is_some()
            {
                None
            } else {
                Some(redactor.redact(cmd).0.into_owned())
            }
        });
        if act.action_kind == "command" && cmd_redacted.is_none() {
            continue;
        }
        let rel_path = act.rel_path.as_deref().map(|p| {
            let mapped = remap_cwd_path(p, opts.path_prefix_remap.as_ref());
            normalize_rel_path(&mapped.to_string_lossy(), &worktree_root)
        });
        staged_actions.push(StagedAction {
            session_id: bubble.session_id.clone(),
            action_id: act.action_id.clone(),
            repo_id: scope.repo_id.clone(),
            worktree_id: scope.worktree_id.clone(),
            turn_seq,
            action_kind: act.action_kind.clone(),
            rel_path,
            command_name: cmd_redacted,
            exit_code: act.exit_code,
            reverted: act.reverted,
            evidence_offset: byte_offset,
            created_at: bubble.created_at,
        });
    }

    Ok(Some((msg, staged_actions)))
}

fn derive_worktree_root(effective_workdir: &Path, subpath: Option<&str>) -> PathBuf {
    let mut root = effective_workdir.to_path_buf();
    if let Some(sp) = subpath {
        for _ in Path::new(sp).components() {
            let _ = root.pop();
        }
    }
    root
}

/// Loads all `bubbleId:<composer_id>:*` rows for one mutated composer via bounded short read-only
/// transactions so workspace reassignment or deletion can reconcile already-indexed bubbles.
pub fn load_composer_bubbles_short_tx(
    pool: &StoragePool,
    ext_db_path: &Path,
    cfg: &ExternalOpenConfig,
    composer_id: &str,
) -> Result<Vec<ExternalRow>, RsvuError> {
    let prefix = format!("bubbleId:{composer_id}:");
    let upper = format!("bubbleId:{composer_id};");
    let mut out = Vec::new();
    let res = pool.with_external_reader_slot(cfg.slot_acquire_timeout, |reader_cache_kib| {
        let Ok((conn, _journal_mode)) =
            open_external_readonly(ext_db_path, cfg.busy_timeout_ms, reader_cache_kib)
        else {
            return Ok(());
        };
        if !has_cursor_disk_kv_table(&conn) {
            return Ok(());
        }
        let page_limit = i64::try_from(cfg.max_batch_rows.clamp(16, 256)).unwrap_or(128);
        let mut after_key = String::new();
        let deadline = Instant::now() + Duration::from_secs(2);
        while Instant::now() < deadline {
            let page = read_kv_range_page(&conn, &prefix, &upper, &after_key, page_limit);
            let Ok(rows) = page else {
                break;
            };
            if rows.is_empty() {
                break;
            }
            for (k, v) in rows {
                after_key = k.clone();
                out.push(ExternalRow {
                    change_seq: SqlKeyValue::None,
                    pk: SqlKeyValue::Text(k),
                    fields: vec![v],
                    content_sha256: String::new(),
                });
            }
        }
        Ok(())
    });
    match res {
        Ok(()) | Err(RsvuError::SqliteBusy) => Ok(out),
        Err(e) => Err(e),
    }
}

fn read_kv_range_page(
    conn: &Connection,
    lower_inclusive: &str,
    upper_exclusive: &str,
    after_key: &str,
    limit: i64,
) -> Result<Vec<(String, Option<String>)>, rusqlite::Error> {
    let mut out = Vec::new();
    let sql = if after_key.is_empty() {
        "SELECT key, CAST(value AS TEXT) FROM cursorDiskKV
         WHERE key >= ?1 AND key < ?2
         ORDER BY key ASC LIMIT ?3"
    } else {
        "SELECT key, CAST(value AS TEXT) FROM cursorDiskKV
         WHERE key > ?1 AND key < ?2
         ORDER BY key ASC LIMIT ?3"
    };
    let mut st = conn.prepare(sql)?;
    let bound_low = if after_key.is_empty() {
        lower_inclusive
    } else {
        after_key
    };
    let mut rows = st.query(params![bound_low, upper_exclusive, limit])?;
    while let Some(r) = rows.next()? {
        out.push((r.get(0)?, r.get(1)?));
    }
    Ok(out)
}

fn has_cursor_disk_kv_table(conn: &Connection) -> bool {
    conn.query_row(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'cursorDiskKV'",
        [],
        |r| r.get::<_, i64>(0),
    )
    .is_ok()
}

fn read_composer_page(
    conn: &Connection,
    after_key: &str,
    limit: i64,
) -> Result<Vec<(String, String)>, rusqlite::Error> {
    let mut out = Vec::new();
    let sql = if after_key.is_empty() {
        "SELECT key, CAST(value AS TEXT) FROM cursorDiskKV
         WHERE key >= 'composerData:' AND key < 'composerData;'
         ORDER BY key ASC LIMIT ?1"
    } else {
        "SELECT key, CAST(value AS TEXT) FROM cursorDiskKV
         WHERE key > ?1 AND key < 'composerData;'
         ORDER BY key ASC LIMIT ?2"
    };
    let mut st = conn.prepare(sql)?;
    let mut rows = if after_key.is_empty() {
        st.query(params![limit])?
    } else {
        st.query(params![after_key, limit])?
    };
    while let Some(r) = rows.next()? {
        let k: String = r.get(0)?;
        let v: Option<String> = r.get(1)?;
        if let Some(text) = v {
            out.push((k, text));
        }
    }
    Ok(out)
}
