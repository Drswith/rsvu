//! Multi-host JSONL scope probing, symlink-safe path checks, and canonical `SourceId`
//! derivation shared between daemon watcher and writer (`DRS-215`).

use rusqlite::{OptionalExtension, TransactionBehavior, params};
use serde_json::Value;
use std::collections::HashSet;
use std::fs::{self, File};
use std::io::{BufRead, BufReader, Read};
use std::path::{Path, PathBuf};

use rsvu_core::{ResolvedScope, RsvuError, SessionId, SourceId, resolve_scope, sha256_parts};
use rsvu_ingest::{CURSOR_HOST, decode_encoded_project_dir_existing};
use rsvu_storage::StoragePool;

const PROBE_MAX_LINES: usize = 64;
const PROBE_MAX_BYTES: usize = 256 * 1024;

pub(crate) struct DaemonJsonlProbe {
    pub(crate) cwd: Option<String>,
    pub(crate) session_id: Option<SessionId>,
}

pub(crate) fn dir_source_prefix(host: &str) -> &'static str {
    match host {
        "claude-code" => "claude-dir",
        "cursor" => "cursor-dir",
        "opencode" => "opencode-dir",
        _ => "codex-dir",
    }
}

pub(crate) fn sqlite_source_prefix(host: &str) -> &'static str {
    match host {
        "cursor" => "cursor",
        _ => "opencode",
    }
}

pub(crate) fn derive_dir_source_id(
    host: &str,
    canon_root: &Path,
    full_path: &Path,
) -> Result<SourceId, RsvuError> {
    let rel = full_path.strip_prefix(canon_root).unwrap_or(full_path);
    let digest = sha256_parts(&[
        canon_root.to_string_lossy().as_bytes(),
        b"\0",
        rel.to_string_lossy().as_bytes(),
    ]);
    let short_hex: String = digest.chars().take(16).collect();
    SourceId::parse(&format!("{}-{short_hex}", dir_source_prefix(host)))
}

pub(crate) fn derive_sqlite_source_id(host: &str, canon_db: &Path) -> Result<SourceId, RsvuError> {
    let digest = sha256_parts(&[canon_db.as_os_str().as_encoded_bytes()]);
    let short_hex: String = digest.chars().take(16).collect();
    SourceId::parse(&format!("{}-{short_hex}", sqlite_source_prefix(host)))
}

pub(crate) fn has_symlink_between(root: &Path, target: &Path) -> bool {
    let Ok(rel) = target.strip_prefix(root) else {
        return true;
    };
    let mut cur = root.to_path_buf();
    if fs::symlink_metadata(&cur).is_ok_and(|m| m.file_type().is_symlink()) {
        return true;
    }
    for comp in rel.components() {
        cur.push(comp);
        if fs::symlink_metadata(&cur).is_ok_and(|m| m.file_type().is_symlink()) {
            return true;
        }
    }
    false
}

pub(crate) fn probe_jsonl_header(jsonl_path: &Path) -> DaemonJsonlProbe {
    let mut out = DaemonJsonlProbe {
        cwd: None,
        session_id: None,
    };
    let Ok(file) = File::open(jsonl_path) else {
        return out;
    };
    let bounded = file.take(u64::try_from(PROBE_MAX_BYTES).unwrap_or(262_144));
    let mut reader = BufReader::new(bounded);
    let mut line = String::new();
    for _ in 0..PROBE_MAX_LINES {
        line.clear();
        let Ok(n) = reader.read_line(&mut line) else {
            break;
        };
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
        if out.cwd.is_none() {
            out.cwd = val
                .get("payload")
                .and_then(|p| p.get("cwd"))
                .and_then(Value::as_str)
                .or_else(|| val.get("cwd").and_then(Value::as_str))
                .or_else(|| val.get("projectPath").and_then(Value::as_str))
                .or_else(|| val.get("workspacePath").and_then(Value::as_str))
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned);
        }
        if out.session_id.is_none() {
            out.session_id = val
                .get("payload")
                .and_then(|p| p.get("id"))
                .and_then(Value::as_str)
                .or_else(|| val.get("sessionId").and_then(Value::as_str))
                .or_else(|| val.get("session_id").and_then(Value::as_str))
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .and_then(|s| SessionId::parse(s).ok());
        }
        if out.cwd.is_some() && out.session_id.is_some() {
            break;
        }
    }
    out
}

pub(crate) fn probe_and_resolve_daemon_jsonl_scope(
    jsonl_path: &Path,
    watch_root: Option<&Path>,
    host: &str,
    remap: Option<&(PathBuf, PathBuf)>,
    fallback_workdir: Option<&Path>,
) -> Option<(ResolvedScope, PathBuf, Option<SessionId>)> {
    let probe = probe_jsonl_header(jsonl_path);
    let stem_sid = if host == CURSOR_HOST {
        jsonl_path
            .file_stem()
            .and_then(|s| s.to_str())
            .and_then(|s| SessionId::parse(s).ok())
    } else {
        None
    };
    let effective_sid = probe.session_id.or(stem_sid);

    if let Some(raw_cwd) = probe.cwd {
        let mapped = apply_prefix_remap(&raw_cwd, remap);
        if !mapped.is_absolute() {
            return None;
        }
        let scope = resolve_scope(&mapped).ok()?;
        return Some((scope, mapped, effective_sid));
    }

    if let Some(root) = watch_root
        && let Some(encoded) = extract_encoded_project_dir_name(jsonl_path, root, host)
    {
        if let Some(workdir) = decode_encoded_project_dir_existing(&encoded, remap) {
            let scope = resolve_scope(&workdir).ok()?;
            return Some((scope, workdir, effective_sid));
        }
        let fb = fallback_workdir?;
        let scope = resolve_scope(fb).ok()?;
        return Some((scope, fb.to_path_buf(), effective_sid));
    }

    let fb = fallback_workdir?;
    let scope = resolve_scope(fb).ok()?;
    Some((scope, fb.to_path_buf(), effective_sid))
}

fn extract_encoded_project_dir_name(
    jsonl_path: &Path,
    canon_root: &Path,
    host: &str,
) -> Option<String> {
    match host {
        "cursor" => {
            let mut cur = jsonl_path.parent();
            while let Some(dir) = cur {
                if dir.file_name().and_then(|n| n.to_str()) == Some("agent-transcripts") {
                    let encoded = dir.parent()?.file_name()?.to_str()?;
                    if !encoded.is_empty() {
                        return Some(encoded.to_owned());
                    }
                    return None;
                }
                if dir == canon_root {
                    break;
                }
                cur = dir.parent();
            }
            None
        }
        "claude-code" => {
            let parent = jsonl_path.parent()?;
            if parent == canon_root {
                return None;
            }
            let name = parent.file_name()?.to_str()?;
            if name.starts_with('-') && name.len() > 1 {
                Some(name.to_owned())
            } else {
                None
            }
        }
        _ => None,
    }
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

pub(crate) fn load_covered_cursor_sqlite_sessions(
    pool: &StoragePool,
) -> Result<HashSet<SessionId>, RsvuError> {
    pool.with_reader(|conn| {
        let mut st = conn
            .prepare(
                "SELECT DISTINCT session_id FROM sessions
                 WHERE host = ?1 AND source_id NOT LIKE 'cursor-dir-%'",
            )
            .map_err(|e| RsvuError::Storage {
                category: "daemon_cursor_dedup_query",
                detail: e.to_string(),
            })?;
        let rows = st
            .query_map(params![CURSOR_HOST], |row| row.get::<_, String>(0))
            .map_err(|e| RsvuError::Storage {
                category: "daemon_cursor_dedup_rows",
                detail: e.to_string(),
            })?;
        let mut out = HashSet::new();
        for raw in rows {
            let sid_str = raw.map_err(|e| RsvuError::Storage {
                category: "daemon_cursor_dedup_row",
                detail: e.to_string(),
            })?;
            if let Ok(sid) = SessionId::parse(&sid_str) {
                out.insert(sid);
            }
        }
        Ok(out)
    })
}

fn compute_jsonl_file_identity(path: &Path, meta: &fs::Metadata) -> String {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let _ = path;
        format!("unix:{}:{}", meta.dev(), meta.ino())
    }
    #[cfg(not(unix))]
    {
        let _ = meta;
        let hex = sha256_parts(&[path.as_os_str().to_string_lossy().as_bytes()]);
        format!("path:{hex}")
    }
}

pub(crate) fn migrate_legacy_dir_source_id_if_needed(
    pool: &StoragePool,
    host: &str,
    path: &Path,
    watch_root: Option<&Path>,
    new_source_id: &SourceId,
) -> Result<(), RsvuError> {
    if !matches!(host, "codex" | "claude-code") {
        return Ok(());
    }
    let Some(root) = watch_root else {
        return Ok(());
    };
    let Ok(rel) = path.strip_prefix(root) else {
        return Ok(());
    };
    let legacy_sid = rel.to_string_lossy().replace('\\', "/");
    if legacy_sid.is_empty() || legacy_sid == new_source_id.as_str() {
        return Ok(());
    }
    let Ok(meta) = fs::metadata(path) else {
        return Ok(());
    };
    let file_identity = compute_jsonl_file_identity(path, &meta);

    let (has_legacy, has_new) = pool.with_reader(|conn| {
        let legacy_ident: Option<String> = conn
            .query_row(
                "SELECT file_identity FROM source_progress WHERE host = ?1 AND source_id = ?2",
                params![host, &legacy_sid],
                |row| row.get(0),
            )
            .optional()
            .map_err(|e| RsvuError::Storage {
                category: "legacy_source_probe",
                detail: e.to_string(),
            })?;
        if legacy_ident.as_deref() != Some(file_identity.as_str()) {
            return Ok((false, false));
        }
        let new_exists: bool = conn
            .query_row(
                "SELECT 1 FROM source_progress WHERE host = ?1 AND source_id = ?2",
                params![host, new_source_id.as_str()],
                |_| Ok(1_i64),
            )
            .optional()
            .map_err(|e| RsvuError::Storage {
                category: "legacy_source_probe_new",
                detail: e.to_string(),
            })?
            .is_some();
        Ok((true, new_exists))
    })?;

    if !has_legacy {
        return Ok(());
    }

    pool.with_writer(|conn| {
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|e| RsvuError::Storage {
                category: "legacy_source_tx",
                detail: e.to_string(),
            })?;
        if !has_new {
            for stmt in [
                "UPDATE source_progress SET source_id = ?3 WHERE host = ?1 AND source_id = ?2",
                "UPDATE sessions SET source_id = ?3 WHERE host = ?1 AND source_id = ?2",
                "UPDATE messages SET source_id = ?3 WHERE host = ?1 AND source_id = ?2",
                "UPDATE actions SET source_id = ?3 WHERE host = ?1 AND source_id = ?2",
                "UPDATE experience_candidates SET source_id = ?3 WHERE host = ?1 AND source_id = ?2",
                "UPDATE decision_evidence SET source_id = ?3 WHERE host = ?1 AND source_id = ?2",
            ] {
                tx.execute(stmt, params![host, &legacy_sid, new_source_id.as_str()])
                    .map_err(|e| RsvuError::Storage {
                        category: "legacy_source_migrate",
                        detail: e.to_string(),
                    })?;
            }
        } else {
            tx.execute(
                "INSERT INTO fts_messages(fts_messages, rowid, redacted_content)
                 SELECT 'delete', rowid, redacted_content FROM messages
                 WHERE host = ?1 AND source_id = ?2",
                params![host, &legacy_sid],
            )
            .map_err(|e| RsvuError::Storage {
                category: "legacy_source_fts_delete",
                detail: e.to_string(),
            })?;
            for stmt in [
                "DELETE FROM decision_evidence WHERE host = ?1 AND source_id = ?2",
                "DELETE FROM experience_candidates WHERE host = ?1 AND source_id = ?2",
                "DELETE FROM actions WHERE host = ?1 AND source_id = ?2",
                "DELETE FROM messages WHERE host = ?1 AND source_id = ?2",
                "DELETE FROM sessions WHERE host = ?1 AND source_id = ?2",
                "DELETE FROM source_progress WHERE host = ?1 AND source_id = ?2",
            ] {
                tx.execute(stmt, params![host, &legacy_sid])
                    .map_err(|e| RsvuError::Storage {
                        category: "legacy_source_purge",
                        detail: e.to_string(),
                    })?;
            }
        }
        tx.commit().map_err(|e| RsvuError::Storage {
            category: "legacy_source_commit",
            detail: e.to_string(),
        })
    })
}
