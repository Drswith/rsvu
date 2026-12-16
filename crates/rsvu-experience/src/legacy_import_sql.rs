//! SQLite persistence helpers and unit tests for legacy note/repo-memory import (`DRS-208`).

use std::path::Path;

use rusqlite::{OptionalExtension, params};
use serde::Deserialize;
use sha2::{Digest, Sha256};

use rsvu_core::{RepoId, RsvuError, SourceId, WorktreeId};
use rsvu_storage::record_scope_path_in_tx;

use crate::model::DEFAULT_RULE_VERSION_NUM;
use crate::topic_merge::map_tx_err;

#[derive(Debug, Deserialize, Default)]
pub(crate) struct RawLegacyNote {
    #[serde(default)]
    pub ts: String,
    #[serde(default)]
    pub project: String,
    #[serde(default)]
    pub text: String,
    #[serde(default)]
    pub kind: String,
    #[serde(default)]
    pub session: String,
    #[serde(default)]
    pub state: String,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub src_ts: String,
}

#[derive(Debug, Deserialize, Default)]
pub(crate) struct RawRepoMemoryEntry {
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub kind: String,
    #[serde(default)]
    pub text: String,
    #[serde(default)]
    pub files: Vec<String>,
    #[serde(default)]
    pub commit: String,
    #[serde(default)]
    pub sessions: Vec<String>,
    #[serde(default)]
    pub date: String,
}

pub(crate) struct ImportedEntry<'a> {
    pub host: &'a str,
    pub source_id: &'a SourceId,
    pub session_id: &'a str,
    pub message_id: &'a str,
    pub decision_id: &'a str,
    pub topic_key: &'a str,
    pub scope_kind: &'a str,
    pub repo_id: &'a RepoId,
    pub worktree_id: &'a WorktreeId,
    pub subpath: Option<&'a str>,
    pub scope_path: Option<&'a Path>,
    pub byte_offset: i64,
    pub byte_len: i64,
    pub timestamp: i64,
    pub redacted_content: &'a str,
    pub summary_text: &'a str,
}

pub(crate) fn upsert_imported_entry_in_tx(
    tx: &rusqlite::Transaction<'_>,
    entry: &ImportedEntry<'_>,
) -> Result<(), RsvuError> {
    tx.execute(
        "INSERT INTO sessions
         (host, source_id, session_id, repo_id, worktree_id, subpath, started_at, updated_at, pending_recompute)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?7, 0)
         ON CONFLICT(host, source_id, session_id) DO UPDATE SET
            updated_at = MAX(sessions.updated_at, excluded.updated_at)",
        params![
            entry.host,
            entry.source_id.as_str(),
            entry.session_id,
            entry.repo_id.as_str(),
            entry.worktree_id.as_str(),
            entry.subpath,
            entry.timestamp,
        ],
    )
    .map_err(map_tx_err)?;

    let existing_msg: Option<(i64, String)> = tx
        .query_row(
            "SELECT id, redacted_content FROM messages
             WHERE host = ?1 AND source_id = ?2 AND session_id = ?3 AND message_id = ?4",
            params![
                entry.host,
                entry.source_id.as_str(),
                entry.session_id,
                entry.message_id
            ],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()
        .map_err(map_tx_err)?;

    let content_hash = sha256_hex(entry.redacted_content);
    let _msg_rowid = match existing_msg {
        Some((rowid, old_text)) => {
            if old_text != entry.redacted_content {
                tx.execute(
                    "INSERT INTO fts_messages(fts_messages, rowid, redacted_content)
                     VALUES ('delete', ?1, ?2)",
                    params![rowid, old_text],
                )
                .map_err(map_tx_err)?;
                tx.execute(
                    "UPDATE messages
                     SET byte_offset = ?2, byte_len = ?3, content_hash = ?4,
                         redacted_content = ?5, summary = ?6
                     WHERE id = ?1",
                    params![
                        rowid,
                        entry.byte_offset,
                        entry.byte_len,
                        content_hash,
                        entry.redacted_content,
                        entry.summary_text,
                    ],
                )
                .map_err(map_tx_err)?;
                tx.execute(
                    "INSERT INTO fts_messages(rowid, redacted_content) VALUES (?1, ?2)",
                    params![rowid, entry.redacted_content],
                )
                .map_err(map_tx_err)?;
            }
            rowid
        }
        None => {
            tx.execute(
                "INSERT INTO messages
                 (host, source_id, session_id, message_id, repo_id, worktree_id, turn_seq, role,
                  created_at, byte_offset, byte_len, content_hash, redacted_content, summary)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, 1, 'note', ?7, ?8, ?9, ?10, ?11, ?12)",
                params![
                    entry.host,
                    entry.source_id.as_str(),
                    entry.session_id,
                    entry.message_id,
                    entry.repo_id.as_str(),
                    entry.worktree_id.as_str(),
                    entry.timestamp,
                    entry.byte_offset,
                    entry.byte_len,
                    content_hash,
                    entry.redacted_content,
                    entry.summary_text,
                ],
            )
            .map_err(map_tx_err)?;
            let rowid = tx.last_insert_rowid();
            tx.execute(
                "INSERT INTO fts_messages(rowid, redacted_content) VALUES (?1, ?2)",
                params![rowid, entry.redacted_content],
            )
            .map_err(map_tx_err)?;
            rowid
        }
    };

    let dec_wt = if entry.scope_kind == "global" {
        None
    } else {
        Some(entry.worktree_id.as_str())
    };
    tx.execute(
        "INSERT INTO decisions
         (decision_id, scope_kind, repo_id, worktree_id, topic_key, confirmation_state, status,
          superseded_by, valid_from, valid_until, rule_version, summary_text)
         VALUES (?1, ?2, ?3, ?4, ?5, 'confirmed', 'active', NULL, ?6, NULL, ?7, ?8)
         ON CONFLICT(decision_id) DO UPDATE SET
            scope_kind = excluded.scope_kind,
            repo_id = excluded.repo_id,
            worktree_id = excluded.worktree_id,
            status = 'active',
            summary_text = excluded.summary_text",
        params![
            entry.decision_id,
            entry.scope_kind,
            entry.repo_id.as_str(),
            dec_wt,
            entry.topic_key,
            entry.timestamp,
            i64::from(DEFAULT_RULE_VERSION_NUM),
            entry.summary_text,
        ],
    )
    .map_err(map_tx_err)?;

    tx.execute(
        "INSERT OR IGNORE INTO decision_evidence
         (decision_id, host, source_id, session_id, message_id, evidence_offset, created_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        params![
            entry.decision_id,
            entry.host,
            entry.source_id.as_str(),
            entry.session_id,
            entry.message_id,
            entry.byte_offset,
            entry.timestamp,
        ],
    )
    .map_err(map_tx_err)?;
    if let Some(sp) = entry.scope_path {
        record_scope_path_in_tx(tx, entry.repo_id, entry.worktree_id, sp)?;
    }
    Ok(())
}

pub(crate) fn sha256_hex(s: &str) -> String {
    let mut h = Sha256::new();
    h.update(s.as_bytes());
    let out = h.finalize();
    out.iter().map(|b| format!("{b:02x}")).collect()
}

pub(crate) fn short_hex(s: &str) -> String {
    sha256_hex(s)[..16].to_owned()
}

pub(crate) fn truncate_chars(s: &str, max_chars: usize) -> String {
    let trimmed = s.trim();
    if trimmed.chars().count() <= max_chars {
        return trimmed.to_owned();
    }
    trimmed.chars().take(max_chars).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::legacy_import::{
        LEGACY_NOTE_HOST, import_legacy_notes_jsonl, import_legacy_repo_memory_jsonl,
    };
    use rsvu_ingest::{ExclusionPolicy, Redactor, fts5_code_zh_callback};
    use rsvu_storage::{CustomTokenizer, MemoryBudget, StoragePool, TokenizerKind};
    use tempfile::tempdir;

    #[test]
    fn imports_notes_and_repo_memory_with_redaction_and_provenance() -> Result<(), RsvuError> {
        let dir = tempdir().map_err(|e| RsvuError::Storage {
            category: "tempdir",
            detail: e.kind().to_string(),
        })?;
        let repo = dir.path().join("demo-repo");
        std::fs::create_dir_all(repo.join(".deja")).map_err(|e| RsvuError::Storage {
            category: "mkdir",
            detail: e.kind().to_string(),
        })?;
        let notes = dir.path().join("notes.jsonl");
        let n_content = format!(
            "{{\"ts\":\"2026-01-01\",\"project\":{},\"text\":\"Use Bearer sk-1234567890abcdef12345678 for staging\",\"kind\":\"decision\",\"state\":\"active\"}}\n{{\"ts\":\"2026-01-02\",\"project\":{},\"text\":\"Dropped note\",\"state\":\"superseded\"}}\n",
            serde_json::to_string(&repo.to_string_lossy().into_owned()).unwrap_or_default(),
            serde_json::to_string(&repo.to_string_lossy().into_owned()).unwrap_or_default(),
        );
        std::fs::write(&notes, n_content).map_err(|e| RsvuError::Storage {
            category: "write",
            detail: e.kind().to_string(),
        })?;
        std::fs::write(
            repo.join(".deja/memory.jsonl"),
            "{\"id\":\"m1\",\"kind\":\"rejected\",\"text\":\"Never run unredacted sync\",\"files\":[\"src/lib.rs\"]}\n",
        )
        .map_err(|e| RsvuError::Storage {
            category: "write",
            detail: e.kind().to_string(),
        })?;

        let db_path = dir.path().join("rsvu.sqlite");
        let pool = StoragePool::open_with_tokenizer(
            &db_path,
            MemoryBudget::default(),
            TokenizerKind::RsvuCodeZhV1,
            Some(CustomTokenizer {
                name: "rsvu_code_zh",
                callback: fts5_code_zh_callback,
            }),
        )?;
        let mut exclusion = ExclusionPolicy::with_standard_defaults();
        exclusion.add_forgotten_session("claude", "gone-session-1");
        assert!(!exclusion.is_host_excluded("claude-code"));
        exclusion.add_excluded_harness("claude");
        assert!(exclusion.is_host_excluded("claude-code"));

        let redactor = Redactor::new_default()?;
        let r1 = import_legacy_notes_jsonl(&pool, &notes, &exclusion, &redactor, 100)?;
        assert_eq!(r1.entries_imported, 1);
        assert_eq!(r1.entries_skipped_state, 1);
        assert_eq!(r1.entries_redacted, 1);

        let r2 = import_legacy_repo_memory_jsonl(&pool, &[repo], &exclusion, &redactor, 101)?;
        assert_eq!(r2.entries_imported, 1);

        pool.with_reader(|c| {
            let cnt: i64 = c
                .query_row(
                    "SELECT COUNT(*) FROM decisions WHERE status = 'active'",
                    [],
                    |r| r.get(0),
                )
                .map_err(map_tx_err)?;
            assert_eq!(cnt, 2);
            let txt: String = c
                .query_row(
                    "SELECT redacted_content FROM messages WHERE host = ?1 LIMIT 1",
                    params![LEGACY_NOTE_HOST],
                    |r| r.get(0),
                )
                .map_err(map_tx_err)?;
            assert!(txt.contains("[legacy-note]"));
            assert!(!txt.contains("sk-1234567890abcdef12345678"));
            Ok(())
        })
    }
}
