//! Deterministic Round-8 regression tests covering default-scope cursor validation
//! and `turn_context` cwd exclusion/re-scoping across pool reopens.

use std::fs::{self, OpenOptions};
use std::io::Write;

use rsvu_core::{RsvuError, SourceId, resolve_scope};
use rsvu_ingest::{ExclusionPolicy, Redactor, fts5_code_zh_callback, ingest_codex_jsonl_file};
use rsvu_storage::{
    CustomTokenizer, MemoryBudget, StoragePool, TokenizerKind, verify_fts_integrity,
};

fn open_code_zh_pool(path: &std::path::Path) -> Result<StoragePool, RsvuError> {
    StoragePool::open_with_tokenizer(
        path,
        MemoryBudget::default(),
        TokenizerKind::RsvuCodeZhV1,
        Some(CustomTokenizer {
            name: "rsvu_code_zh",
            callback: fts5_code_zh_callback,
        }),
    )
}

#[test]
fn round8_missing_default_session_with_altered_scope_reconciles_at_eof_and_incrementally()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let db_path = tmp.path().join("r8_default_scope.db");
    let repo = tmp.path().join("repo");
    fs::create_dir_all(repo.join(".git"))?;
    let scope = resolve_scope(&repo)?;
    let redactor = Redactor::new_default()?;
    let exclusion = ExclusionPolicy::with_standard_defaults();
    let src = SourceId::parse("r8-default.jsonl")?;
    let jsonl = tmp.path().join("r8-default.jsonl");

    // First batch has only an ignored event -> untouched `codex-default` (`sessions = {}`).
    let ignored_line = serde_json::json!({
        "timestamp": "2026-12-10T14:00:00Z",
        "type": "future_event",
        "payload": { "note": "ignored" }
    });
    fs::write(&jsonl, format!("{ignored_line}\n"))?;

    let pool = open_code_zh_pool(&db_path)?;
    assert_eq!(
        ingest_codex_jsonl_file(&pool, &jsonl, &src, &scope, &exclusion, &redactor, 500)?
            .commit
            .messages_upserted,
        0
    );

    // (a) Altered `active_repo_id` on untouched `codex-default` MUST trigger reconcile at EOF.
    let bogus_repo = "e".repeat(64);
    pool.with_writer(|w| {
        w.execute(
            "UPDATE source_progress SET db_cursor = json_set(db_cursor, '$.active_repo_id', ?1) WHERE source_id = 'r8-default.jsonl'",
            [&bogus_repo],
        )
        .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        Ok(())
    })?;
    assert!(
        ingest_codex_jsonl_file(&pool, &jsonl, &src, &scope, &exclusion, &redactor, 501)?
            .reconciled
    );

    // (b) Altered `active_worktree_id` + appended cwd-less message -> incremental continuation MUST reconcile and route to `scope`.
    let bogus_wt = "d".repeat(64);
    pool.with_writer(|w| {
        w.execute(
            "UPDATE source_progress SET db_cursor = json_set(db_cursor, '$.active_worktree_id', ?1) WHERE source_id = 'r8-default.jsonl'",
            [&bogus_wt],
        )
        .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        Ok(())
    })?;
    let appended = serde_json::json!({
        "timestamp": "2026-12-10T14:00:01Z",
        "role": "user",
        "id": "m-inc-1",
        "content": "cwdless message after altered default cursor"
    });
    OpenOptions::new()
        .append(true)
        .open(&jsonl)?
        .write_all(format!("{appended}\n").as_bytes())?;

    let inc_out = ingest_codex_jsonl_file(&pool, &jsonl, &src, &scope, &exclusion, &redactor, 502)?;
    assert!(inc_out.reconciled);
    assert_eq!(inc_out.commit.messages_upserted, 1);
    pool.with_writer(verify_fts_integrity)?;

    pool.with_reader(|r| {
        let (rid, wtid): (String, String) = r
            .query_row(
                "SELECT repo_id, worktree_id FROM messages WHERE message_id = 'm-inc-1'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        assert_eq!(rid, scope.repo_id.as_str());
        assert_eq!(wtid, scope.worktree_id.as_str());
        Ok(())
    })?;
    Ok(())
}

#[test]
fn round8_turn_context_excluded_or_unresolvable_cwd_blocks_subsequent_messages_across_reopen()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let db_path = tmp.path().join("r8_turn_context.db");
    let repo_a = tmp.path().join("repo_a");
    let repo_b = tmp.path().join("repo_b");
    let ssh_dir = tmp.path().join("vault/.ssh");
    fs::create_dir_all(repo_a.join(".git"))?;
    fs::create_dir_all(repo_b.join(".git"))?;
    fs::create_dir_all(&ssh_dir)?;
    let scope_a = resolve_scope(&repo_a)?;
    let scope_b = resolve_scope(&repo_b)?;
    let redactor = Redactor::new_default()?;
    let exclusion = ExclusionPolicy::with_standard_defaults();

    // Case 1: turn_context switches active session into `.ssh` -> subsequent cwd-less message after reopen stays excluded!
    let src1 = SourceId::parse("r8-tc-ssh.jsonl")?;
    let jsonl1 = tmp.path().join("r8-tc-ssh.jsonl");
    let batch1 = [
        serde_json::json!({
            "timestamp": "2026-12-10T14:10:00Z",
            "type": "session_meta",
            "payload": { "session_id": "sess-tc-ssh", "cwd": repo_a.to_string_lossy() }
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T14:10:01Z",
            "type": "response_item",
            "payload": { "type": "message", "id": "m-1", "role": "user", "content": [{"type": "input_text", "text": "allowed before turn_context"}] }
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T14:10:02Z",
            "type": "turn_context",
            "payload": { "cwd": ssh_dir.to_string_lossy(), "approval_policy": "never" }
        }),
    ];
    fs::write(
        &jsonl1,
        batch1
            .iter()
            .map(|v| v.to_string())
            .collect::<Vec<_>>()
            .join("\n")
            + "\n",
    )?;
    {
        let pool = open_code_zh_pool(&db_path)?;
        assert_eq!(
            ingest_codex_jsonl_file(&pool, &jsonl1, &src1, &scope_a, &exclusion, &redactor, 510)?
                .commit
                .messages_upserted,
            1
        );
    }
    let after1 = serde_json::json!({
        "timestamp": "2026-12-10T14:10:03Z",
        "type": "response_item",
        "payload": { "type": "message", "id": "m-2", "role": "user", "content": [{"type": "input_text", "text": "TURN_CONTEXT_SSH_LEAK"}] }
    });
    OpenOptions::new()
        .append(true)
        .open(&jsonl1)?
        .write_all(format!("{after1}\n").as_bytes())?;
    {
        let pool = open_code_zh_pool(&db_path)?;
        assert_eq!(
            ingest_codex_jsonl_file(&pool, &jsonl1, &src1, &scope_a, &exclusion, &redactor, 511)?
                .commit
                .messages_upserted,
            0
        );
    }

    // Case 2: turn_context with unresolvable cwd blocks follow-ups across reopen;
    // Case 3: valid turn_context re-scopes cwd-less follow-up to repo_b!
    let src2 = SourceId::parse("r8-tc-rescope.jsonl")?;
    let jsonl2 = tmp.path().join("r8-tc-rescope.jsonl");
    let batch2 = [
        serde_json::json!({
            "timestamp": "2026-12-10T14:20:00Z",
            "type": "session_meta",
            "payload": { "session_id": "sess-tc-missing", "cwd": repo_a.to_string_lossy() }
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T14:20:01Z",
            "type": "turn_context",
            "payload": { "cwd": "/nonexistent/rsvu/r8_missing" }
        }),
    ];
    fs::write(
        &jsonl2,
        batch2
            .iter()
            .map(|v| v.to_string())
            .collect::<Vec<_>>()
            .join("\n")
            + "\n",
    )?;
    {
        let pool = open_code_zh_pool(&db_path)?;
        assert_eq!(
            ingest_codex_jsonl_file(&pool, &jsonl2, &src2, &scope_a, &exclusion, &redactor, 520)?
                .commit
                .messages_upserted,
            0
        );
    }
    let batch2_follow = [
        serde_json::json!({
            "timestamp": "2026-12-10T14:20:02Z",
            "type": "response_item",
            "payload": { "type": "message", "id": "m-3", "role": "user", "content": [{"type": "input_text", "text": "TURN_CONTEXT_MISSING_LEAK"}] }
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T14:20:03Z",
            "type": "session_meta",
            "payload": { "session_id": "sess-tc-move", "cwd": repo_a.to_string_lossy() }
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T14:20:04Z",
            "type": "turn_context",
            "payload": { "cwd": repo_b.to_string_lossy() }
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T14:20:05Z",
            "type": "response_item",
            "payload": { "type": "message", "id": "m-4", "role": "user", "content": [{"type": "input_text", "text": "moved cleanly via turn_context to repo_b"}] }
        }),
    ];
    OpenOptions::new().append(true).open(&jsonl2)?.write_all(
        (batch2_follow
            .iter()
            .map(|v| v.to_string())
            .collect::<Vec<_>>()
            .join("\n")
            + "\n")
            .as_bytes(),
    )?;

    let pool_final = open_code_zh_pool(&db_path)?;
    let out_final = ingest_codex_jsonl_file(
        &pool_final,
        &jsonl2,
        &src2,
        &scope_a,
        &exclusion,
        &redactor,
        521,
    )?;
    assert_eq!(out_final.commit.messages_upserted, 1);
    pool_final.with_writer(verify_fts_integrity)?;

    pool_final.with_reader(|r| {
        let leaked: i64 = r
            .query_row(
                "SELECT COUNT(*) FROM fts_messages WHERE fts_messages MATCH 'TURN_CONTEXT_SSH_LEAK OR TURN_CONTEXT_MISSING_LEAK'",
                [],
                |row| row.get(0),
            )
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        let m4_repo: String = r
            .query_row(
                "SELECT repo_id FROM messages WHERE message_id = 'm-4'",
                [],
                |row| row.get(0),
            )
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        assert_eq!(leaked, 0);
        assert_eq!(m4_repo, scope_b.repo_id.as_str());
        Ok(())
    })?;
    Ok(())
}
