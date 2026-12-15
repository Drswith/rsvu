//! Deterministic Round-5 regression tests for excluded inline-action outputs,
//! explicit session IDs on interleaved calls/outputs, and incremental schema reconciliation.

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
fn round5_excluded_inline_action_via_content_or_cwd_suppresses_output_across_reopen()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let db_path = tmp.path().join("r5_inline_p0.db");
    let repo = tmp.path().join("repo");
    let ssh_dir = tmp.path().join("secret/.ssh");
    fs::create_dir_all(repo.join(".git"))?;
    fs::create_dir_all(&ssh_dir)?;
    let scope = resolve_scope(&repo)?;
    let redactor = Redactor::new_default()?;
    let exclusion = ExclusionPolicy::with_standard_defaults();
    let src = SourceId::parse("r5-inline.jsonl")?;
    let jsonl = tmp.path().join("r5-inline.jsonl");

    // Batch 1:
    // - act-inline-ssh excluded early by content referencing `.ssh/id_ed25519`
    // - act-cwd-ssh excluded early by excluded `cwd` (`.ssh`) during session switch
    let batch1 = [
        serde_json::json!({
            "timestamp": "2026-12-10T11:00:00Z",
            "type": "session_meta",
            "payload": { "session_id": "s-inline", "cwd": repo.to_string_lossy() }
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T11:00:01Z",
            "role": "assistant",
            "content": "reading ~/.ssh/id_ed25519 now",
            "action": {
                "id": "act-inline-ssh",
                "kind": "edit",
                "rel_path": ".ssh/id_ed25519"
            }
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T11:00:02Z",
            "session_id": "s-bad-cwd",
            "role": "assistant",
            "cwd": ssh_dir.to_string_lossy(),
            "content": "benign content text",
            "action": {
                "id": "act-cwd-ssh",
                "kind": "command",
                "command": "ls"
            }
        }),
    ];
    fs::write(
        &jsonl,
        batch1
            .iter()
            .map(|v| v.to_string())
            .collect::<Vec<_>>()
            .join("\n")
            + "\n",
    )?;

    {
        let pool1 = open_code_zh_pool(&db_path)?;
        let out1 =
            ingest_codex_jsonl_file(&pool1, &jsonl, &src, &scope, &exclusion, &redactor, 200)?;
        assert_eq!(out1.commit.actions_upserted, 0);
        assert_eq!(out1.commit.messages_upserted, 0);
    }

    // Batch 2 after reopen: matching outputs with clean bodies MUST both remain suppressed.
    let batch2 = [
        serde_json::json!({
            "timestamp": "2026-12-10T11:00:03Z",
            "type": "response_item",
            "session_id": "s-inline",
            "payload": {
                "type": "function_call_output",
                "call_id": "act-inline-ssh",
                "output": "Process exited with code 0\nINLINE_SECRET_LEAK_GUARD"
            }
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T11:00:04Z",
            "type": "response_item",
            "session_id": "s-bad-cwd",
            "payload": {
                "type": "function_call_output",
                "call_id": "act-cwd-ssh",
                "output": "Process exited with code 0\nCWD_SECRET_LEAK_GUARD"
            }
        }),
    ];
    OpenOptions::new().append(true).open(&jsonl)?.write_all(
        (batch2
            .iter()
            .map(|v| v.to_string())
            .collect::<Vec<_>>()
            .join("\n")
            + "\n")
            .as_bytes(),
    )?;

    let pool2 = open_code_zh_pool(&db_path)?;
    let out2 = ingest_codex_jsonl_file(&pool2, &jsonl, &src, &scope, &exclusion, &redactor, 201)?;
    assert_eq!(out2.commit.messages_upserted, 0);
    assert_eq!(out2.commit.actions_upserted, 0);
    pool2.with_writer(verify_fts_integrity)?;

    pool2.with_reader(|r| {
        let leaked: i64 = r
            .query_row(
                "SELECT COUNT(*) FROM messages WHERE redacted_content LIKE '%INLINE_SECRET_LEAK_GUARD%' OR redacted_content LIKE '%CWD_SECRET_LEAK_GUARD%'",
                [],
                |row| row.get(0),
            )
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        let leaked_fts: i64 = r
            .query_row(
                "SELECT COUNT(*) FROM fts_messages WHERE fts_messages MATCH 'INLINE_SECRET_LEAK_GUARD OR CWD_SECRET_LEAK_GUARD'",
                [],
                |row| row.get(0),
            )
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        assert_eq!((leaked, leaked_fts), (0, 0));
        Ok(())
    })?;
    Ok(())
}

#[test]
fn round5_interleaved_sessions_preserve_explicit_session_id_on_calls_and_outputs()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let db_path = tmp.path().join("r5_interleaved_p1.db");
    let repo_a = tmp.path().join("repo_a");
    let repo_b = tmp.path().join("repo_b");
    fs::create_dir_all(repo_a.join(".git"))?;
    fs::create_dir_all(repo_b.join(".git"))?;
    let scope_a = resolve_scope(&repo_a)?;
    let scope_b = resolve_scope(&repo_b)?;
    let redactor = Redactor::new_default()?;
    let exclusion = ExclusionPolicy::with_standard_defaults();
    let src = SourceId::parse("r5-interleave.jsonl")?;
    let jsonl = tmp.path().join("r5-interleave.jsonl");

    let lines = [
        serde_json::json!({
            "timestamp": "2026-12-10T11:10:00Z",
            "type": "session_meta",
            "payload": { "session_id": "sess-a", "cwd": repo_a.to_string_lossy() }
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T11:10:01Z",
            "type": "response_item",
            "payload": {
                "type": "function_call",
                "call_id": "shared-c1",
                "name": "exec_command",
                "arguments": "{\"cmd\":\"cat .ssh/id_ed25519\"}"
            }
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T11:10:02Z",
            "type": "response_item",
            "session_id": "sess-b",
            "cwd": repo_b.to_string_lossy(),
            "payload": {
                "type": "message",
                "id": "m-b1",
                "role": "user",
                "content": [{"type": "input_text", "text": "session b switched"}]
            }
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T11:10:03Z",
            "type": "response_item",
            "session_id": "sess-b",
            "payload": {
                "type": "function_call",
                "call_id": "shared-c1",
                "name": "exec_command",
                "arguments": "{\"cmd\":\"cargo check\"}"
            }
        }),
        // Output explicitly identifying excluded call in sess-a MUST NOT leak into sess-b!
        serde_json::json!({
            "timestamp": "2026-12-10T11:10:04Z",
            "type": "response_item",
            "session_id": "sess-a",
            "payload": {
                "type": "function_call_output",
                "call_id": "shared-c1",
                "output": "Process exited with code 0\nSESSION_A_EXCLUDED_OUTPUT"
            }
        }),
        // Benign output for sess-b MUST be persisted under sess-b / repo_b with exit_code = 0!
        serde_json::json!({
            "timestamp": "2026-12-10T11:10:05Z",
            "type": "response_item",
            "session_id": "sess-b",
            "cwd": repo_b.to_string_lossy(),
            "payload": {
                "type": "function_call_output",
                "call_id": "shared-c1",
                "output": "Process exited with code 0\nSESSION_B_ALLOWED_OUTPUT"
            }
        }),
    ];
    fs::write(
        &jsonl,
        lines
            .iter()
            .map(|v| v.to_string())
            .collect::<Vec<_>>()
            .join("\n")
            + "\n",
    )?;

    let pool = open_code_zh_pool(&db_path)?;
    let out = ingest_codex_jsonl_file(&pool, &jsonl, &src, &scope_a, &exclusion, &redactor, 210)?;
    assert_eq!(out.commit.actions_upserted, 1);
    assert_eq!(out.commit.messages_upserted, 2);
    pool.with_writer(verify_fts_integrity)?;

    pool.with_reader(|r| {
        let leaked_a: i64 = r
            .query_row(
                "SELECT COUNT(*) FROM messages WHERE redacted_content LIKE '%SESSION_A_EXCLUDED_OUTPUT%'",
                [],
                |row| row.get(0),
            )
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        let leaked_fts: i64 = r
            .query_row(
                "SELECT COUNT(*) FROM fts_messages WHERE fts_messages MATCH 'SESSION_A_EXCLUDED_OUTPUT'",
                [],
                |row| row.get(0),
            )
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        let (b_sid, b_repo): (String, String) = r
            .query_row(
                "SELECT session_id, repo_id FROM messages WHERE redacted_content LIKE '%SESSION_B_ALLOWED_OUTPUT%'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        let (act_sid, act_exit): (String, Option<i32>) = r
            .query_row(
                "SELECT session_id, exit_code FROM actions WHERE action_id = 'shared-c1'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        assert_eq!((leaked_a, leaked_fts), (0, 0));
        assert_eq!(b_sid, "sess-b");
        assert_eq!(b_repo, scope_b.repo_id.as_str());
        assert_eq!(act_sid, "sess-b");
        assert_eq!(act_exit, Some(0));
        Ok(())
    })?;
    Ok(())
}

#[test]
fn round5_incremental_continuation_reconciles_missing_and_mismatched_state_schema()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let db_path = tmp.path().join("r5_inc_schema.db");
    let repo = tmp.path().join("repo");
    fs::create_dir_all(repo.join(".git"))?;
    let scope = resolve_scope(&repo)?;
    let redactor = Redactor::new_default()?;
    let exclusion = ExclusionPolicy::with_standard_defaults();
    let src = SourceId::parse("r5-schema.jsonl")?;
    let jsonl = tmp.path().join("r5-schema.jsonl");

    let initial = [
        serde_json::json!({
            "timestamp": "2026-12-10T11:20:00Z",
            "type": "session_meta",
            "payload": { "session_id": "s-schema", "cwd": repo.to_string_lossy() }
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T11:20:01Z",
            "type": "response_item",
            "payload": { "type": "message", "id": "m-1", "role": "user", "content": [{"type": "input_text", "text": "schema inc message 1"}] }
        }),
    ];
    fs::write(
        &jsonl,
        initial
            .iter()
            .map(|v| v.to_string())
            .collect::<Vec<_>>()
            .join("\n")
            + "\n",
    )?;

    let pool = open_code_zh_pool(&db_path)?;
    assert_eq!(
        ingest_codex_jsonl_file(&pool, &jsonl, &src, &scope, &exclusion, &redactor, 220)?
            .commit
            .messages_upserted,
        1
    );

    // (a) Remove `state_schema` AND append m-2 (incremental continuation) -> reconcile
    pool.with_writer(|w| {
        w.execute(
            "UPDATE source_progress SET db_cursor = json_remove(db_cursor, '$.state_schema') WHERE source_id = 'r5-schema.jsonl'",
            [],
        )
        .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        Ok(())
    })?;
    let m2 = serde_json::json!({
        "timestamp": "2026-12-10T11:20:02Z",
        "type": "response_item",
        "payload": { "type": "message", "id": "m-2", "role": "user", "content": [{"type": "input_text", "text": "schema inc message 2"}] }
    });
    OpenOptions::new()
        .append(true)
        .open(&jsonl)?
        .write_all(format!("{m2}\n").as_bytes())?;
    let out_a = ingest_codex_jsonl_file(&pool, &jsonl, &src, &scope, &exclusion, &redactor, 221)?;
    assert!(out_a.reconciled);
    pool.with_writer(verify_fts_integrity)?;

    // (b) Mismatched `state_schema = 999` AND append m-3 (incremental continuation) -> reconcile
    pool.with_writer(|w| {
        w.execute(
            "UPDATE source_progress SET db_cursor = json_set(db_cursor, '$.state_schema', 999) WHERE source_id = 'r5-schema.jsonl'",
            [],
        )
        .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        Ok(())
    })?;
    let m3 = serde_json::json!({
        "timestamp": "2026-12-10T11:20:03Z",
        "type": "response_item",
        "payload": { "type": "message", "id": "m-3", "role": "user", "content": [{"type": "input_text", "text": "schema inc message 3"}] }
    });
    OpenOptions::new()
        .append(true)
        .open(&jsonl)?
        .write_all(format!("{m3}\n").as_bytes())?;
    let out_b = ingest_codex_jsonl_file(&pool, &jsonl, &src, &scope, &exclusion, &redactor, 222)?;
    assert!(out_b.reconciled);
    pool.with_writer(verify_fts_integrity)?;

    pool.with_reader(|r| {
        let count: i64 = r
            .query_row("SELECT COUNT(*) FROM messages", [], |row| row.get(0))
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        assert_eq!(count, 3);
        Ok(())
    })?;
    Ok(())
}
