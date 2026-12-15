//! Deterministic Round-4 regression tests closing P0/P1/P2 gaps across batches, scopes, and redaction.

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
fn round4_excluded_function_call_suppresses_matching_output_across_reopen()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let db_path = tmp.path().join("r4_p0_call_id.db");
    let repo = tmp.path().join("repo");
    let ssh_secret = tmp.path().join("vault/.ssh/id_ed25519");
    let alias_path = repo.join("alias");
    fs::create_dir_all(repo.join(".git"))?;
    if let Some(parent) = ssh_secret.parent() {
        fs::create_dir_all(parent)?;
    }
    fs::write(&ssh_secret, "TOP_SECRET_KEY")?;
    #[cfg(unix)]
    std::os::unix::fs::symlink(&ssh_secret, &alias_path)?;

    let scope = resolve_scope(&repo)?;
    let redactor = Redactor::new_default()?;
    let exclusion = ExclusionPolicy::with_standard_defaults();
    let src = SourceId::parse("r4-call.jsonl")?;
    let jsonl = tmp.path().join("r4-call.jsonl");

    // Batch 1: valid session + excluded symlink command (`cat alias` -> `.ssh`)
    let batch1 = [
        serde_json::json!({
            "timestamp": "2026-12-10T10:00:00Z",
            "type": "session_meta",
            "payload": { "session_id": "s-call-1", "cwd": repo.to_string_lossy() }
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T10:00:01Z",
            "type": "response_item",
            "payload": {
                "type": "function_call",
                "call_id": "c-ssh-alias",
                "name": "exec_command",
                "arguments": "{\"cmd\":\"cat alias\"}"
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
            ingest_codex_jsonl_file(&pool1, &jsonl, &src, &scope, &exclusion, &redactor, 100)?;
        assert_eq!(out1.commit.actions_upserted, 0);
        assert_eq!(out1.commit.messages_upserted, 0);
    }

    // Batch 2 after reopen: output has matching `call_id` but ZERO excluded path hint, plus a benign call.
    let batch2 = [
        serde_json::json!({
            "timestamp": "2026-12-10T10:00:02Z",
            "type": "response_item",
            "payload": {
                "type": "function_call_output",
                "call_id": "c-ssh-alias",
                "output": "Process exited with code 0\nTOP_SECRET_SSH_BODY_NO_PATH_HINT"
            }
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T10:00:03Z",
            "type": "response_item",
            "payload": {
                "type": "function_call",
                "call_id": "c-ok",
                "name": "exec_command",
                "arguments": "{\"cmd\":\"cargo test\"}"
            }
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T10:00:04Z",
            "type": "response_item",
            "payload": {
                "type": "function_call_output",
                "call_id": "c-ok",
                "output": "Process exited with code 0\nok"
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
    let out2 = ingest_codex_jsonl_file(&pool2, &jsonl, &src, &scope, &exclusion, &redactor, 101)?;
    assert_eq!(out2.commit.actions_upserted, 1);
    assert_eq!(out2.commit.messages_upserted, 1);
    pool2.with_writer(verify_fts_integrity)?;

    pool2.with_reader(|r| {
        let leaked_msgs: i64 = r
            .query_row(
                "SELECT COUNT(*) FROM messages WHERE redacted_content LIKE '%TOP_SECRET_SSH_BODY_NO_PATH_HINT%'",
                [],
                |row| row.get(0),
            )
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        let leaked_fts: i64 = r
            .query_row(
                "SELECT COUNT(*) FROM fts_messages WHERE fts_messages MATCH '\"TOP_SECRET_SSH_BODY_NO_PATH_HINT\"'",
                [],
                |row| row.get(0),
            )
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        let (ok_count, ok_exit): (i64, Option<i32>) = r
            .query_row(
                "SELECT COUNT(*), MAX(exit_code) FROM actions WHERE action_id = 'c-ok'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        assert_eq!(leaked_msgs, 0);
        assert_eq!(leaked_fts, 0);
        assert_eq!((ok_count, ok_exit), (1, Some(0)));
        Ok(())
    })?;
    Ok(())
}

#[test]
fn round4_session_switch_resets_scope_and_handles_unresolvable_cwd()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let db_path = tmp.path().join("r4_p1_scope.db");
    let repo_default = tmp.path().join("repo_default");
    let repo_a = tmp.path().join("repo_a");
    fs::create_dir_all(repo_default.join(".git"))?;
    fs::create_dir_all(repo_a.join(".git"))?;
    let scope_default = resolve_scope(&repo_default)?;
    let scope_a = resolve_scope(&repo_a)?;
    let redactor = Redactor::new_default()?;
    let exclusion = ExclusionPolicy::with_standard_defaults();
    let src = SourceId::parse("r4-scope.jsonl")?;
    let jsonl = tmp.path().join("r4-scope.jsonl");

    let lines = [
        serde_json::json!({
            "timestamp": "2026-12-10T10:10:00Z",
            "type": "session_meta",
            "payload": { "session_id": "sess-a", "cwd": repo_a.to_string_lossy() }
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T10:10:01Z",
            "type": "response_item",
            "payload": { "type": "message", "id": "m-a", "role": "user", "content": [{"type": "input_text", "text": "session a body"}] }
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T10:10:02Z",
            "type": "response_item",
            "session_id": "sess-b",
            "cwd": "/nonexistent/rsvu/r4_missing",
            "payload": { "type": "message", "id": "m-b1", "role": "user", "content": [{"type": "input_text", "text": "b unresolvable cwd"}] }
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T10:10:03Z",
            "type": "response_item",
            "session_id": "sess-b",
            "payload": { "type": "message", "id": "m-b2", "role": "user", "content": [{"type": "input_text", "text": "b follow-up without cwd"}] }
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T10:10:04Z",
            "type": "response_item",
            "session_id": "sess-c",
            "payload": { "type": "message", "id": "m-c1", "role": "user", "content": [{"type": "input_text", "text": "c without cwd falls back to default_scope"}] }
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
    let out = ingest_codex_jsonl_file(
        &pool,
        &jsonl,
        &src,
        &scope_default,
        &exclusion,
        &redactor,
        110,
    )?;
    assert_eq!(out.commit.messages_upserted, 2);

    pool.with_reader(|r| {
        let repo_for_a: String = r
            .query_row(
                "SELECT repo_id FROM messages WHERE message_id = 'm-a'",
                [],
                |row| row.get(0),
            )
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        let repo_for_c: String = r
            .query_row(
                "SELECT repo_id FROM messages WHERE message_id = 'm-c1'",
                [],
                |row| row.get(0),
            )
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        let count_b: i64 = r
            .query_row(
                "SELECT COUNT(*) FROM messages WHERE session_id = 'sess-b'",
                [],
                |row| row.get(0),
            )
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        assert_eq!(repo_for_a, scope_a.repo_id.as_str());
        assert_eq!(repo_for_c, scope_default.repo_id.as_str());
        assert_ne!(repo_for_c, scope_a.repo_id.as_str());
        assert_eq!(count_b, 0);
        Ok(())
    })?;
    Ok(())
}

#[test]
fn round4_schema_mismatch_relative_workdir_and_incremental_corrupt_snapshot_reconcile()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let db_path = tmp.path().join("r4_p1_snapshot.db");
    let repo = tmp.path().join("repo");
    fs::create_dir_all(repo.join(".git"))?;
    let scope = resolve_scope(&repo)?;
    let redactor = Redactor::new_default()?;
    let exclusion = ExclusionPolicy::with_standard_defaults();
    let src = SourceId::parse("r4-snap.jsonl")?;
    let jsonl = tmp.path().join("r4-snap.jsonl");

    let initial = [
        serde_json::json!({
            "timestamp": "2026-12-10T10:20:00Z",
            "type": "session_meta",
            "payload": { "session_id": "s-snap", "cwd": repo.to_string_lossy() }
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T10:20:01Z",
            "type": "response_item",
            "payload": { "type": "message", "id": "m-1", "role": "user", "content": [{"type": "input_text", "text": "snapshot check 1"}] }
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
    let out0 = ingest_codex_jsonl_file(&pool, &jsonl, &src, &scope, &exclusion, &redactor, 120)?;
    assert_eq!(out0.commit.messages_upserted, 1);

    // (a) Missing `state_schema` at EOF -> reconcile
    pool.with_writer(|w| {
        w.execute(
            "UPDATE source_progress SET db_cursor = json_remove(db_cursor, '$.state_schema') WHERE source_id = 'r4-snap.jsonl'",
            [],
        )
        .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        Ok(())
    })?;
    assert!(
        ingest_codex_jsonl_file(&pool, &jsonl, &src, &scope, &exclusion, &redactor, 121)?
            .reconciled
    );

    // (b) Mismatched `state_schema` (999) at EOF -> reconcile
    pool.with_writer(|w| {
        w.execute(
            "UPDATE source_progress SET db_cursor = json_set(db_cursor, '$.state_schema', 999) WHERE source_id = 'r4-snap.jsonl'",
            [],
        )
        .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        Ok(())
    })?;
    assert!(
        ingest_codex_jsonl_file(&pool, &jsonl, &src, &scope, &exclusion, &redactor, 122)?
            .reconciled
    );

    // (c) Relative `active_workdir = "."` at EOF -> reconcile
    pool.with_writer(|w| {
        w.execute(
            "UPDATE source_progress SET db_cursor = json_set(db_cursor, '$.active_workdir', '.') WHERE source_id = 'r4-snap.jsonl'",
            [],
        )
        .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        Ok(())
    })?;
    assert!(
        ingest_codex_jsonl_file(&pool, &jsonl, &src, &scope, &exclusion, &redactor, 123)?
            .reconciled
    );

    // (d) Corrupt snapshot (`active_workdir = "."`) DURING incremental continuation (`file_len > prev_pos`) -> reconcile & preserve all messages
    pool.with_writer(|w| {
        w.execute(
            "UPDATE source_progress SET db_cursor = json_set(db_cursor, '$.active_workdir', '.') WHERE source_id = 'r4-snap.jsonl'",
            [],
        )
        .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        Ok(())
    })?;
    let appended = serde_json::json!({
        "timestamp": "2026-12-10T10:20:02Z",
        "type": "response_item",
        "payload": { "type": "message", "id": "m-2", "role": "user", "content": [{"type": "input_text", "text": "snapshot check 2"}] }
    });
    OpenOptions::new()
        .append(true)
        .open(&jsonl)?
        .write_all(format!("{appended}\n").as_bytes())?;

    let out_inc = ingest_codex_jsonl_file(&pool, &jsonl, &src, &scope, &exclusion, &redactor, 124)?;
    assert!(out_inc.reconciled);
    pool.with_writer(verify_fts_integrity)?;
    pool.with_reader(|r| {
        let count: i64 = r
            .query_row("SELECT COUNT(*) FROM messages", [], |row| row.get(0))
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        assert_eq!(count, 2);
        Ok(())
    })?;
    Ok(())
}

#[test]
fn round4_action_rel_path_redacts_credentials_for_inline_and_function_call()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let db_path = tmp.path().join("r4_p1_relpath.db");
    let repo = tmp.path().join("repo");
    fs::create_dir_all(repo.join(".git"))?;
    let scope = resolve_scope(&repo)?;
    let redactor = Redactor::new_default()?;
    let exclusion = ExclusionPolicy::with_standard_defaults();
    let src = SourceId::parse("r4-redact.jsonl")?;
    let jsonl = tmp.path().join("r4-redact.jsonl");

    let ghp_raw = "ghp_1234567890abcdefghijklmnopqrstuvwx1234";
    let aws_raw = "AKIAIOSFODNN7EXAMPLE";
    let lines = [
        serde_json::json!({
            "timestamp": "2026-12-10T10:30:00Z",
            "type": "session_meta",
            "payload": { "session_id": "s-redact", "cwd": repo.to_string_lossy() }
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T10:30:01Z",
            "role": "assistant",
            "content": "record inline edit",
            "action": {
                "id": "act-inline-1",
                "kind": "edit",
                "rel_path": format!("src/{ghp_raw}/cfg.rs")
            }
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T10:30:02Z",
            "type": "response_item",
            "payload": {
                "type": "function_call",
                "call_id": "act-fc-2",
                "name": "edit_file",
                "arguments": format!("{{\"path\":\"deploy/{aws_raw}/main.tf\"}}")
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
    let out = ingest_codex_jsonl_file(&pool, &jsonl, &src, &scope, &exclusion, &redactor, 130)?;
    assert_eq!(out.commit.actions_upserted, 2);

    pool.with_reader(|r| {
        let mut stmt = r
            .prepare("SELECT action_id, rel_path FROM actions ORDER BY action_id")
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        let rows: Vec<(String, String)> = stmt
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        assert_eq!(rows.len(), 2);
        for (aid, rel) in &rows {
            assert!(
                !rel.contains(ghp_raw) && !rel.contains(aws_raw),
                "raw secret leaked in {aid}: {rel}"
            );
            assert!(
                rel.contains("[REDACTED:"),
                "expected redaction marker in {aid}: {rel}"
            );
        }
        Ok(())
    })?;
    Ok(())
}
