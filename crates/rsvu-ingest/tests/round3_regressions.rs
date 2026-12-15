//! Deterministic Round-3 regression tests closing remaining P0-1/P0-2/P1-1/P1-2/P2-3 gaps.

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
fn round3_corrupt_snapshot_triggers_reconcile_even_at_eof_and_session_switch_keeps_exclusion()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let db_path = tmp.path().join("r3_p0.db");
    let repo_ok = tmp.path().join("repo_ok");
    let ssh_dir = tmp.path().join("secret/.ssh");
    fs::create_dir_all(repo_ok.join(".git"))?;
    fs::create_dir_all(&ssh_dir)?;
    let scope_ok = resolve_scope(&repo_ok)?;
    let redactor = Redactor::new_default()?;
    let exclusion = ExclusionPolicy::with_standard_defaults();
    let src = SourceId::parse("r3-p0.jsonl")?;
    let jsonl = tmp.path().join("r3-p0.jsonl");

    // 1. Session A (valid) -> Switch via message to Session B WITH excluded cwd -> B follow-up WITHOUT cwd.
    let lines = [
        serde_json::json!({
            "timestamp": "2026-12-10T09:00:00Z",
            "type": "session_meta",
            "payload": { "session_id": "sess-a", "cwd": repo_ok.to_string_lossy() }
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T09:00:01Z",
            "type": "response_item",
            "payload": { "type": "message", "id": "m-a1", "role": "user", "content": [{"type": "input_text", "text": "allowed msg in session a"}] }
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T09:00:02Z",
            "type": "response_item",
            "session_id": "sess-b",
            "cwd": ssh_dir.to_string_lossy(),
            "payload": { "type": "message", "id": "m-b1", "role": "user", "content": [{"type": "input_text", "text": "b excluded cwd"}] }
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T09:00:03Z",
            "type": "response_item",
            "session_id": "sess-b",
            "payload": { "type": "message", "id": "m-b2", "role": "user", "content": [{"type": "input_text", "text": "b follow-up without cwd MUST stay excluded"}] }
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
    let out = ingest_codex_jsonl_file(&pool, &jsonl, &src, &scope_ok, &exclusion, &redactor, 10)?;
    assert_eq!(out.commit.messages_upserted, 1);

    // P0-1: Semantically corrupt `active_session_id = ""` MUST trigger full reconcile even with unchanged file at EOF!
    pool.with_writer(|w| {
        w.execute(
            "UPDATE source_progress SET db_cursor = json_set(db_cursor, '$.active_session_id', '') WHERE source_id = 'r3-p0.jsonl'",
            [],
        )
        .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        Ok(())
    })?;
    let repaired =
        ingest_codex_jsonl_file(&pool, &jsonl, &src, &scope_ok, &exclusion, &redactor, 11)?;
    assert!(repaired.reconciled);

    // Missing `active_workdir` (legacy field omission) MUST also fail deserialization & reconcile at EOF!
    pool.with_writer(|w| {
        w.execute(
            "UPDATE source_progress SET db_cursor = json_remove(db_cursor, '$.active_workdir') WHERE source_id = 'r3-p0.jsonl'",
            [],
        )
        .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        Ok(())
    })?;
    let repaired2 =
        ingest_codex_jsonl_file(&pool, &jsonl, &src, &scope_ok, &exclusion, &redactor, 12)?;
    assert!(repaired2.reconciled);

    pool.with_reader(|r| {
        let count: i64 = r
            .query_row("SELECT COUNT(*) FROM messages", [], |row| row.get(0))
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        assert_eq!(count, 1);
        Ok(())
    })?;
    Ok(())
}

#[test]
fn round3_single_token_symlink_cmd_unknown_cwd_object_and_dual_missing_call_ids()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let db_path = tmp.path().join("r3_p1_p2.db");
    let repo = tmp.path().join("repo");
    let ssh_secret_file = tmp.path().join("vault/.ssh/id_ed25519");
    let single_alias = repo.join("alias");
    fs::create_dir_all(repo.join(".git"))?;
    if let Some(parent) = ssh_secret_file.parent() {
        fs::create_dir_all(parent)?;
    }
    fs::write(&ssh_secret_file, "SECRET")?;
    #[cfg(unix)]
    std::os::unix::fs::symlink(&ssh_secret_file, &single_alias)?;

    let scope = resolve_scope(&repo)?;
    let redactor = Redactor::new_default()?;
    let exclusion = ExclusionPolicy::with_standard_defaults();
    let src = SourceId::parse("r3-p1.jsonl")?;
    let jsonl = tmp.path().join("r3-p1.jsonl");

    // Batch 1: valid session + `future_event` with object `cwd` + `cat alias` single-component symlink + missing-ID output 1
    let batch1 = [
        serde_json::json!({
            "timestamp": "2026-12-10T09:10:00Z",
            "type": "session_meta",
            "payload": { "session_id": "s-r3", "cwd": repo.to_string_lossy() }
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T09:10:01Z",
            "type": "future_event",
            "cwd": { "path": "/tmp" },
            "turn_seq": "non-numeric-future",
            "action": { "operation": "noop" }
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T09:10:02Z",
            "type": "response_item",
            "payload": {
                "type": "function_call",
                "call_id": "c-single-alias",
                "name": "exec_command",
                "arguments": "{\"cmd\":\"cat alias\"}"
            }
        }),
        // Missing BOTH `id` and `call_id`!
        serde_json::json!({
            "timestamp": "2026-12-10T09:10:03Z",
            "type": "response_item",
            "payload": {
                "type": "function_call_output",
                "output": "missing id and call_id batch 1"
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
            ingest_codex_jsonl_file(&pool1, &jsonl, &src, &scope, &exclusion, &redactor, 20)?;
        assert_eq!(out1.commit.messages_upserted, 1);
        assert_eq!(out1.commit.actions_upserted, 0);
    }

    // Batch 2 after pool reopen: append second output ALSO missing both `id` and `call_id`!
    let batch2_line = serde_json::json!({
        "timestamp": "2026-12-10T09:10:04Z",
        "type": "response_item",
        "payload": {
            "type": "function_call_output",
            "output": "missing id and call_id batch 2"
        }
    });
    OpenOptions::new()
        .append(true)
        .open(&jsonl)?
        .write_all(format!("{batch2_line}\n").as_bytes())?;

    let pool2 = open_code_zh_pool(&db_path)?;
    let out2 = ingest_codex_jsonl_file(&pool2, &jsonl, &src, &scope, &exclusion, &redactor, 21)?;
    assert_eq!(out2.commit.messages_upserted, 1);
    pool2.with_writer(verify_fts_integrity)?;

    // Idempotent replay with unchanged file -> 0 upserts & still 2 distinct messages preserved.
    let replay = ingest_codex_jsonl_file(&pool2, &jsonl, &src, &scope, &exclusion, &redactor, 22)?;
    assert_eq!(replay.commit.messages_upserted, 0);

    pool2.with_reader(|r| {
        let msgs: i64 = r
            .query_row("SELECT COUNT(*) FROM messages", [], |row| row.get(0))
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        let acts: i64 = r
            .query_row("SELECT COUNT(*) FROM actions", [], |row| row.get(0))
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        assert_eq!((msgs, acts), (2, 0));
        Ok(())
    })?;
    Ok(())
}
