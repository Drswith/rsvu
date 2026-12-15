//! Deterministic Round-7 regression tests covering:
//! - Re-entry to known allowed sessions with excluded/unresolvable `cwd`
//! - Contradictory active-vs-`sessions` cursor reconciliation
//! - `SQLITE_NOMEM` recursive halving parity across interleaved per-session states

use std::fs::{self, OpenOptions};
use std::io::Write;

use rsvu_core::{RsvuError, SourceId, resolve_scope};
use rsvu_ingest::{
    ExclusionPolicy, IngestFaultHook, IngestOptions, Redactor, fts5_code_zh_callback,
    ingest_codex_jsonl_file, ingest_codex_jsonl_file_with_options,
};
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
fn round7_known_session_reentry_with_excluded_or_unresolvable_cwd_persists_exclusion_across_reopen()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let db_path = tmp.path().join("r7_reentry_excl.db");
    let repo_a = tmp.path().join("repo_a");
    let repo_b = tmp.path().join("repo_b");
    let ssh_dir = tmp.path().join("vault/.ssh");
    fs::create_dir_all(repo_a.join(".git"))?;
    fs::create_dir_all(repo_b.join(".git"))?;
    fs::create_dir_all(&ssh_dir)?;

    let scope_a = resolve_scope(&repo_a)?;
    let redactor = Redactor::new_default()?;
    let exclusion = ExclusionPolicy::with_standard_defaults();
    let src = SourceId::parse("r7-known-reentry.jsonl")?;
    let jsonl = tmp.path().join("r7-known-reentry.jsonl");

    // Batch 1: establish allowed sess-a and sess-c -> switch to sess-b -> re-enter a (excluded) and c (unresolvable)
    let batch1 = [
        serde_json::json!({
            "timestamp": "2026-12-10T13:00:00Z",
            "type": "session_meta",
            "payload": { "session_id": "sess-a", "cwd": repo_a.to_string_lossy() }
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T13:00:01Z",
            "type": "response_item",
            "payload": { "type": "message", "id": "m-a1", "role": "user", "content": [{"type": "input_text", "text": "allowed initial a"}] }
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T13:00:02Z",
            "type": "session_meta",
            "payload": { "session_id": "sess-c", "cwd": repo_a.to_string_lossy() }
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T13:00:03Z",
            "type": "response_item",
            "payload": { "type": "message", "id": "m-c1", "role": "user", "content": [{"type": "input_text", "text": "allowed initial c"}] }
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T13:00:04Z",
            "type": "response_item",
            "session_id": "sess-b",
            "cwd": repo_b.to_string_lossy(),
            "payload": { "type": "message", "id": "m-b1", "role": "user", "content": [{"type": "input_text", "text": "allowed initial b"}] }
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T13:00:05Z",
            "type": "response_item",
            "session_id": "sess-a",
            "cwd": ssh_dir.to_string_lossy(),
            "payload": { "type": "message", "id": "m-a-bad", "role": "user", "content": [{"type": "input_text", "text": "a switched to ssh"}] }
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T13:00:06Z",
            "type": "response_item",
            "session_id": "sess-c",
            "cwd": "/nonexistent/rsvu/r7_missing",
            "payload": { "type": "message", "id": "m-c-bad", "role": "user", "content": [{"type": "input_text", "text": "c switched to missing"}] }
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
            ingest_codex_jsonl_file(&pool1, &jsonl, &src, &scope_a, &exclusion, &redactor, 400)?;
        assert_eq!(out1.commit.messages_upserted, 3);
    }

    // Batch 2 after reopen: follow-ups on `sess-a` and `sess-c` omit `cwd` -> both MUST remain excluded!
    let batch2 = [
        serde_json::json!({
            "timestamp": "2026-12-10T13:00:07Z",
            "type": "response_item",
            "session_id": "sess-a",
            "payload": { "type": "message", "id": "m-a-leak", "role": "user", "content": [{"type": "input_text", "text": "A_REENTRY_EXCLUDED_LEAK"}] }
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T13:00:08Z",
            "type": "response_item",
            "session_id": "sess-c",
            "payload": { "type": "message", "id": "m-c-leak", "role": "user", "content": [{"type": "input_text", "text": "C_REENTRY_UNRESOLVABLE_LEAK"}] }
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
    let out2 = ingest_codex_jsonl_file(&pool2, &jsonl, &src, &scope_a, &exclusion, &redactor, 401)?;
    assert_eq!(out2.commit.messages_upserted, 0);
    pool2.with_writer(verify_fts_integrity)?;

    pool2.with_reader(|r| {
        let total: i64 = r
            .query_row("SELECT COUNT(*) FROM messages", [], |row| row.get(0))
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        let leaked: i64 = r
            .query_row(
                "SELECT COUNT(*) FROM fts_messages WHERE fts_messages MATCH 'A_REENTRY_EXCLUDED_LEAK OR C_REENTRY_UNRESOLVABLE_LEAK'",
                [],
                |row| row.get(0),
            )
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        assert_eq!((total, leaked), (3, 0));
        Ok(())
    })?;
    Ok(())
}

#[test]
fn round7_contradictory_active_and_sessions_cursor_triggers_reconcile()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let db_path = tmp.path().join("r7_contradict.db");
    let repo = tmp.path().join("repo");
    let ssh_dir = tmp.path().join("secret/.ssh");
    fs::create_dir_all(repo.join(".git"))?;
    fs::create_dir_all(&ssh_dir)?;
    let scope = resolve_scope(&repo)?;
    let redactor = Redactor::new_default()?;
    let exclusion = ExclusionPolicy::with_standard_defaults();
    let src = SourceId::parse("r7-contradict.jsonl")?;
    let jsonl = tmp.path().join("r7-contradict.jsonl");

    // End on excluded `sess-excl`
    let lines1 = [
        serde_json::json!({
            "timestamp": "2026-12-10T13:10:00Z",
            "type": "session_meta",
            "payload": { "session_id": "sess-a", "cwd": repo.to_string_lossy() }
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T13:10:01Z",
            "type": "response_item",
            "payload": { "type": "message", "id": "m-a1", "role": "user", "content": [{"type": "input_text", "text": "clean session a msg 1"}] }
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T13:10:02Z",
            "type": "session_meta",
            "payload": { "session_id": "sess-excl", "cwd": ssh_dir.to_string_lossy() }
        }),
    ];
    fs::write(
        &jsonl,
        lines1
            .iter()
            .map(|v| v.to_string())
            .collect::<Vec<_>>()
            .join("\n")
            + "\n",
    )?;

    let pool = open_code_zh_pool(&db_path)?;
    assert_eq!(
        ingest_codex_jsonl_file(&pool, &jsonl, &src, &scope, &exclusion, &redactor, 410)?
            .commit
            .messages_upserted,
        1
    );

    // (a) `active_excluded = false` while `sessions["sess-excl"].excluded = true` -> MUST reconcile at EOF!
    pool.with_writer(|w| {
        w.execute(
            "UPDATE source_progress SET db_cursor = json_set(db_cursor, '$.active_excluded', json('false')) WHERE source_id = 'r7-contradict.jsonl'",
            [],
        )
        .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        Ok(())
    })?;
    assert!(
        ingest_codex_jsonl_file(&pool, &jsonl, &src, &scope, &exclusion, &redactor, 411)?
            .reconciled
    );

    // Append message switching back to allowed `sess-a`, so active becomes `sess-a`.
    let switch_to_a = serde_json::json!({
        "timestamp": "2026-12-10T13:10:03Z",
        "type": "response_item",
        "session_id": "sess-a",
        "payload": { "type": "message", "id": "m-a2", "role": "user", "content": [{"type": "input_text", "text": "clean session a msg 2"}] }
    });
    OpenOptions::new()
        .append(true)
        .open(&jsonl)?
        .write_all(format!("{switch_to_a}\n").as_bytes())?;
    assert_eq!(
        ingest_codex_jsonl_file(&pool, &jsonl, &src, &scope, &exclusion, &redactor, 412)?
            .commit
            .messages_upserted,
        1
    );

    // (b) `sessions["sess-a"].repo_id != active_repo_id` during incremental continuation -> MUST reconcile!
    let fake_repo = "f".repeat(64);
    pool.with_writer(|w| {
        w.execute(
            "UPDATE source_progress SET db_cursor = json_set(db_cursor, '$.sessions.\"sess-a\".repo_id', ?1) WHERE source_id = 'r7-contradict.jsonl'",
            [&fake_repo],
        )
        .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        Ok(())
    })?;
    let m_a3 = serde_json::json!({
        "timestamp": "2026-12-10T13:10:04Z",
        "type": "response_item",
        "payload": { "type": "message", "id": "m-a3", "role": "user", "content": [{"type": "input_text", "text": "clean session a msg 3"}] }
    });
    OpenOptions::new()
        .append(true)
        .open(&jsonl)?
        .write_all(format!("{m_a3}\n").as_bytes())?;
    let repaired_b =
        ingest_codex_jsonl_file(&pool, &jsonl, &src, &scope, &exclusion, &redactor, 413)?;
    assert!(repaired_b.reconciled);

    // (c) Removing active `sessions["sess-a"]` entry -> MUST reconcile at EOF!
    pool.with_writer(|w| {
        w.execute(
            "UPDATE source_progress SET db_cursor = json_remove(db_cursor, '$.sessions.\"sess-a\"') WHERE source_id = 'r7-contradict.jsonl'",
            [],
        )
        .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        Ok(())
    })?;
    assert!(
        ingest_codex_jsonl_file(&pool, &jsonl, &src, &scope, &exclusion, &redactor, 414)?
            .reconciled
    );
    pool.with_writer(verify_fts_integrity)?;
    Ok(())
}

#[test]
fn round7_nomem_halving_preserves_interleaved_per_session_state_and_exclusions()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let db_path = tmp.path().join("r7_nomem_sessions.db");
    let repo_default = tmp.path().join("repo_default");
    let repo_a = tmp.path().join("repo_a");
    let repo_b = tmp.path().join("repo_b");
    let ssh_dir = tmp.path().join("vault/.ssh");
    let ssh_secret = ssh_dir.join("id_ed25519");
    let alias_a = repo_a.join("alias");
    fs::create_dir_all(repo_default.join(".git"))?;
    fs::create_dir_all(repo_a.join(".git"))?;
    fs::create_dir_all(repo_b.join(".git"))?;
    fs::create_dir_all(&ssh_dir)?;
    fs::write(&ssh_secret, "SECRET_BODY")?;
    #[cfg(unix)]
    std::os::unix::fs::symlink(&ssh_secret, &alias_a)?;

    let scope_default = resolve_scope(&repo_default)?;
    let scope_a = resolve_scope(&repo_a)?;
    let scope_b = resolve_scope(&repo_b)?;
    let redactor = Redactor::new_default()?;
    let exclusion = ExclusionPolicy::with_standard_defaults();
    let src = SourceId::parse("r7-nomem.jsonl")?;
    let jsonl = tmp.path().join("r7-nomem.jsonl");

    // Batch 1 triggers `InjectSingleBatchNoMemOnce` splitting multiple interleaved sessions & excluded call!
    let batch1 = [
        serde_json::json!({
            "timestamp": "2026-12-10T13:20:00Z",
            "type": "session_meta",
            "payload": { "session_id": "sess-a", "cwd": repo_a.to_string_lossy() }
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T13:20:01Z",
            "type": "response_item",
            "payload": {
                "type": "function_call",
                "call_id": "c-a-alias",
                "name": "exec_command",
                "arguments": "{\"cmd\":\"cat alias\"}"
            }
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T13:20:02Z",
            "type": "session_meta",
            "payload": { "session_id": "sess-excl", "cwd": ssh_dir.to_string_lossy() }
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T13:20:03Z",
            "type": "response_item",
            "session_id": "sess-b",
            "cwd": repo_b.to_string_lossy(),
            "payload": { "type": "message", "id": "m-b1", "role": "user", "content": [{"type": "input_text", "text": "b msg 1 under nomem"}] }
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
        let out1 = ingest_codex_jsonl_file_with_options(
            &pool1,
            &jsonl,
            &src,
            &scope_default,
            &exclusion,
            &redactor,
            420,
            &IngestOptions {
                batch_size: 8,
                default_workdir: None,
                path_prefix_remap: None,
                fault_hook: IngestFaultHook::InjectSingleBatchNoMemOnce,
            },
        )?;
        assert_eq!(out1.commit.messages_upserted, 1);
    }

    // Batch 2 after reopen (omitting `cwd`): verify OOM-split preserved sess-excl, c-a-alias, sess-a repo, sess-b repo!
    let batch2 = [
        serde_json::json!({
            "timestamp": "2026-12-10T13:20:04Z",
            "type": "response_item",
            "session_id": "sess-excl",
            "payload": { "type": "message", "id": "m-excl-2", "role": "user", "content": [{"type": "input_text", "text": "NOMEM_EXCL_LEAK"}] }
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T13:20:05Z",
            "type": "response_item",
            "session_id": "sess-a",
            "payload": {
                "type": "function_call_output",
                "call_id": "c-a-alias",
                "output": "Process exited with code 0\nNOMEM_ALIAS_LEAK"
            }
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T13:20:06Z",
            "type": "response_item",
            "session_id": "sess-a",
            "payload": { "type": "message", "id": "m-a2", "role": "user", "content": [{"type": "input_text", "text": "nomem a resumed"}] }
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T13:20:07Z",
            "type": "response_item",
            "session_id": "sess-b",
            "payload": { "type": "message", "id": "m-b2", "role": "user", "content": [{"type": "input_text", "text": "nomem b resumed"}] }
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
    let out2 = ingest_codex_jsonl_file(
        &pool2,
        &jsonl,
        &src,
        &scope_default,
        &exclusion,
        &redactor,
        421,
    )?;
    assert_eq!(out2.commit.messages_upserted, 2);
    pool2.with_writer(verify_fts_integrity)?;

    pool2.with_reader(|r| {
        let leaked: i64 = r
            .query_row(
                "SELECT COUNT(*) FROM fts_messages WHERE fts_messages MATCH 'NOMEM_EXCL_LEAK OR NOMEM_ALIAS_LEAK'",
                [],
                |row| row.get(0),
            )
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        let repo_for_a: String = r
            .query_row(
                "SELECT repo_id FROM messages WHERE message_id = 'm-a2'",
                [],
                |row| row.get(0),
            )
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        let repo_for_b: String = r
            .query_row(
                "SELECT repo_id FROM messages WHERE message_id = 'm-b2'",
                [],
                |row| row.get(0),
            )
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        assert_eq!(leaked, 0);
        assert_eq!(repo_for_a, scope_a.repo_id.as_str());
        assert_eq!(repo_for_b, scope_b.repo_id.as_str());
        Ok(())
    })?;
    Ok(())
}
