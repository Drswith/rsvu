//! Deterministic Round-6 regression tests covering v3 cursor upgrade reconciliation
//! and interleaved session re-entry without `cwd` across pool reopen.

use std::fs::{self, OpenOptions};
use std::io::Write;

use rsvu_core::{RsvuError, SourceId, resolve_scope};
use rsvu_ingest::{
    CODEX_PARSER_VERSION, ExclusionPolicy, Redactor, fts5_code_zh_callback, ingest_codex_jsonl_file,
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
fn round6_v3_legacy_cursor_upgrade_forces_reconcile_and_suppresses_appended_output()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let db_path = tmp.path().join("r6_v3_upgrade.db");
    let repo = tmp.path().join("repo");
    fs::create_dir_all(repo.join(".git"))?;
    let scope = resolve_scope(&repo)?;
    let redactor = Redactor::new_default()?;
    let exclusion = ExclusionPolicy::with_standard_defaults();
    let src = SourceId::parse("r6-upgrade.jsonl")?;
    let jsonl = tmp.path().join("r6-upgrade.jsonl");

    let batch1 = [
        serde_json::json!({
            "timestamp": "2026-12-10T12:00:00Z",
            "type": "session_meta",
            "payload": { "session_id": "s-up", "cwd": repo.to_string_lossy() }
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T12:00:01Z",
            "role": "assistant",
            "content": "touched ~/.ssh/id_ed25519",
            "action": {
                "id": "act-upgrade-ssh",
                "kind": "edit",
                "rel_path": ".ssh/id_ed25519"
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

    let pool = open_code_zh_pool(&db_path)?;
    assert_eq!(
        ingest_codex_jsonl_file(&pool, &jsonl, &src, &scope, &exclusion, &redactor, 300)?
            .commit
            .messages_upserted,
        0
    );

    // Rewrite cursor to simulate pre-fix v3 cursor lacking `act-upgrade-ssh` and `sessions`.
    let legacy_v3_cursor = serde_json::json!({
        "state_schema": 3,
        "active_session_id": "s-up",
        "active_repo_id": scope.repo_id.as_str(),
        "active_worktree_id": scope.worktree_id.as_str(),
        "active_subpath": scope.subpath,
        "active_is_git": scope.is_git,
        "active_workdir": repo.to_string_lossy(),
        "active_turn_seq": 0,
        "active_excluded": false,
        "excluded_call_ids": [],
        "reconciling": false
    })
    .to_string();
    pool.with_writer(|w| {
        w.execute(
            "UPDATE source_progress SET parser_version = 3, db_cursor = ?1 WHERE source_id = 'r6-upgrade.jsonl'",
            [&legacy_v3_cursor],
        )
        .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        Ok(())
    })?;

    // Append matching output with no excluded path string after upgrade.
    let appended = serde_json::json!({
        "timestamp": "2026-12-10T12:00:02Z",
        "type": "response_item",
        "session_id": "s-up",
        "payload": {
            "type": "function_call_output",
            "call_id": "act-upgrade-ssh",
            "output": "Process exited with code 0\nUPGRADE_V3_LEAK_GUARD"
        }
    });
    OpenOptions::new()
        .append(true)
        .open(&jsonl)?
        .write_all(format!("{appended}\n").as_bytes())?;

    let upgraded =
        ingest_codex_jsonl_file(&pool, &jsonl, &src, &scope, &exclusion, &redactor, 301)?;
    assert!(upgraded.reconciled);
    assert_eq!(upgraded.commit.messages_upserted, 0);
    pool.with_writer(verify_fts_integrity)?;

    pool.with_reader(|r| {
        let leaked_msgs: i64 = r
            .query_row(
                "SELECT COUNT(*) FROM messages WHERE redacted_content LIKE '%UPGRADE_V3_LEAK_GUARD%'",
                [],
                |row| row.get(0),
            )
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        let leaked_fts: i64 = r
            .query_row(
                "SELECT COUNT(*) FROM fts_messages WHERE fts_messages MATCH 'UPGRADE_V3_LEAK_GUARD'",
                [],
                |row| row.get(0),
            )
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        let parser_ver: u32 = r
            .query_row(
                "SELECT parser_version FROM source_progress WHERE source_id = 'r6-upgrade.jsonl'",
                [],
                |row| row.get(0),
            )
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        assert_eq!((leaked_msgs, leaked_fts), (0, 0));
        assert_eq!(parser_ver, CODEX_PARSER_VERSION);
        Ok(())
    })?;
    Ok(())
}

#[test]
fn round6_interleaved_session_reentry_without_cwd_preserves_scope_workdir_and_exclusion_across_reopen()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let db_path = tmp.path().join("r6_reentry.db");
    let repo_default = tmp.path().join("repo_default");
    let repo_a = tmp.path().join("repo_a");
    let repo_b = tmp.path().join("repo_b");
    let ssh_dir = tmp.path().join("secret/.ssh");
    let ssh_secret = ssh_dir.join("id_ed25519");
    let alias_a = repo_a.join("alias");
    fs::create_dir_all(repo_default.join(".git"))?;
    fs::create_dir_all(repo_a.join(".git"))?;
    fs::create_dir_all(repo_b.join(".git"))?;
    fs::create_dir_all(&ssh_dir)?;
    fs::write(&ssh_secret, "SSH_PRIVATE_BODY")?;
    #[cfg(unix)]
    std::os::unix::fs::symlink(&ssh_secret, &alias_a)?;

    let scope_default = resolve_scope(&repo_default)?;
    let scope_a = resolve_scope(&repo_a)?;
    let scope_b = resolve_scope(&repo_b)?;
    let redactor = Redactor::new_default()?;
    let exclusion = ExclusionPolicy::with_standard_defaults();
    let src = SourceId::parse("r6-reentry.jsonl")?;
    let jsonl = tmp.path().join("r6-reentry.jsonl");

    // Batch 1 establishes three interleaved sessions, then ends with active session = `sess-b`.
    let batch1 = [
        serde_json::json!({
            "timestamp": "2026-12-10T12:10:00Z",
            "type": "session_meta",
            "payload": { "session_id": "sess-a", "cwd": repo_a.to_string_lossy() }
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T12:10:01Z",
            "type": "response_item",
            "payload": { "type": "message", "id": "m-a1", "role": "user", "content": [{"type": "input_text", "text": "session a initial turn"}] }
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T12:10:02Z",
            "type": "session_meta",
            "payload": { "session_id": "sess-excl", "cwd": ssh_dir.to_string_lossy() }
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T12:10:03Z",
            "type": "response_item",
            "session_id": "sess-b",
            "cwd": repo_b.to_string_lossy(),
            "payload": {
                "type": "function_call",
                "call_id": "c-b1",
                "name": "exec_command",
                "arguments": "{\"cmd\":\"cargo test\"}"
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
        let out1 = ingest_codex_jsonl_file(
            &pool1,
            &jsonl,
            &src,
            &scope_default,
            &exclusion,
            &redactor,
            310,
        )?;
        assert_eq!(out1.commit.messages_upserted, 1);
        assert_eq!(out1.commit.actions_upserted, 1);
    }

    // Batch 2 after reopen: ALL re-entering events omit `cwd`!
    let batch2 = [
        serde_json::json!({
            "timestamp": "2026-12-10T12:10:04Z",
            "type": "response_item",
            "session_id": "sess-excl",
            "payload": { "type": "message", "id": "m-excl-reenter", "role": "user", "content": [{"type": "input_text", "text": "EXCLUDED_REENTRY_LEAK"}] }
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T12:10:05Z",
            "type": "response_item",
            "session_id": "sess-a",
            "payload": { "type": "message", "id": "m-a2", "role": "user", "content": [{"type": "input_text", "text": "session a returned without cwd"}] }
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T12:10:06Z",
            "type": "response_item",
            "session_id": "sess-a",
            "payload": {
                "type": "function_call",
                "call_id": "c-a-alias",
                "name": "exec_command",
                "arguments": "{\"cmd\":\"cat alias\"}"
            }
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T12:10:07Z",
            "type": "response_item",
            "session_id": "sess-a",
            "payload": {
                "type": "function_call_output",
                "call_id": "c-a-alias",
                "output": "Process exited with code 0\nALIAS_REENTRY_SECRET"
            }
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T12:10:08Z",
            "type": "response_item",
            "session_id": "sess-b",
            "payload": {
                "type": "function_call_output",
                "call_id": "c-b1",
                "output": "Process exited with code 0\nB_REENTRY_OK"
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
    let out2 = ingest_codex_jsonl_file(
        &pool2,
        &jsonl,
        &src,
        &scope_default,
        &exclusion,
        &redactor,
        311,
    )?;
    assert_eq!(out2.commit.messages_upserted, 2);
    assert_eq!(out2.commit.actions_upserted, 1);
    pool2.with_writer(verify_fts_integrity)?;

    pool2.with_reader(|r| {
        let leaked: i64 = r
            .query_row(
                "SELECT COUNT(*) FROM messages WHERE redacted_content LIKE '%EXCLUDED_REENTRY_LEAK%' OR redacted_content LIKE '%ALIAS_REENTRY_SECRET%'",
                [],
                |row| row.get(0),
            )
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        let (a2_repo, a2_turn): (String, u32) = r
            .query_row(
                "SELECT repo_id, turn_seq FROM messages WHERE message_id = 'm-a2'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        let b_repo: String = r
            .query_row(
                "SELECT repo_id FROM messages WHERE session_id = 'sess-b'",
                [],
                |row| row.get(0),
            )
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        let b_exit: Option<i32> = r
            .query_row(
                "SELECT exit_code FROM actions WHERE session_id = 'sess-b' AND action_id = 'c-b1'",
                [],
                |row| row.get(0),
            )
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        assert_eq!(leaked, 0);
        assert_eq!(a2_repo, scope_a.repo_id.as_str());
        assert_eq!(a2_turn, 2);
        assert_eq!(b_repo, scope_b.repo_id.as_str());
        assert_eq!(b_exit, Some(0));
        Ok(())
    })?;

    // Corrupting per-session `sessions["sess-a"].workdir` to "." MUST trigger reconciliation!
    pool2.with_writer(|w| {
        w.execute(
            "UPDATE source_progress SET db_cursor = json_set(db_cursor, '$.sessions.\"sess-a\".workdir', '.') WHERE source_id = 'r6-reentry.jsonl'",
            [],
        )
        .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        Ok(())
    })?;
    let repaired = ingest_codex_jsonl_file(
        &pool2,
        &jsonl,
        &src,
        &scope_default,
        &exclusion,
        &redactor,
        312,
    )?;
    assert!(repaired.reconciled);
    Ok(())
}
