//! Deterministic Round-9 regression tests covering top-level `session_meta` fields,
//! `ExclusionPolicy` fingerprinting/revalidation, and JSON/escaped-JSON credential redaction.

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
fn round9_session_meta_top_level_excluded_cwd_and_session_id_are_enforced()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let db_path = tmp.path().join("r9_session_meta_top.db");
    let repo_default = tmp.path().join("repo_default");
    let repo_b = tmp.path().join("repo_b");
    let ssh_dir = tmp.path().join("secret/.ssh");
    fs::create_dir_all(repo_default.join(".git"))?;
    fs::create_dir_all(repo_b.join(".git"))?;
    fs::create_dir_all(&ssh_dir)?;
    let scope_default = resolve_scope(&repo_default)?;
    let scope_b = resolve_scope(&repo_b)?;
    let redactor = Redactor::new_default()?;
    let exclusion = ExclusionPolicy::with_standard_defaults();
    let src = SourceId::parse("r9-meta-top.jsonl")?;
    let jsonl = tmp.path().join("r9-meta-top.jsonl");

    let lines = [
        serde_json::json!({
            "timestamp": "2026-12-10T15:00:00Z",
            "type": "session_meta",
            "session_id": "sess-top-excl",
            "cwd": ssh_dir.to_string_lossy(),
            "payload": {}
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T15:00:01Z",
            "type": "response_item",
            "payload": { "type": "message", "id": "m-excl", "role": "user", "content": [{"type": "input_text", "text": "TOP_LEVEL_SESSION_META_LEAK"}] }
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T15:00:02Z",
            "type": "session_meta",
            "session_id": "sess-top-ok",
            "cwd": repo_b.to_string_lossy(),
            "payload": {}
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T15:00:03Z",
            "type": "response_item",
            "payload": { "type": "message", "id": "m-ok", "role": "user", "content": [{"type": "input_text", "text": "top-level session_meta routed to repo_b"}] }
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
        600,
    )?;
    assert_eq!(out.commit.messages_upserted, 1);
    pool.with_writer(verify_fts_integrity)?;

    pool.with_reader(|r| {
        let leaked: i64 = r
            .query_row(
                "SELECT COUNT(*) FROM fts_messages WHERE fts_messages MATCH 'TOP_LEVEL_SESSION_META_LEAK'",
                [],
                |row| row.get(0),
            )
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        let (sid, rid): (String, String) = r
            .query_row(
                "SELECT session_id, repo_id FROM messages WHERE message_id = 'm-ok'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        assert_eq!(leaked, 0);
        assert_eq!(sid, "sess-top-ok");
        assert_eq!(rid, scope_b.repo_id.as_str());
        Ok(())
    })?;
    Ok(())
}

#[test]
fn round9_exclusion_policy_change_invalidates_cursor_and_purges_newly_excluded_session()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let db_path = tmp.path().join("r9_policy_change.db");
    let repo_a = tmp.path().join("repo_a");
    let repo_default = tmp.path().join("repo_default");
    fs::create_dir_all(repo_a.join(".git"))?;
    fs::create_dir_all(repo_default.join(".git"))?;
    let scope_default = resolve_scope(&repo_default)?;
    let redactor = Redactor::new_default()?;
    let policy_v1 = ExclusionPolicy::with_standard_defaults();
    let src = SourceId::parse("r9-policy.jsonl")?;
    let jsonl = tmp.path().join("r9-policy.jsonl");

    let batch1 = [
        serde_json::json!({
            "timestamp": "2026-12-10T15:10:00Z",
            "type": "session_meta",
            "payload": { "session_id": "sess-a", "cwd": repo_a.to_string_lossy() }
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T15:10:01Z",
            "type": "response_item",
            "payload": { "type": "message", "id": "m-a1", "role": "user", "content": [{"type": "input_text", "text": "allowed under policy v1"}] }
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
        ingest_codex_jsonl_file(
            &pool,
            &jsonl,
            &src,
            &scope_default,
            &policy_v1,
            &redactor,
            610
        )?
        .commit
        .messages_upserted,
        1
    );

    // Tighten policy so `repo_a` is now excluded -> EOF reconcile purges `m-a1`.
    let mut policy_v2 = ExclusionPolicy::with_standard_defaults();
    policy_v2.add_excluded_prefix("CUSTOM_BAN", &repo_a);
    let eof_reconcile = ingest_codex_jsonl_file(
        &pool,
        &jsonl,
        &src,
        &scope_default,
        &policy_v2,
        &redactor,
        611,
    )?;
    assert!(eof_reconcile.reconciled);

    // Append cwd-less follow-up message under `policy_v2` -> MUST stay excluded too.
    let appended = serde_json::json!({
        "timestamp": "2026-12-10T15:10:02Z",
        "type": "response_item",
        "payload": { "type": "message", "id": "m-a2", "role": "user", "content": [{"type": "input_text", "text": "NEWLY_EXCLUDED_POLICY_LEAK"}] }
    });
    OpenOptions::new()
        .append(true)
        .open(&jsonl)?
        .write_all(format!("{appended}\n").as_bytes())?;
    let after = ingest_codex_jsonl_file(
        &pool,
        &jsonl,
        &src,
        &scope_default,
        &policy_v2,
        &redactor,
        612,
    )?;
    assert_eq!(after.commit.messages_upserted, 0);
    pool.with_writer(verify_fts_integrity)?;

    pool.with_reader(|r| {
        let count: i64 = r
            .query_row("SELECT COUNT(*) FROM messages", [], |row| row.get(0))
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        let fts_hits: i64 = r
            .query_row(
                "SELECT COUNT(*) FROM fts_messages WHERE fts_messages MATCH 'NEWLY_EXCLUDED_POLICY_LEAK'",
                [],
                |row| row.get(0),
            )
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        assert_eq!((count, fts_hits), (0, 0));
        Ok(())
    })?;
    Ok(())
}

#[test]
fn round9_json_and_escaped_json_credentials_are_redacted_before_storage_and_fts()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let db_path = tmp.path().join("r9_json_redact.db");
    let repo = tmp.path().join("repo");
    fs::create_dir_all(repo.join(".git"))?;
    let scope = resolve_scope(&repo)?;
    let redactor = Redactor::new_default()?;
    let exclusion = ExclusionPolicy::with_standard_defaults();
    let src = SourceId::parse("r9-redact.jsonl")?;
    let jsonl = tmp.path().join("r9-redact.jsonl");

    let lines = [
        serde_json::json!({
            "timestamp": "2026-12-10T15:20:00Z",
            "type": "session_meta",
            "payload": { "session_id": "sess-redact", "cwd": repo.to_string_lossy() }
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T15:20:01Z",
            "role": "user",
            "id": "m-pos-1",
            "content": r#"config: {"password":"Abcd!234567890xyz","api_key": "secret_value_123456"} and 'passwd': 'my_super_secret_pw99'"#
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T15:20:02Z",
            "role": "tool",
            "id": "m-pos-2",
            "content": r#"{\"access_token\":\"tok!@#$12345678\"}"#
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T15:20:02Z",
            "role": "user",
            "id": "m-pos-3",
            "content": r#"{"password":"Abcd\"234567890xyz","secret_key":"Path\\Backslash98765"}"#
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T15:20:03Z",
            "role": "tool",
            "id": "m-pos-4",
            "content": r#"{\"access_token\":\"Esc\\\"Quote12345678\"} and {'passwd':'Single\'Quote123456'}"#
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T15:20:04Z",
            "role": "user",
            "id": "m-neg",
            "content": r#"benign config {"password":"short","password_hint":"hint_benign_123456"} and {\"password\":\"tiny\",\"long_benign_key\":\"long_benign_value_999\"}"#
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
    let out = ingest_codex_jsonl_file(&pool, &jsonl, &src, &scope, &exclusion, &redactor, 620)?;
    assert_eq!(out.commit.messages_upserted, 5);
    pool.with_writer(verify_fts_integrity)?;

    pool.with_reader(|r| {
        let leaked_raw: i64 = r
            .query_row(
                "SELECT COUNT(*) FROM fts_messages WHERE fts_messages MATCH 'Abcd OR 234567890xyz OR secret_value_123456 OR my_super_secret_pw99 OR tok OR 12345678 OR Backslash98765 OR Quote12345678 OR Quote123456'",
                [],
                |row| row.get(0),
            )
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        let pos1_body: String = r
            .query_row(
                "SELECT redacted_content FROM messages WHERE message_id = 'm-pos-1'",
                [],
                |row| row.get(0),
            )
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        let pos2_body: String = r
            .query_row(
                "SELECT redacted_content FROM messages WHERE message_id = 'm-pos-2'",
                [],
                |row| row.get(0),
            )
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        let pos3_body: String = r
            .query_row(
                "SELECT redacted_content FROM messages WHERE message_id = 'm-pos-3'",
                [],
                |row| row.get(0),
            )
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        let pos4_body: String = r
            .query_row(
                "SELECT redacted_content FROM messages WHERE message_id = 'm-pos-4'",
                [],
                |row| row.get(0),
            )
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        let neg_body: String = r
            .query_row(
                "SELECT redacted_content FROM messages WHERE message_id = 'm-neg'",
                [],
                |row| row.get(0),
            )
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        assert_eq!(leaked_raw, 0);
        assert!(pos1_body.contains("[REDACTED:GENERIC_SECRET_ASSIGN]"));
        assert!(!pos1_body.contains("Abcd!234567890xyz"));
        assert!(!pos1_body.contains("secret_value_123456"));
        assert!(!pos1_body.contains("my_super_secret_pw99"));
        assert!(pos2_body.contains("[REDACTED:GENERIC_SECRET_ASSIGN]"));
        assert!(!pos2_body.contains("tok!@#$12345678"));
        assert!(pos3_body.contains("[REDACTED:GENERIC_SECRET_ASSIGN]"));
        assert!(!pos3_body.contains("234567890xyz"));
        assert!(!pos3_body.contains("Backslash98765"));
        assert!(pos4_body.contains("[REDACTED:GENERIC_SECRET_ASSIGN]"));
        assert!(!pos4_body.contains("Quote12345678"));
        assert!(!pos4_body.contains("Quote123456"));
        assert!(neg_body.contains(r#""password":"short""#));
        assert!(neg_body.contains(r#""password_hint":"hint_benign_123456""#));
        assert!(neg_body.contains(r#"\"long_benign_key\":\"long_benign_value_999\""#));
        Ok(())
    })?;
    Ok(())
}
