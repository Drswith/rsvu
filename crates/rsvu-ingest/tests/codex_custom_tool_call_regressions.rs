//! Regression tests for `custom_tool_call`, `custom_tool_call_output`, `list`/`str_json` containers,
//! UTF-8 64 KiB output truncation, deep exclusion scanning, and `CODEX_PARSER_VERSION` 9->10 backfill (`DRS-222`).

use std::fs;

use rsvu_core::{RsvuError, SourceId, resolve_scope};
use rsvu_ingest::{
    CODEX_PARSER_VERSION, ExclusionPolicy, Redactor, fts5_code_zh_callback, ingest_codex_jsonl_file,
};
use rsvu_storage::{
    CustomTokenizer, MemoryBudget, StoragePool, TokenizerKind, verify_fts_integrity,
};

fn open_pool(path: &std::path::Path) -> Result<StoragePool, RsvuError> {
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

fn sql_err(e: rusqlite::Error) -> RsvuError {
    RsvuError::Storage {
        category: "test_sql",
        detail: e.to_string(),
    }
}

#[test]
fn parses_custom_tool_calls_list_and_json_outputs_and_skips_images()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let db = tmp.path().join("custom_tools.db");
    let repo = tmp.path().join("repo");
    fs::create_dir_all(repo.join(".git"))?;
    let scope = resolve_scope(&repo)?;
    let pool = open_pool(&db)?;
    let redactor = Redactor::new_default()?;
    let exclusion = ExclusionPolicy::with_standard_defaults();
    let src = SourceId::parse("custom-tools.jsonl")?;
    let jsonl = tmp.path().join("custom-tools.jsonl");

    let lines = [
        serde_json::json!({
            "timestamp": "2026-12-16T10:00:00Z",
            "type": "session_meta",
            "payload": { "session_id": "s-custom", "cwd": repo.to_string_lossy() }
        }),
        serde_json::json!({
            "timestamp": "2026-12-16T10:00:01Z",
            "type": "response_item",
            "payload": {
                "type": "message",
                "id": "u-1",
                "role": "user",
                "content": [{ "type": "input_text", "text": "Run custom test check" }]
            }
        }),
        serde_json::json!({
            "timestamp": "2026-12-16T10:00:02Z",
            "type": "response_item",
            "payload": {
                "type": "custom_tool_call",
                "call_id": "call_cu_1",
                "name": "exec",
                "input": "// check unit\ntext(await tools.exec_command({\"cmd\":\"cargo test --lib\"}))"
            }
        }),
        serde_json::json!({
            "timestamp": "2026-12-16T10:00:03Z",
            "type": "response_item",
            "payload": {
                "type": "custom_tool_call_output",
                "call_id": "call_cu_1",
                "output": [
                    { "type": "input_text", "text": "Exit code: 101\npanicked_custom_list_marker" },
                    { "type": "input_image", "image_url": "data:image/png;base64,AAAA_NO_INDEX_BASE64", "detail": "original" }
                ]
            }
        }),
        serde_json::json!({
            "timestamp": "2026-12-16T10:00:04Z",
            "type": "response_item",
            "payload": {
                "type": "custom_tool_call",
                "call_id": "call_cu_2",
                "name": "exec",
                "input": "*** Begin Patch\n*** Update File: crates/core/src/lib.rs\n@@ -1 +1 @@\n-a\n+b\n*** End Patch"
            }
        }),
        serde_json::json!({
            "timestamp": "2026-12-16T10:00:05Z",
            "type": "response_item",
            "payload": {
                "type": "function_call_output",
                "call_id": "call_cu_2",
                "output": serde_json::json!({
                    "output": "str_json_unwrapped_body",
                    "metadata": { "exit_code": 2 }
                }).to_string()
            }
        }),
    ];
    fs::write(
        &jsonl,
        lines
            .iter()
            .map(serde_json::Value::to_string)
            .collect::<Vec<_>>()
            .join("\n")
            + "\n",
    )?;

    let out = ingest_codex_jsonl_file(&pool, &jsonl, &src, &scope, &exclusion, &redactor, 100)?;
    assert_eq!(out.commit.messages_upserted, 3);
    assert_eq!(out.commit.actions_upserted, 2);

    pool.with_writer(verify_fts_integrity)?;
    pool.with_reader(|conn| {
        let (kind1, cmd1, exit1): (String, Option<String>, Option<i32>) = conn
            .query_row(
                "SELECT action_kind, command_name, exit_code FROM actions WHERE action_id = 'call_cu_1'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .map_err(sql_err)?;
        assert_eq!(kind1, "command");
        assert_eq!(cmd1.as_deref(), Some("cargo test --lib"));
        assert_eq!(exit1, Some(101));

        let (kind2, path2, exit2): (String, Option<String>, Option<i32>) = conn
            .query_row(
                "SELECT action_kind, rel_path, exit_code FROM actions WHERE action_id = 'call_cu_2'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .map_err(sql_err)?;
        assert_eq!(kind2, "edit");
        assert_eq!(path2.as_deref(), Some("crates/core/src/lib.rs"));
        assert_eq!(exit2, Some(2));

        let mut st = conn
            .prepare("SELECT redacted_content FROM messages WHERE role = 'tool' ORDER BY turn_seq, id")
            .map_err(sql_err)?;
        let bodies: Vec<String> = st
            .query_map([], |r| r.get(0))
            .map_err(sql_err)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(sql_err)?;
        assert_eq!(bodies.len(), 2);
        assert!(bodies[0].contains("panicked_custom_list_marker"));
        assert!(!bodies[0].contains("AAAA_NO_INDEX_BASE64"));
        assert_eq!(bodies[1], "str_json_unwrapped_body");
        Ok(())
    })?;
    Ok(())
}

#[test]
fn oversized_tool_output_scans_exclusion_before_64k_bound_and_v9_upgrade_backfills()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let db = tmp.path().join("bounds.db");
    let repo = tmp.path().join("repo");
    fs::create_dir_all(repo.join(".git"))?;
    let scope = resolve_scope(&repo)?;
    let pool = open_pool(&db)?;
    let redactor = Redactor::new_default()?;
    let exclusion = ExclusionPolicy::with_standard_defaults();
    let src = SourceId::parse("bound-upgrade.jsonl")?;
    let jsonl = tmp.path().join("bound-upgrade.jsonl");

    let head = "头汉字head_marker_".repeat(120);
    let mid = "中段填充内容".repeat(18_000);
    let tail = "_tail_marker_尾汉字".repeat(120);
    let big_output = format!("{head}{mid}{tail}");
    let excl_output = format!("{} ~/.ssh/id_ed25519", "普通文本".repeat(12_000));

    let lines = [
        serde_json::json!({
            "timestamp": "2026-12-16T10:00:00Z",
            "type": "session_meta",
            "payload": { "session_id": "s-bound", "cwd": repo.to_string_lossy() }
        }),
        serde_json::json!({
            "timestamp": "2026-12-16T10:00:01Z",
            "type": "response_item",
            "payload": {
                "type": "custom_tool_call",
                "call_id": "call_big",
                "name": "exec",
                "input": "text(await tools.exec_command({\"cmd\":\"cat big.log\"}))"
            }
        }),
        serde_json::json!({
            "timestamp": "2026-12-16T10:00:02Z",
            "type": "response_item",
            "payload": {
                "type": "custom_tool_call_output",
                "call_id": "call_big",
                "output": big_output
            }
        }),
        serde_json::json!({
            "timestamp": "2026-12-16T10:00:03Z",
            "type": "response_item",
            "payload": {
                "type": "custom_tool_call_output",
                "call_id": "call_excl_deep",
                "output": excl_output
            }
        }),
    ];
    fs::write(
        &jsonl,
        lines
            .iter()
            .map(serde_json::Value::to_string)
            .collect::<Vec<_>>()
            .join("\n")
            + "\n",
    )?;

    ingest_codex_jsonl_file(&pool, &jsonl, &src, &scope, &exclusion, &redactor, 200)?;

    pool.with_reader(|conn| {
        let mut st = conn
            .prepare("SELECT redacted_content FROM messages WHERE role = 'tool'")
            .map_err(sql_err)?;
        let msgs: Vec<String> = st
            .query_map([], |r| r.get(0))
            .map_err(sql_err)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(sql_err)?;
        assert_eq!(msgs.len(), 1, "excluded deep path output must be dropped");
        assert!(msgs[0].len() <= 64 * 1024);
        assert!(msgs[0].contains("head_marker_"));
        assert!(msgs[0].contains("_tail_marker_"));
        assert!(msgs[0].contains("[...truncated...]"));
        Ok(())
    })?;

    // Downgrade parser_version to 9 and re-ingest to confirm automatic backfill/reconcile on v10.
    pool.with_writer(|tx| {
        tx.execute(
            "UPDATE source_progress SET parser_version = 9 WHERE source_id = 'bound-upgrade.jsonl'",
            [],
        )
        .map_err(sql_err)?;
        Ok(())
    })?;
    let recon = ingest_codex_jsonl_file(&pool, &jsonl, &src, &scope, &exclusion, &redactor, 210)?;
    assert!(recon.reconciled);
    pool.with_reader(|conn| {
        let pv: u32 = conn
            .query_row(
                "SELECT parser_version FROM source_progress WHERE source_id = 'bound-upgrade.jsonl'",
                [],
                |r| r.get(0),
            )
            .map_err(sql_err)?;
        assert_eq!(pv, CODEX_PARSER_VERSION);
        Ok(())
    })?;
    Ok(())
}

#[test]
fn secrets_crossing_64k_truncation_boundaries_are_redacted_before_truncation()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let db = tmp.path().join("redact_before_bound.db");
    let repo = tmp.path().join("repo");
    fs::create_dir_all(repo.join(".git"))?;
    let scope = resolve_scope(&repo)?;
    let pool = open_pool(&db)?;
    let redactor = Redactor::new_default()?;
    let exclusion = ExclusionPolicy::with_standard_defaults();
    let src = SourceId::parse("secret-bound.jsonl")?;
    let jsonl = tmp.path().join("secret-bound.jsonl");

    // Place credentials across BOTH the ~32 KiB head-cut and the (len - 32 KiB) tail-cut boundaries.
    let head_pad = "A".repeat(32_745);
    let mid_pad = "M".repeat(64_000);
    let tail_pad = "Z".repeat(32_745);
    let secret_head_tok = "HEAD_SECRET_TOKEN_918273";
    let secret_tail_tok = "TAIL_SECRET_TOKEN_445566";
    let combined = format!(
        "{head_pad} password=\"{secret_head_tok}\" {mid_pad} password=\"{secret_tail_tok}\" {tail_pad}"
    );

    let lines = [
        serde_json::json!({
            "timestamp": "2026-12-16T12:00:00Z",
            "type": "session_meta",
            "payload": { "session_id": "s-sec", "cwd": repo.to_string_lossy() }
        }),
        serde_json::json!({
            "timestamp": "2026-12-16T12:00:01Z",
            "type": "response_item",
            "payload": {
                "type": "custom_tool_call_output",
                "call_id": "call_sec_bound",
                "output": combined
            }
        }),
    ];
    fs::write(
        &jsonl,
        lines
            .iter()
            .map(serde_json::Value::to_string)
            .collect::<Vec<_>>()
            .join("\n")
            + "\n",
    )?;

    ingest_codex_jsonl_file(&pool, &jsonl, &src, &scope, &exclusion, &redactor, 300)?;
    pool.with_reader(|conn| {
        let (body, summary): (String, String) = conn
            .query_row(
                "SELECT redacted_content, summary FROM messages WHERE role = 'tool'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .map_err(sql_err)?;
        assert!(body.len() <= 64 * 1024);
        assert!(!body.contains(secret_head_tok));
        assert!(!body.contains(secret_tail_tok));
        assert!(!body.contains("918273"));
        assert!(!body.contains("445566"));
        assert!(!summary.contains(secret_head_tok));
        assert!(!summary.contains(secret_tail_tok));
        Ok(())
    })?;
    Ok(())
}
