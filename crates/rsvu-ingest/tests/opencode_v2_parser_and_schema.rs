//! Unit & pagination equivalence tests for OpenCode v1/v2 schema detection and parsers (`DRS-212`).
#![forbid(unsafe_code)]

use std::path::Path;

use rusqlite::{Connection, params};
use serde_json::json;

use rsvu_core::{MessageId, RsvuError, SessionId};
use rsvu_ingest::{
    ExclusionPolicy, OpencodeIngestOptions, OpencodeMessageMeta, OpencodeSchemaVersion,
    OpencodeV2PageCursor, Redactor, detect_opencode_schema_short_tx,
    parse_opencode_part_json_with_hints, parse_opencode_v2_message_meta,
    parse_opencode_v2_user_message_json, read_opencode_v2_next_page, stage_opencode_part,
};
use rsvu_storage::{ExternalOpenConfig, ExternalRow, MemoryBudget, StoragePool};

fn open_test_pool(dir: &Path) -> Result<StoragePool, RsvuError> {
    StoragePool::open(&dir.join("local.db"), MemoryBudget::default())
}

#[test]
fn detect_schema_handles_v1_v2_dual_and_unknown() -> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let pool = open_test_pool(tmp.path())?;
    let cfg = ExternalOpenConfig::default();

    // 1. V1-only
    let v1_db = tmp.path().join("v1.db");
    {
        let c = Connection::open(&v1_db)?;
        c.execute_batch(
            "CREATE TABLE project (id TEXT PRIMARY KEY, worktree TEXT);
             CREATE TABLE session (id TEXT PRIMARY KEY, project_id TEXT, directory TEXT, time_created INTEGER);
             CREATE TABLE message (id TEXT PRIMARY KEY, session_id TEXT, time_created INTEGER, data TEXT);
             CREATE TABLE part (id TEXT PRIMARY KEY, message_id TEXT, session_id TEXT, time_created INTEGER, data TEXT);",
        )?;
    }
    let d1 = detect_opencode_schema_short_tx(&pool, &v1_db, &cfg)?.map_err(|r| r.to_string())?;
    assert_eq!(d1.version, OpencodeSchemaVersion::V1);

    // 2. V2-only
    let v2_db = tmp.path().join("v2.db");
    {
        let c = Connection::open(&v2_db)?;
        c.execute_batch(
            "CREATE TABLE project (id TEXT PRIMARY KEY, worktree TEXT);
             CREATE TABLE session_v2 (id TEXT PRIMARY KEY, project_id TEXT, directory TEXT, path TEXT, time_created INTEGER);
             CREATE TABLE session_message (id TEXT PRIMARY KEY, session_id TEXT, type TEXT, seq INTEGER, time_created INTEGER, data TEXT);
             CREATE TABLE session_part (message_id TEXT, session_id TEXT, ordinal INTEGER, type TEXT, call_id TEXT, time_created INTEGER, data TEXT, PRIMARY KEY(message_id, ordinal));",
        )?;
    }
    let d2 = detect_opencode_schema_short_tx(&pool, &v2_db, &cfg)?.map_err(|r| r.to_string())?;
    assert_eq!(d2.version, OpencodeSchemaVersion::V2);
    assert!(d2.session_has_path_col);
    assert!(d2.message_has_type_col);
    assert!(d2.message_has_seq_col);
    assert!(d2.part_has_type_col);
    assert!(d2.part_has_call_id_col);

    // 3. Dual v1+v2: v1 non-empty & v2 empty -> V1; then populate v2 -> V2
    let dual_db = tmp.path().join("dual.db");
    {
        let c = Connection::open(&dual_db)?;
        c.execute_batch(
            "CREATE TABLE session (id TEXT PRIMARY KEY, project_id TEXT, directory TEXT, time_created INTEGER);
             CREATE TABLE message (id TEXT PRIMARY KEY, session_id TEXT, time_created INTEGER, data TEXT);
             CREATE TABLE part (id TEXT PRIMARY KEY, message_id TEXT, session_id TEXT, time_created INTEGER, data TEXT);
             CREATE TABLE session_v2 (id TEXT PRIMARY KEY, project_id TEXT, directory TEXT, time_created INTEGER);
             CREATE TABLE session_message (id TEXT PRIMARY KEY, session_id TEXT, type TEXT, seq INTEGER, time_created INTEGER, data TEXT);
             CREATE TABLE session_part (message_id TEXT, session_id TEXT, ordinal INTEGER, type TEXT, call_id TEXT, time_created INTEGER, data TEXT, PRIMARY KEY(message_id, ordinal));
             INSERT INTO session (id, project_id, directory, time_created) VALUES ('s1', 'p1', '/tmp', 1);",
        )?;
    }
    let d3 = detect_opencode_schema_short_tx(&pool, &dual_db, &cfg)?.map_err(|r| r.to_string())?;
    assert_eq!(d3.version, OpencodeSchemaVersion::V1);
    {
        let c = Connection::open(&dual_db)?;
        c.execute(
            "INSERT INTO session_v2 (id, project_id, directory, time_created) VALUES ('s2', 'p1', '/tmp', 2)",
            [],
        )?;
    }
    let d4 = detect_opencode_schema_short_tx(&pool, &dual_db, &cfg)?.map_err(|r| r.to_string())?;
    assert_eq!(d4.version, OpencodeSchemaVersion::V2);

    // 4. Unrecognized DB -> structured storage error
    let bad_db = tmp.path().join("unknown.db");
    {
        let c = Connection::open(&bad_db)?;
        c.execute_batch("CREATE TABLE unrelated (id TEXT PRIMARY KEY);")?;
    }
    let err = match detect_opencode_schema_short_tx(&pool, &bad_db, &cfg) {
        Ok(other) => return Err(format!("expected schema error, got {other:?}").into()),
        Err(e) => e,
    };
    assert!(
        matches!(
            err,
            RsvuError::Storage {
                category: "opencode_schema",
                ..
            }
        ),
        "unexpected error: {err:?}"
    );
    Ok(())
}

#[test]
fn v2_user_message_and_tool_part_parsers_handle_v2_shapes_and_bounding()
-> Result<(), Box<dyn std::error::Error>> {
    let wrong_meta = OpencodeMessageMeta {
        message_id: "msg-u1".to_owned(),
        session_id: "other-sess".to_owned(),
        role: "assistant".to_owned(),
        workdir: Some(Path::new("/wrong").to_path_buf()),
        created_at: Some(999),
    };
    let part_u1 = MessageId::parse("v2m:msg-u1")?;
    let msg_u1 = MessageId::parse("msg-u1")?;
    let sess_1 = SessionId::parse("sess-1")?;
    let parsed_user = parse_opencode_v2_user_message_json(
        &part_u1,
        &msg_u1,
        &sess_1,
        Some(1_765_600_000_000),
        &json!({
            "text": "Decided: use keyset pagination.",
            "files": [
                "/tmp/repo/.env",
                {"path": "/tmp/repo/.ssh/id_ed25519", "mime": "text/plain"}
            ]
        })
        .to_string(),
        Some(&wrong_meta),
        Some(Path::new("/tmp/repo")),
        1_765_600_100,
    )
    .ok_or("expected user message")?;
    assert_eq!(parsed_user.role, "user");
    assert_eq!(parsed_user.created_at, 1_765_600_000);
    assert_eq!(
        parsed_user.workdir_hint.as_deref(),
        Some(Path::new("/tmp/repo"))
    );
    assert_eq!(parsed_user.check_paths.len(), 2);

    assert!(
        parse_opencode_v2_user_message_json(
            &MessageId::parse("v2m:msg-empty")?,
            &MessageId::parse("msg-empty")?,
            &sess_1,
            Some(100),
            r#"{"text":"   "}"#,
            None,
            Some(Path::new("/tmp/repo")),
            100,
        )
        .is_none()
    );

    let msg_a1 = MessageId::parse("msg-a1")?;
    let msg_meta = parse_opencode_v2_message_meta(
        &msg_a1,
        &sess_1,
        Some("assistant"),
        Some(1_765_600_010_000),
        r#"{"agent":"build"}"#,
    );
    assert_eq!(msg_meta.role, "assistant");

    let tool_json = json!({
        "type": "tool",
        "id": "call_v2_shell",
        "name": "shell",
        "state": {
            "status": "completed",
            "input": {"command": "cargo test --workspace"},
            "content": [
                {"type": "text", "text": "test result: ok. 12 passed"},
                {"type": "image", "mime": "image/png", "uri": "data:image/png;base64,AAAA"}
            ],
            "metadata": {"exit": 0}
        }
    })
    .to_string();
    let parsed_tool = parse_opencode_part_json_with_hints(
        &MessageId::parse("v2p:msg-a1:0")?,
        &msg_a1,
        &sess_1,
        Some(1_765_600_010_000),
        &tool_json,
        Some(&msg_meta),
        Some(Path::new("/tmp/repo")),
        1_765_600_100,
        Some("tool"),
        Some("call_v2_shell"),
    )
    .ok_or("expected tool part")?;
    assert_eq!(parsed_tool.role, "tool");
    assert!(parsed_tool.raw_text.contains("test result: ok"));
    assert!(!parsed_tool.raw_text.contains("data:image/png"));
    assert_eq!(parsed_tool.actions.len(), 1);
    assert_eq!(parsed_tool.actions[0].action_id, "call_v2_shell");
    assert_eq!(parsed_tool.actions[0].action_kind, "command");
    assert_eq!(parsed_tool.actions[0].exit_code, Some(0));

    let err_tool = parse_opencode_part_json_with_hints(
        &MessageId::parse("v2p:msg-a1:1")?,
        &msg_a1,
        &sess_1,
        Some(1_765_600_011_000),
        &json!({
            "name": "edit",
            "state": {
                "status": "error",
                "input": {"path": "src/lib.rs"},
                "error": {"message": "permission denied"}
            }
        })
        .to_string(),
        Some(&msg_meta),
        Some(Path::new("/tmp/repo")),
        1_765_600_100,
        Some("tool"),
        Some("call_edit_1"),
    )
    .ok_or("expected error tool")?;
    assert_eq!(err_tool.actions[0].action_kind, "edit");
    assert_eq!(err_tool.actions[0].exit_code, Some(1));
    assert!(err_tool.raw_text.contains("permission denied"));

    // Oversized UTF-8 tool output must redact secrets first and truncate to <= 64 KiB safely.
    let tmp = tempfile::tempdir()?;
    let repo = tmp.path().join("repo");
    std::fs::create_dir_all(&repo)?;
    let big_body = format!(
        "sk-ant-api03-1234567890abcdef1234567890abcdef {}",
        "日志输出片段".repeat(8000)
    );
    let big_tool = parse_opencode_part_json_with_hints(
        &MessageId::parse("v2p:msg-a1:2")?,
        &msg_a1,
        &sess_1,
        Some(1_765_600_012),
        &json!({
            "type": "tool",
            "name": "shell",
            "state": {
                "status": "completed",
                "input": {"command": "cat big.log"},
                "content": [{"type": "text", "text": big_body}],
                "metadata": {"exit": 0}
            }
        })
        .to_string(),
        Some(&msg_meta),
        Some(&repo),
        1_765_600_100,
        Some("tool"),
        None,
    )
    .ok_or("expected big tool")?;
    let (staged, _) = stage_opencode_part(
        &big_tool,
        &OpencodeIngestOptions::default(),
        &ExclusionPolicy::with_standard_defaults(),
        &Redactor::new_default()?,
        1,
    )?
    .ok_or("expected staged big tool")?;
    assert!(staged.redacted_content.len() <= 64 * 1024);
    assert!(!staged.redacted_content.contains("sk-ant-api03-"));
    assert!(staged.redacted_content.contains("[REDACTED:"));
    assert_eq!(SessionId::parse("sess-1")?.as_str(), "sess-1");

    // Excluded file:// URL and percent-encoded path attachments must be decoded and rejected.
    let confidential_dir = repo.join("confidential");
    std::fs::create_dir_all(&confidential_dir)?;
    let mut custom_excl = ExclusionPolicy::with_standard_defaults();
    custom_excl.add_excluded_prefix("excl-conf", confidential_dir.clone());
    let file_uri = format!(
        "FILE://localhost{}/report%20one.txt",
        confidential_dir.display()
    );
    let pct_uri = format!("file://{}/%2Essh/id_ed25519?raw=1#frag", repo.display());
    for (idx, attachment) in [json!({"url": file_uri}), json!({"url": pct_uri})]
        .into_iter()
        .enumerate()
    {
        let msg_id = MessageId::parse(&format!("msg-excl-{idx}"))?;
        let part_id = MessageId::parse(&format!("v2m:msg-excl-{idx}"))?;
        let parsed = parse_opencode_v2_user_message_json(
            &part_id,
            &msg_id,
            &sess_1,
            Some(1_765_600_020),
            &json!({"text": "Must not be persisted", "files": [attachment]}).to_string(),
            None,
            Some(&repo),
            1_765_600_100,
        )
        .ok_or("expected parsed excluded message")?;
        let staged_opt = stage_opencode_part(
            &parsed,
            &OpencodeIngestOptions::default(),
            &custom_excl,
            &Redactor::new_default()?,
            99,
        )?;
        assert!(
            staged_opt.is_none(),
            "file:// or percent-encoded excluded attachment must be blocked before staging"
        );
    }

    // Non-ASCII multibyte paths splitting byte offset 7 must never panic.
    let unicode_msg_id = MessageId::parse("msg-unicode-path")?;
    let unicode_part_id = MessageId::parse("v2m:msg-unicode-path")?;
    let parsed_unicode = parse_opencode_v2_user_message_json(
        &unicode_part_id,
        &unicode_msg_id,
        &sess_1,
        Some(1_765_600_030),
        &json!({
            "text": "Non-ASCII attachment check",
            "files": ["/tmp/报告.txt", {"url": "FILE:///tmp/报告%20目录/note.md"}]
        })
        .to_string(),
        None,
        Some(&repo),
        1_765_600_100,
    )
    .ok_or("expected parsed unicode attachment message")?;
    assert!(
        parsed_unicode
            .check_paths
            .iter()
            .any(|p| p == "/tmp/报告.txt")
    );
    assert!(
        parsed_unicode
            .check_paths
            .iter()
            .any(|p| p == "/tmp/报告 目录/note.md")
    );
    Ok(())
}

#[test]
fn v2_cursor_tiny_batch_pagination_matches_full_scan() -> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let pool = open_test_pool(tmp.path())?;
    let db = tmp.path().join("v2_page.db");
    let conn = Connection::open(&db)?;
    conn.execute_batch(
        "CREATE TABLE project (id TEXT PRIMARY KEY, worktree TEXT);
         CREATE TABLE session_v2 (id TEXT PRIMARY KEY, project_id TEXT, directory TEXT, path TEXT, time_created INTEGER);
         CREATE TABLE session_message (id TEXT PRIMARY KEY, session_id TEXT, type TEXT, seq INTEGER, time_created INTEGER, data TEXT);
         CREATE TABLE session_part (message_id TEXT, session_id TEXT, ordinal INTEGER, type TEXT, call_id TEXT, time_created INTEGER, data TEXT, PRIMARY KEY(message_id, ordinal));",
    )?;
    // Session 1: user, assistant with reasoning-only parts (skipped), assistant with 4 parts, idle (skipped), inline content assistant
    conn.execute(
        "INSERT INTO session_v2 VALUES ('s1', 'p1', '/tmp/r1', NULL, 100), ('s2', 'p1', '/tmp/r2', NULL, 200)",
        [],
    )?;
    conn.execute(
        "INSERT INTO session_message VALUES
         ('m1', 's1', 'user', 1, 101, ?1),
         ('m2', 's1', 'assistant', 2, 102, '{}'),
         ('m3', 's1', 'idle', 3, 103, '{\"outcome\":\"ok\"}'),
         ('m4', 's1', 'assistant', 4, 104, '{}'),
         ('m5', 's1', 'assistant', 5, 105, ?2),
         ('m6', 's2', 'user', 1, 201, ?3)",
        params![
            json!({"text": "User q1"}).to_string(),
            json!({"content": [
                {"type": "reasoning", "text": "think"},
                {"type": "text", "text": "Inline reply 1"},
                {"type": "tool", "id": "ic1", "name": "read", "state": {"status": "completed", "input": {"path": "a.rs"}, "content": [{"type": "text", "text": "fn a(){}"}]}}
            ]}).to_string(),
            json!({"text": "User q2"}).to_string(),
        ],
    )?;
    // m2: 24 reasoning-only parts -> tests bounded per-tx scan & empty-page continuation without early EOF
    for ord in 0..24 {
        conn.execute(
            "INSERT INTO session_part VALUES ('m2', 's1', ?1, 'reasoning', NULL, 102, ?2)",
            params![
                ord,
                json!({"type": "reasoning", "text": "hidden"}).to_string()
            ],
        )?;
    }
    // m4: mixed reasoning + text + tool parts across batch boundaries
    conn.execute(
        "INSERT INTO session_part VALUES
         ('m4', 's1', 0, 'reasoning', NULL, 104, '{\"type\":\"reasoning\",\"text\":\"r0\"}'),
         ('m4', 's1', 1, 'text', NULL, 104, '{\"type\":\"text\",\"text\":\"Answer 1\"}'),
         ('m4', 's1', 2, 'tool', 'c2', 104, '{\"type\":\"tool\",\"id\":\"c2\",\"name\":\"shell\",\"state\":{\"status\":\"completed\",\"input\":{\"command\":\"echo hi\"},\"content\":[{\"type\":\"text\",\"text\":\"hi\"}]}}'),
         ('m4', 's1', 3, 'text', NULL, 104, '{\"type\":\"text\",\"text\":\"Answer 2\"}')",
        [],
    )?;

    let schema = detect_opencode_schema_short_tx(&pool, &db, &ExternalOpenConfig::default())?
        .map_err(|r| r.to_string())?;

    let collect_all = |max_rows: usize,
                       max_bytes: usize|
     -> Result<Vec<ExternalRow>, Box<dyn std::error::Error>> {
        let mut cursor = OpencodeV2PageCursor::new(None);
        let mut acc = Vec::new();
        while let Some(page) =
            read_opencode_v2_next_page(&conn, &schema, &mut cursor, max_rows, max_bytes)
                .map_err(RsvuError::from)?
        {
            acc.extend(page);
        }
        Ok(acc)
    };

    let full = collect_all(256, 2 * 1024 * 1024)?;
    let step1 = collect_all(1, 1024)?;
    let step2 = collect_all(2, 1024)?;
    assert_eq!(full.len(), 7);
    assert_eq!(step1, full);
    assert_eq!(step2, full);
    Ok(())
}

#[test]
fn v2_cursor_enforces_byte_budget_while_fetching_large_messages()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let pool = open_test_pool(tmp.path())?;
    let db = tmp.path().join("v2_big_msgs.db");
    let conn = Connection::open(&db)?;
    conn.execute_batch(
        "CREATE TABLE project (id TEXT PRIMARY KEY, worktree TEXT);
         CREATE TABLE session_v2 (id TEXT PRIMARY KEY, project_id TEXT, directory TEXT, path TEXT, time_created INTEGER);
         CREATE TABLE session_message (id TEXT PRIMARY KEY, session_id TEXT, type TEXT, seq INTEGER, time_created INTEGER, data TEXT);
         CREATE TABLE session_part (message_id TEXT, session_id TEXT, ordinal INTEGER, type TEXT, call_id TEXT, time_created INTEGER, data TEXT, PRIMARY KEY(message_id, ordinal));",
    )?;
    conn.execute(
        "INSERT INTO session_v2 VALUES ('s1', 'p1', '/tmp/r1', NULL, 100)",
        [],
    )?;
    let big_text = "x".repeat(128 * 1024);
    for seq in 1..=6_i64 {
        let mid = format!("big-m-{seq}");
        let payload = json!({"content": [{"type": "text", "text": big_text}]}).to_string();
        conn.execute(
            "INSERT INTO session_message VALUES (?1, 's1', 'assistant', ?2, ?3, ?4)",
            params![mid, seq, 100 + seq, payload],
        )?;
    }

    let schema = detect_opencode_schema_short_tx(&pool, &db, &ExternalOpenConfig::default())?
        .map_err(|r| r.to_string())?;
    let mut cursor = OpencodeV2PageCursor::new(None);
    let mut pages = Vec::new();
    while let Some(page) = read_opencode_v2_next_page(&conn, &schema, &mut cursor, 256, 64 * 1024)
        .map_err(RsvuError::from)?
    {
        assert_eq!(
            page.len(),
            1,
            "each oversized message must flush as its own 1-row page"
        );
        pages.push(page);
    }
    assert_eq!(
        pages.len(),
        6,
        "stopped_by_budget must not trigger early EOF"
    );
    Ok(())
}
