//! Comprehensive regression tests covering PR #5 P0/P1/P2 audit findings.

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::sync::Mutex;

static REGRESSION_TEST_LOCK: Mutex<()> = Mutex::new(());

use rsvu_core::{ByteOffset, RsvuError, SourceId, resolve_scope};
use rsvu_ingest::{
    ExclusionPolicy, IngestFaultHook, IngestOptions, Redactor, fts5_code_zh_callback,
    ingest_codex_jsonl_file, ingest_codex_jsonl_file_with_options,
};
use rsvu_sqlite_ffi::{configure_and_verify_heap_limits, current_heap_limits};
use rsvu_storage::{
    CustomTokenizer, MemoryBudget, StoragePool, TokenizerKind, read_project_version,
    verify_fts_integrity,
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
fn p0_1_excluded_session_persists_across_chunked_resumes_and_pool_reopen()
-> Result<(), Box<dyn std::error::Error>> {
    let _guard = REGRESSION_TEST_LOCK.lock().map_err(|_| "poisoned")?;
    let tmp = tempfile::tempdir()?;
    let db_path = tmp.path().join("p0_1.db");
    let repo = tmp.path().join("valid-repo");
    let ssh_dir = tmp.path().join("home/.ssh");
    fs::create_dir_all(repo.join(".git"))?;
    fs::create_dir_all(&ssh_dir)?;
    let default_scope = resolve_scope(&repo)?;
    let redactor = Redactor::new_default()?;
    let exclusion = ExclusionPolicy::with_standard_defaults();
    let src = SourceId::parse("excl-resume.jsonl")?;
    let jsonl = tmp.path().join("excl-resume.jsonl");

    // Chunk 1: only excluded session_meta -> must persist active_excluded = true in db_cursor.
    let meta = serde_json::json!({
        "timestamp": "2026-12-10T09:00:00Z",
        "type": "session_meta",
        "payload": { "session_id": "sess-secret", "cwd": ssh_dir.to_string_lossy() }
    });
    fs::write(&jsonl, format!("{meta}\n"))?;
    {
        let pool1 = open_code_zh_pool(&db_path)?;
        let out1 = ingest_codex_jsonl_file(
            &pool1,
            &jsonl,
            &src,
            &default_scope,
            &exclusion,
            &redactor,
            100,
        )?;
        assert!(!out1.excluded);
        assert!(out1.committed_offset.as_u64() > 0);
    }

    // Reopen pool (process restart simulation) & append messages/calls with NO inline cwd.
    let msg = serde_json::json!({
        "timestamp": "2026-12-10T09:00:05Z",
        "type": "response_item",
        "payload": {
            "type": "message",
            "id": "leak-msg-1",
            "role": "user",
            "content": [{"type": "input_text", "text": "private ssh key note must never persist"}]
        }
    });
    let call = serde_json::json!({
        "timestamp": "2026-12-10T09:00:06Z",
        "type": "response_item",
        "payload": {
            "type": "function_call",
            "call_id": "leak-call-1",
            "name": "exec_command",
            "arguments": "{\"cmd\":\"cat id_rsa\"}"
        }
    });
    OpenOptions::new()
        .append(true)
        .open(&jsonl)?
        .write_all(format!("{msg}\n{call}\n").as_bytes())?;

    let pool2 = open_code_zh_pool(&db_path)?;
    let out2 = ingest_codex_jsonl_file(
        &pool2,
        &jsonl,
        &src,
        &default_scope,
        &exclusion,
        &redactor,
        101,
    )?;
    assert_eq!(out2.commit.messages_upserted, 0);
    assert_eq!(out2.commit.actions_upserted, 0);

    pool2.with_reader(|r| {
        let m_cnt: i64 = r
            .query_row("SELECT COUNT(*) FROM messages", [], |row| row.get(0))
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        let a_cnt: i64 = r
            .query_row("SELECT COUNT(*) FROM actions", [], |row| row.get(0))
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        let f_cnt: i64 = r
            .query_row(
                "SELECT COUNT(*) FROM fts_messages WHERE fts_messages MATCH 'private'",
                [],
                |row| row.get(0),
            )
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        assert_eq!((m_cnt, a_cnt, f_cnt), (0, 0, 0));
        Ok(())
    })?;
    Ok(())
}

#[test]
fn p0_2_multibatch_reconcile_crash_before_purge_recovers_completely()
-> Result<(), Box<dyn std::error::Error>> {
    let _guard = REGRESSION_TEST_LOCK.lock().map_err(|_| "poisoned")?;
    let tmp = tempfile::tempdir()?;
    let db_path = tmp.path().join("p0_2.db");
    let repo = tmp.path().join("repo");
    fs::create_dir_all(repo.join(".git"))?;
    let scope = resolve_scope(&repo)?;
    let redactor = Redactor::new_default()?;
    let exclusion = ExclusionPolicy::with_standard_defaults();
    let src = SourceId::parse("reconcile.jsonl")?;
    let jsonl = tmp.path().join("reconcile.jsonl");

    let mk_lines = |prefix: &str, count: usize| -> String {
        let mut s = String::new();
        for i in 0..count {
            let line = serde_json::json!({
                "session_id": "s-rec",
                "id": format!("{prefix}-{i}"),
                "turn_seq": i + 1,
                "role": "user",
                "content": format!("{prefix} unique token_{prefix}_{i}")
            });
            s.push_str(&line.to_string());
            s.push('\n');
        }
        s
    };

    // Initial 8 messages.
    fs::write(&jsonl, mk_lines("oldbatch", 8))?;
    let pool = open_code_zh_pool(&db_path)?;
    let init = ingest_codex_jsonl_file(&pool, &jsonl, &src, &scope, &exclusion, &redactor, 10)?;
    assert_eq!(init.commit.messages_upserted, 8);

    // Truncate & rewrite with 5 brand new messages, batch_size = 2 -> 3 batches.
    fs::write(&jsonl, mk_lines("newbatch", 5))?;

    // Crash 1: right after first intermediate batch.
    let err1 = ingest_codex_jsonl_file_with_options(
        &pool,
        &jsonl,
        &src,
        &scope,
        &exclusion,
        &redactor,
        11,
        &IngestOptions {
            batch_size: 2,
            path_prefix_remap: None,
            fault_hook: IngestFaultHook::AbortAfterFirstReconcileBatch,
        },
    );
    assert!(matches!(err1, Err(RsvuError::Cancelled)));

    // Crash 2: after all batches staged, right before purge_source_rows_except.
    let err2 = ingest_codex_jsonl_file_with_options(
        &pool,
        &jsonl,
        &src,
        &scope,
        &exclusion,
        &redactor,
        12,
        &IngestOptions {
            batch_size: 2,
            path_prefix_remap: None,
            fault_hook: IngestFaultHook::AbortBeforeReconcilePurge,
        },
    );
    assert!(matches!(err2, Err(RsvuError::Cancelled)));

    // Recovery run with default options (even across reopened pool!): MUST detect reconciling state & purge all 8 old rows!
    drop(pool);
    let reopened = open_code_zh_pool(&db_path)?;
    let rec = ingest_codex_jsonl_file_with_options(
        &reopened,
        &jsonl,
        &src,
        &scope,
        &exclusion,
        &redactor,
        13,
        &IngestOptions {
            batch_size: 2,
            path_prefix_remap: None,
            fault_hook: IngestFaultHook::None,
        },
    )?;
    assert!(rec.reconciled);
    assert_eq!(rec.commit.messages_deleted, 8);

    reopened.with_writer(verify_fts_integrity)?;
    reopened.with_reader(|r| {
        let total: i64 = r
            .query_row("SELECT COUNT(*) FROM messages", [], |row| row.get(0))
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        let stale: i64 = r
            .query_row(
                "SELECT COUNT(*) FROM fts_messages WHERE fts_messages MATCH 'oldbatch'",
                [],
                |row| row.get(0),
            )
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        let fresh: i64 = r
            .query_row(
                "SELECT COUNT(*) FROM fts_messages WHERE fts_messages MATCH 'newbatch'",
                [],
                |row| row.get(0),
            )
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        assert_eq!(total, 5);
        assert_eq!(stale, 0);
        assert_eq!(fresh, 5);
        Ok(())
    })?;
    Ok(())
}

#[test]
fn p1_1_2_3_4_6_scope_isolation_migration_missing_ids_unknown_events_and_symlinks()
-> Result<(), Box<dyn std::error::Error>> {
    let _guard = REGRESSION_TEST_LOCK.lock().map_err(|_| "poisoned")?;
    let tmp = tempfile::tempdir()?;
    let repo_a = tmp.path().join("repo_a");
    let wt_b = tmp.path().join("wt_b");
    let secret_ssh = tmp.path().join("real_ssh_hidden/.ssh");
    let symlink_alias = tmp.path().join("innocent_alias");
    fs::create_dir_all(repo_a.join(".git"))?;
    fs::create_dir_all(wt_b.join(".git"))?;
    fs::create_dir_all(&secret_ssh)?;
    #[cfg(unix)]
    std::os::unix::fs::symlink(&secret_ssh, &symlink_alias)?;

    let scope_a = resolve_scope(&repo_a)?;
    let scope_b = resolve_scope(&wt_b)?;
    let pool = open_code_zh_pool(&tmp.path().join("p1_suite.db"))?;
    let redactor = Redactor::new_default()?;
    let exclusion = ExclusionPolicy::with_standard_defaults();

    // P1-1 + P1-4 + P1-6 checks in a single mixed source
    let mixed = tmp.path().join("mixed.jsonl");
    let lines = [
        // P1-4: unknown event_msg & turn_context MUST be ignored
        r#"{"timestamp":"2026-12-10T09:00:00Z","type":"event_msg","payload":{"kind":"heartbeat"}}"#,
        r#"{"timestamp":"2026-12-10T09:00:01Z","type":"turn_context","payload":{"cwd":"/tmp"}}"#,
        // P1-1: unresolvable explicit cwd MUST NOT leak into default_scope (repo_a)
        r#"{"timestamp":"2026-12-10T09:00:02Z","type":"session_meta","payload":{"session_id":"s-bad-cwd","cwd":"/nonexistent/rsvu/missing/repo"}}"#,
        r#"{"timestamp":"2026-12-10T09:00:03Z","type":"response_item","payload":{"type":"message","id":"bad-1","role":"user","content":[{"type":"input_text","text":"orphan must not enter repo_a"}]}}"#,
        // P1-6: symlink alias pointing to `.ssh` MUST be excluded
        &serde_json::json!({
            "session_id": "s-sym",
            "id": "sym-1",
            "cwd": symlink_alias.to_string_lossy(),
            "content": "via symlink to .ssh"
        })
        .to_string(),
        // P1-6: clean content but excluded action.rel_path & function_call args MUST be skipped
        r#"{"session_id":"s-act-priv","id":"clean-text","content":"normal looking prose","action":{"id":"a1","kind":"edit","rel_path":"packages/x/.private/secret_notes.md","command":"echo hi"}}"#,
        r#"{"timestamp":"2026-12-10T09:00:05Z","type":"session_meta","payload":{"session_id":"s-fc-priv","cwd":""}}"#,
        r#"{"timestamp":"2026-12-10T09:00:06Z","type":"response_item","payload":{"type":"function_call","name":"edit_file","arguments":"{\"path\":\".private/key.pem\",\"cmd\":\"cat .private/key.pem\"}"}}"#,
        // P1-3: two missing-id function_call_output lines in same session MUST NOT overwrite each other!
        &format!(
            "{{\"timestamp\":\"2026-12-10T09:00:07Z\",\"type\":\"session_meta\",\"payload\":{{\"session_id\":\"s-ok\",\"cwd\":\"{}\"}}}}",
            repo_a.display()
        ),
        r#"{"timestamp":"2026-12-10T09:00:08Z","type":"response_item","payload":{"type":"function_call_output","call_id":"c1","output":"first tool output alpha"}}"#,
        r#"{"timestamp":"2026-12-10T09:00:09Z","type":"response_item","payload":{"type":"function_call_output","call_id":"c2","output":"second tool output beta"}}"#,
    ];
    fs::write(&mixed, lines.join("\n") + "\n")?;
    let src_mixed = SourceId::parse("mixed.jsonl")?;
    let out = ingest_codex_jsonl_file(
        &pool, &mixed, &src_mixed, &scope_a, &exclusion, &redactor, 50,
    )?;
    assert_eq!(out.commit.messages_upserted, 2);
    assert_eq!(out.commit.actions_upserted, 0);

    // P1-2: Same message_id + identical content migrated from repo_a to wt_b & shifted byte_offset!
    let migrate = tmp.path().join("migrate.jsonl");
    let src_mig = SourceId::parse("migrate.jsonl")?;
    let mig_v1 = serde_json::json!({
        "session_id": "s-mig",
        "id": "m-mig",
        "turn_seq": 1,
        "role": "user",
        "cwd": repo_a.to_string_lossy(),
        "content": "identical decision content"
    });
    fs::write(&migrate, format!("{mig_v1}\n"))?;
    let _ = ingest_codex_jsonl_file(
        &pool, &migrate, &src_mig, &scope_a, &exclusion, &redactor, 60,
    )?;
    let va_1 =
        pool.with_reader(|r| read_project_version(r, &scope_a.repo_id, &scope_a.worktree_id))?;
    let vb_1 =
        pool.with_reader(|r| read_project_version(r, &scope_b.repo_id, &scope_b.worktree_id))?;

    // Rewrite file with leading pad line shifting offset + changing cwd to wt_b while content hash is identical!
    let pad = serde_json::json!({
        "session_id": "s-mig",
        "id": "m-pad",
        "turn_seq": 0,
        "role": "user",
        "cwd": wt_b.to_string_lossy(),
        "content": "padding shifts byte_offset"
    });
    let mig_v2 = serde_json::json!({
        "session_id": "s-mig",
        "id": "m-mig",
        "turn_seq": 1,
        "role": "user",
        "cwd": wt_b.to_string_lossy(),
        "content": "identical decision content"
    });
    let mig_v2_body = format!("{pad}\n{mig_v2}\n");
    let expected_offset = (format!("{pad}\n")).len() as i64;
    fs::write(&migrate, &mig_v2_body)?;
    let _ = ingest_codex_jsonl_file(
        &pool, &migrate, &src_mig, &scope_a, &exclusion, &redactor, 61,
    )?;

    let va_2 =
        pool.with_reader(|r| read_project_version(r, &scope_a.repo_id, &scope_a.worktree_id))?;
    let vb_2 =
        pool.with_reader(|r| read_project_version(r, &scope_b.repo_id, &scope_b.worktree_id))?;
    assert!(
        va_2.local > va_1.local,
        "old scope version must bump on migration"
    );
    assert!(
        vb_2.local > vb_1.local,
        "new scope version must bump on migration"
    );

    pool.with_reader(|r| {
        let (stored_repo, stored_wt, stored_off): (String, String, i64) = r
            .query_row(
                "SELECT repo_id, worktree_id, byte_offset FROM messages WHERE message_id = 'm-mig'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        assert_eq!(stored_repo, scope_b.repo_id.as_str());
        assert_eq!(stored_wt, scope_b.worktree_id.as_str());
        assert_eq!(stored_off, expected_offset);
        Ok(())
    })?;
    Ok(())
}

#[test]
fn p1_7_real_nomem_shrink_and_p2_2_corrupt_content_table_integrity_fail()
-> Result<(), Box<dyn std::error::Error>> {
    let _guard = REGRESSION_TEST_LOCK.lock().map_err(|_| "poisoned")?;
    let tmp = tempfile::tempdir()?;
    let repo = tmp.path().join("nomem-repo");
    fs::create_dir_all(repo.join(".git"))?;
    let scope = resolve_scope(&repo)?;
    let pool = open_code_zh_pool(&tmp.path().join("nomem.db"))?;
    let redactor = Redactor::new_default()?;
    let exclusion = ExclusionPolicy::with_standard_defaults();
    let src = SourceId::parse("nomem.jsonl")?;
    let jsonl = tmp.path().join("nomem.jsonl");

    // 4 moderate messages; tighten SQLite hard limit to force OOM on a large multi-row txn or verify clean cursor + replay.
    let mut payload = String::new();
    for i in 0..4 {
        let line = serde_json::json!({
            "session_id": "s-oom",
            "id": format!("oom-{i}"),
            "turn_seq": i + 1,
            "role": "user",
            "content": format!("message_{i} {}", "x".repeat(2048))
        });
        payload.push_str(&line.to_string());
        payload.push('\n');
    }
    fs::write(&jsonl, &payload)?;

    // Run under tight hard limit right above baseline to verify either shrink succeeds or clean fail-closed rollback with preserved cursor = 0, followed by clean replay.
    let snap = current_heap_limits();
    let used = u64::try_from(snap.memory_used_bytes.max(65_536))?;
    let _ = configure_and_verify_heap_limits(used + 8_192, used + 16_384)?;
    let oom_attempt = ingest_codex_jsonl_file_with_options(
        &pool,
        &jsonl,
        &src,
        &scope,
        &exclusion,
        &redactor,
        200,
        &IngestOptions {
            batch_size: 4,
            ..IngestOptions::default()
        },
    );
    let _ = configure_and_verify_heap_limits(32 * 1024 * 1024, 32 * 1024 * 1024);

    if let Err(err) = oom_attempt {
        assert!(matches!(err, RsvuError::SqliteNoMem { .. }));
    }

    // Restore default budget and replay idempotently; must reach exact 4 messages and full ByteOffset.
    let budget = MemoryBudget::default();
    let _ = configure_and_verify_heap_limits(
        budget.soft_heap_limit_bytes,
        budget.hard_heap_limit_bytes,
    )?;
    let replay = ingest_codex_jsonl_file(&pool, &jsonl, &src, &scope, &exclusion, &redactor, 201)?;
    assert_eq!(
        replay.committed_offset,
        ByteOffset::new(payload.len() as u64)
    );
    pool.with_writer(verify_fts_integrity)?;

    // P2-2: Desynchronize external content table (`messages`) directly without touching `fts_messages`;
    // `verify_fts_integrity` MUST detect the mismatch and fail!
    pool.with_writer(|w| {
        w.execute(
            "UPDATE messages SET redacted_content = 'tampered out of band' WHERE message_id = 'oom-0'",
            [],
        )
        .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        Ok(())
    })?;
    let corrupt_check = pool.with_writer(verify_fts_integrity);
    assert!(
        corrupt_check.is_err(),
        "external-content FTS5 integrity-check(1) must catch desynchronized messages row"
    );

    Ok(())
}
