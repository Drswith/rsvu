//! Comprehensive deterministic regression tests covering PR #5 Round-1 & Round-2 audit findings.

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::sync::Mutex;

use rsvu_core::{ByteOffset, RsvuError, SourceId, resolve_scope};
use rsvu_ingest::{
    ExclusionPolicy, IngestFaultHook, IngestOptions, Redactor, fts5_code_zh_callback,
    ingest_codex_jsonl_file, ingest_codex_jsonl_file_with_options,
};
use rsvu_storage::{
    CustomTokenizer, MemoryBudget, StoragePool, TokenizerKind, load_source_cursor,
    read_project_version, verify_fts_integrity,
};

static REGRESSION_TEST_LOCK: Mutex<()> = Mutex::new(());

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
fn p0_1_excluded_session_persists_across_reopen_blocks_inline_cwd_and_reconciles_legacy_cursor()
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

    // Chunk 1: excluded session_meta -> commits active_excluded = true in db_cursor.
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
        assert!(out1.committed_offset.as_u64() > 0);
    }

    // Reopen & append: (a) no cwd msg, (b) same excluded session WITH explicit valid cwd (must still block!), (c) function_call.
    let msg_no_cwd = serde_json::json!({
        "timestamp": "2026-12-10T09:00:05Z",
        "type": "response_item",
        "payload": { "type": "message", "id": "leak-1", "role": "user", "content": [{"type": "input_text", "text": "private ssh key note"}] }
    });
    let msg_bypass_cwd = serde_json::json!({
        "timestamp": "2026-12-10T09:00:06Z",
        "type": "response_item",
        "session_id": "sess-secret",
        "cwd": repo.to_string_lossy(),
        "payload": { "type": "message", "id": "leak-bypass", "role": "user", "content": [{"type": "input_text", "text": "attempt bypass via valid cwd"}] }
    });
    let call = serde_json::json!({
        "timestamp": "2026-12-10T09:00:07Z",
        "type": "response_item",
        "payload": { "type": "function_call", "call_id": "leak-c1", "name": "exec_command", "arguments": "{\"cmd\":\"cat id_rsa\"}" }
    });
    OpenOptions::new()
        .append(true)
        .open(&jsonl)?
        .write_all(format!("{msg_no_cwd}\n{msg_bypass_cwd}\n{call}\n").as_bytes())?;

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

    // Now simulate legacy parser_version=1 / NULL db_cursor upgrade -> MUST trigger full reconciliation.
    pool2.with_writer(|w| {
        w.execute(
            "UPDATE source_progress SET parser_version = 1, db_cursor = NULL WHERE source_id = 'excl-resume.jsonl'",
            [],
        )
        .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        Ok(())
    })?;
    let upgraded = ingest_codex_jsonl_file(
        &pool2,
        &jsonl,
        &src,
        &default_scope,
        &exclusion,
        &redactor,
        102,
    )?;
    assert!(upgraded.reconciled);

    // Switching explicitly to a new allowed session resumes normal ingestion.
    let ok_meta = serde_json::json!({
        "timestamp": "2026-12-10T09:00:08Z",
        "type": "session_meta",
        "payload": { "session_id": "sess-public", "cwd": repo.to_string_lossy() }
    });
    let ok_msg = serde_json::json!({
        "timestamp": "2026-12-10T09:00:09Z",
        "type": "response_item",
        "payload": { "type": "message", "id": "ok-1", "role": "user", "content": [{"type": "input_text", "text": "allowed public message"}] }
    });
    OpenOptions::new()
        .append(true)
        .open(&jsonl)?
        .write_all(format!("{ok_meta}\n{ok_msg}\n").as_bytes())?;
    let out3 = ingest_codex_jsonl_file(
        &pool2,
        &jsonl,
        &src,
        &default_scope,
        &exclusion,
        &redactor,
        103,
    )?;
    assert_eq!(out3.commit.messages_upserted, 1);

    pool2.with_reader(|r| {
        let m_cnt: i64 = r
            .query_row("SELECT COUNT(*) FROM messages", [], |row| row.get(0))
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        let a_cnt: i64 = r
            .query_row("SELECT COUNT(*) FROM actions", [], |row| row.get(0))
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        assert_eq!((m_cnt, a_cnt), (1, 0));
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

    fs::write(&jsonl, mk_lines("oldbatch", 8))?;
    let pool = open_code_zh_pool(&db_path)?;
    assert_eq!(
        ingest_codex_jsonl_file(&pool, &jsonl, &src, &scope, &exclusion, &redactor, 10)?
            .commit
            .messages_upserted,
        8
    );

    fs::write(&jsonl, mk_lines("newbatch", 5))?;

    for hook in [
        IngestFaultHook::AbortAfterFirstReconcileBatch,
        IngestFaultHook::AbortBeforeReconcilePurge,
    ] {
        let err = ingest_codex_jsonl_file_with_options(
            &pool,
            &jsonl,
            &src,
            &scope,
            &exclusion,
            &redactor,
            11,
            &IngestOptions {
                batch_size: 2,
                default_workdir: None,
                path_prefix_remap: None,
                fault_hook: hook,
            },
        );
        assert!(matches!(err, Err(RsvuError::Cancelled)));
    }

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
            ..IngestOptions::default()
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
        assert_eq!((total, stale, fresh), (5, 0, 5));
        Ok(())
    })?;
    Ok(())
}

#[test]
fn p1_all_clean_session_action_symlink_future_event_trailing_blanks_and_migration()
-> Result<(), Box<dyn std::error::Error>> {
    let _guard = REGRESSION_TEST_LOCK.lock().map_err(|_| "poisoned")?;
    let tmp = tempfile::tempdir()?;
    let repo_a = tmp.path().join("repo_a");
    let wt_b = tmp.path().join("wt_b");
    let secret_ssh = tmp.path().join("real_ssh_hidden/.ssh");
    let symlink_abs = tmp.path().join("innocent_alias");
    let symlink_rel = repo_a.join("rel_alias");
    fs::create_dir_all(repo_a.join(".git"))?;
    fs::create_dir_all(wt_b.join(".git"))?;
    fs::create_dir_all(&secret_ssh)?;
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(&secret_ssh, &symlink_abs)?;
        std::os::unix::fs::symlink(&secret_ssh, &symlink_rel)?;
    }

    let scope_a = resolve_scope(&repo_a)?;
    let scope_b = resolve_scope(&wt_b)?;
    let pool = open_code_zh_pool(&tmp.path().join("p1_suite.db"))?;
    let redactor = Redactor::new_default()?;
    let exclusion = ExclusionPolicy::with_standard_defaults();

    let mixed = tmp.path().join("mixed.jsonl");
    let lines = [
        // P1-2 (round 2): unknown event type with arbitrary action schema MUST NOT abort parse!
        r#"{"timestamp":"2026-12-10T09:00:00Z","type":"future_event","action":{"operation":"noop"}}"#,
        r#"{"timestamp":"2026-12-10T09:00:01Z","type":"turn_context","payload":{"cwd":"/tmp"}}"#,
        // P1-1: unresolvable explicit cwd MUST NOT leak into repo_a
        r#"{"timestamp":"2026-12-10T09:00:02Z","type":"session_meta","payload":{"session_id":"s-bad-cwd","cwd":"/nonexistent/rsvu/missing/repo"}}"#,
        r#"{"timestamp":"2026-12-10T09:00:03Z","type":"response_item","payload":{"type":"message","id":"bad-1","role":"user","content":[{"type":"input_text","text":"orphan must not enter repo_a"}]}}"#,
        // Start clean allowed session rooted at `repo_a` BEFORE testing inline/command exclusions!
        &serde_json::json!({
            "timestamp": "2026-12-10T09:00:04Z",
            "type": "session_meta",
            "payload": { "session_id": "s-clean", "cwd": repo_a.to_string_lossy() }
        })
        .to_string(),
        // P1-6 / round-2 P1-1: clean session + clean text, but relative symlink alias in `action.rel_path` & absolute/relative symlink alias in command!
        r#"{"session_id":"s-clean","id":"clean-with-bad-rel","content":"normal looking prose","action":{"id":"a1","kind":"edit","rel_path":"rel_alias/key.pem","command":"echo hi"}}"#,
        &serde_json::json!({
            "timestamp": "2026-12-10T09:00:05Z",
            "type": "response_item",
            "payload": {
                "type": "function_call",
                "call_id": "c-cmd-sym",
                "name": "exec_command",
                "arguments": serde_json::json!({"cmd": format!("cat {}/id_rsa", symlink_abs.display())}).to_string()
            }
        })
        .to_string(),
        r#"{"timestamp":"2026-12-10T09:00:06Z","type":"response_item","payload":{"type":"function_call","name":"exec_command","call_id":"c-rel-cmd","arguments":"{\"cmd\":\"cat rel_alias/id_rsa\"}"}}"#,
        // Two missing-id outputs in same clean session -> both persist without overwriting!
        r#"{"timestamp":"2026-12-10T09:00:08Z","type":"response_item","payload":{"type":"function_call_output","call_id":"c1","output":"first tool output alpha"}}"#,
        r#"{"timestamp":"2026-12-10T09:00:09Z","type":"response_item","payload":{"type":"function_call_output","call_id":"c2","output":"second tool output beta"}}"#,
    ];
    // Append trailing blank lines (P2-2): persisted cursor MUST match `committed_offset == file_len`.
    let content = lines.join("\n") + "\n\n   \n";
    fs::write(&mixed, &content)?;
    let src_mixed = SourceId::parse("mixed.jsonl")?;
    let out = ingest_codex_jsonl_file(
        &pool, &mixed, &src_mixed, &scope_a, &exclusion, &redactor, 50,
    )?;
    assert_eq!(out.commit.messages_upserted, 2);
    assert_eq!(out.commit.actions_upserted, 0);
    assert_eq!(out.committed_offset, ByteOffset::new(content.len() as u64));
    let persisted_cur = pool
        .with_reader(|r| load_source_cursor(r, "codex", &src_mixed))?
        .ok_or("missing persisted cursor")?;
    assert_eq!(persisted_cur.byte_offset, out.committed_offset);

    // P1-2: Content identical while migrating scope (repo_a -> wt_b) & shifting byte_offset bumps BOTH scopes.
    let migrate = tmp.path().join("migrate.jsonl");
    let src_mig = SourceId::parse("migrate.jsonl")?;
    let mig_v1 = serde_json::json!({
        "session_id": "s-mig", "id": "m-mig", "turn_seq": 1, "role": "user",
        "cwd": repo_a.to_string_lossy(), "content": "identical decision content"
    });
    fs::write(&migrate, format!("{mig_v1}\n"))?;
    let _ = ingest_codex_jsonl_file(
        &pool, &migrate, &src_mig, &scope_a, &exclusion, &redactor, 60,
    )?;
    let va_1 =
        pool.with_reader(|r| read_project_version(r, &scope_a.repo_id, &scope_a.worktree_id))?;
    let vb_1 =
        pool.with_reader(|r| read_project_version(r, &scope_b.repo_id, &scope_b.worktree_id))?;

    let pad = serde_json::json!({
        "session_id": "s-mig", "id": "m-pad", "turn_seq": 0, "role": "user",
        "cwd": wt_b.to_string_lossy(), "content": "padding shifts byte_offset"
    });
    let mig_v2 = serde_json::json!({
        "session_id": "s-mig", "id": "m-mig", "turn_seq": 1, "role": "user",
        "cwd": wt_b.to_string_lossy(), "content": "identical decision content"
    });
    let expected_offset = (format!("{pad}\n")).len() as i64;
    fs::write(&migrate, format!("{pad}\n{mig_v2}\n"))?;
    let _ = ingest_codex_jsonl_file(
        &pool, &migrate, &src_mig, &scope_a, &exclusion, &redactor, 61,
    )?;
    let va_2 =
        pool.with_reader(|r| read_project_version(r, &scope_a.repo_id, &scope_a.worktree_id))?;
    let vb_2 =
        pool.with_reader(|r| read_project_version(r, &scope_b.repo_id, &scope_b.worktree_id))?;
    assert!(va_2.local > va_1.local && vb_2.local > vb_1.local);

    pool.with_reader(|r| {
        let (sr, sw, so): (String, String, i64) = r
            .query_row(
                "SELECT repo_id, worktree_id, byte_offset FROM messages WHERE message_id = 'm-mig'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        assert_eq!(
            (sr.as_str(), sw.as_str(), so),
            (
                scope_b.repo_id.as_str(),
                scope_b.worktree_id.as_str(),
                expected_offset
            )
        );
        Ok(())
    })?;
    Ok(())
}

#[test]
fn p1_7_deterministic_nomem_halving_and_p2_2_external_content_corruption_detection()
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

    let mut payload = String::new();
    for i in 0..4 {
        let line = serde_json::json!({
            "session_id": "s-oom",
            "id": format!("oom-{i}"),
            "turn_seq": i + 1,
            "role": "user",
            "content": format!("message_{i} deterministic halving token_{i}")
        });
        payload.push_str(&line.to_string());
        payload.push('\n');
    }
    fs::write(&jsonl, &payload)?;

    // Deterministically trigger SQLITE_NOMEM on the initial 4-message batch -> forces halving to 2 + 2.
    let outcome = ingest_codex_jsonl_file_with_options(
        &pool,
        &jsonl,
        &src,
        &scope,
        &exclusion,
        &redactor,
        200,
        &IngestOptions {
            batch_size: 4,
            default_workdir: None,
            path_prefix_remap: None,
            fault_hook: IngestFaultHook::InjectSingleBatchNoMemOnce,
        },
    )?;
    assert_eq!(outcome.commit.messages_upserted, 4);
    assert_eq!(
        outcome.committed_offset,
        ByteOffset::new(payload.len() as u64)
    );
    pool.with_writer(verify_fts_integrity)?;

    // P2-2: Out-of-band external content table mutation MUST fail `integrity-check(1)`.
    pool.with_writer(|w| {
        w.execute(
            "UPDATE messages SET redacted_content = 'tampered out of band' WHERE message_id = 'oom-0'",
            [],
        )
        .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        Ok(())
    })?;
    assert!(pool.with_writer(verify_fts_integrity).is_err());
    Ok(())
}
