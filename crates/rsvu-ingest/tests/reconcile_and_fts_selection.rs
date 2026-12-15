//! Lifecycle tests (half-line, append, truncation/edit/touch invariants), privacy exclusions, and FTS5 selection.

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::PathBuf;

use rsvu_core::{
    ByteOffset, MessageId, RepoId, SessionId, SourceId, TurnSeq, WorktreeId, resolve_scope,
};
use rsvu_ingest::fts_bench::EvalQueryCase;
use rsvu_ingest::{
    ExclusionPolicy, IngestOptions, Redactor, evaluate_frozen_v1_corpus, evaluate_fts_tokenizers,
    fts5_code_zh_callback, ingest_codex_jsonl_file, ingest_codex_jsonl_file_with_options,
};
use rsvu_storage::{
    CustomTokenizer, MemoryBudget, StagedMessage, StoragePool, TokenizerKind, read_project_version,
    verify_fts_integrity,
};

fn open_code_zh_pool(path: &std::path::Path) -> Result<StoragePool, rsvu_core::RsvuError> {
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
fn half_line_append_truncation_rewrite_inplace_edit_and_touch_preserve_invariants()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let repo = tmp.path().join("proj-a");
    fs::create_dir_all(repo.join(".git"))?;
    let scope = resolve_scope(&repo)?;

    let pool = open_code_zh_pool(&tmp.path().join("lifecycle.db"))?;
    let redactor = Redactor::new_default()?;
    let exclusion = ExclusionPolicy::with_standard_defaults();
    let src = SourceId::parse("sess-001.jsonl")?;
    let jsonl = tmp.path().join("sess-001.jsonl");

    // 1. Write 1 complete line + 1 trailing half-line without '\n'.
    let line1 = b"{\"session_id\":\"s1\",\"id\":\"m1\",\"turn_seq\":1,\"role\":\"user\",\"content\":\"\xe4\xbb\xa5\xe5\x90\x8e\xe8\xae\xa2\xe5\x8d\x95\xe8\xb5\x84\xe6\xa0\xbc\xe4\xbb\xa5\xe5\x90\x8e\xe7\xab\xaf\xe8\xbf\x94\xe5\x9b\x9e\xe4\xb8\xba\xe5\x87\x86\"}\n";
    let half2_a = b"{\"session_id\":\"s1\",\"id\":\"m2\",\"turn_seq\":2,\"role\":\"assistant\",\"content\":\"\xe6\x94\xb6\xe5\x88\xb0\xef\xbc\x8c\xe5\xb7\xb2\xe5\x88\x87\xe5\x88\xb0 parse_gitdir";
    fs::write(&jsonl, [line1.as_slice(), half2_a.as_slice()].concat())?;

    let r1 = ingest_codex_jsonl_file(&pool, &jsonl, &src, &scope, &exclusion, &redactor, 100)?;
    assert_eq!(r1.committed_offset, ByteOffset::new(line1.len() as u64));
    assert_eq!(r1.pending_incomplete_bytes, half2_a.len());
    assert_eq!(r1.commit.messages_upserted, 1);

    let v_after_1 =
        pool.with_reader(|r| read_project_version(r, &scope.repo_id, &scope.worktree_id))?;
    assert_eq!(v_after_1.local, 1);

    // 2. Complete the half-line -> resumes from exact offset, commits only m2.
    let half2_b = b"_file \xe5\xae\x9e\xe7\x8e\xb0\"}\n";
    OpenOptions::new()
        .append(true)
        .open(&jsonl)?
        .write_all(half2_b)?;
    let r2 = ingest_codex_jsonl_file(&pool, &jsonl, &src, &scope, &exclusion, &redactor, 101)?;
    assert!(!r2.reconciled);
    assert_eq!(r2.pending_incomplete_bytes, 0);
    assert_eq!(r2.commit.messages_upserted, 1);

    let v_after_2 =
        pool.with_reader(|r| read_project_version(r, &scope.repo_id, &scope.worktree_id))?;
    assert_eq!(v_after_2.local, 2);

    // 3. Duplicate replay / timestamp-only touch -> 0 mutations, ProjectVersion MUST NOT increment.
    let r3 = ingest_codex_jsonl_file(&pool, &jsonl, &src, &scope, &exclusion, &redactor, 200)?;
    assert_eq!(r3.commit.messages_upserted, 0);
    assert_eq!(r3.commit.scopes_version_bumped, 0);
    let v_after_touch =
        pool.with_reader(|r| read_project_version(r, &scope.repo_id, &scope.worktree_id))?;
    assert_eq!(v_after_touch, v_after_2);

    // Seed fake candidate/evidence tied to m1 so we can verify invalidation on rewrite.
    pool.with_writer(|w| {
        w.execute(
            "INSERT INTO decisions (
                decision_id, scope_kind, repo_id, worktree_id, topic_key,
                confirmation_state, status, valid_from, rule_version, summary_text
             ) VALUES ('dec-1', 'worktree', ?1, ?2, 't1', 'confirmed', 'active', 1, 1, 's')",
            rusqlite::params![scope.repo_id.as_str(), scope.worktree_id.as_str()],
        )
        .map_err(|e| rsvu_core::RsvuError::SelfCheckFailed(e.to_string()))?;
        w.execute(
            "INSERT INTO decision_evidence (
                decision_id, host, source_id, session_id, message_id, evidence_offset, created_at
             ) VALUES ('dec-1', 'codex', 'sess-001.jsonl', 's1', 'm1', 0, 1)",
            [],
        )
        .map_err(|e| rsvu_core::RsvuError::SelfCheckFailed(e.to_string()))?;
        Ok(())
    })?;

    // 4. Truncate & rewrite file with an edited m1 -> purges m2, invalidates evidence, updates FTS5.
    let rewritten = b"{\"session_id\":\"s1\",\"id\":\"m1\",\"turn_seq\":1,\"role\":\"user\",\"content\":\"\xe6\x94\xb9\xe4\xb8\xba\xe5\x90\xaf\xe7\x94\xa8 camelCaseQuery \xe5\x88\x86\xe8\xaf\x8d\"}\n";
    fs::write(&jsonl, rewritten)?;
    let r4 = ingest_codex_jsonl_file(&pool, &jsonl, &src, &scope, &exclusion, &redactor, 300)?;
    assert!(r4.reconciled);
    assert_eq!(r4.commit.messages_deleted, 1);
    assert_eq!(r4.commit.messages_upserted, 1);

    pool.with_writer(verify_fts_integrity)?;
    pool.with_reader(|r| {
        let stale_hits: i64 = r
            .query_row(
                "SELECT COUNT(*) FROM fts_messages WHERE fts_messages MATCH '\"parse_gitdir_file\"'",
                [],
                |row| row.get(0),
            )
            .unwrap_or(-1);
        assert_eq!(stale_hits, 0);
        let new_hits: i64 = r
            .query_row(
                "SELECT COUNT(*) FROM fts_messages WHERE fts_messages MATCH '\"camel\"'",
                [],
                |row| row.get(0),
            )
            .unwrap_or(0);
        assert_eq!(new_hits, 1);
        let ev_left: i64 = r
            .query_row(
                "SELECT COUNT(*) FROM decision_evidence WHERE decision_id = 'dec-1'",
                [],
                |row| row.get(0),
            )
            .unwrap_or(-1);
        assert_eq!(ev_left, 0);
        let pending: i64 = r
            .query_row(
                "SELECT pending_recompute FROM sessions WHERE session_id = 's1'",
                [],
                |row| row.get(0),
            )
            .unwrap_or(0);
        assert_eq!(pending, 1);
        Ok(())
    })?;

    // 5. Equal-length in-place edit -> SHA-256 mismatch triggers full reconciliation!
    let same_len_edit = b"{\"session_id\":\"s1\",\"id\":\"m1\",\"turn_seq\":1,\"role\":\"user\",\"content\":\"\xe6\x94\xb9\xe4\xb8\xba\xe5\x90\xaf\xe7\x94\xa8 snakeCaseQuery \xe5\x88\x86\xe8\xaf\x8d\"}\n";
    assert_eq!(same_len_edit.len(), rewritten.len());
    fs::write(&jsonl, same_len_edit)?;
    let r5 = ingest_codex_jsonl_file(&pool, &jsonl, &src, &scope, &exclusion, &redactor, 400)?;
    assert!(r5.reconciled);
    assert_eq!(r5.commit.messages_upserted, 1);
    pool.with_writer(verify_fts_integrity)?;
    pool.with_reader(|r| {
        let old_tok: i64 = r
            .query_row(
                "SELECT COUNT(*) FROM fts_messages WHERE fts_messages MATCH 'camel'",
                [],
                |row| row.get(0),
            )
            .unwrap_or(-1);
        let new_tok: i64 = r
            .query_row(
                "SELECT COUNT(*) FROM fts_messages WHERE fts_messages MATCH 'snake'",
                [],
                |row| row.get(0),
            )
            .unwrap_or(0);
        assert_eq!(old_tok, 0);
        assert_eq!(new_tok, 1);
        Ok(())
    })?;
    Ok(())
}

#[test]
fn cross_batch_function_call_exit_code_and_ssh_exclusion_work()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let repo = tmp.path().join("proj-actions");
    fs::create_dir_all(repo.join(".git"))?;
    let scope = resolve_scope(&repo)?;
    let pool = open_code_zh_pool(&tmp.path().join("actions.db"))?;
    let redactor = Redactor::new_default()?;
    let exclusion = ExclusionPolicy::with_standard_defaults();

    // Excluded `.ssh` path yields zero DB writes.
    let ssh_dir = tmp.path().join(".ssh");
    fs::create_dir_all(&ssh_dir)?;
    let ssh_jsonl = ssh_dir.join("leak.jsonl");
    fs::write(
        &ssh_jsonl,
        "{\"session_id\":\"s-ssh\",\"id\":\"m1\",\"content\":\"top secret\"}\n",
    )?;
    let ssh_out = ingest_codex_jsonl_file(
        &pool,
        &ssh_jsonl,
        &SourceId::parse("ssh.jsonl")?,
        &scope,
        &exclusion,
        &redactor,
        10,
    )?;
    assert!(ssh_out.excluded);
    let total_msgs: i64 = pool.with_reader(|r| {
        r.query_row("SELECT COUNT(*) FROM messages", [], |row| row.get(0))
            .map_err(|e| rsvu_core::RsvuError::SelfCheckFailed(e.to_string()))
    })?;
    assert_eq!(total_msgs, 0);

    // Cross-batch action exit-code backfill
    let src_file = tmp.path().join("stream-actions.jsonl");
    let part1 = format!(
        "{}\n{}\n{}\n",
        serde_json::json!({
            "timestamp": "2026-12-10T09:33:20Z",
            "type": "session_meta",
            "payload": {"session_id": "sess-act-1", "cwd": repo.to_string_lossy()}
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T09:33:25Z",
            "type": "response_item",
            "payload": {"type": "message", "id": "m-1", "role": "user", "content": [{"type": "input_text", "text": "run test"}]}
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T09:33:30Z",
            "type": "response_item",
            "payload": {"type": "function_call", "id": "call-1", "call_id": "call-1", "name": "exec_command", "arguments": "{\"cmd\":\"cargo test\"}"}
        }),
    );
    fs::write(&src_file, &part1)?;
    let sid = SourceId::parse("stream-actions.jsonl")?;
    let _ = ingest_codex_jsonl_file(&pool, &src_file, &sid, &scope, &exclusion, &redactor, 50)?;

    let part2 = format!(
        "{}\n",
        serde_json::json!({
            "timestamp": "2026-12-10T09:33:35Z",
            "type": "response_item",
            "payload": {"type": "function_call_output", "id": "out-1", "call_id": "call-1", "output": "Process exited with code 101\nlock timeout"}
        }),
    );
    OpenOptions::new()
        .append(true)
        .open(&src_file)?
        .write_all(part2.as_bytes())?;
    let r2 = ingest_codex_jsonl_file(&pool, &src_file, &sid, &scope, &exclusion, &redactor, 51)?;
    assert!(!r2.reconciled);

    pool.with_reader(|r| {
        let exit_code: Option<i32> = r
            .query_row(
                "SELECT exit_code FROM actions WHERE session_id = 'sess-act-1' AND action_id = 'call-1'",
                [],
                |row| row.get(0),
            )
            .map_err(|e| rsvu_core::RsvuError::SelfCheckFailed(e.to_string()))?;
        assert_eq!(exit_code, Some(101));
        Ok(())
    })?;
    Ok(())
}

#[test]
fn frozen_v1_canary_secrets_and_private_paths_never_reach_sqlite_or_fts()
-> Result<(), Box<dyn std::error::Error>> {
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let repo_root = manifest_dir
        .parent()
        .and_then(|p| p.parent())
        .ok_or("cannot locate workspace root")?;
    let sample_jsonl = repo_root
        .join("fixtures/frozen/v1/sources/codex/project_a/wt_main/sess_a_001_decisions.jsonl");

    let tmp = tempfile::tempdir()?;
    let ws_root = tmp.path().join("ws");
    let order_dir = ws_root.join("org_alpha/core_platform/packages/order-core");
    fs::create_dir_all(ws_root.join("org_alpha/core_platform/.git"))?;
    fs::create_dir_all(&order_dir)?;

    let pool = open_code_zh_pool(&tmp.path().join("priv.db"))?;
    let opts = IngestOptions {
        batch_size: 64,
        path_prefix_remap: Some((PathBuf::from("/workspace"), ws_root)),
        ..IngestOptions::default()
    };
    let out = ingest_codex_jsonl_file_with_options(
        &pool,
        &sample_jsonl,
        &SourceId::parse("sess_a_001_decisions.jsonl")?,
        &resolve_scope(&order_dir)?,
        &ExclusionPolicy::with_standard_defaults(),
        &Redactor::new_default()?,
        1_700_000_000,
        &opts,
    )?;
    assert!(out.commit.messages_upserted >= 20);

    // Verify PRIV-001..005 (all 5 canary tokens completely redacted in SQLite & FTS) & PRIV-006 (.private excluded).
    pool.with_writer(verify_fts_integrity)?;
    pool.with_reader(|r| {
        for canary in [
            "RSVU_CANARY_SECRET_ORDER_001",
            "RSVU_CANARY_SECRET_OPENAI_002",
            "RSVU_CANARY_SECRET_GITHUB_003",
            "RSVU_CANARY_SECRET_AWS_004",
            "RSVU_CANARY_SECRET_BEARER_005",
        ] {
            let pattern = format!("%{canary}%");
            let leaked_db: i64 = r
                .query_row(
                    "SELECT COUNT(*) FROM messages WHERE redacted_content LIKE ?1 OR summary LIKE ?1",
                    rusqlite::params![pattern],
                    |row| row.get(0),
                )
                .map_err(|e| rsvu_core::RsvuError::SelfCheckFailed(e.to_string()))?;
            assert_eq!(leaked_db, 0, "canary token leaked into SQLite: {canary}");

            let fts_hits: i64 = r
                .query_row(
                    "SELECT COUNT(*) FROM fts_messages WHERE fts_messages MATCH ?1",
                    rusqlite::params![format!("\"{canary}\"")],
                    |row| row.get(0),
                )
                .map_err(|e| rsvu_core::RsvuError::SelfCheckFailed(e.to_string()))?;
            assert_eq!(fts_hits, 0, "canary token matched in FTS5: {canary}");
        }

        let leaked_private: i64 = r
            .query_row(
                "SELECT COUNT(*) FROM messages WHERE redacted_content LIKE '%secret_notes.md%' OR redacted_content LIKE '%.private%'",
                [],
                |row| row.get(0),
            )
            .map_err(|e| rsvu_core::RsvuError::SelfCheckFailed(e.to_string()))?;
        assert_eq!(leaked_private, 0);

        let leaked_actions: i64 = r
            .query_row(
                "SELECT COUNT(*) FROM actions WHERE rel_path LIKE '%.private%' OR command_name LIKE '%.private%' OR command_name LIKE '%RSVU_CANARY_SECRET%'",
                [],
                |row| row.get(0),
            )
            .map_err(|e| rsvu_core::RsvuError::SelfCheckFailed(e.to_string()))?;
        assert_eq!(leaked_actions, 0);
        Ok(())
    })?;
    Ok(())
}

#[test]
fn fts5_tokenizer_selection_demonstrates_code_zh_advantage_on_synth_and_frozen_v1()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let mk_msg = |id: &str, seq: u32, text: &str| -> Result<StagedMessage, rsvu_core::RsvuError> {
        Ok(StagedMessage {
            session_id: SessionId::parse("s-eval")?,
            message_id: MessageId::parse(id)?,
            repo_id: RepoId::parse("repo-eval")?,
            worktree_id: WorktreeId::parse("wt-eval")?,
            subpath: None,
            turn_seq: TurnSeq::new(seq),
            role: "user".to_owned(),
            created_at: 1_700_000_000,
            byte_offset: ByteOffset::new(u64::from(seq) * 128),
            byte_len: 128,
            content_hash: format!("h-{id}"),
            redacted_content: text.to_owned(),
            summary: text.to_owned(),
        })
    };

    let corpus = vec![
        mk_msg(
            "m-zh2",
            1,
            "以后订单资格校验接口统一以后端返回为准，禁止前端本地缓存兜底",
        )?,
        mk_msg(
            "m-mix",
            2,
            "修复 SQLite内存护栏在并发写入下触发回滚的边界条件",
        )?,
        mk_msg(
            "m-snake",
            3,
            "重构 parse_gitdir_file 以消除外部 git 子进程调用",
        )?,
        mk_msg(
            "m-camel",
            4,
            "调整 configureAndVerifyHeapLimits 启动回读校验",
        )?,
        mk_msg(
            "m-path",
            5,
            "所有作用域逻辑收敛至 crates/rsvu-core/src/scope.rs 模块",
        )?,
    ];

    let cases = vec![
        EvalQueryCase {
            query_id: "Q1".to_owned(),
            query_slice: "zh_bigram".to_owned(),
            query_text: "订单".to_owned(),
            expected_message_id: "m-zh2".to_owned(),
        },
        EvalQueryCase {
            query_id: "Q2".to_owned(),
            query_slice: "zh_en_mixed".to_owned(),
            query_text: "SQLite 护栏".to_owned(),
            expected_message_id: "m-mix".to_owned(),
        },
        EvalQueryCase {
            query_id: "Q3".to_owned(),
            query_slice: "snake_case".to_owned(),
            query_text: "gitdir".to_owned(),
            expected_message_id: "m-snake".to_owned(),
        },
        EvalQueryCase {
            query_id: "Q4".to_owned(),
            query_slice: "camelCase".to_owned(),
            query_text: "HeapLimits".to_owned(),
            expected_message_id: "m-camel".to_owned(),
        },
        EvalQueryCase {
            query_id: "Q5".to_owned(),
            query_slice: "rel_path".to_owned(),
            query_text: "rsvu-core/src/scope.rs".to_owned(),
            expected_message_id: "m-path".to_owned(),
        },
    ];

    let metrics = evaluate_fts_tokenizers(&tmp.path().join("synth"), &corpus, &cases)?;
    let uni = metrics
        .iter()
        .find(|m| m.tokenizer_name == "unicode61")
        .ok_or("missing unicode61")?;
    let tri = metrics
        .iter()
        .find(|m| m.tokenizer_name == "trigram")
        .ok_or("missing trigram")?;
    let code_zh = metrics
        .iter()
        .find(|m| m.tokenizer_name == "rsvu_code_zh")
        .ok_or("missing rsvu_code_zh")?;

    assert_eq!(code_zh.hits_at_5, 5);
    assert_eq!(code_zh.tokenizer_version, 3);
    assert!(code_zh.hits_at_5 > uni.hits_at_5);
    assert!(code_zh.hits_at_5 > tri.hits_at_5);

    // Evaluate against full read-only `fixtures/frozen/v1` (43 queries)
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let fixtures_root = manifest_dir
        .parent()
        .and_then(|p| p.parent())
        .ok_or("cannot locate workspace root")?
        .join("fixtures/frozen/v1");
    let frozen_scratch = tmp.path().join("frozen");
    fs::create_dir_all(&frozen_scratch)?;
    let frozen = evaluate_frozen_v1_corpus(&fixtures_root, &frozen_scratch, 2)?;
    let f_uni = frozen
        .iter()
        .find(|m| m.tokenizer_name == "unicode61")
        .ok_or("missing frozen unicode61")?;
    let f_tri = frozen
        .iter()
        .find(|m| m.tokenizer_name == "trigram")
        .ok_or("missing frozen trigram")?;
    let f_cz = frozen
        .iter()
        .find(|m| m.tokenizer_name == "rsvu_code_zh")
        .ok_or("missing frozen rsvu_code_zh")?;

    assert_eq!(f_cz.total_queries, 43);
    assert!(f_cz.raw_corpus_bytes > 50_000_000);
    assert!(f_cz.fts_index_bytes > 0);
    assert!(f_uni.fts_index_bytes > 0);
    assert!(f_tri.fts_index_bytes > 0);
    assert!(f_cz.hits_at_5 > f_uni.hits_at_5);
    assert!(f_cz.hits_at_5 > f_tri.hits_at_5);
    assert_eq!(f_cz.slice_breakdown["zh_bigram"].hits, 6);
    assert!(f_cz.write_amplification < f_tri.write_amplification);

    let pool_cz = open_code_zh_pool(&frozen_scratch.join("frozen-fts-rsvu_code_zh.db"))?;
    let ws_feat_scope = resolve_scope(
        &frozen_scratch.join("ws/org_alpha/core_platform_wt_feat/packages/order-core"),
    )?;
    let ws_main_scope =
        resolve_scope(&frozen_scratch.join("ws/org_alpha/core_platform/packages/order-core"))?;
    let trap_hits: i64 = pool_cz.with_reader(|r| {
        r.query_row(
            "SELECT COUNT(*) FROM fts_messages f JOIN messages m ON m.id = f.rowid
             WHERE fts_messages MATCH '\"poll\"' AND m.repo_id = ?1
               AND (m.worktree_id = ?2 OR (m.worktree_id = ?3 AND (m.redacted_content LIKE '%确认%' OR m.redacted_content LIKE '%拍板%')))
               AND m.session_id = 'sess-a-003'",
            rusqlite::params![ws_feat_scope.repo_id.as_str(), ws_feat_scope.worktree_id.as_str(), ws_main_scope.worktree_id.as_str()],
            |row| row.get(0),
        ).map_err(|e| rsvu_core::RsvuError::SelfCheckFailed(e.to_string()))
    })?;
    assert_eq!(trap_hits, 0);
    Ok(())
}
