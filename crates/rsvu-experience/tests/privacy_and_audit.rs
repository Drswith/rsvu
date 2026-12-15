//! Cross-project A/B zero-reload isolation audit and privacy forgetting / prefix purge tests.

use std::fs;
use std::path::Path;

use rsvu_core::{
    ByteOffset, MessageId, ResolvedScope, RsvuError, SessionId, SourceId, TurnSeq, resolve_scope,
};
use rsvu_experience::{
    IngestExtractMode, ProjectExperienceEngine, ProjectQueryRequest, QueryMode, WindowBudget,
    commit_ingest_and_experience_atomic, tighten_privacy_forget_session,
    tighten_privacy_purge_path_prefix,
};
use rsvu_ingest::fts5_code_zh_callback;
use rsvu_storage::schema::read_project_version;
use rsvu_storage::{
    CustomTokenizer, MemoryBudget, SourceBatch, SourceCursor, StagedMessage, StagedSession,
    StoragePool, TokenizerKind, verify_fts_integrity,
};

fn open_test_pool(db_path: &Path) -> Result<StoragePool, RsvuError> {
    StoragePool::open_with_tokenizer(
        db_path,
        MemoryBudget::default(),
        TokenizerKind::RsvuCodeZhV1,
        Some(CustomTokenizer {
            name: "rsvu_code_zh",
            callback: fts5_code_zh_callback,
        }),
    )
}

fn make_msg(
    scope: &ResolvedScope,
    sess: &str,
    seq: u32,
    text: &str,
) -> Result<StagedMessage, RsvuError> {
    let off = u64::from(seq) * 200;
    Ok(StagedMessage {
        session_id: SessionId::parse(sess)?,
        message_id: MessageId::parse(&format!("{sess}-m{seq}"))?,
        repo_id: scope.repo_id.clone(),
        worktree_id: scope.worktree_id.clone(),
        subpath: scope.subpath.clone(),
        turn_seq: TurnSeq::new(seq),
        role: "user".to_owned(),
        created_at: 1_700_000_000 + i64::from(seq),
        byte_offset: ByteOffset::new(off),
        byte_len: 120,
        content_hash: format!("hash-{sess}-{seq}-{text}"),
        redacted_content: text.to_owned(),
        summary: text.to_owned(),
    })
}

fn make_sess(scope: &ResolvedScope, sid: &str, ts: i64) -> Result<StagedSession, RsvuError> {
    Ok(StagedSession {
        session_id: SessionId::parse(sid)?,
        repo_id: scope.repo_id.clone(),
        worktree_id: scope.worktree_id.clone(),
        subpath: scope.subpath.clone(),
        timestamp: ts,
    })
}

fn make_cursor(seq: u32) -> SourceCursor {
    SourceCursor {
        file_identity: "test:1".to_owned(),
        byte_offset: ByteOffset::new(u64::from(seq) * 200),
        fingerprint: format!("fp-{seq}"),
        parser_version: 9,
        db_cursor: None,
    }
}

#[test]
fn mutating_project_a_causes_zero_reloads_on_b_and_forgetting_plus_path_purge_work()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let dir_a = tmp.path().join("proj-a");
    let sub_a = dir_a.join("packages/secret_pkg");
    let dir_b = tmp.path().join("proj-b");
    fs::create_dir_all(dir_a.join(".git"))?;
    fs::create_dir_all(&sub_a)?;
    fs::create_dir_all(dir_b.join(".git"))?;
    let scope_a = resolve_scope(&dir_a)?;
    let scope_sub_a = resolve_scope(&sub_a)?;
    let scope_b = resolve_scope(&dir_b)?;

    let pool = open_test_pool(&tmp.path().join("audit.db"))?;
    let engine = ProjectExperienceEngine::new();
    let src_a = SourceId::parse("a.jsonl")?;
    let src_b1 = SourceId::parse("b1.jsonl")?;
    let src_b2 = SourceId::parse("b2.jsonl")?;

    let b_a = SourceBatch {
        sessions: &[
            make_sess(&scope_a, "sa", 100)?,
            make_sess(&scope_sub_a, "sa-sub", 101)?,
        ],
        messages: &[
            make_msg(
                &scope_a,
                "sa",
                1,
                "以后鉴权令牌统一以网关签名为准 src/auth/jwt.rs",
            )?,
            make_msg(
                &scope_sub_a,
                "sa-sub",
                1,
                "以后密钥派生统一使用 packages/secret_pkg/kdf.rs",
            )?,
        ],
        actions: &[],
        action_exit_updates: &[],
        new_cursor: &make_cursor(2),
        now_unix: 100,
        reconcile_full_source: false,
    };
    let _ = commit_ingest_and_experience_atomic(
        &pool,
        "codex",
        &src_a,
        &b_a,
        IngestExtractMode::OnlineAppend,
        WindowBudget::default(),
    )?;

    let _ = commit_ingest_and_experience_atomic(
        &pool,
        "codex",
        &src_b1,
        &SourceBatch {
            sessions: &[make_sess(&scope_b, "sb1", 90)?],
            messages: &[make_msg(
                &scope_b,
                "sb1",
                1,
                "以后账单结算统一以日终批处理为准 src/billing/settle.rs",
            )?],
            actions: &[],
            action_exit_updates: &[],
            new_cursor: &make_cursor(1),
            now_unix: 90,
            reconcile_full_source: false,
        },
        IngestExtractMode::OnlineAppend,
        WindowBudget::default(),
    )?;
    let _ = commit_ingest_and_experience_atomic(
        &pool,
        "codex",
        &src_b2,
        &SourceBatch {
            sessions: &[make_sess(&scope_b, "sb2", 110)?],
            messages: &[make_msg(
                &scope_b,
                "sb2",
                1,
                "以后账单结算统一以实时结算为准 src/billing/settle.rs",
            )?],
            actions: &[],
            action_exit_updates: &[],
            new_cursor: &make_cursor(1),
            now_unix: 110,
            reconcile_full_source: false,
        },
        IngestExtractMode::OnlineAppend,
        WindowBudget::default(),
    )?;

    let req_a = ProjectQueryRequest {
        cwd: dir_a.clone(),
        host: "codex".to_owned(),
        session_id: SessionId::parse("qa")?,
        prompt: "检查鉴权令牌网关签名 src/auth/jwt.rs".to_owned(),
        mode: QueryMode::HookPrompt,
        max_items: 5,
        max_context_chars: 1200,
        include_global_rules: false,
    };
    let req_b = ProjectQueryRequest {
        cwd: dir_b,
        host: "codex".to_owned(),
        session_id: SessionId::parse("qb")?,
        prompt: "检查账单结算批处理 src/billing/settle.rs".to_owned(),
        mode: QueryMode::HookPrompt,
        max_items: 5,
        max_context_chars: 1200,
        include_global_rules: false,
    };

    let _ = engine.query_project(&pool, &req_a)?;
    let warm_b = engine.query_project(&pool, &req_b)?;
    assert!(warm_b.formatted_context.contains("实时结算"));
    let ver_b_before =
        pool.with_reader(|r| read_project_version(r, &scope_b.repo_id, &scope_b.worktree_id))?;
    engine.reset_audit_counters();

    for step in 2..=4_u32 {
        let m_step = make_msg(
            &scope_a,
            "sa",
            step,
            &format!("以后重试退避第{step}版统一使用指数退避 src/auth/jwt.rs"),
        )?;
        let c_step = make_cursor(step);
        let s_step = make_sess(&scope_a, "sa", 100 + i64::from(step))?;
        let _ = commit_ingest_and_experience_atomic(
            &pool,
            "codex",
            &src_a,
            &SourceBatch {
                sessions: std::slice::from_ref(&s_step),
                messages: std::slice::from_ref(&m_step),
                actions: &[],
                action_exit_updates: &[],
                new_cursor: &c_step,
                now_unix: 100 + i64::from(step),
                reconcile_full_source: false,
            },
            IngestExtractMode::OnlineAppend,
            WindowBudget::default(),
        )?;
        let _ = engine.query_project(&pool, &req_a)?;
        let hit_b = engine.query_project(&pool, &req_b)?;
        assert!(hit_b.cache_hit);
    }

    let ver_b_after =
        pool.with_reader(|r| read_project_version(r, &scope_b.repo_id, &scope_b.worktree_id))?;
    assert_eq!(ver_b_before, ver_b_after);

    let key_b = format!(
        "{}:{}",
        scope_b.repo_id.as_str(),
        scope_b.worktree_id.as_str()
    );
    let snap = engine.audit_snapshot();
    assert_eq!(
        snap.cache_reloads_by_project
            .get(&key_b)
            .copied()
            .unwrap_or(0),
        0
    );
    assert_eq!(
        snap.experience_rows_scanned
            .get(&key_b)
            .copied()
            .unwrap_or(0),
        0
    );

    let purged_2 =
        tighten_privacy_forget_session(&pool, "codex", &src_b2, &SessionId::parse("sb2")?)?;
    assert_eq!(purged_2, 1);
    let after_forget_2 = engine.query_project(&pool, &req_b)?;
    assert!(!after_forget_2.cache_hit);
    assert!(after_forget_2.formatted_context.contains("日终批处理"));

    let purged_1 =
        tighten_privacy_forget_session(&pool, "codex", &src_b1, &SessionId::parse("sb1")?)?;
    assert_eq!(purged_1, 1);
    let after_forget_1 = engine.query_project(&pool, &req_b)?;
    assert!(after_forget_1.items.is_empty());

    let _ = tighten_privacy_purge_path_prefix(
        &pool,
        &scope_a.repo_id,
        &scope_a.worktree_id,
        "packages/secret_pkg",
    )?;
    pool.with_writer(verify_fts_integrity)?;
    let post_prefix_a = engine.query_project(
        &pool,
        &ProjectQueryRequest {
            cwd: dir_a,
            host: "codex".to_owned(),
            session_id: SessionId::parse("qa-sec")?,
            prompt: "检查密钥派生 packages/secret_pkg/kdf.rs".to_owned(),
            mode: QueryMode::HookPrompt,
            max_items: 5,
            max_context_chars: 1200,
            include_global_rules: false,
        },
    )?;
    assert!(post_prefix_a.items.is_empty());
    Ok(())
}
