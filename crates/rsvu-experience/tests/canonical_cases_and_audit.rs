//! Independent verification of `DRS-193` §4 canonical inputs, unanchored conflicts,
//! and online byte-budget circuit breaking.

use std::fs;
use std::path::Path;

use rsvu_core::{
    ByteOffset, MessageId, ResolvedScope, RsvuError, SessionId, SourceId, TurnSeq, resolve_scope,
};
use rsvu_experience::{
    CandidatePolarity, ConfirmationState, IngestExtractMode, ProjectExperienceEngine,
    ProjectQueryRequest, QueryMode, WindowBudget, commit_ingest_and_experience_atomic,
};
use rsvu_ingest::fts5_code_zh_callback;
use rsvu_storage::{
    CustomTokenizer, MemoryBudget, SourceBatch, SourceCursor, StagedAction, StagedMessage,
    StagedSession, StoragePool, TokenizerKind,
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
    role: &str,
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
        role: role.to_owned(),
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
fn drs193_section4_four_canonical_inputs_and_worktree_sharing_pass()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let main_wt = tmp.path().join("repo-a-main");
    let wt2_git = main_wt.join(".git").join("worktrees").join("wt2");
    fs::create_dir_all(&wt2_git)?;
    fs::write(wt2_git.join("commondir"), "../..\n")?;
    let linked_wt = tmp.path().join("repo-a-wt2");
    fs::create_dir_all(&linked_wt)?;
    fs::write(
        linked_wt.join(".git"),
        format!("gitdir: {}\n", wt2_git.display()),
    )?;
    fs::write(
        wt2_git.join("gitdir"),
        format!("{}\n", linked_wt.join(".git").display()),
    )?;

    let scope_main = resolve_scope(&main_wt)?;
    let scope_wt2 = resolve_scope(&linked_wt)?;
    assert_eq!(scope_main.repo_id, scope_wt2.repo_id);
    assert_ne!(scope_main.worktree_id, scope_wt2.worktree_id);

    let pool = open_test_pool(&tmp.path().join("s4.db"))?;
    let engine = ProjectExperienceEngine::new();
    let src = SourceId::parse("sess-s4.jsonl")?;

    let msgs = vec![
        make_msg(&scope_main, "s1", 1, "user", "把订单状态改为待验证")?,
        make_msg(
            &scope_main,
            "s1",
            2,
            "user",
            "以后订单资格统一以后端返回为准 packages/order/src/qual.rs",
        )?,
        make_msg(
            &scope_main,
            "s1",
            3,
            "user",
            "暂时放弃方案 `fts_messages` 外部内容索引",
        )?,
        make_msg(
            &scope_main,
            "s1",
            4,
            "user",
            "曾放弃方案 `fts_messages`，现在明确恢复使用 `fts_messages`",
        )?,
        make_msg(
            &scope_main,
            "s1",
            5,
            "user",
            "同事说“禁止使用 poll_fd”但我不同意，并不是禁止使用",
        )?,
        make_msg(
            &scope_main,
            "s1",
            6,
            "tool",
            "cargo test failed transiently",
        )?,
        make_msg(&scope_main, "s1", 7, "tool", "cargo test passed on retry")?,
    ];
    let acts = vec![
        StagedAction {
            session_id: SessionId::parse("s1")?,
            action_id: "a6".to_owned(),
            repo_id: scope_main.repo_id.clone(),
            worktree_id: scope_main.worktree_id.clone(),
            turn_seq: TurnSeq::new(6),
            action_kind: "command".to_owned(),
            rel_path: None,
            command_name: Some("cargo test".to_owned()),
            exit_code: Some(101),
            reverted: false,
            evidence_offset: ByteOffset::new(1250),
            created_at: 1_700_000_006,
        },
        StagedAction {
            session_id: SessionId::parse("s1")?,
            action_id: "a7".to_owned(),
            repo_id: scope_main.repo_id.clone(),
            worktree_id: scope_main.worktree_id.clone(),
            turn_seq: TurnSeq::new(7),
            action_kind: "command".to_owned(),
            rel_path: None,
            command_name: Some("cargo test".to_owned()),
            exit_code: Some(0),
            reverted: false,
            evidence_offset: ByteOffset::new(1450),
            created_at: 1_700_000_007,
        },
    ];
    let sess = make_sess(&scope_main, "s1", 1_700_000_007)?;
    let cur = make_cursor(7);
    let batch = SourceBatch {
        sessions: std::slice::from_ref(&sess),
        messages: &msgs,
        actions: &acts,
        action_exit_updates: &[],
        new_cursor: &cur,
        now_unix: 1_700_000_010,
        reconcile_full_source: false,
    };

    let _ = commit_ingest_and_experience_atomic(
        &pool,
        "codex",
        &src,
        &batch,
        IngestExtractMode::OnlineAppend,
        WindowBudget::default(),
    )?;

    let neg_resp = engine.query_project(
        &pool,
        &ProjectQueryRequest {
            cwd: main_wt.clone(),
            host: "codex".to_owned(),
            session_id: SessionId::parse("q-neg")?,
            prompt: "修改列表页订单状态枚举文案与金额千分位格式化".to_owned(),
            mode: QueryMode::HookPrompt,
            max_items: 5,
            max_context_chars: 1200,
            include_global_rules: false,
        },
    )?;
    assert!(neg_resp.items.is_empty());

    let wt2_resp = engine.query_project(
        &pool,
        &ProjectQueryRequest {
            cwd: linked_wt,
            host: "codex".to_owned(),
            session_id: SessionId::parse("q-wt2")?,
            prompt: "调整订单资格校验接口 packages/order/src/qual.rs".to_owned(),
            mode: QueryMode::HookPrompt,
            max_items: 5,
            max_context_chars: 1200,
            include_global_rules: false,
        },
    )?;
    assert_eq!(wt2_resp.items.len(), 1);
    assert_eq!(wt2_resp.items[0].confirmation, ConfirmationState::Confirmed);
    assert!(wt2_resp.items[0].summary_text.contains("后端返回为准"));
    assert_eq!(
        wt2_resp.items[0].evidence[0].evidence_offset,
        ByteOffset::new(400)
    );

    let restore_resp = engine.query_project(
        &pool,
        &ProjectQueryRequest {
            cwd: main_wt.clone(),
            host: "codex".to_owned(),
            session_id: SessionId::parse("q-fts")?,
            prompt: "优化 fts_messages 外部内容索引同步".to_owned(),
            mode: QueryMode::HookPrompt,
            max_items: 5,
            max_context_chars: 1200,
            include_global_rules: false,
        },
    )?;
    assert_eq!(restore_resp.items.len(), 1);
    assert_eq!(restore_resp.items[0].polarity, CandidatePolarity::Adopt);
    assert!(!restore_resp.formatted_context.contains("CAUTION"));

    let superseded_cnt: i64 = pool.with_reader(|r| {
        r.query_row(
            "SELECT COUNT(*) FROM decisions WHERE topic_key = 'sym:fts_messages' AND status = 'superseded'",
            [],
            |row| row.get(0),
        )
        .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))
    })?;
    assert_eq!(superseded_cnt, 1);

    let trap_resp = engine.query_project(
        &pool,
        &ProjectQueryRequest {
            cwd: main_wt,
            host: "codex".to_owned(),
            session_id: SessionId::parse("q-trap")?,
            prompt: "检查 poll_fd 事件循环与 cargo test 执行".to_owned(),
            mode: QueryMode::HookPrompt,
            max_items: 5,
            max_context_chars: 1200,
            include_global_rules: false,
        },
    )?;
    assert!(trap_resp.items.is_empty());
    Ok(())
}

#[test]
fn unanchored_conflicts_and_online_budget_circuit_breaker_work()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let repo_dir = tmp.path().join("repo-unanchored");
    fs::create_dir_all(repo_dir.join(".git"))?;
    let scope = resolve_scope(&repo_dir)?;
    let pool = open_test_pool(&tmp.path().join("unanchored.db"))?;
    let engine = ProjectExperienceEngine::new();
    let src = SourceId::parse("u.jsonl")?;

    let msgs = vec![
        make_msg(
            &scope,
            "s-u",
            1,
            "user",
            "拍板确认：支付网关连接池强制启用长连接保活策略",
        )?,
        make_msg(
            &scope,
            "s-u",
            2,
            "user",
            "暂时放弃方案：支付网关连接池在夜间低峰期开启长连接保活策略",
        )?,
    ];
    let sess = make_sess(&scope, "s-u", 1_700_000_002)?;
    let cur = make_cursor(2);
    let batch = SourceBatch {
        sessions: std::slice::from_ref(&sess),
        messages: &msgs,
        actions: &[],
        action_exit_updates: &[],
        new_cursor: &cur,
        now_unix: 1_700_000_005,
        reconcile_full_source: false,
    };
    let tight_budget = WindowBudget {
        recent_turns: 4,
        max_tool_output_bytes: 1024,
        max_candidate_span_turns: 2,
        max_online_window_bytes: 600,
    };
    let _ = commit_ingest_and_experience_atomic(
        &pool,
        "codex",
        &src,
        &batch,
        IngestExtractMode::OnlineAppend,
        tight_budget,
    )?;

    let conflict_resp = engine.query_project(
        &pool,
        &ProjectQueryRequest {
            cwd: repo_dir,
            host: "codex".to_owned(),
            session_id: SessionId::parse("q-u")?,
            prompt: "排查支付网关连接池长连接保活策略".to_owned(),
            mode: QueryMode::HookPrompt,
            max_items: 5,
            max_context_chars: 1200,
            include_global_rules: false,
        },
    )?;
    assert_eq!(conflict_resp.unanchored_conflicts.len(), 1);
    assert!(
        conflict_resp
            .formatted_context
            .contains("UNANCHORED CONFLICT")
    );

    let huge_body = format!(
        "拍板确认：额外补充超长上下文规则 rule:big-rule {}",
        "x".repeat(800)
    );
    let m3 = make_msg(&scope, "s-u", 3, "user", &huge_body)?;
    let cur3 = make_cursor(3);
    let b3 = SourceBatch {
        sessions: std::slice::from_ref(&sess),
        messages: std::slice::from_ref(&m3),
        actions: &[],
        action_exit_updates: &[],
        new_cursor: &cur3,
        now_unix: 1_700_000_010,
        reconcile_full_source: false,
    };
    let (_, w3) = commit_ingest_and_experience_atomic(
        &pool,
        "codex",
        &src,
        &b3,
        IngestExtractMode::OnlineAppend,
        tight_budget,
    )?;
    assert!(w3[0].deferred_over_budget);
    let pending: i64 = pool.with_reader(|r| {
        r.query_row(
            "SELECT pending_recompute FROM sessions WHERE session_id = 's-u'",
            [],
            |row| row.get(0),
        )
        .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))
    })?;
    assert_eq!(pending, 1);

    let m4 = make_msg(
        &scope,
        "s-u",
        4,
        "user",
        "确认配置 cfg:backoff_cap：退避封顶 30s",
    )?;
    let cur4 = make_cursor(4);
    let b4 = SourceBatch {
        sessions: std::slice::from_ref(&sess),
        messages: std::slice::from_ref(&m4),
        actions: &[],
        action_exit_updates: &[],
        new_cursor: &cur4,
        now_unix: 1_700_000_012,
        reconcile_full_source: false,
    };
    let (_, w4) = commit_ingest_and_experience_atomic(
        &pool,
        "codex",
        &src,
        &b4,
        IngestExtractMode::OfflineCatchup { segment_turns: 8 },
        tight_budget,
    )?;
    assert!(!w4[0].deferred_over_budget);
    let pending_after: i64 = pool.with_reader(|r| {
        r.query_row(
            "SELECT pending_recompute FROM sessions WHERE session_id = 's-u'",
            [],
            |row| row.get(0),
        )
        .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))
    })?;
    assert_eq!(pending_after, 0);
    Ok(())
}
