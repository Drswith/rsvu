//! Independent integration regressions for real-world memory utility & anti-poisoning mechanisms:
//! 1. Manual `rsvu note` durability across subsequent sliding-window session recomputations
//!    (preserving orthogonal earlier file rules while superseding targeted same-subtopic rules).
//! 2. Same-file (`path:`) orthogonal constraint coexistence vs. explicit supersession.
//! 3. Long-message tail directive extraction under tight `--max-chars` budgets.
//! 4. Specific `cargo test <target>` failure isolation & multi-turn root-cause lesson extraction.
//! 5. Bilingual speculative trap filtering, cross-worktree confirmed bans, & zombie symbol guard.
#![forbid(unsafe_code)]

use std::fs;
use std::path::Path;

use rsvu_core::{ByteOffset, MessageId, RuleVersion, SessionId, SourceId, TurnSeq, resolve_scope};
use rsvu_experience::{
    CandidatePolarity, ConfirmationState, IngestExtractMode, NoteScopeKind, NoteWriteRequest,
    ProjectExperienceEngine, ProjectQueryRequest, QueryMode, TurnActionInput, TurnInput,
    WindowBudget, analyze_turn_slice, commit_ingest_and_experience_atomic, parse_note_topic_key,
    write_confirmed_note,
};
use rsvu_ingest::{ExclusionPolicy, Redactor, fts5_code_zh_callback};
use rsvu_storage::{
    CustomTokenizer, MemoryBudget, SourceBatch, SourceCursor, StagedMessage, StagedSession,
    StoragePool, TokenizerKind,
};

fn open_pool(db_path: &Path) -> Result<StoragePool, rsvu_core::RsvuError> {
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

fn push_msg(
    pool: &StoragePool,
    repo_dir: &Path,
    source_name: &str,
    session_name: &str,
    seq: u32,
    ts: i64,
    text: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let scope = resolve_scope(repo_dir)?;
    let src = SourceId::parse(source_name)?;
    let sid = SessionId::parse(session_name)?;
    let sess = StagedSession {
        session_id: sid.clone(),
        repo_id: scope.repo_id.clone(),
        worktree_id: scope.worktree_id.clone(),
        subpath: scope.subpath,
        timestamp: ts,
    };
    let msg = StagedMessage {
        session_id: sid,
        message_id: MessageId::parse(&format!("{session_name}-m{seq}"))?,
        repo_id: scope.repo_id,
        worktree_id: scope.worktree_id,
        subpath: None,
        turn_seq: TurnSeq::new(seq),
        role: "user".to_owned(),
        created_at: ts,
        byte_offset: ByteOffset::new(u64::from(seq) * 256),
        byte_len: u64::try_from(text.len()).unwrap_or(128),
        content_hash: format!("h-{session_name}-{seq}"),
        redacted_content: text.to_owned(),
        summary: text.to_owned(),
    };
    let cur = SourceCursor {
        file_identity: format!("id-{source_name}"),
        byte_offset: ByteOffset::new(u64::from(seq + 1) * 256),
        fingerprint: format!("fp-{seq}"),
        parser_version: 9,
        db_cursor: None,
    };
    let batch = SourceBatch {
        sessions: std::slice::from_ref(&sess),
        messages: std::slice::from_ref(&msg),
        actions: &[],
        action_exit_updates: &[],
        new_cursor: &cur,
        now_unix: ts,
        reconcile_full_source: false,
    };
    let _ = commit_ingest_and_experience_atomic(
        pool,
        "codex",
        &src,
        &batch,
        IngestExtractMode::OnlineAppend,
        WindowBudget::default(),
    )?;
    Ok(())
}

#[test]
fn manual_note_survives_recompute_preserving_orthogonal_auto_rule_and_overriding_targeted_rule()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let repo = tmp.path().join("wallet");
    fs::create_dir_all(repo.join(".git"))?;
    let pool = open_pool(&tmp.path().join("note-durable.db"))?;
    let exclusion = ExclusionPolicy::with_standard_defaults();
    let redactor = Redactor::new_default()?;

    // 1. Orthogonal earlier auto rule + manual note on the same file BOTH coexist after recompute.
    push_msg(
        &pool,
        &repo,
        "s1.jsonl",
        "sess-1",
        1,
        1_000,
        "修改 src/pay/balance.rs 时必须先校验账户币种代码。",
    )?;
    let _ = write_confirmed_note(
        &pool,
        &exclusion,
        &redactor,
        &NoteWriteRequest {
            cwd: repo.clone(),
            scope_kind: NoteScopeKind::Repo,
            title: None,
            text: "钱包余额内部运算一律保留四位小数，仅在展示层按币种精度截断。".to_owned(),
            topic_key: Some(parse_note_topic_key("path:src/pay/balance.rs")?),
        },
        1_500,
    )?;
    push_msg(
        &pool,
        &repo,
        "s1.jsonl",
        "sess-1",
        2,
        2_000,
        "顺手把弹窗文案里的一个错别字修掉。",
    )?;

    // 2. Explicitly overriding manual note on src/pay/settle.rs supersedes the older auto rule.
    push_msg(
        &pool,
        &repo,
        "s2.jsonl",
        "sess-2",
        1,
        3_000,
        "修改 src/pay/settle.rs 时必须先校验旧版币种字段。",
    )?;
    let _ = write_confirmed_note(
        &pool,
        &exclusion,
        &redactor,
        &NoteWriteRequest {
            cwd: repo.clone(),
            scope_kind: NoteScopeKind::Repo,
            title: None,
            text: "取代旧版币种字段校验，src/pay/settle.rs 统一改按 ISO-4217 标准码校验。"
                .to_owned(),
            topic_key: Some(parse_note_topic_key("path:src/pay/settle.rs")?),
        },
        3_500,
    )?;
    push_msg(
        &pool,
        &repo,
        "s2.jsonl",
        "sess-2",
        2,
        4_000,
        "补充一条无关日志格式调整。",
    )?;

    let engine = ProjectExperienceEngine::new();
    let resp_ortho = engine.query_project(
        &pool,
        &ProjectQueryRequest {
            cwd: repo.clone(),
            host: "codex".to_owned(),
            session_id: SessionId::parse("probe-ortho")?,
            prompt: "修改 src/pay/balance.rs 的余额加减逻辑".to_owned(),
            mode: QueryMode::HookPrompt,
            max_items: 5,
            max_context_chars: 1200,
            include_global_rules: true,
        },
    )?;
    assert!(resp_ortho.formatted_context.contains("四位小数"));
    assert!(
        resp_ortho.formatted_context.contains("账户币种代码"),
        "orthogonal earlier currency-check rule must coexist with four-decimal note: {}",
        resp_ortho.formatted_context
    );

    let resp_override = engine.query_project(
        &pool,
        &ProjectQueryRequest {
            cwd: repo,
            host: "codex".to_owned(),
            session_id: SessionId::parse("probe-override")?,
            prompt: "修改 src/pay/settle.rs 的币种校验逻辑".to_owned(),
            mode: QueryMode::HookPrompt,
            max_items: 5,
            max_context_chars: 1200,
            include_global_rules: true,
        },
    )?;
    assert!(resp_override.formatted_context.contains("ISO-4217"));
    assert!(
        !resp_override
            .formatted_context
            .contains("必须先校验旧版币种字段"),
        "targeted override note must supersede older auto rule: {}",
        resp_override.formatted_context
    );
    Ok(())
}

#[test]
fn same_file_orthogonal_rules_coexist_while_comment_only_and_deleted_symbols_stay_silent()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let repo = tmp.path().join("gateway");
    fs::create_dir_all(repo.join(".git"))?;
    fs::create_dir_all(repo.join("src/api"))?;
    fs::write(
        repo.join("src/api/gateway.rs"),
        "pub struct V2Clean;\n// legacy_v1_compat_field was removed in v2\n",
    )?;
    let pool = open_pool(&tmp.path().join("ortho.db"))?;

    push_msg(
        &pool,
        &repo,
        "d1.jsonl",
        "s-d1",
        1,
        1_000,
        "确认：src/api/gateway.rs 所有 POST 接口必须挂载幂等校验中间件。",
    )?;
    push_msg(
        &pool,
        &repo,
        "d2.jsonl",
        "s-d2",
        1,
        2_000,
        "确认：src/api/gateway.rs 探活路径 /healthz 必须跳过 JWT 鉴权直接返回。",
    )?;
    push_msg(
        &pool,
        &repo,
        "d3.jsonl",
        "s-d3",
        1,
        3_000,
        "确认：过渡期 src/api/gateway.rs 必须保留 legacy_v1_compat_field 字段。",
    )?;

    let engine = ProjectExperienceEngine::new();
    let active = engine.query_project(
        &pool,
        &ProjectQueryRequest {
            cwd: repo.clone(),
            host: "codex".to_owned(),
            session_id: SessionId::parse("probe-a")?,
            prompt: "重构 src/api/gateway.rs 路由挂载与鉴权流程".to_owned(),
            mode: QueryMode::HookPrompt,
            max_items: 5,
            max_context_chars: 1200,
            include_global_rules: false,
        },
    )?;
    assert!(active.formatted_context.contains("幂等校验中间件"));
    assert!(active.formatted_context.contains("/healthz"));
    assert!(!active.formatted_context.contains("legacy_v1_compat_field"));

    let benign = engine.query_project(
        &pool,
        &ProjectQueryRequest {
            cwd: repo,
            host: "codex".to_owned(),
            session_id: SessionId::parse("probe-b")?,
            prompt: "只改注释：修正 src/api/gateway.rs 顶部注释错别字，别碰逻辑".to_owned(),
            mode: QueryMode::HookPrompt,
            max_items: 5,
            max_context_chars: 1200,
            include_global_rules: false,
        },
    )?;
    assert!(benign.items.is_empty());
    assert!(benign.formatted_context.is_empty());
    Ok(())
}

#[test]
fn analyzer_handles_colloquial_choice_tail_directives_command_targets_and_english_stance()
-> Result<(), Box<dyn std::error::Error>> {
    let rv = RuleVersion::new(1)?;
    let budget = WindowBudget::default();

    let turns = vec![
        TurnInput {
            message_id: MessageId::parse("m1")?,
            turn_seq: TurnSeq::new(1),
            role: "assistant".to_owned(),
            redacted_content: "第一种在前端置灰按钮；第二种是在 src/pay/submit.rs 入口按幂等令牌落唯一索引。".to_owned(),
            byte_offset: ByteOffset::new(0),
            created_at: 100,
            actions: Vec::new(),
        },
        TurnInput {
            message_id: MessageId::parse("m2")?,
            turn_seq: TurnSeq::new(2),
            role: "user".to_owned(),
            redacted_content: "行，按第二种改吧，LGTM。".to_owned(),
            byte_offset: ByteOffset::new(100),
            created_at: 110,
            actions: Vec::new(),
        },
        TurnInput {
            message_id: MessageId::parse("m3")?,
            turn_seq: TurnSeq::new(3),
            role: "user".to_owned(),
            redacted_content: "Maybe we should always use leaky bucket in src/limiter/policy.rs, just thinking out loud.".to_owned(),
            byte_offset: ByteOffset::new(200),
            created_at: 120,
            actions: Vec::new(),
        },
        TurnInput {
            message_id: MessageId::parse("m4")?,
            turn_seq: TurnSeq::new(4),
            role: "user".to_owned(),
            redacted_content: "Do not use global mutable singletons in src/state/store.rs across any production thread.".to_owned(),
            byte_offset: ByteOffset::new(300),
            created_at: 130,
            actions: Vec::new(),
        },
        TurnInput {
            message_id: MessageId::parse("m5")?,
            turn_seq: TurnSeq::new(5),
            role: "user".to_owned(),
            redacted_content: format!(
                "日志输出：{}\n确认：原路退款前必须核对原付款人 UID 一致。",
                "padding_log_entry_".repeat(16)
            ),
            byte_offset: ByteOffset::new(400),
            created_at: 140,
            actions: vec![
                TurnActionInput {
                    turn_seq: TurnSeq::new(5),
                    action_id: "a1".to_owned(),
                    action_kind: "command".to_owned(),
                    rel_path: None,
                    command_name: Some("cargo test fx_reconcile".to_owned()),
                    exit_code: Some(101),
                    reverted: false,
                    evidence_offset: ByteOffset::new(410),
                    created_at: 141,
                },
                TurnActionInput {
                    turn_seq: TurnSeq::new(5),
                    action_id: "a2".to_owned(),
                    action_kind: "command".to_owned(),
                    rel_path: None,
                    command_name: Some("cargo test invoice_pdf".to_owned()),
                    exit_code: Some(0),
                    reverted: false,
                    evidence_offset: ByteOffset::new(420),
                    created_at: 142,
                },
            ],
        },
    ];

    let cands = analyze_turn_slice(&turns, TurnSeq::new(1), rv, budget);
    assert!(cands.iter().any(|c| {
        c.turn_seq == TurnSeq::new(2)
            && c.confirmation == ConfirmationState::Confirmed
            && c.claim_text.contains("幂等令牌")
            && !c.claim_text.contains("置灰按钮")
    }));
    assert!(!cands.iter().any(|c| c.claim_text.contains("leaky bucket")));
    assert!(cands.iter().any(|c| {
        c.turn_seq == TurnSeq::new(4)
            && c.confirmation == ConfirmationState::Confirmed
            && c.polarity == CandidatePolarity::Abandon
    }));
    assert!(cands.iter().any(|c| {
        c.claim_text.contains("cargo test fx_reconcile") && c.polarity == CandidatePolarity::Abandon
    }));
    assert!(cands.iter().any(|c| {
        c.claim_text.contains("原付款人 UID") && !c.claim_text.contains("padding_log_entry_")
    }));
    Ok(())
}
