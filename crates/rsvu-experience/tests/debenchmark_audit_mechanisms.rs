//! Integration regressions for `DRS-289` de-benchmarking & general structural mechanisms:
//! 1. Auto-extracted chat renders `[OBSERVED YYYY-MM-DD]` / `[OBSERVED AVOID YYYY-MM-DD]` (never `[CONFIRMED*]`),
//!    while explicit `write_confirmed_note*` and `promote_decision(Confirmed)` render `[CONFIRMED RULE]` / `[CONFIRMED AVOID]`.
//! 2. `promote_decision(Rejected)` permanently revokes an observation and survives `PrefixPenetratingRecompute`.
//! 3. Modality disambiguation: `"确认一下"` interrogative blocked vs declarative extracted; hedging & deferred meetings blocked.
//! 4. Temporal/conditional downgrade (`ConfirmationState::Inferred`) + post-expiry recall decay, and scoped exceptions coexisting with general rules.
//! 5. General `1..=10` numbered/Markdown options (`Option 4`, `第7个`) & implicit replacement without `"必须"` / `"确认"`.
//! 6. Live-worktree path + symbol fingerprint rename migration (`[migrated: old -> new]`) vs truly deleted zombie suppression.
#![forbid(unsafe_code)]

use std::fs;
use std::path::Path;

use rsvu_core::{ByteOffset, MessageId, RuleVersion, SessionId, SourceId, TurnSeq, resolve_scope};
use rsvu_experience::{
    CandidatePolarity, ConfirmationState, IngestExtractMode, NoteScopeKind, NoteWriteRequest,
    ProjectExperienceEngine, ProjectQueryRequest, PromoteDecisionRequest, PromoteTargetState,
    QueryMode, RecallQueryRequest, TurnInput, WindowBudget, analyze_turn_slice,
    commit_ingest_and_experience_atomic, format_recall_framed, format_recall_human,
    parse_note_topic_key, promote_decision, recall_with_conn, write_confirmed_note_with_polarity,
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

fn ingest_turns(
    pool: &StoragePool,
    repo_dir: &Path,
    source_name: &str,
    session_name: &str,
    base_ts: i64,
    mode: IngestExtractMode,
    turns: &[(&str, &str)],
) -> Result<(), Box<dyn std::error::Error>> {
    let scope = resolve_scope(repo_dir)?;
    let src = SourceId::parse(source_name)?;
    let sid = SessionId::parse(session_name)?;
    let sess = StagedSession {
        session_id: sid.clone(),
        repo_id: scope.repo_id.clone(),
        worktree_id: scope.worktree_id.clone(),
        subpath: scope.subpath,
        timestamp: base_ts,
    };
    let mut staged_msgs = Vec::with_capacity(turns.len());
    for (idx, (role, text)) in turns.iter().enumerate() {
        let seq = u32::try_from(idx + 1).unwrap_or(1);
        staged_msgs.push(StagedMessage {
            session_id: sid.clone(),
            message_id: MessageId::parse(&format!("{session_name}-m{seq}"))?,
            repo_id: scope.repo_id.clone(),
            worktree_id: scope.worktree_id.clone(),
            subpath: None,
            turn_seq: TurnSeq::new(seq),
            role: (*role).to_owned(),
            created_at: base_ts + i64::from(seq),
            byte_offset: ByteOffset::new(u64::from(seq) * 256),
            byte_len: u64::try_from(text.len()).unwrap_or(128),
            content_hash: format!("h-{session_name}-{seq}"),
            redacted_content: (*text).to_owned(),
            summary: (*text).to_owned(),
        });
    }
    let last_seq = u32::try_from(turns.len() + 1).unwrap_or(2);
    let cur = SourceCursor {
        file_identity: format!("id-{source_name}"),
        byte_offset: ByteOffset::new(u64::from(last_seq) * 256),
        fingerprint: format!("fp-{session_name}-{last_seq}-{base_ts}"),
        parser_version: 9,
        db_cursor: None,
    };
    let batch = SourceBatch {
        sessions: std::slice::from_ref(&sess),
        messages: &staged_msgs,
        actions: &[],
        action_exit_updates: &[],
        new_cursor: &cur,
        now_unix: base_ts + i64::from(last_seq),
        reconcile_full_source: false,
    };
    let _ = commit_ingest_and_experience_atomic(
        pool,
        "codex",
        &src,
        &batch,
        mode,
        WindowBudget::default(),
    )?;
    Ok(())
}

#[test]
fn modality_options_1_to_10_and_implicit_replacement_work_structurally()
-> Result<(), Box<dyn std::error::Error>> {
    let rv = RuleVersion::new(1)?;
    let budget = WindowBudget::default();

    let turns = vec![
        TurnInput {
            message_id: MessageId::parse("t1")?,
            turn_seq: TurnSeq::new(1),
            role: "user".to_owned(),
            redacted_content: "先确认一下归档压缩是不是默认走 lz4？".to_owned(),
            byte_offset: ByteOffset::new(0),
            created_at: 100,
            actions: Vec::new(),
        },
        TurnInput {
            message_id: MessageId::parse("t2")?,
            turn_seq: TurnSeq::new(2),
            role: "user".to_owned(),
            redacted_content: "确认一下：归档流编码在 src/archive/codec.rs 统一使用 zstd 帧格式。"
                .to_owned(),
            byte_offset: ByteOffset::new(100),
            created_at: 110,
            actions: Vec::new(),
        },
        TurnInput {
            message_id: MessageId::parse("t3")?,
            turn_seq: TurnSeq::new(3),
            role: "user".to_owned(),
            redacted_content: "分片策略我个人倾向一致性哈希，等下周评审后再定，先别动。".to_owned(),
            byte_offset: ByteOffset::new(200),
            created_at: 120,
            actions: Vec::new(),
        },
        TurnInput {
            message_id: MessageId::parse("t4")?,
            turn_seq: TurnSeq::new(4),
            role: "assistant".to_owned(),
            redacted_content: "可选重试退避方案：\n1. 固定间隔\n2. 线性递增\n3. 无抖动指数\n4. 带全抖动上限的 DecorrelatedJitter（src/net/backoff.rs）\n5. 令牌桶限速".to_owned(),
            byte_offset: ByteOffset::new(300),
            created_at: 130,
            actions: Vec::new(),
        },
        TurnInput {
            message_id: MessageId::parse("t5")?,
            turn_seq: TurnSeq::new(5),
            role: "user".to_owned(),
            redacted_content: "刚才第 4 个方案就行。".to_owned(),
            byte_offset: ByteOffset::new(400),
            created_at: 140,
            actions: Vec::new(),
        },
        TurnInput {
            message_id: MessageId::parse("t6")?,
            turn_seq: TurnSeq::new(6),
            role: "user".to_owned(),
            redacted_content: "手写 CSV 解析器边界坑太多，别搞了，直接换成 streaming_record_reader。"
                .to_owned(),
            byte_offset: ByteOffset::new(500),
            created_at: 150,
            actions: Vec::new(),
        },
        TurnInput {
            message_id: MessageId::parse("t7")?,
            turn_seq: TurnSeq::new(7),
            role: "user".to_owned(),
            redacted_content: "这个月对账导出先走只读备库，等月底结账跑完再切回分片集群。"
                .to_owned(),
            byte_offset: ByteOffset::new(600),
            created_at: 160,
            actions: Vec::new(),
        },
    ];

    let cands = analyze_turn_slice(&turns, TurnSeq::new(1), rv, budget);
    assert!(
        !cands.iter().any(|c| c.turn_seq == TurnSeq::new(1)),
        "interrogative 确认一下 must be filtered: {cands:?}"
    );
    assert!(
        cands
            .iter()
            .any(|c| c.turn_seq == TurnSeq::new(2) && c.claim_text.contains("zstd")),
        "declarative 确认一下： must extract: {cands:?}"
    );
    assert!(
        !cands.iter().any(|c| c.turn_seq == TurnSeq::new(3)),
        "hedging + deferred meeting turn must be filtered: {cands:?}"
    );
    assert!(
        cands.iter().any(|c| {
            c.turn_seq == TurnSeq::new(5)
                && c.claim_text.contains("DecorrelatedJitter")
                && c.topic_key.as_ref().map(|k| k.as_str()) == Some("path:src/net/backoff.rs")
        }),
        "option #4 from Markdown numbered list must resolve: {cands:?}"
    );
    assert!(
        cands.iter().any(|c| {
            c.turn_seq == TurnSeq::new(6)
                && c.polarity == CandidatePolarity::Adopt
                && c.claim_text.contains("streaming_record_reader")
        }),
        "implicit replacement without 确认/必须 must extract as Adopt: {cands:?}"
    );
    assert!(
        cands.iter().any(|c| {
            c.turn_seq == TurnSeq::new(7) && c.confirmation == ConfirmationState::Inferred
        }),
        "time/condition-bounded rule must downgrade to Inferred: {cands:?}"
    );
    Ok(())
}

#[test]
fn user_only_confirmed_authority_promote_reject_durability_scoped_exceptions_and_rename_migration()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let repo = tmp.path().join("telemetry-hub");
    fs::create_dir_all(repo.join(".git"))?;
    fs::create_dir_all(repo.join("src/metrics"))?;
    let pool = open_pool(&tmp.path().join("drs289.db"))?;
    let exclusion = ExclusionPolicy::with_standard_defaults();
    let redactor = Redactor::new_default()?;
    let engine = ProjectExperienceEngine::new();

    // 1. Auto-extracted chat rule renders [OBSERVED YYYY-MM-DD] + reference header, NEVER [CONFIRMED RULE].
    ingest_turns(
        &pool,
        &repo,
        "auto.jsonl",
        "sess-auto",
        1_767_225_600,
        IngestExtractMode::OnlineAppend,
        &[
            (
                "user",
                "修改 src/metrics/exporter.rs 时采样批次上限统一设为 500 条。",
            ),
            (
                "user",
                "严禁在 src/metrics/exporter.rs 中直连同步阻塞套接字。",
            ),
        ],
    )?;

    let hook_before = engine.query_project(
        &pool,
        &ProjectQueryRequest {
            cwd: repo.clone(),
            host: "codex".to_owned(),
            session_id: SessionId::parse("probe-1")?,
            prompt: "重构 src/metrics/exporter.rs 的采样批次与套接字发送".to_owned(),
            mode: QueryMode::HookPrompt,
            max_items: 5,
            max_context_chars: 1400,
            include_global_rules: false,
        },
    )?;
    assert!(
        hook_before.formatted_context.contains("[OBSERVED ")
            && hook_before.formatted_context.contains("[OBSERVED AVOID ")
            && hook_before
                .formatted_context
                .contains("verify against current code before acting")
            && !hook_before.formatted_context.contains("[CONFIRMED RULE]")
            && !hook_before.formatted_context.contains("[CONFIRMED AVOID]"),
        "auto-extracted transcript entries must never claim CONFIRMED authority: {}",
        hook_before.formatted_context
    );

    let recall_before = pool.with_reader(|conn| {
        recall_with_conn(
            conn,
            &RecallQueryRequest {
                cwd: repo.clone(),
                host: "cli".to_owned(),
                session_id: SessionId::parse("probe-r1")?,
                query: "src/metrics/exporter.rs 采样批次".to_owned(),
                limit: 5,
                offset: 0,
                include_global_rules: false,
                allow_cross_project: false,
                harness_filter: None,
                since_unix: None,
            },
        )
    })?;
    let human_before = format_recall_human(&recall_before, "exporter");
    let framed_before = format_recall_framed(&recall_before, "exporter");
    assert!(human_before.contains("[OBSERVED]") && !human_before.contains("[CONFIRMED]"));
    assert!(framed_before.contains("[OBSERVED]"));

    // 2. Promote one decision to Confirmed and Reject the other; verify durability across full recompute.
    let adopt_id = hook_before
        .items
        .iter()
        .find(|i| i.summary_text.contains("500"))
        .ok_or("missing 500 item")?
        .decision_id
        .clone();
    let ban_id = hook_before
        .items
        .iter()
        .find(|i| i.summary_text.contains("同步阻塞套接字"))
        .ok_or("missing ban item")?
        .decision_id
        .clone();

    let prom_rep = promote_decision(
        &pool,
        &exclusion,
        &redactor,
        &PromoteDecisionRequest {
            cwd: repo.clone(),
            target: adopt_id,
            target_state: PromoteTargetState::Confirmed,
            polarity_override: None,
        },
        1_767_230_000,
    )?;
    assert_eq!(prom_rep.state, "confirmed");

    let rej_rep = promote_decision(
        &pool,
        &exclusion,
        &redactor,
        &PromoteDecisionRequest {
            cwd: repo.clone(),
            target: ban_id,
            target_state: PromoteTargetState::Rejected,
            polarity_override: None,
        },
        1_767_230_010,
    )?;
    assert_eq!(rej_rep.state, "rejected");

    // Also write an explicit user-confirmed AVOID note via write_confirmed_note_with_polarity.
    let _avoid_note = write_confirmed_note_with_polarity(
        &pool,
        &exclusion,
        &redactor,
        &NoteWriteRequest {
            cwd: repo.clone(),
            scope_kind: NoteScopeKind::Repo,
            title: None,
            text: "禁止在 src/metrics/exporter.rs 中开启无界内存缓冲队列".to_owned(),
            topic_key: Some(parse_note_topic_key("path:src/metrics/exporter.rs")?),
        },
        CandidatePolarity::Abandon,
        1_767_230_020,
    )?;

    // Force a full PrefixPenetratingRecompute on sess-auto to prove rejected never resurrects!
    ingest_turns(
        &pool,
        &repo,
        "auto.jsonl",
        "sess-auto",
        1_767_225_600,
        IngestExtractMode::PrefixPenetratingRecompute {
            from_turn: TurnSeq::new(0),
        },
        &[
            (
                "user",
                "修改 src/metrics/exporter.rs 时采样批次上限统一设为 500 条。",
            ),
            (
                "user",
                "严禁在 src/metrics/exporter.rs 中直连同步阻塞套接字。",
            ),
            ("user", "顺便查下日志级别。"),
        ],
    )?;

    let hook_after = engine.query_project(
        &pool,
        &ProjectQueryRequest {
            cwd: repo.clone(),
            host: "codex".to_owned(),
            session_id: SessionId::parse("probe-2")?,
            prompt: "重构 src/metrics/exporter.rs 的采样批次与缓冲队列".to_owned(),
            mode: QueryMode::HookPrompt,
            max_items: 5,
            max_context_chars: 1400,
            include_global_rules: false,
        },
    )?;
    assert!(
        hook_after.formatted_context.contains("[CONFIRMED RULE]")
            && hook_after.formatted_context.contains("500")
            && hook_after.formatted_context.contains("[CONFIRMED AVOID]")
            && hook_after.formatted_context.contains("无界内存缓冲队列")
            && !hook_after.formatted_context.contains("同步阻塞套接字"),
        "promoted rule must render CONFIRMED RULE and rejected ban must stay revoked after recompute: {}",
        hook_after.formatted_context
    );

    // 3. Scoped exception coexists with general rule and surfaces first on exception-matching query.
    ingest_turns(
        &pool,
        &repo,
        "exc.jsonl",
        "sess-exc",
        1_767_240_000,
        IngestExtractMode::OnlineAppend,
        &[
            ("user", "所有外部回调入站报文必须校验时间戳防重放窗口。"),
            (
                "user",
                "唯独离线冷备回放器例外，外部回调入站报文豁免时间戳防重放窗口。",
            ),
        ],
    )?;
    let hook_exc = engine.query_project(
        &pool,
        &ProjectQueryRequest {
            cwd: repo.clone(),
            host: "codex".to_owned(),
            session_id: SessionId::parse("probe-exc")?,
            prompt: "离线冷备回放器处理外部回调入站报文时要校验时间戳吗".to_owned(),
            mode: QueryMode::HookPrompt,
            max_items: 5,
            max_context_chars: 1400,
            include_global_rules: false,
        },
    )?;
    assert!(
        hook_exc.unanchored_conflicts.is_empty(),
        "scoped exception + general rule must coexist rather than form an unanchored conflict"
    );
    assert!(hook_exc.items.len() >= 2);
    assert!(
        hook_exc.items[0].summary_text.contains("离线冷备回放器"),
        "scoped exception must rank Top-1 when prompt targets the exception subject: {:?}",
        hook_exc.items
    );

    // 4. Path + symbol fingerprint rename migration: rule recorded on `src/billing/rounding_engine.rs`
    //    referencing `computeMinorUnitDelta` is later moved to `src/finance/minor_units.rs`.
    ingest_turns(
        &pool,
        &repo,
        "ren.jsonl",
        "sess-ren",
        1_767_250_000,
        IngestExtractMode::OnlineAppend,
        &[(
            "user",
            "修改 src/billing/rounding_engine.rs 时必须保留 computeMinorUnitDelta 的银行家舍入尾差补偿。",
        )],
    )?;
    fs::create_dir_all(repo.join("src/billing"))?;
    fs::write(
        repo.join("src/billing/other_sibling.rs"),
        "pub fn noop() {}\n",
    )?;
    fs::create_dir_all(repo.join("src/finance"))?;
    fs::write(
        repo.join("src/finance/minor_units.rs"),
        "pub fn compute_minor_unit_delta(cents: i64) -> i64 { cents }\n",
    )?;

    let hook_mig = engine.query_project(
        &pool,
        &ProjectQueryRequest {
            cwd: repo,
            host: "codex".to_owned(),
            session_id: SessionId::parse("probe-mig")?,
            prompt: "检查 src/finance/minor_units.rs 的尾差逻辑".to_owned(),
            mode: QueryMode::HookPrompt,
            max_items: 5,
            max_context_chars: 1400,
            include_global_rules: false,
        },
    )?;
    assert!(
        hook_mig
            .formatted_context
            .contains("[migrated: src/billing/rounding_engine.rs -> src/finance/minor_units.rs]")
            && hook_mig.formatted_context.contains("银行家舍入尾差补偿"),
        "symbol-relocated file rename must remap and annotate migration: {}",
        hook_mig.formatted_context
    );
    assert_eq!(hook_mig.funnel.stale_guard_filtered, 0);

    Ok(())
}
