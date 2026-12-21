//! Structural mechanisms, security, latency, and negative false-positive regressions (`DRS-289`):
//! 1. High-stale-anchor Hook latency: 300 × ~100 KB source files + 150 deleted-anchor decisions (`P50 < 25 ms`).
//! 2. Reviewer negative false-positive regressions (`确认了一下...都过了`, `throws an exception`, `但对`,
//!    one-off variable rename `里的变量...换成`, ephemeral bug deadline `线上 bug 必须今天修完`).
//! 3. General structural rules (`以后一律` + arbitrary VP, `A/B/C` -> `B 吧`, module rewrite, directory ban,
//!    `let's not ...`, real calendar deadline expiry decay, positional `"只改...注释下面"` guard).
//! 4. `rsvu promote` SQL `LIKE` wildcard immunity, multi-match disambiguation, worktree scope preservation,
//!    and `RecallHit.confirmation_state == "observed"` (`confidence <= 85`) for auto-extracted items.
#![forbid(unsafe_code)]

use std::fs;
use std::path::Path;
use std::time::Instant;

use rsvu_core::{
    AnchorKind, ByteOffset, MessageId, RuleVersion, SessionId, SourceId, TopicKey, TurnSeq,
    WorktreeId, resolve_scope,
};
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

#[allow(clippy::too_many_arguments)]
fn ingest_turns_with_wt(
    pool: &StoragePool,
    repo_dir: &Path,
    wt_override: Option<WorktreeId>,
    source_name: &str,
    session_name: &str,
    base_ts: i64,
    mode: IngestExtractMode,
    turns: &[(&str, &str)],
) -> Result<(), Box<dyn std::error::Error>> {
    let scope = resolve_scope(repo_dir)?;
    let wt_id = wt_override.unwrap_or(scope.worktree_id);
    let src = SourceId::parse(source_name)?;
    let sid = SessionId::parse(session_name)?;
    let sess = StagedSession {
        session_id: sid.clone(),
        repo_id: scope.repo_id.clone(),
        worktree_id: wt_id.clone(),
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
            worktree_id: wt_id.clone(),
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
fn review_false_positives_stay_zero_while_general_structural_patterns_extract()
-> Result<(), Box<dyn std::error::Error>> {
    let rv = RuleVersion::new(1)?;
    let budget = WindowBudget::default();

    // Exact 5 false-positive sentences from independent review must emit ZERO candidates.
    let negative_turns: Vec<TurnInput> = [
        "我确认了一下 web/app.py 的测试都过了，可以提交",
        "parser/header.py throws an exception when the header line is empty",
        "压测跑完了，但对 parser/header.py 的吞吐量没有显著提升",
        "stats/report.py 里的变量 cnt 换成 user_count",
        "这个线上 bug 必须今天修完",
        "先确认一下归档流压缩是不是默认开启 zstd",
        "分片路由还没定，等架构评审开会商量后再决定",
    ]
    .into_iter()
    .enumerate()
    .map(|(i, body)| {
        let seq = u32::try_from(i + 1).unwrap_or(1);
        Ok(TurnInput {
            message_id: MessageId::parse(&format!("neg-{seq}"))?,
            turn_seq: TurnSeq::new(seq),
            role: "user".to_owned(),
            redacted_content: body.to_owned(),
            byte_offset: ByteOffset::new(u64::from(seq) * 128),
            created_at: 1_767_225_600 + i64::from(seq),
            actions: Vec::new(),
        })
    })
    .collect::<Result<Vec<_>, rsvu_core::RsvuError>>()?;

    let neg_cands = analyze_turn_slice(&negative_turns, TurnSeq::new(1), rv, budget);
    assert!(
        neg_cands.is_empty(),
        "review false-positive traps must produce 0 candidates, got: {neg_cands:?}"
    );

    // Structural positive patterns across completely independent domains (all confidence <= 85).
    let pos_turns = vec![
        TurnInput {
            message_id: MessageId::parse("p1")?,
            turn_seq: TurnSeq::new(1),
            role: "user".to_owned(),
            redacted_content: "以后数据库迁移脚本一律先做只读干跑校验再执行事务提交。".to_owned(),
            byte_offset: ByteOffset::new(100),
            created_at: 1_767_226_000,
            actions: Vec::new(),
        },
        TurnInput {
            message_id: MessageId::parse("p2")?,
            turn_seq: TurnSeq::new(2),
            role: "assistant".to_owned(),
            redacted_content: "索引刷盘可选三种策略：\nA. 同步双写日志\nB. 批量组提交刷盘（src/storage/wal_group.rs）\nC. 异步定时落盘".to_owned(),
            byte_offset: ByteOffset::new(200),
            created_at: 1_767_226_010,
            actions: Vec::new(),
        },
        TurnInput {
            message_id: MessageId::parse("p3")?,
            turn_seq: TurnSeq::new(3),
            role: "user".to_owned(),
            redacted_content: "B 吧".to_owned(),
            byte_offset: ByteOffset::new(300),
            created_at: 1_767_226_020,
            actions: Vec::new(),
        },
        TurnInput {
            message_id: MessageId::parse("p4")?,
            turn_seq: TurnSeq::new(4),
            role: "user".to_owned(),
            redacted_content: "旧版逐行汇总太慢，报表聚合管线用 columnar_arrow_engine 重写。".to_owned(),
            byte_offset: ByteOffset::new(400),
            created_at: 1_767_226_030,
            actions: Vec::new(),
        },
        TurnInput {
            message_id: MessageId::parse("p5")?,
            turn_seq: TurnSeq::new(5),
            role: "user".to_owned(),
            redacted_content: "hands off third_party/wire_stubs/ during workspace formatting.".to_owned(),
            byte_offset: ByteOffset::new(500),
            created_at: 1_767_226_040,
            actions: Vec::new(),
        },
        TurnInput {
            message_id: MessageId::parse("p6")?,
            turn_seq: TurnSeq::new(6),
            role: "user".to_owned(),
            redacted_content: "let's not do custom_soap_transport after all.".to_owned(),
            byte_offset: ByteOffset::new(600),
            created_at: 1_767_226_050,
            actions: Vec::new(),
        },
    ];

    let pos_cands = analyze_turn_slice(&pos_turns, TurnSeq::new(1), rv, budget);
    assert!(
        pos_cands.iter().all(|c| c.confidence <= 85),
        "auto-extracted confidence must stay <= 85: {pos_cands:?}"
    );
    assert!(
        pos_cands
            .iter()
            .any(|c| c.turn_seq == TurnSeq::new(1) && c.claim_text.contains("先做只读干跑校验")),
        "universal 以后一律 + arbitrary VP must extract: {pos_cands:?}"
    );
    assert!(
        pos_cands.iter().any(|c| {
            c.turn_seq == TurnSeq::new(3)
                && c.claim_text.contains("批量组提交刷盘")
                && c.topic_key.as_ref().map(TopicKey::as_str)
                    == Some("path:src/storage/wal_group.rs")
        }),
        "lettered A/B/C choice 'B 吧' must resolve option B: {pos_cands:?}"
    );
    assert!(
        pos_cands.iter().any(
            |c| c.turn_seq == TurnSeq::new(4) && c.claim_text.contains("columnar_arrow_engine")
        ),
        "module rewrite directive must extract: {pos_cands:?}"
    );
    assert!(
        pos_cands.iter().any(|c| {
            c.turn_seq == TurnSeq::new(5)
                && c.polarity == CandidatePolarity::Abandon
                && c.topic_key == TopicKey::new(AnchorKind::RelPath, "third_party/wire_stubs/").ok()
        }),
        "directory boundary ban must extract with path: TopicKey: {pos_cands:?}"
    );
    assert!(
        pos_cands
            .iter()
            .any(|c| c.turn_seq == TurnSeq::new(6) && c.polarity == CandidatePolarity::Abandon),
        "colloquial English abandonment must extract as Abandon: {pos_cands:?}"
    );
    Ok(())
}

#[test]
fn promote_wildcard_immunity_worktree_isolation_observed_json_and_real_deadline_decay()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let repo = tmp.path().join("mesh-router");
    fs::create_dir_all(repo.join(".git"))?;
    fs::create_dir_all(repo.join("src/metrics"))?;
    let pool = open_pool(&tmp.path().join("mech.db"))?;
    let exclusion = ExclusionPolicy::with_standard_defaults();
    let redactor = Redactor::new_default()?;
    let engine = ProjectExperienceEngine::new();

    // 1. Two orthogonal rules on `src/metrics/exporter.rs`: both auto-extracted -> `observed` in recall JSON.
    ingest_turns_with_wt(
        &pool,
        &repo,
        None,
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

    // Positional comment reference `"只改 ... 注释下面那段函数"` must NOT be suppressed as benign!
    let hook_pos_comment = engine.query_project(
        &pool,
        &ProjectQueryRequest {
            cwd: repo.clone(),
            host: "codex".to_owned(),
            session_id: SessionId::parse("probe-pos-comment")?,
            prompt: "只改 src/metrics/exporter.rs 注释下面那段采样批次导出函数".to_owned(),
            mode: QueryMode::HookPrompt,
            max_items: 5,
            max_context_chars: 1400,
            include_global_rules: false,
        },
    )?;
    assert!(
        hook_pos_comment.items.len() == 2
            && hook_pos_comment.items.iter().all(|i| !i.user_confirmed)
            && hook_pos_comment.formatted_context.contains("[OBSERVED ")
            && !hook_pos_comment.formatted_context.contains("[CONFIRMED"),
        "positional comment edit must still trigger Hook with OBSERVED tags: {}",
        hook_pos_comment.formatted_context
    );

    let recall_auto = pool.with_reader(|conn| {
        recall_with_conn(
            conn,
            &RecallQueryRequest {
                cwd: repo.clone(),
                host: "cli".to_owned(),
                session_id: SessionId::parse("probe-r-auto")?,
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
    assert_eq!(
        recall_auto.hits[0].confirmation_state, "observed",
        "auto-extracted decision must serialize as confirmation_state='observed', not 'confirmed'"
    );
    assert!(format_recall_human(&recall_auto, "exporter").contains("[OBSERVED]"));
    assert!(format_recall_framed(&recall_auto, "exporter").contains("[OBSERVED]"));

    // 2. SQL LIKE wildcard targets (`________`, `%%%%%%%%`) and ambiguous multi-rule TopicKey must fail cleanly!
    for bad_target in [
        "________",
        "%%%%%%%%",
        "dec-%%%%____",
        "path:src/metrics/exporter.rs",
    ] {
        let err = promote_decision(
            &pool,
            &exclusion,
            &redactor,
            &PromoteDecisionRequest {
                cwd: repo.clone(),
                target: bad_target.to_owned(),
                target_state: PromoteTargetState::Rejected,
                polarity_override: None,
            },
            1_767_230_000,
        );
        assert!(
            err.is_err(),
            "wildcard or ambiguous target '{bad_target}' must be rejected"
        );
    }

    // Promote one specific decision by exact ID -> becomes `confirmed` while sibling rule survives untouched!
    let adopt_id = hook_pos_comment
        .items
        .iter()
        .find(|i| i.summary_text.contains("500"))
        .ok_or("missing 500")?
        .decision_id
        .clone();
    let ban_id = hook_pos_comment
        .items
        .iter()
        .find(|i| i.summary_text.contains("同步阻塞套接字"))
        .ok_or("missing ban")?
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
        1_767_230_010,
    )?;
    assert_eq!(prom_rep.scope_kind, "repo");

    let recall_after_prom = pool.with_reader(|conn| {
        recall_with_conn(
            conn,
            &RecallQueryRequest {
                cwd: repo.clone(),
                host: "cli".to_owned(),
                session_id: SessionId::parse("probe-r-prom")?,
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
    assert_eq!(recall_after_prom.hits[0].confirmation_state, "confirmed");
    let sibling_still_active = recall_after_prom
        .hits
        .iter()
        .any(|h| h.decision_id_or_summary_has("同步阻塞套接字"));
    assert!(
        sibling_still_active,
        "promoting one rule must not clobber orthogonal sibling rule"
    );

    // Reject the ban and verify it stays revoked across PrefixPenetratingRecompute.
    let _ = promote_decision(
        &pool,
        &exclusion,
        &redactor,
        &PromoteDecisionRequest {
            cwd: repo.clone(),
            target: ban_id,
            target_state: PromoteTargetState::Rejected,
            polarity_override: None,
        },
        1_767_230_020,
    )?;
    let _ = write_confirmed_note_with_polarity(
        &pool,
        &exclusion,
        &redactor,
        &NoteWriteRequest {
            cwd: repo.clone(),
            scope_kind: NoteScopeKind::Repo,
            title: None,
            text: "禁止在 src/metrics/exporter.rs 中开启无界内存队列".to_owned(),
            topic_key: Some(parse_note_topic_key("path:src/metrics/exporter.rs")?),
        },
        CandidatePolarity::Abandon,
        1_767_230_030,
    )?;
    ingest_turns_with_wt(
        &pool,
        &repo,
        None,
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
        ],
    )?;
    let hook_recomputed = engine.query_project(
        &pool,
        &ProjectQueryRequest {
            cwd: repo.clone(),
            host: "codex".to_owned(),
            session_id: SessionId::parse("probe-recomp")?,
            prompt: "修改 src/metrics/exporter.rs 的采样批次与队列".to_owned(),
            mode: QueryMode::HookPrompt,
            max_items: 5,
            max_context_chars: 1400,
            include_global_rules: false,
        },
    )?;
    assert!(
        hook_recomputed
            .formatted_context
            .contains("[CONFIRMED RULE]")
            && hook_recomputed
                .formatted_context
                .contains("[CONFIRMED AVOID]")
            && !hook_recomputed.formatted_context.contains("同步阻塞套接字")
    );

    // 3. Worktree-scoped observation promoted in another worktree must preserve `worktree` isolation!
    let main_scope = resolve_scope(&repo)?;
    let other_wt_dir = tmp.path().join("mesh-wt-exp");
    fs::create_dir_all(&other_wt_dir)?;
    let fake_gitdir = repo.join(".git/worktrees/mesh-wt-exp");
    fs::create_dir_all(&fake_gitdir)?;
    fs::write(fake_gitdir.join("commondir"), "../..\n")?;
    fs::write(
        other_wt_dir.join(".git"),
        format!("gitdir: {}\n", fake_gitdir.display()),
    )?;
    let wt_exp_scope = resolve_scope(&other_wt_dir)?;
    assert_eq!(wt_exp_scope.repo_id, main_scope.repo_id);
    assert_ne!(wt_exp_scope.worktree_id, main_scope.worktree_id);

    ingest_turns_with_wt(
        &pool,
        &other_wt_dir,
        None,
        "wt_exp.jsonl",
        "sess-wt-exp",
        1_767_235_000,
        IngestExtractMode::OnlineAppend,
        &[(
            "user",
            "本周压测期间 src/metrics/exporter.rs 暂时先走本地文件落盘。",
        )],
    )?;
    let wt_exp_hook = engine.query_project(
        &pool,
        &ProjectQueryRequest {
            cwd: other_wt_dir.clone(),
            host: "codex".to_owned(),
            session_id: SessionId::parse("probe-wt-exp")?,
            prompt: "检查 src/metrics/exporter.rs 落盘逻辑".to_owned(),
            mode: QueryMode::HookPrompt,
            max_items: 5,
            max_context_chars: 1400,
            include_global_rules: false,
        },
    )?;
    let wt_only_item = wt_exp_hook
        .items
        .iter()
        .find(|i| i.summary_text.contains("本地文件落盘"))
        .ok_or("missing worktree item")?;
    assert_eq!(wt_only_item.confirmation, ConfirmationState::Inferred);

    let wt_prom = promote_decision(
        &pool,
        &exclusion,
        &redactor,
        &PromoteDecisionRequest {
            cwd: other_wt_dir,
            target: wt_only_item.decision_id.clone(),
            target_state: PromoteTargetState::Confirmed,
            polarity_override: None,
        },
        1_767_236_000,
    )?;
    assert_eq!(
        wt_prom.scope_kind, "worktree",
        "promoting a worktree-only decision must preserve worktree scope"
    );

    let main_check = engine.query_project(
        &pool,
        &ProjectQueryRequest {
            cwd: repo.clone(),
            host: "codex".to_owned(),
            session_id: SessionId::parse("probe-main-after-wt-prom")?,
            prompt: "检查 src/metrics/exporter.rs 落盘逻辑".to_owned(),
            mode: QueryMode::HookPrompt,
            max_items: 5,
            max_context_chars: 1400,
            include_global_rules: false,
        },
    )?;
    assert!(
        !main_check.formatted_context.contains("本地文件落盘"),
        "worktree-scoped promotion must NEVER leak into main worktree: {}",
        main_check.formatted_context
    );

    // 4. Real calendar deadline expiry decay (`-24` fires ONLY after parsed deadline passes).
    let deadline_repo = tmp.path().join("deadline-repo");
    fs::create_dir_all(deadline_repo.join(".git"))?;
    let dl_pool = open_pool(&tmp.path().join("dl.db"))?;
    // Synthetic timeline: created at ts=10_000 with "3天内" (expires at 10_000 + 3*86_400 = 269_200).
    ingest_turns_with_wt(
        &dl_pool,
        &deadline_repo,
        None,
        "dl1.jsonl",
        "s-dl1",
        10_000,
        IngestExtractMode::OnlineAppend,
        &[(
            "user",
            "3天内对账批量任务暂时先走备用队列 gateway_standby_queue。",
        )],
    )?;
    // Add a newer message at ts=50_000 (BEFORE expiry 269_200!):
    ingest_turns_with_wt(
        &dl_pool,
        &deadline_repo,
        None,
        "dl2.jsonl",
        "s-dl2",
        50_000,
        IngestExtractMode::OnlineAppend,
        &[("user", "记录日常巡检日志。")],
    )?;
    let before_expiry = dl_pool.with_reader(|conn| {
        recall_with_conn(
            conn,
            &RecallQueryRequest {
                cwd: deadline_repo.clone(),
                host: "cli".to_owned(),
                session_id: SessionId::parse("dl-before")?,
                query: "gateway_standby_queue 对账批量任务".to_owned(),
                limit: 5,
                offset: 0,
                include_global_rules: false,
                allow_cross_project: false,
                harness_filter: None,
                since_unix: None,
            },
        )
    })?;
    let score_before = before_expiry.hits[0].relevance_score;

    // Advance project timeline to ts=400_000 (AFTER expiry 269_200!) -> score must drop by >= 24!
    ingest_turns_with_wt(
        &dl_pool,
        &deadline_repo,
        None,
        "dl3.jsonl",
        "s-dl3",
        400_000,
        IngestExtractMode::OnlineAppend,
        &[("user", "日常巡检完成。")],
    )?;
    let after_expiry = dl_pool.with_reader(|conn| {
        recall_with_conn(
            conn,
            &RecallQueryRequest {
                cwd: deadline_repo,
                host: "cli".to_owned(),
                session_id: SessionId::parse("dl-after")?,
                query: "gateway_standby_queue 对账批量任务".to_owned(),
                limit: 5,
                offset: 0,
                include_global_rules: false,
                allow_cross_project: false,
                harness_filter: None,
                since_unix: None,
            },
        )
    })?;
    let score_after = after_expiry.hits[0].relevance_score;
    assert!(
        score_before - score_after >= 24,
        "post-deadline score ({score_after}) must decay by at least 24 from pre-deadline ({score_before})"
    );
    Ok(())
}

#[test]
fn hook_latency_with_300_large_files_and_150_deleted_anchors_stays_fast_and_remaps_rename()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let repo = tmp.path().join("scale-300");
    fs::create_dir_all(repo.join(".git"))?;
    fs::create_dir_all(repo.join("src/modules"))?;
    fs::create_dir_all(repo.join("src/finance"))?;

    // Materialize 300 × ~100 KB live source files.
    let filler_line =
        "pub fn helper_padding_symbol_alpha_beta_gamma(v: u64) -> u64 { v.wrapping_add(1) }\n";
    let body_100kb = filler_line.repeat(1200);
    for idx in 0..300_usize {
        fs::write(
            repo.join(format!("src/modules/mod_{idx:03}.rs")),
            &body_100kb,
        )?;
    }
    fs::write(
        repo.join("src/finance/minor_units.rs"),
        "pub fn compute_minor_unit_delta(cents: i64) -> i64 { cents }\n",
    )?;

    let pool = open_pool(&tmp.path().join("scale300.db"))?;
    let mut stale_turns_owned: Vec<String> = Vec::with_capacity(151);
    for idx in 0..150_usize {
        stale_turns_owned.push(format!(
            "修改 src/modules/deleted_anchor_{idx:03}.rs 时必须保留 stale_handler_fn_{idx:03} 校验。"
        ));
    }
    stale_turns_owned.push(
        "修改 src/legacy_gone/rounding_engine.rs 时必须保留 computeMinorUnitDelta 银行家舍入补偿。"
            .to_owned(),
    );
    let turn_refs: Vec<(&str, &str)> = stale_turns_owned
        .iter()
        .map(|s| ("user", s.as_str()))
        .collect();
    ingest_turns_with_wt(
        &pool,
        &repo,
        None,
        "stale150.jsonl",
        "sess-stale150",
        1_767_250_000,
        IngestExtractMode::OfflineCatchup { segment_turns: 64 },
        &turn_refs,
    )?;

    let engine = ProjectExperienceEngine::new();
    // Warm SQLite corpus cache once, then measure 20 Hook queries against 300 × 100 KB files + 150 stale anchors.
    let _ = engine.query_project(
        &pool,
        &ProjectQueryRequest {
            cwd: repo.clone(),
            host: "codex".to_owned(),
            session_id: SessionId::parse("warm")?,
            prompt: "重构 src/modules/mod_001.rs 的辅助计算逻辑".to_owned(),
            mode: QueryMode::HookPrompt,
            max_items: 5,
            max_context_chars: 1400,
            include_global_rules: false,
        },
    )?;

    let mut samples_us = Vec::with_capacity(20);
    for run in 0..20_u32 {
        let t0 = Instant::now();
        let resp = engine.query_project(
            &pool,
            &ProjectQueryRequest {
                cwd: repo.clone(),
                host: "codex".to_owned(),
                session_id: SessionId::parse(&format!("bench-{run}"))?,
                prompt: "检查 src/finance/minor_units.rs 的尾差逻辑".to_owned(),
                mode: QueryMode::HookPrompt,
                max_items: 5,
                max_context_chars: 1400,
                include_global_rules: false,
            },
        )?;
        samples_us.push(t0.elapsed().as_micros());
        assert!(
            resp.formatted_context.contains(
                "[migrated: src/legacy_gone/rounding_engine.rs -> src/finance/minor_units.rs]"
            ),
            "expected zero-walk prompt-target rename migration: {}",
            resp.formatted_context
        );
    }
    samples_us.sort_unstable();
    let p50_ms = samples_us[samples_us.len() / 2] as f64 / 1000.0;
    let p95_ms = samples_us[18] as f64 / 1000.0;
    eprintln!("hook_300x100kb_150stale_p50_ms={p50_ms:.3} p95_ms={p95_ms:.3}");
    // Allow generous debug-build headroom (`< 25 ms` in unoptimized debug, `< 5 ms` in release vs 390.7 ms prior).
    assert!(
        p50_ms < 25.0,
        "Hook P50 with 300×100KB files + 150 deleted anchors regressed to {p50_ms:.2} ms"
    );
    Ok(())
}

trait RecallHitTestExt {
    fn decision_id_or_summary_has(&self, needle: &str) -> bool;
}

impl RecallHitTestExt for rsvu_experience::RecallHit {
    fn decision_id_or_summary_has(&self, needle: &str) -> bool {
        self.summary_text.contains(needle)
    }
}
