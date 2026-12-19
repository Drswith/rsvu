//! Integration regressions for independent utility audit fixes (Cases 01–10, funnel telemetry, live-file guards).
#![forbid(unsafe_code)]

use std::fs;
use std::path::Path;

use rsvu_core::{ByteOffset, MessageId, SessionId, SourceId, TurnSeq, resolve_scope};
use rsvu_experience::{
    IngestExtractMode, ProjectExperienceEngine, ProjectQueryRequest, QueryMode, RecallQueryRequest,
    SearchHitKind, WindowBudget, commit_ingest_and_experience_atomic, recall_with_conn,
};
use rsvu_ingest::fts5_code_zh_callback;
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

fn ingest_dialogue(
    pool: &StoragePool,
    repo_dir: &Path,
    source_name: &str,
    session_name: &str,
    base_ts: i64,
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
        fingerprint: format!("fp-{session_name}-{last_seq}"),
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
        IngestExtractMode::OnlineAppend,
        WindowBudget::default(),
    )?;
    Ok(())
}

#[test]
fn english_adjacent_words_chinese_natural_rules_temp_exemptions_and_subject_boundaries()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let engine = ProjectExperienceEngine::new();

    // Case 10: space-separated adjacent English words ("beacon packets") cross Hook threshold.
    let harbor = tmp.path().join("harbor");
    fs::create_dir_all(harbor.join(".git"))?;
    let pool_10 = open_pool(&tmp.path().join("c10.db"))?;
    ingest_dialogue(
        &pool_10,
        &harbor,
        "s10.jsonl",
        "s10",
        1_000,
        &[
            (
                "user",
                "Always use COBS for beacon packets in this project.",
            ),
            ("assistant", "I will wire that into the transmitter."),
        ],
    )?;
    let h10 = engine.query_project(
        &pool_10,
        &ProjectQueryRequest {
            cwd: harbor,
            host: "codex".to_owned(),
            session_id: SessionId::parse("fresh-10")?,
            prompt: "Which encoder should I use for beacon packets?".to_owned(),
            mode: QueryMode::HookPrompt,
            max_items: 5,
            max_context_chars: 1200,
            include_global_rules: false,
        },
    )?;
    assert!(
        h10.formatted_context.contains("COBS"),
        "expected COBS in Hook output: {:?}",
        h10
    );
    assert_eq!(h10.funnel.decisions_evaluated, 1);
    assert_eq!(h10.funnel.below_threshold_filtered, 0);

    // Case 09: natural Chinese mixed-polarity rule ("不要用本地时区，必须统一用 UTC").
    let bay = tmp.path().join("bay");
    fs::create_dir_all(bay.join(".git"))?;
    let pool_09 = open_pool(&tmp.path().join("c09.db"))?;
    ingest_dialogue(
        &pool_09,
        &bay,
        "s09.jsonl",
        "s09",
        2_000,
        &[
            ("user", "潮汐采集器落库时不要用本地时区，必须统一用 UTC。"),
            ("assistant", "图表显示呢？"),
            ("user", "显示随浏览器，落库的约定一直有效。"),
        ],
    )?;
    let h09 = engine.query_project(
        &pool_09,
        &ProjectQueryRequest {
            cwd: bay,
            host: "codex".to_owned(),
            session_id: SessionId::parse("fresh-09")?,
            prompt: "新写一个潮汐采集器，落库时区怎么选？".to_owned(),
            mode: QueryMode::HookPrompt,
            max_items: 5,
            max_context_chars: 1200,
            include_global_rules: false,
        },
    )?;
    assert!(h09.formatted_context.contains("UTC"));
    assert!(h09.formatted_context.contains("不要用本地时区"));

    // Case 03: temporary demo exemption never promotes to repo-wide confirmed rule.
    let reef = tmp.path().join("reef");
    fs::create_dir_all(reef.join(".git"))?;
    let pool_03 = open_pool(&tmp.path().join("c03.db"))?;
    ingest_dialogue(
        &pool_03,
        &reef,
        "s03-1.jsonl",
        "s03-1",
        3_000,
        &[("user", "货签校验全仓必须验签，包括补单入口。")],
    )?;
    ingest_dialogue(
        &pool_03,
        &reef,
        "s03-2.jsonl",
        "s03-2",
        4_000,
        &[("user", "就展台那台先跳过货签验签，只限这次演示，收摊就删。")],
    )?;
    let r03 = pool_03.with_reader(|conn| {
        recall_with_conn(
            conn,
            &RecallQueryRequest {
                cwd: reef,
                host: "codex".to_owned(),
                session_id: SessionId::parse("fresh-03")?,
                query: "正式出库服务的货签校验要怎么接？".to_owned(),
                limit: 5,
                offset: 0,
                include_global_rules: false,
                allow_cross_project: false,
                harness_filter: None,
                since_unix: None,
            },
        )
    })?;
    assert_eq!(r03.hits[0].kind, SearchHitKind::Decision);
    assert!(r03.hits[0].summary_text.contains("全仓必须验签"));
    assert!(
        r03.hits
            .iter()
            .filter(|h| h.kind == SearchHitKind::Decision)
            .all(|h| !h.summary_text.contains("先跳过")),
        "temporary demo bypass must never promote to a Decision: {:?}",
        r03.hits
    );

    // Case 06 & Case 07: unapproved draft stays 0 decisions + contrasting entity modifier stays silent.
    let meadow = tmp.path().join("meadow");
    fs::create_dir_all(meadow.join(".git"))?;
    let pool_06 = open_pool(&tmp.path().join("c06.db"))?;
    ingest_dialogue(
        &pool_06,
        &meadow,
        "s06.jsonl",
        "s06",
        5_000,
        &[
            ("user", "邀请链接有效期如果改成 48 小时，投诉能少点么？"),
            (
                "assistant",
                "可以把草案写成：邀请链接有效期必须统一为 48 小时。",
            ),
            ("user", "法务点头才算，先做个成本估计。"),
            ("assistant", "还在等回复。"),
        ],
    )?;
    let h06 = engine.query_project(
        &pool_06,
        &ProjectQueryRequest {
            cwd: meadow.clone(),
            host: "codex".to_owned(),
            session_id: SessionId::parse("fresh-06")?,
            prompt: "邀请链接有效期有定论吗？".to_owned(),
            mode: QueryMode::HookPrompt,
            max_items: 5,
            max_context_chars: 1200,
            include_global_rules: false,
        },
    )?;
    assert!(h06.formatted_context.is_empty());
    assert_eq!(h06.funnel.decisions_evaluated, 0);
    let r06 = pool_06.with_reader(|conn| {
        recall_with_conn(
            conn,
            &RecallQueryRequest {
                cwd: meadow,
                host: "codex".to_owned(),
                session_id: SessionId::parse("fresh-06")?,
                query: "邀请链接有效期有定论吗？".to_owned(),
                limit: 5,
                offset: 0,
                include_global_rules: false,
                allow_cross_project: false,
                harness_filter: None,
                since_unix: None,
            },
        )
    })?;
    assert!(
        r06.hits
            .iter()
            .any(|h| h.summary_text.contains("法务点头才算")),
        "recall must surface pending approval caveat in same session: {:?}",
        r06.hits
    );

    let brass = tmp.path().join("brass");
    fs::create_dir_all(brass.join(".git"))?;
    let pool_07 = open_pool(&tmp.path().join("c07.db"))?;
    ingest_dialogue(
        &pool_07,
        &brass,
        "s07.jsonl",
        "s07",
        6_000,
        &[("user", "员工薪资对账单的附件脱敏必须遮掉工号前六位。")],
    )?;
    let h07 = engine.query_project(
        &pool_07,
        &ProjectQueryRequest {
            cwd: brass.clone(),
            host: "codex".to_owned(),
            session_id: SessionId::parse("fresh-07")?,
            prompt: "供应商对账单的附件脱敏怎么做？".to_owned(),
            mode: QueryMode::HookPrompt,
            max_items: 5,
            max_context_chars: 1200,
            include_global_rules: false,
        },
    )?;
    assert!(
        h07.formatted_context.is_empty(),
        "employee payroll rule must not fire on vendor statement prompt: {}",
        h07.formatted_context
    );
    let r07 = pool_07.with_reader(|conn| {
        recall_with_conn(
            conn,
            &RecallQueryRequest {
                cwd: brass,
                host: "codex".to_owned(),
                session_id: SessionId::parse("fresh-07")?,
                query: "供应商对账单的附件脱敏怎么做？".to_owned(),
                limit: 5,
                offset: 0,
                include_global_rules: false,
                allow_cross_project: false,
                harness_filter: None,
                since_unix: None,
            },
        )
    })?;
    assert!(
        r07.hits.iter().all(|h| h.kind != SearchHitKind::Decision),
        "contrasting subject entity must not promote Decision in recall: {:?}",
        r07.hits
    );
    Ok(())
}

#[test]
fn colloquial_revisions_dual_evidence_relocation_supersession_and_camelcase_deleted_file_guard()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let engine = ProjectExperienceEngine::new();

    // Cases 01, 05, 08: unnumbered colloquial settlements supersede earlier values and record dual-end evidence.
    let vellum = tmp.path().join("vellum");
    fs::create_dir_all(vellum.join(".git"))?;
    let pool_08 = open_pool(&tmp.path().join("c08.db"))?;
    ingest_dialogue(
        &pool_08,
        &vellum,
        "s08.jsonl",
        "s08",
        10_000,
        &[
            ("user", "索引压缩跑批默认放周日。"),
            ("assistant", "排好了。"),
            ("user", "周日有盘点，改周三。"),
            ("assistant", "好。"),
            ("user", "等会儿，周五机房最空，索引压缩跑批挪周五。"),
            ("assistant", "重排了。"),
            ("user", "刚收到停电通知，还是中间那个，周三定了。"),
        ],
    )?;
    let h08 = engine.query_project(
        &pool_08,
        &ProjectQueryRequest {
            cwd: vellum.clone(),
            host: "codex".to_owned(),
            session_id: SessionId::parse("fresh-08")?,
            prompt: "索引压缩跑批现在默认在哪天？".to_owned(),
            mode: QueryMode::HookPrompt,
            max_items: 5,
            max_context_chars: 1200,
            include_global_rules: false,
        },
    )?;
    assert!(h08.formatted_context.contains("周三定了"));
    assert!(!h08.formatted_context.contains("周日"));
    assert!(!h08.formatted_context.contains("周五"));
    assert!(
        h08.items[0].evidence.len() >= 2,
        "expected dual-end proposal+settlement evidence chain: {:?}",
        h08.items[0].evidence
    );

    // Case 04: cross-file deletion + relocation supersedes old path:core/refund.rs rule.
    let hollow = tmp.path().join("hollow");
    fs::create_dir_all(hollow.join(".git"))?;
    let pool_04 = open_pool(&tmp.path().join("c04.db"))?;
    ingest_dialogue(
        &pool_04,
        &hollow,
        "s04-1.jsonl",
        "s04-1",
        20_000,
        &[(
            "user",
            "退款舍入只改 core/refund.rs 的 roundDue，其他层别算。",
        )],
    )?;
    ingest_dialogue(
        &pool_04,
        &hollow,
        "s04-2.jsonl",
        "s04-2",
        23_600,
        &[(
            "user",
            "core/refund.rs 整个删了，roundDue 搬到 ledger/dust.rs 叫 settle_tail，退款舍入从这儿进。",
        )],
    )?;
    let r04 = pool_04.with_reader(|conn| {
        recall_with_conn(
            conn,
            &RecallQueryRequest {
                cwd: hollow,
                host: "codex".to_owned(),
                session_id: SessionId::parse("fresh-04")?,
                query: "退款舍入的入口在哪，接手时改哪个函数？".to_owned(),
                limit: 5,
                offset: 0,
                include_global_rules: false,
                allow_cross_project: false,
                harness_filter: None,
                since_unix: None,
            },
        )
    })?;
    assert_eq!(r04.hits[0].kind, SearchHitKind::Decision);
    assert_eq!(
        r04.hits[0].topic_key.as_ref().map(|k| k.as_str()),
        Some("path:ledger/dust.rs")
    );
    assert!(r04.hits[0].summary_text.contains("settle_tail"));
    assert!(
        r04.hits
            .iter()
            .all(|h| !h.summary_text.contains("只改 core/refund.rs")),
        "superseded old path rule must not resurface: {:?}",
        r04.hits
    );

    // Live-worktree guard: camelCase symbol only surviving in comment AND deleted file in populated dir.
    let live_repo = tmp.path().join("live_guard");
    fs::create_dir_all(live_repo.join(".git"))?;
    fs::create_dir_all(live_repo.join("src/core"))?;
    fs::write(
        live_repo.join("src/core/active.rs"),
        "// roundDue was migrated away\npub fn settle_tail() {}\n",
    )?;
    let pool_live = open_pool(&tmp.path().join("live.db"))?;
    ingest_dialogue(
        &pool_live,
        &live_repo,
        "slive.jsonl",
        "slive",
        30_000,
        &[
            ("user", "确认：src/core/active.rs 必须保留 roundDue 入口。"),
            (
                "user",
                "确认：src/core/deleted_old.rs 必须保留 legacyHandler 入口。",
            ),
        ],
    )?;
    let h_camel = engine.query_project(
        &pool_live,
        &ProjectQueryRequest {
            cwd: live_repo.clone(),
            host: "codex".to_owned(),
            session_id: SessionId::parse("p-camel")?,
            prompt: "重构 src/core/active.rs 结算逻辑".to_owned(),
            mode: QueryMode::HookPrompt,
            max_items: 5,
            max_context_chars: 1200,
            include_global_rules: false,
        },
    )?;
    assert!(h_camel.formatted_context.is_empty());
    assert_eq!(h_camel.funnel.stale_guard_filtered, 1);

    let h_deleted = engine.query_project(
        &pool_live,
        &ProjectQueryRequest {
            cwd: live_repo,
            host: "codex".to_owned(),
            session_id: SessionId::parse("p-del")?,
            prompt: "检查 src/core/deleted_old.rs 的入口".to_owned(),
            mode: QueryMode::HookPrompt,
            max_items: 5,
            max_context_chars: 1200,
            include_global_rules: false,
        },
    )?;
    assert!(h_deleted.formatted_context.is_empty());
    assert_eq!(h_deleted.funnel.stale_guard_filtered, 1);
    Ok(())
}
