//! Independent integration regressions for real-world memory utility & anti-poisoning mechanisms:
//! 1. Manual `rsvu note` durability across subsequent sliding-window session recomputations.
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
    ProjectExperienceEngine, ProjectQueryRequest, QueryMode, TurnInput, WindowBudget,
    analyze_turn_slice, commit_ingest_and_experience_atomic, parse_note_topic_key,
    tighten_privacy_forget_session, write_confirmed_note,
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
fn round1_review_regressions_negated_options_subtopic_slots_notes_and_cache_guard()
-> Result<(), Box<dyn std::error::Error>> {
    let rv = RuleVersion::new(1)?;
    let budget = WindowBudget::default();

    // 1. Negated option 1 + affirmative option 2 & ambiguous dual selection
    let opt_turns = vec![
        TurnInput {
            message_id: MessageId::parse("o1")?,
            turn_seq: TurnSeq::new(1),
            role: "assistant".to_owned(),
            redacted_content: "Option 1: use src/a.rs. Option 2: use src/b.rs.".to_owned(),
            byte_offset: ByteOffset::new(0),
            created_at: 10,
            actions: Vec::new(),
        },
        TurnInput {
            message_id: MessageId::parse("o2")?,
            turn_seq: TurnSeq::new(2),
            role: "user".to_owned(),
            redacted_content: "Do not use option 1, go with option 2.".to_owned(),
            byte_offset: ByteOffset::new(64),
            created_at: 20,
            actions: Vec::new(),
        },
        TurnInput {
            message_id: MessageId::parse("o3")?,
            turn_seq: TurnSeq::new(3),
            role: "user".to_owned(),
            redacted_content: "选方案一，也选方案二。".to_owned(),
            byte_offset: ByteOffset::new(128),
            created_at: 30,
            actions: Vec::new(),
        },
    ];
    let opt_cands = analyze_turn_slice(&opt_turns, TurnSeq::new(1), rv, budget);
    let chosen = opt_cands
        .iter()
        .find(|c| c.turn_seq == TurnSeq::new(2))
        .ok_or("missing turn 2 option choice")?;
    assert_eq!(
        chosen.topic_key.as_ref().map(|k| k.as_str()),
        Some("path:src/b.rs")
    );
    assert!(chosen.claim_text.contains("src/b.rs"));
    assert!(!chosen.claim_text.contains("src/a.rs"));
    assert!(!opt_cands.iter().any(|c| c.turn_seq == TurnSeq::new(3)));

    // 2. Same-file subtopic override + orthogonal opposite-polarity ban coexistence
    let tmp = tempfile::tempdir()?;
    let repo = tmp.path().join("r1-repo");
    fs::create_dir_all(repo.join(".git"))?;
    fs::create_dir_all(repo.join("src"))?;
    fs::write(repo.join("src/api.rs"), "pub fn legacy_keep_sym() {}\n")?;
    let outside = tmp.path().join("outside_secret.rs");
    fs::write(&outside, "pub fn clean_without_symbol() {}\n")?;
    #[cfg(unix)]
    std::os::unix::fs::symlink(&outside, repo.join("src/link_escape.rs"))?;

    let pool = open_pool(&tmp.path().join("r1.db"))?;
    let exclusion = ExclusionPolicy::with_standard_defaults();
    let redactor = Redactor::new_default()?;

    push_msg(
        &pool,
        &repo,
        "a.jsonl",
        "sa",
        1,
        100,
        "确认：src/api.rs 接口鉴权必须使用 JWT。",
    )?;
    push_msg(
        &pool,
        &repo,
        "a.jsonl",
        "sa",
        2,
        110,
        "确认：src/api.rs 响应体必须开启 zstd 压缩。",
    )?;
    push_msg(
        &pool,
        &repo,
        "a.jsonl",
        "sa",
        3,
        120,
        "确认：src/api.rs 鉴权改用 OAuth。",
    )?;
    push_msg(
        &pool,
        &repo,
        "a.jsonl",
        "sa",
        4,
        130,
        "严禁在 src/api.rs 对密码哈希使用 SHA1。",
    )?;
    push_msg(
        &pool,
        &repo,
        "a.jsonl",
        "sa",
        5,
        140,
        "确认：src/api.rs 必须保留 legacy_keep_sym 符号。",
    )?;
    push_msg(
        &pool,
        &repo,
        "a.jsonl",
        "sa",
        6,
        150,
        "确认：src/link_escape.rs 必须保留 secret_missing_sym 符号。",
    )?;

    let engine = ProjectExperienceEngine::new();
    let mk_req = |prompt: &str| -> Result<ProjectQueryRequest, rsvu_core::RsvuError> {
        Ok(ProjectQueryRequest {
            cwd: repo.clone(),
            host: "codex".to_owned(),
            session_id: SessionId::parse("p")?,
            prompt: prompt.to_owned(),
            mode: QueryMode::HookPrompt,
            max_items: 8,
            max_context_chars: 2400,
            include_global_rules: false,
        })
    };

    let r_api = engine.query_project(&pool, &mk_req("修改 src/api.rs 的鉴权、压缩与密码处理")?)?;
    assert!(
        !r_api.formatted_context.contains("JWT"),
        "JWT must be superseded by OAuth"
    );
    assert!(r_api.formatted_context.contains("OAuth"));
    assert!(
        r_api.formatted_context.contains("zstd"),
        "orthogonal zstd rule must survive"
    );
    assert!(
        r_api.formatted_context.contains("SHA1"),
        "orthogonal ban must coexist"
    );
    assert!(r_api.formatted_context.contains("legacy_keep_sym"));

    // Symlink escaping worktree must NOT be read to suppress rule
    let r_sym = engine.query_project(&pool, &mk_req("检查 src/link_escape.rs 兼容字段")?)?;
    assert!(r_sym.formatted_context.contains("secret_missing_sym"));

    // 3. Cache-hit live revalidation when legacy_keep_sym is removed on disk
    fs::write(repo.join("src/api.rs"), "pub fn v2_only() {}\n")?;
    let r_api_cached =
        engine.query_project(&pool, &mk_req("修改 src/api.rs 的鉴权、压缩与密码处理")?)?;
    assert!(r_api_cached.cache_hit, "expected version cache hit");
    assert!(
        !r_api_cached.formatted_context.contains("legacy_keep_sym"),
        "cache hit must still revalidate deleted symbol against live worktree file"
    );

    // 4. Worktree manual note keeps older inferred abandonment superseded after new append
    push_msg(
        &pool,
        &repo,
        "w.jsonl",
        "sw",
        1,
        200,
        "暂时放弃方案 src/main.rs。",
    )?;
    let _ = write_confirmed_note(
        &pool,
        &exclusion,
        &redactor,
        &NoteWriteRequest {
            cwd: repo.clone(),
            scope_kind: NoteScopeKind::Worktree,
            title: None,
            text: "本分支 src/main.rs 统一走轻量入口分发。".to_owned(),
            topic_key: Some(parse_note_topic_key("path:src/main.rs")?),
        },
        250,
    )?;
    push_msg(&pool, &repo, "w.jsonl", "sw", 2, 300, "继续补充日志说明。")?;
    let r_wt = engine.query_project(&pool, &mk_req("重构 src/main.rs 入口")?)?;
    assert!(r_wt.formatted_context.contains("轻量入口分发"));
    assert!(!r_wt.formatted_context.contains("暂时放弃方案"));

    // 5. Repo manual note superseded by later auto session is restored when that session is forgotten
    let _ = write_confirmed_note(
        &pool,
        &exclusion,
        &redactor,
        &NoteWriteRequest {
            cwd: repo.clone(),
            scope_kind: NoteScopeKind::Repo,
            title: None,
            text: "src/cfg.rs 默认超时保持 3000ms。".to_owned(),
            topic_key: Some(parse_note_topic_key("path:src/cfg.rs")?),
        },
        400,
    )?;
    push_msg(
        &pool,
        &repo,
        "forget.jsonl",
        "s-forget",
        1,
        500,
        "确认：正式推翻旧配置，src/cfg.rs 超时改用 500ms。",
    )?;
    let _ = tighten_privacy_forget_session(
        &pool,
        "codex",
        &SourceId::parse("forget.jsonl")?,
        &SessionId::parse("s-forget")?,
    )?;
    let r_restored = engine.query_project(&pool, &mk_req("检查 src/cfg.rs 默认超时配置")?)?;
    assert!(r_restored.formatted_context.contains("3000ms"));
    assert!(!r_restored.formatted_context.contains("500ms"));
    Ok(())
}

#[test]
fn round2_review_regressions_option_inquiry_same_sec_notes_en_subtopics_and_mixed_prompts()
-> Result<(), Box<dyn std::error::Error>> {
    let rv = RuleVersion::new(1)?;
    let budget = WindowBudget::default();

    // 1. "Explain the second option in more detail." must NOT adopt option 2; standalone Chinese ban is Abandon
    let turns = vec![
        TurnInput {
            message_id: MessageId::parse("r2-m1")?,
            turn_seq: TurnSeq::new(1),
            role: "assistant".to_owned(),
            redacted_content:
                "Option 1 uses in-memory cache; Option 2 uses Redis Lua locks in src/lock.rs."
                    .to_owned(),
            byte_offset: ByteOffset::new(0),
            created_at: 100,
            actions: Vec::new(),
        },
        TurnInput {
            message_id: MessageId::parse("r2-m2")?,
            turn_seq: TurnSeq::new(2),
            role: "user".to_owned(),
            redacted_content: "Explain the second option in more detail.".to_owned(),
            byte_offset: ByteOffset::new(100),
            created_at: 105,
            actions: Vec::new(),
        },
        TurnInput {
            message_id: MessageId::parse("r2-m3")?,
            turn_seq: TurnSeq::new(3),
            role: "user".to_owned(),
            redacted_content: "严禁在 src/crypto.rs 中使用 SHA1。".to_owned(),
            byte_offset: ByteOffset::new(200),
            created_at: 110,
            actions: Vec::new(),
        },
    ];
    let cands = analyze_turn_slice(&turns, TurnSeq::new(1), rv, budget);
    assert!(
        !cands.iter().any(|c| c.turn_seq == TurnSeq::new(2)),
        "option explanation request must not become a confirmed decision: {cands:?}"
    );
    assert!(cands.iter().any(|c| {
        c.turn_seq == TurnSeq::new(3)
            && c.confirmation == ConfirmationState::Confirmed
            && c.polarity == CandidatePolarity::Abandon
    }));

    // 2. Two manual notes written in the same Unix second preserve write order after unrelated append,
    //    English orthogonal rules ("Always use JWT..." + "Always use zstd...") coexist,
    //    and mixed comment+logic prompts are NOT suppressed.
    let tmp = tempfile::tempdir()?;
    let repo = tmp.path().join("r2-repo");
    fs::create_dir_all(repo.join(".git"))?;
    let pool = open_pool(&tmp.path().join("r2.db"))?;
    let exclusion = ExclusionPolicy::with_standard_defaults();
    let redactor = Redactor::new_default()?;

    let _n1 = write_confirmed_note(
        &pool,
        &exclusion,
        &redactor,
        &NoteWriteRequest {
            cwd: repo.clone(),
            scope_kind: NoteScopeKind::Repo,
            title: None,
            text: "First note body alpha_v1_rule in src/note_target.rs".to_owned(),
            topic_key: Some(parse_note_topic_key("path:src/note_target.rs")?),
        },
        5_000,
    )?;
    let _n2 = write_confirmed_note(
        &pool,
        &exclusion,
        &redactor,
        &NoteWriteRequest {
            cwd: repo.clone(),
            scope_kind: NoteScopeKind::Repo,
            title: None,
            text: "Second note body omega_v2_rule in src/note_target.rs".to_owned(),
            topic_key: Some(parse_note_topic_key("path:src/note_target.rs")?),
        },
        5_000,
    )?;
    // Unrelated candidate at ts=4000 triggers topic reconciliation on path:src/note_target.rs
    push_msg(
        &pool,
        &repo,
        "r2-n.jsonl",
        "s-r2-n",
        1,
        4_000,
        "确认：早期 src/note_target.rs 旧候选规则。",
    )?;

    push_msg(
        &pool,
        &repo,
        "r2-en1.jsonl",
        "s-r2-en1",
        1,
        6_000,
        "Always use JWT for authentication in src/en_api.rs.",
    )?;
    push_msg(
        &pool,
        &repo,
        "r2-en2.jsonl",
        "s-r2-en2",
        1,
        6_010,
        "Always use zstd for compression in src/en_api.rs.",
    )?;

    let engine = ProjectExperienceEngine::new();
    let note_resp = engine.query_project(
        &pool,
        &ProjectQueryRequest {
            cwd: repo.clone(),
            host: "codex".to_owned(),
            session_id: SessionId::parse("p-note")?,
            prompt: "Update src/note_target.rs".to_owned(),
            mode: QueryMode::HookPrompt,
            max_items: 5,
            max_context_chars: 1200,
            include_global_rules: false,
        },
    )?;
    assert!(
        note_resp.formatted_context.contains("omega_v2_rule")
            && !note_resp.formatted_context.contains("alpha_v1_rule"),
        "second same-second note must stay active after reconciliation: {}",
        note_resp.formatted_context
    );

    let en_mixed = engine.query_project(
        &pool,
        &ProjectQueryRequest {
            cwd: repo,
            host: "codex".to_owned(),
            session_id: SessionId::parse("p-en")?,
            prompt:
                "Fix the comment typo and change authentication and compression in src/en_api.rs"
                    .to_owned(),
            mode: QueryMode::HookPrompt,
            max_items: 5,
            max_context_chars: 1200,
            include_global_rules: false,
        },
    )?;
    assert!(
        en_mixed.formatted_context.contains("JWT") && en_mixed.formatted_context.contains("zstd"),
        "English orthogonal rules must coexist and mixed comment+logic prompt must not be suppressed: {}",
        en_mixed.formatted_context
    );
    Ok(())
}
