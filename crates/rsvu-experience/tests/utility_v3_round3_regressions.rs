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
    CandidatePolarity, IngestExtractMode, NoteScopeKind, NoteWriteRequest, ProjectExperienceEngine,
    ProjectQueryRequest, QueryMode, TurnInput, WindowBudget, analyze_turn_slice,
    commit_ingest_and_experience_atomic, parse_note_topic_key, write_confirmed_note,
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

use rsvu_experience::{RecallQueryRequest, SearchHitKind, recall_with_conn};

#[test]
fn round3_review_regressions_same_path_replace_negated_adopt_options_backdate_and_xproj_polarity()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let repo_a = tmp.path().join("repo-a");
    let repo_b = tmp.path().join("repo-b");
    fs::create_dir_all(repo_a.join(".git"))?;
    fs::create_dir_all(repo_b.join(".git"))?;
    let pool = open_pool(&tmp.path().join("round3.db"))?;
    let exclusion = ExclusionPolicy::with_standard_defaults();
    let redactor = Redactor::new_default()?;
    let engine = ProjectExperienceEngine::new();
    let rv = RuleVersion::new(1)?;

    // 1. Explicit same-path replacement with new terminology (`JWT` -> `改用 OAuth`) supersedes prior rule.
    push_msg(
        &pool,
        &repo_a,
        "r3-replace.jsonl",
        "sess-r3-rep",
        1,
        1_700_600_010,
        "确认：src/api.rs 必须使用 JWT。",
    )?;
    push_msg(
        &pool,
        &repo_a,
        "r3-replace.jsonl",
        "sess-r3-rep",
        2,
        1_700_600_020,
        "确认：src/api.rs 改用 OAuth。",
    )?;
    let rep_resp = engine.query_project(
        &pool,
        &ProjectQueryRequest {
            host: "codex".to_owned(),
            session_id: SessionId::parse("probe-r3")?,
            cwd: repo_a.clone(),
            prompt: "修改 src/api.rs 的鉴权入口".to_owned(),
            mode: QueryMode::HookPrompt,
            max_items: 5,
            max_context_chars: 1600,
            include_global_rules: true,
        },
    )?;
    assert!(
        rep_resp.formatted_context.contains("OAuth") && !rep_resp.formatted_context.contains("JWT"),
        "expected explicit same-path replacement to supersede JWT: {}",
        rep_resp.formatted_context
    );

    // 2. Compact hook output preserves resolvable `source: host:source_id/session_id #off=...` coordinate.
    let compact_resp = engine.query_project(
        &pool,
        &ProjectQueryRequest {
            host: "codex".to_owned(),
            session_id: SessionId::parse("probe-r3")?,
            cwd: repo_a.clone(),
            prompt: "修改 src/api.rs 的鉴权入口".to_owned(),
            mode: QueryMode::HookPrompt,
            max_items: 1,
            max_context_chars: 96,
            include_global_rules: false,
        },
    )?;
    assert!(
        compact_resp
            .formatted_context
            .contains("(source: codex:r3-replace.jsonl/sess-r3-rep #off="),
        "compact hook output must keep resolvable source coordinate: {}",
        compact_resp.formatted_context
    );

    // 3. Negated English adoption (`Don't stick with src/old.rs.`) must never become an `Adopt` rule.
    let neg_adopt = analyze_turn_slice(
        &[TurnInput {
            turn_seq: TurnSeq::new(1),
            message_id: MessageId::parse("m-neg-adopt")?,
            role: "user".to_owned(),
            created_at: 1_700_600_100,
            byte_offset: ByteOffset::new(0),
            redacted_content: "Don't stick with src/old.rs.".to_owned(),
            actions: vec![],
        }],
        TurnSeq::new(1),
        rv,
        WindowBudget::default(),
    );
    assert!(
        neg_adopt
            .iter()
            .all(|c| c.polarity != CandidatePolarity::Adopt),
        "negated adoption phrase must not produce Adopt candidate: {neg_adopt:?}"
    );

    // 4. Rejected option anchor must not leak into unanchored selected option; `option 10` must not match `option 1`.
    let opt_leak = analyze_turn_slice(
        &[
            TurnInput {
                turn_seq: TurnSeq::new(1),
                message_id: MessageId::parse("m-opt-asst")?,
                role: "assistant".to_owned(),
                created_at: 1_700_600_110,
                byte_offset: ByteOffset::new(0),
                redacted_content: "Option 1: enable src/one.rs. Option 2: use an in-memory queue."
                    .to_owned(),
                actions: vec![],
            },
            TurnInput {
                turn_seq: TurnSeq::new(2),
                message_id: MessageId::parse("m-opt-user")?,
                role: "user".to_owned(),
                created_at: 1_700_600_115,
                byte_offset: ByteOffset::new(128),
                redacted_content: "Pick option 2.".to_owned(),
                actions: vec![],
            },
        ],
        TurnSeq::new(1),
        rv,
        WindowBudget::default(),
    );
    assert!(
        opt_leak.iter().all(|c| c
            .topic_key
            .as_ref()
            .is_none_or(|tk| tk.as_str() != "path:src/one.rs")),
        "rejected option path leaked into selected option: {opt_leak:?}"
    );

    let opt_ten = analyze_turn_slice(
        &[
            TurnInput {
                turn_seq: TurnSeq::new(1),
                message_id: MessageId::parse("m-opt10-a")?,
                role: "assistant".to_owned(),
                created_at: 1_700_600_120,
                byte_offset: ByteOffset::new(0),
                redacted_content: "Option 1: enable src/one.rs. Option 2: enable src/two.rs."
                    .to_owned(),
                actions: vec![],
            },
            TurnInput {
                turn_seq: TurnSeq::new(2),
                message_id: MessageId::parse("m-opt10-u")?,
                role: "user".to_owned(),
                created_at: 1_700_600_125,
                byte_offset: ByteOffset::new(128),
                redacted_content: "Pick option 10.".to_owned(),
                actions: vec![],
            },
        ],
        TurnSeq::new(1),
        rv,
        WindowBudget::default(),
    );
    assert!(
        opt_ten.is_empty(),
        "Pick option 10 must not match option 1: {opt_ten:?}"
    );

    // 5. Cross-project recall preserves `Abandon` polarity and strips `[ABANDON] ` prefix.
    push_msg(
        &pool,
        &repo_b,
        "r3-ban.jsonl",
        "sess-r3-ban",
        1,
        1_700_600_200,
        "严禁在 src/crypto.rs 中使用 MD5 摘要。",
    )?;
    let xproj = pool.with_reader(|conn| {
        recall_with_conn(
            conn,
            &RecallQueryRequest {
                host: "codex".to_owned(),
                session_id: SessionId::parse("probe-xproj")?,
                cwd: repo_a.clone(),
                query: "src/crypto.rs MD5".to_owned(),
                limit: 5,
                offset: 0,
                include_global_rules: true,
                allow_cross_project: true,
                harness_filter: None,
                since_unix: None,
            },
        )
    })?;
    let ban_hit = xproj
        .hits
        .iter()
        .find(|h| h.kind == SearchHitKind::Decision && h.summary_text.contains("MD5"))
        .ok_or("missing cross-project ban decision")?;
    assert_eq!(ban_hit.polarity, Some(CandidatePolarity::Abandon));
    assert!(!ban_hit.summary_text.starts_with("[ABANDON]"));

    // 6. Backdated note (`ts=200` after `ts=300`) stays superseded before and after reconciliation.
    let tk_bd = Some(parse_note_topic_key("path:src/backdate.rs")?);
    let _n300 = write_confirmed_note(
        &pool,
        &exclusion,
        &redactor,
        &NoteWriteRequest {
            cwd: repo_a.clone(),
            scope_kind: NoteScopeKind::Repo,
            title: None,
            text: "src/backdate.rs newer note v300".to_owned(),
            topic_key: tk_bd.clone(),
        },
        1_700_600_300,
    )?;
    let _n200 = write_confirmed_note(
        &pool,
        &exclusion,
        &redactor,
        &NoteWriteRequest {
            cwd: repo_a.clone(),
            scope_kind: NoteScopeKind::Repo,
            title: None,
            text: "src/backdate.rs older backdated note v200".to_owned(),
            topic_key: tk_bd,
        },
        1_700_600_200,
    )?;
    let bd_resp = engine.query_project(
        &pool,
        &ProjectQueryRequest {
            host: "codex".to_owned(),
            session_id: SessionId::parse("probe-r3")?,
            cwd: repo_a,
            prompt: "检查 src/backdate.rs".to_owned(),
            mode: QueryMode::HookPrompt,
            max_items: 5,
            max_context_chars: 1200,
            include_global_rules: false,
        },
    )?;
    assert!(
        bd_resp.formatted_context.contains("v300") && !bd_resp.formatted_context.contains("v200"),
        "newer note v300 must remain active over backdated v200: {}",
        bd_resp.formatted_context
    );
    Ok(())
}
