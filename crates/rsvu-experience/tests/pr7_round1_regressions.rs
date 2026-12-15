//! Regression tests for PR #7 Round-1 P0 findings (`search` worktree leak,
//! question-form adopt trap, and standalone anchored ban polarity).

use std::fs;
use std::path::Path;

use rsvu_core::{
    ByteOffset, MessageId, RsvuError, RuleVersion, SessionId, SourceId, TurnSeq, resolve_scope,
};
use rsvu_experience::{
    CandidatePolarity, IngestExtractMode, ScopedSearchRequest, TurnInput, WindowBudget,
    analyze_turn_slice, commit_ingest_and_experience_atomic, search_project_with_conn,
};
use rsvu_ingest::fts5_code_zh_callback;
use rsvu_storage::{
    CustomTokenizer, MemoryBudget, SourceBatch, SourceCursor, StagedMessage, StagedSession,
    StoragePool, TokenizerKind,
};

fn open_pool(db_path: &Path) -> Result<StoragePool, RsvuError> {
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

#[test]
fn sibling_worktree_confirmed_decision_search_does_not_leak_outside_message()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let main_wt = tmp.path().join("wt-main");
    let sib_wt = tmp.path().join("wt-sib");
    fs::create_dir_all(&main_wt)?;
    assert!(
        std::process::Command::new("git")
            .args(["init", "-q"])
            .current_dir(&main_wt)
            .status()?
            .success()
    );
    assert!(
        std::process::Command::new("git")
            .args([
                "-C",
                &main_wt.to_string_lossy(),
                "commit",
                "--allow-empty",
                "-qm",
                "init"
            ])
            .status()?
            .success()
    );
    assert!(
        std::process::Command::new("git")
            .args([
                "-C",
                &main_wt.to_string_lossy(),
                "worktree",
                "add",
                "--detach",
                &sib_wt.to_string_lossy(),
            ])
            .status()?
            .success()
    );
    let main_scope = resolve_scope(&main_wt)?;
    let sib_scope = resolve_scope(&sib_wt)?;
    assert_eq!(main_scope.repo_id, sib_scope.repo_id);
    assert_ne!(main_scope.worktree_id, sib_scope.worktree_id);

    let pool = open_pool(&tmp.path().join("sib-leak.db"))?;
    let filler = "x".repeat(260);
    let long_sib_msg =
        format!("确认规则 cfg:shared_pool 必须启用；{filler} localmarker_sibling_secret");
    let src = SourceId::parse("sib.jsonl")?;
    let sid = SessionId::parse("sess-sib")?;
    let _ = commit_ingest_and_experience_atomic(
        &pool,
        "codex",
        &src,
        &SourceBatch {
            sessions: &[StagedSession {
                session_id: sid.clone(),
                repo_id: sib_scope.repo_id.clone(),
                worktree_id: sib_scope.worktree_id.clone(),
                subpath: sib_scope.subpath.clone(),
                timestamp: 500,
            }],
            messages: &[StagedMessage {
                session_id: sid,
                message_id: MessageId::parse("m-sib-1")?,
                repo_id: sib_scope.repo_id,
                worktree_id: sib_scope.worktree_id,
                subpath: sib_scope.subpath,
                turn_seq: TurnSeq::new(1),
                role: "user".to_owned(),
                created_at: 500,
                byte_offset: ByteOffset::new(0),
                byte_len: 320,
                content_hash: "h-sib-1".to_owned(),
                redacted_content: long_sib_msg,
                summary: "sib".to_owned(),
            }],
            actions: &[],
            action_exit_updates: &[],
            new_cursor: &SourceCursor {
                file_identity: "sib:1".to_owned(),
                byte_offset: ByteOffset::new(320),
                fingerprint: "sib-f1".to_owned(),
                parser_version: 9,
                db_cursor: None,
            },
            now_unix: 500,
            reconcile_full_source: false,
        },
        IngestExtractMode::OnlineAppend,
        WindowBudget::default(),
    )?;

    let res = pool.with_reader(|conn| {
        search_project_with_conn(
            conn,
            &ScopedSearchRequest {
                cwd: main_wt.clone(),
                host: "codex".to_owned(),
                session_id: SessionId::parse("main-q")?,
                query: "localmarker_sibling_secret".to_owned(),
                limit: 5,
                include_global_rules: false,
            },
        )
    })?;
    assert!(
        res.hits
            .iter()
            .all(|h| !h.summary_text.contains("localmarker_sibling_secret")),
        "sibling raw message tail must not leak via scoped search: {:?}",
        res.hits
    );
    Ok(())
}

#[test]
fn question_with_adopt_marker_filtered_and_standalone_ban_is_abandon()
-> Result<(), Box<dyn std::error::Error>> {
    let q_turns = [TurnInput {
        message_id: MessageId::parse("m-q")?,
        turn_seq: TurnSeq::new(1),
        role: "user".to_owned(),
        redacted_content: "必须使用 cfg:foo 吗？".to_owned(),
        byte_offset: ByteOffset::new(0),
        created_at: 100,
        actions: Vec::new(),
    }];
    let rv = RuleVersion::new(1)?;
    let q_cands = analyze_turn_slice(&q_turns, TurnSeq::new(1), rv, WindowBudget::default());
    assert!(q_cands.is_empty(), "question must be filtered: {q_cands:?}");

    let ban_turns = [TurnInput {
        message_id: MessageId::parse("m-ban")?,
        turn_seq: TurnSeq::new(1),
        role: "user".to_owned(),
        redacted_content: "禁止使用 cfg:legacy_pool".to_owned(),
        byte_offset: ByteOffset::new(100),
        created_at: 101,
        actions: Vec::new(),
    }];
    let ban_cands = analyze_turn_slice(&ban_turns, TurnSeq::new(1), rv, WindowBudget::default());
    assert_eq!(ban_cands.len(), 1);
    assert_eq!(ban_cands[0].polarity, CandidatePolarity::Abandon);
    Ok(())
}
