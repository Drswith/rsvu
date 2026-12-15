//! Regression coverage for PR #6 Round-2 findings (worktree-scoped session purge,
//! unchanged-EOF offline catch-up draining, and exact action_exit_updates turn lookup).

use std::fs;
use std::path::Path;

use rsvu_core::{ByteOffset, MessageId, RsvuError, SessionId, SourceId, TurnSeq, resolve_scope};
use rsvu_experience::{
    IngestExtractMode, ProjectExperienceEngine, ProjectQueryRequest, QueryMode, WindowBudget,
    commit_ingest_and_experience_atomic, ingest_codex_file_and_extract,
    tighten_privacy_purge_path_prefix,
};
use rsvu_ingest::{ExclusionPolicy, IngestOptions, Redactor, fts5_code_zh_callback};
use rsvu_storage::{
    ActionExitUpdate, CustomTokenizer, MemoryBudget, SourceBatch, SourceCursor, StagedAction,
    StagedMessage, StagedSession, StoragePool, TokenizerKind, verify_fts_integrity,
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
fn privacy_purge_path_prefix_does_not_cross_worktree_boundary_for_shared_session()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let main_wt = tmp.path().join("wt-main");
    let feat_git = main_wt.join(".git/worktrees/feat");
    fs::create_dir_all(&feat_git)?;
    fs::write(feat_git.join("commondir"), "../..\n")?;
    let feat_wt = tmp.path().join("wt-feat");
    fs::create_dir_all(&feat_wt)?;
    fs::write(
        feat_wt.join(".git"),
        format!("gitdir: {}\n", feat_git.display()),
    )?;
    fs::write(
        feat_git.join("gitdir"),
        format!("{}\n", feat_wt.join(".git").display()),
    )?;

    let scope_main = resolve_scope(&main_wt)?;
    let scope_feat = resolve_scope(&feat_wt)?;
    let pool = open_pool(&tmp.path().join("shared-purge.db"))?;
    let sid = SessionId::parse("s-shared-wt")?;
    let src = SourceId::parse("shared.jsonl")?;

    let _ = commit_ingest_and_experience_atomic(
        &pool,
        "codex",
        &src,
        &SourceBatch {
            sessions: &[StagedSession {
                session_id: sid.clone(),
                repo_id: scope_feat.repo_id.clone(),
                worktree_id: scope_feat.worktree_id.clone(),
                subpath: Some("packages/public".to_owned()),
                timestamp: 10,
            }],
            messages: &[StagedMessage {
                session_id: sid.clone(),
                message_id: MessageId::parse("m-feat")?,
                repo_id: scope_feat.repo_id.clone(),
                worktree_id: scope_feat.worktree_id.clone(),
                subpath: Some("packages/public".to_owned()),
                turn_seq: TurnSeq::new(1),
                role: "user".to_owned(),
                created_at: 10,
                byte_offset: ByteOffset::new(100),
                byte_len: 80,
                content_hash: "h-feat".to_owned(),
                redacted_content: "暂时放弃方案 sym:feat_wt_keep".to_owned(),
                summary: "feat".to_owned(),
            }],
            actions: &[],
            action_exit_updates: &[],
            new_cursor: &SourceCursor {
                file_identity: "s:1".to_owned(),
                byte_offset: ByteOffset::new(100),
                fingerprint: "f1".to_owned(),
                parser_version: 9,
                db_cursor: None,
            },
            now_unix: 10,
            reconcile_full_source: false,
        },
        IngestExtractMode::OnlineAppend,
        WindowBudget::default(),
    )?;

    let _ = commit_ingest_and_experience_atomic(
        &pool,
        "codex",
        &src,
        &SourceBatch {
            sessions: &[StagedSession {
                session_id: sid.clone(),
                repo_id: scope_main.repo_id.clone(),
                worktree_id: scope_main.worktree_id.clone(),
                subpath: Some("packages/secret_sub".to_owned()),
                timestamp: 20,
            }],
            messages: &[StagedMessage {
                session_id: sid.clone(),
                message_id: MessageId::parse("m-main")?,
                repo_id: scope_main.repo_id.clone(),
                worktree_id: scope_main.worktree_id.clone(),
                subpath: Some("packages/secret_sub".to_owned()),
                turn_seq: TurnSeq::new(2),
                role: "user".to_owned(),
                created_at: 20,
                byte_offset: ByteOffset::new(200),
                byte_len: 80,
                content_hash: "h-main".to_owned(),
                redacted_content: "暂时放弃方案 sym:main_wt_purge".to_owned(),
                summary: "main".to_owned(),
            }],
            actions: &[],
            action_exit_updates: &[],
            new_cursor: &SourceCursor {
                file_identity: "s:1".to_owned(),
                byte_offset: ByteOffset::new(200),
                fingerprint: "f2".to_owned(),
                parser_version: 9,
                db_cursor: None,
            },
            now_unix: 20,
            reconcile_full_source: false,
        },
        IngestExtractMode::OnlineAppend,
        WindowBudget::default(),
    )?;

    let _ = tighten_privacy_purge_path_prefix(
        &pool,
        &scope_main.repo_id,
        &scope_main.worktree_id,
        "packages/secret_sub",
    )?;
    pool.with_writer(verify_fts_integrity)?;

    let feat_msgs: i64 = pool.with_reader(|r| {
        r.query_row(
            "SELECT COUNT(*) FROM messages WHERE worktree_id = ?1",
            [scope_feat.worktree_id.as_str()],
            |row| row.get(0),
        )
        .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))
    })?;
    let main_msgs: i64 = pool.with_reader(|r| {
        r.query_row(
            "SELECT COUNT(*) FROM messages WHERE worktree_id = ?1",
            [scope_main.worktree_id.as_str()],
            |row| row.get(0),
        )
        .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))
    })?;
    assert_eq!(main_msgs, 0);
    assert_eq!(feat_msgs, 1, "worktree B messages must remain intact");

    let engine = ProjectExperienceEngine::new();
    let feat_resp = engine.query_project(
        &pool,
        &ProjectQueryRequest {
            cwd: feat_wt,
            host: "codex".to_owned(),
            session_id: sid,
            prompt: "feat_wt_keep main_wt_purge".to_owned(),
            mode: QueryMode::HookPrompt,
            max_items: 5,
            max_context_chars: 1200,
            include_global_rules: false,
        },
    )?;
    assert!(feat_resp.formatted_context.contains("feat_wt_keep"));
    assert!(!feat_resp.formatted_context.contains("main_wt_purge"));
    Ok(())
}

#[test]
fn offline_catchup_at_unchanged_eof_and_action_exit_lookup_work_accurately()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let repo = tmp.path().join("eof-catchup");
    fs::create_dir_all(repo.join(".git"))?;
    let scope = resolve_scope(&repo)?;
    let exclusion = ExclusionPolicy::with_standard_defaults();
    let redactor = Redactor::new_default()?;
    let jsonl = tmp.path().join("eof.jsonl");

    let mut lines = vec![serde_json::json!({
        "timestamp": "2026-12-10T14:00:00Z",
        "type": "session_meta",
        "payload": { "session_id": "s-eof", "cwd": repo.to_string_lossy() }
    })];
    for seq in 1..=12_u32 {
        let text = match seq {
            2 => "暂时放弃方案 `eof_rule` 的旧思路".to_owned(),
            11 => "明确恢复使用 `eof_rule`，以后统一以 `eof_rule` 为准".to_owned(),
            _ => format!("第 {seq} 轮实现记录"),
        };
        lines.push(serde_json::json!({
            "timestamp": format!("2026-12-10T14:00:{:02}Z", seq + 1),
            "role": "user",
            "id": format!("m-eof-{seq}"),
            "content": text,
        }));
    }
    fs::write(
        &jsonl,
        lines
            .iter()
            .map(std::string::ToString::to_string)
            .collect::<Vec<_>>()
            .join("\n")
            + "\n",
    )?;

    let pool = open_pool(&tmp.path().join("eof.db"))?;
    let src = SourceId::parse("eof.jsonl")?;
    let opts = IngestOptions {
        default_workdir: Some(repo.clone()),
        ..IngestOptions::default()
    };
    let tight_budget = WindowBudget {
        recent_turns: 4,
        max_tool_output_bytes: 512,
        max_candidate_span_turns: 2,
        max_online_window_bytes: 32,
    };
    let rep_online = ingest_codex_file_and_extract(
        &pool,
        &jsonl,
        &src,
        &scope,
        &exclusion,
        &redactor,
        100,
        &opts,
        IngestExtractMode::OnlineAppend,
        tight_budget,
    )?;
    assert!(rep_online.windows.iter().any(|w| w.deferred_over_budget));

    // At unchanged EOF, OfflineCatchup MUST still drain pending_recompute=1 in bounded 4-turn segments.
    let rep_eof = ingest_codex_file_and_extract(
        &pool,
        &jsonl,
        &src,
        &scope,
        &exclusion,
        &redactor,
        200,
        &opts,
        IngestExtractMode::OfflineCatchup { segment_turns: 4 },
        WindowBudget::default(),
    )?;
    assert!(
        rep_eof.windows.len() >= 3,
        "expected >=3 bounded 4-turn segments, got {:?}",
        rep_eof.windows.len()
    );
    let pending: i64 = pool.with_reader(|r| {
        r.query_row(
            "SELECT pending_recompute FROM sessions WHERE session_id = 's-eof'",
            [],
            |row| row.get(0),
        )
        .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))
    })?;
    assert_eq!(pending, 0);

    let engine = ProjectExperienceEngine::new();
    let recalled = engine.query_project(
        &pool,
        &ProjectQueryRequest {
            cwd: repo,
            host: "codex".to_owned(),
            session_id: SessionId::parse("s-eof")?,
            prompt: "检查 eof_rule".to_owned(),
            mode: QueryMode::HookPrompt,
            max_items: 5,
            max_context_chars: 1200,
            include_global_rules: false,
        },
    )?;
    assert!(recalled.formatted_context.contains("eof_rule"));

    // Updating exit_code on turn 12 must NOT force recomputation from TurnSeq(0).
    let sid_act = SessionId::parse("s-act")?;
    let msgs_act: Vec<StagedMessage> = (1..=12_u32)
        .map(|s| -> Result<StagedMessage, RsvuError> {
            Ok(StagedMessage {
                session_id: sid_act.clone(),
                message_id: MessageId::parse(&format!("ma-{s}"))?,
                repo_id: scope.repo_id.clone(),
                worktree_id: scope.worktree_id.clone(),
                subpath: scope.subpath.clone(),
                turn_seq: TurnSeq::new(s),
                role: "user".to_owned(),
                created_at: 300 + i64::from(s),
                byte_offset: ByteOffset::new(u64::from(s) * 100),
                byte_len: 40,
                content_hash: format!("ha-{s}"),
                redacted_content: format!("第 {s} 轮命令检查"),
                summary: "cmd".to_owned(),
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    let act_src = SourceId::parse("act.jsonl")?;
    let _ = commit_ingest_and_experience_atomic(
        &pool,
        "codex",
        &act_src,
        &SourceBatch {
            sessions: &[StagedSession {
                session_id: sid_act.clone(),
                repo_id: scope.repo_id.clone(),
                worktree_id: scope.worktree_id.clone(),
                subpath: scope.subpath.clone(),
                timestamp: 300,
            }],
            messages: &msgs_act,
            actions: &[StagedAction {
                session_id: sid_act.clone(),
                action_id: "call-12".to_owned(),
                repo_id: scope.repo_id.clone(),
                worktree_id: scope.worktree_id.clone(),
                turn_seq: TurnSeq::new(12),
                action_kind: "command".to_owned(),
                rel_path: None,
                command_name: Some("cargo test".to_owned()),
                exit_code: None,
                reverted: false,
                evidence_offset: ByteOffset::new(1250),
                created_at: 312,
            }],
            action_exit_updates: &[],
            new_cursor: &SourceCursor {
                file_identity: "a:1".to_owned(),
                byte_offset: ByteOffset::new(1250),
                fingerprint: "a1".to_owned(),
                parser_version: 9,
                db_cursor: None,
            },
            now_unix: 312,
            reconcile_full_source: false,
        },
        IngestExtractMode::OnlineAppend,
        WindowBudget::default(),
    )?;
    let (_, exit_reps) = commit_ingest_and_experience_atomic(
        &pool,
        "codex",
        &act_src,
        &SourceBatch {
            sessions: &[],
            messages: &[],
            actions: &[],
            action_exit_updates: &[ActionExitUpdate {
                session_id: sid_act,
                action_id: "call-12".to_owned(),
                exit_code: 0,
            }],
            new_cursor: &SourceCursor {
                file_identity: "a:1".to_owned(),
                byte_offset: ByteOffset::new(1300),
                fingerprint: "a2".to_owned(),
                parser_version: 9,
                db_cursor: None,
            },
            now_unix: 313,
            reconcile_full_source: false,
        },
        IngestExtractMode::OfflineCatchup { segment_turns: 4 },
        WindowBudget::default(),
    )?;
    assert_eq!(exit_reps.len(), 1);
    let default_span = WindowBudget::default().max_candidate_span_turns;
    assert_eq!(
        exit_reps[0].window_start_seq,
        12 - default_span,
        "expected exact window_start at turn 12 - span({default_span})"
    );
    Ok(())
}
