//! Mandatory `AGENTS.md` §4.3 property test and long-session equivalence check:
//! prefix-freeze sliding window + cross-window `TopicKey` merge == full `0..=latest` recompute.

use proptest::prelude::*;
use proptest::test_runner::{Config, TestCaseError, TestRunner};
use std::fs;
use std::path::Path;

use rsvu_core::{
    ByteOffset, MessageId, ResolvedScope, SessionId, SourceId, TurnSeq, resolve_scope,
};
use rsvu_experience::{
    IngestExtractMode, ProjectExperienceEngine, ProjectQueryRequest, QueryMode, WindowBudget,
    commit_ingest_and_experience_atomic,
};
use rsvu_ingest::fts5_code_zh_callback;
use rsvu_storage::{
    MemoryBudget, SourceBatch, SourceCursor, StagedAction, StagedMessage, StagedSession,
    StoragePool, TokenizerKind,
};

#[derive(Debug, Clone, Copy)]
enum TurnEventKind {
    RoutineNoise,
    RoutineStateEdit,
    InferredAdopt(usize),
    InferredAbandon(usize),
    ConfirmedAdopt(usize),
    ConfirmedAbandon(usize),
    CommandFailThenRetry,
}

const ANCHORS: &[&str] = &[
    "src/storage/wal_pool.rs",
    "src/ingest/redactor.rs",
    "`fts_messages`",
    "`SQLITE_HARD_LIMIT`",
    "rule:backend-authority",
];

fn render_event_text(kind: TurnEventKind, seq: u32) -> String {
    match kind {
        TurnEventKind::RoutineNoise => {
            format!("常规开发讨论第 {seq} 轮：补充日志计数器与单元测试")
        }
        TurnEventKind::RoutineStateEdit => format!("把第 {seq} 号订单状态改为待验证"),
        TurnEventKind::InferredAdopt(i) => {
            format!("恢复使用方案 {} 处理本模块逻辑", ANCHORS[i % ANCHORS.len()])
        }
        TurnEventKind::InferredAbandon(i) => {
            format!("暂时放弃方案 {} 的旧实现", ANCHORS[i % ANCHORS.len()])
        }
        TurnEventKind::ConfirmedAdopt(i) => {
            format!("以后本模块统一以 {} 为准执行", ANCHORS[i % ANCHORS.len()])
        }
        TurnEventKind::ConfirmedAbandon(i) => {
            format!("以后严禁使用 {} 旧接口", ANCHORS[i % ANCHORS.len()])
        }
        TurnEventKind::CommandFailThenRetry => {
            format!("第 {seq} 轮执行命令并验证退出码结果")
        }
    }
}

fn build_turn_actions(
    kind: TurnEventKind,
    scope: &ResolvedScope,
    seq: u32,
) -> Result<Vec<StagedAction>, TestCaseError> {
    if !matches!(kind, TurnEventKind::CommandFailThenRetry) {
        return Ok(Vec::new());
    }
    let sid = SessionId::parse("sess-prop").map_err(|e| TestCaseError::fail(e.to_string()))?;
    let base_off = u64::from(seq) * 256;
    Ok(vec![
        StagedAction {
            session_id: sid.clone(),
            action_id: format!("cmd-fail-{seq}"),
            repo_id: scope.repo_id.clone(),
            worktree_id: scope.worktree_id.clone(),
            turn_seq: TurnSeq::new(seq),
            action_kind: "command".to_owned(),
            rel_path: None,
            command_name: Some("cargo test".to_owned()),
            exit_code: Some(101),
            reverted: false,
            evidence_offset: ByteOffset::new(base_off + 1),
            created_at: 1_700_100_000 + i64::from(seq),
        },
        StagedAction {
            session_id: sid,
            action_id: format!("cmd-ok-{seq}"),
            repo_id: scope.repo_id.clone(),
            worktree_id: scope.worktree_id.clone(),
            turn_seq: TurnSeq::new(seq),
            action_kind: "command".to_owned(),
            rel_path: None,
            command_name: Some("cargo test".to_owned()),
            exit_code: Some(0),
            reverted: false,
            evidence_offset: ByteOffset::new(base_off + 2),
            created_at: 1_700_100_000 + i64::from(seq),
        },
    ])
}

fn open_prop_pool(path: &Path) -> Result<StoragePool, TestCaseError> {
    StoragePool::open_with_tokenizer(
        path,
        MemoryBudget::default(),
        TokenizerKind::RsvuCodeZhV1,
        Some(rsvu_storage::CustomTokenizer {
            name: "rsvu_code_zh",
            callback: fts5_code_zh_callback,
        }),
    )
    .map_err(|e| TestCaseError::fail(e.to_string()))
}

fn build_staged_msg(
    scope: &ResolvedScope,
    seq: u32,
    text: &str,
) -> Result<StagedMessage, TestCaseError> {
    let off = u64::from(seq) * 256;
    Ok(StagedMessage {
        session_id: SessionId::parse("sess-prop")
            .map_err(|e| TestCaseError::fail(e.to_string()))?,
        message_id: MessageId::parse(&format!("mp-{seq}"))
            .map_err(|e| TestCaseError::fail(e.to_string()))?,
        repo_id: scope.repo_id.clone(),
        worktree_id: scope.worktree_id.clone(),
        subpath: scope.subpath.clone(),
        turn_seq: TurnSeq::new(seq),
        role: "user".to_owned(),
        created_at: 1_700_100_000 + i64::from(seq),
        byte_offset: ByteOffset::new(off),
        byte_len: 160,
        content_hash: format!("hp-{seq}-{text}"),
        redacted_content: text.to_owned(),
        summary: text.to_owned(),
    })
}

type DbStateSnapshot = (
    Vec<(String, String, Option<String>, String, String, String)>,
    Vec<(u32, u32, String, Option<String>, String)>,
    Vec<(String, String, u64)>,
);

fn dump_canonical_state(pool: &StoragePool) -> Result<DbStateSnapshot, TestCaseError> {
    pool.with_reader(|r| {
        let mut d_stmt = r
            .prepare(
                "SELECT scope_kind, confirmation_state, topic_key, status,
                        COALESCE(superseded_by, ''), summary_text
                 FROM decisions
                 ORDER BY decision_id ASC",
            )
            .map_err(|e| rsvu_core::RsvuError::SelfCheckFailed(e.to_string()))?;
        let decisions: Vec<_> = d_stmt
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, Option<String>>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, String>(4)?,
                    row.get::<_, String>(5)?,
                ))
            })
            .map_err(|e| rsvu_core::RsvuError::SelfCheckFailed(e.to_string()))?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| rsvu_core::RsvuError::SelfCheckFailed(e.to_string()))?;

        let mut c_stmt = r
            .prepare(
                "SELECT turn_seq, end_turn_seq, candidate_kind, topic_key, claim_text
                 FROM experience_candidates
                 ORDER BY turn_seq ASC, evidence_offset ASC",
            )
            .map_err(|e| rsvu_core::RsvuError::SelfCheckFailed(e.to_string()))?;
        let cands: Vec<_> = c_stmt
            .query_map([], |row| {
                Ok((
                    u32::try_from(row.get::<_, i64>(0)?).unwrap_or(0),
                    u32::try_from(row.get::<_, i64>(1)?).unwrap_or(0),
                    row.get::<_, String>(2)?,
                    row.get::<_, Option<String>>(3)?,
                    row.get::<_, String>(4)?,
                ))
            })
            .map_err(|e| rsvu_core::RsvuError::SelfCheckFailed(e.to_string()))?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| rsvu_core::RsvuError::SelfCheckFailed(e.to_string()))?;

        let mut e_stmt = r
            .prepare(
                "SELECT decision_id, message_id, evidence_offset
                 FROM decision_evidence
                 ORDER BY decision_id ASC, evidence_offset ASC",
            )
            .map_err(|e| rsvu_core::RsvuError::SelfCheckFailed(e.to_string()))?;
        let evs: Vec<_> = e_stmt
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    u64::try_from(row.get::<_, i64>(2)?).unwrap_or(0),
                ))
            })
            .map_err(|e| rsvu_core::RsvuError::SelfCheckFailed(e.to_string()))?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| rsvu_core::RsvuError::SelfCheckFailed(e.to_string()))?;

        Ok((decisions, cands, evs))
    })
    .map_err(|e| TestCaseError::fail(e.to_string()))
}

#[test]
fn proptest_prefix_freeze_sliding_window_matches_full_recompute_exact()
-> Result<(), Box<dyn std::error::Error>> {
    let event_strat = prop_oneof![
        3 => Just(TurnEventKind::RoutineNoise),
        2 => Just(TurnEventKind::RoutineStateEdit),
        2 => (0_usize..5).prop_map(TurnEventKind::InferredAdopt),
        2 => (0_usize..5).prop_map(TurnEventKind::InferredAbandon),
        2 => (0_usize..5).prop_map(TurnEventKind::ConfirmedAdopt),
        2 => (0_usize..5).prop_map(TurnEventKind::ConfirmedAbandon),
        1 => Just(TurnEventKind::CommandFailThenRetry),
    ];
    let seq_strat = prop::collection::vec(event_strat, 20..55);
    let batch_step_strat = prop::collection::vec(1_usize..=12, 1..25);
    let window_turns_strat = 4_u32..=10_u32;

    let mut runner = TestRunner::new(Config::with_cases(64));
    runner.run(
        &(seq_strat, batch_step_strat, window_turns_strat),
        |(events, batch_steps, n_turns)| {
            let tmp = tempfile::tempdir().map_err(|e| TestCaseError::fail(e.to_string()))?;
            let repo_dir = tmp.path().join("prop-repo");
            fs::create_dir_all(repo_dir.join(".git"))
                .map_err(|e| TestCaseError::fail(e.to_string()))?;
            let scope = resolve_scope(&repo_dir).map_err(|e| TestCaseError::fail(e.to_string()))?;
            let src =
                SourceId::parse("prop.jsonl").map_err(|e| TestCaseError::fail(e.to_string()))?;
            let sess = StagedSession {
                session_id: SessionId::parse("sess-prop")
                    .map_err(|e| TestCaseError::fail(e.to_string()))?,
                repo_id: scope.repo_id.clone(),
                worktree_id: scope.worktree_id.clone(),
                subpath: scope.subpath.clone(),
                timestamp: 1_700_100_000,
            };

            let budget = WindowBudget {
                recent_turns: n_turns,
                max_tool_output_bytes: 16 * 1024,
                max_candidate_span_turns: 3,
                max_online_window_bytes: 512 * 1024,
            };

            let mut all_msgs = Vec::with_capacity(events.len());
            let mut all_acts = Vec::new();
            for (idx, &ev) in events.iter().enumerate() {
                let seq = u32::try_from(idx + 1).unwrap_or(1);
                let txt = render_event_text(ev, seq);
                all_msgs.push(build_staged_msg(&scope, seq, &txt)?);
                all_acts.extend(build_turn_actions(ev, &scope, seq)?);
            }

            let pool_incr = open_prop_pool(&tmp.path().join("incr.db"))?;
            let mut pos = 0_usize;
            let mut step_idx = 0_usize;
            while pos < all_msgs.len() {
                let step = batch_steps[step_idx % batch_steps.len()];
                let end = (pos + step).min(all_msgs.len());
                let slice = &all_msgs[pos..end];
                let min_s = slice.first().map_or(0, |m| m.turn_seq.as_u32());
                let max_s = slice.last().map_or(0, |m| m.turn_seq.as_u32());
                let batch_acts: Vec<StagedAction> = all_acts
                    .iter()
                    .filter(|a| a.turn_seq.as_u32() >= min_s && a.turn_seq.as_u32() <= max_s)
                    .cloned()
                    .collect();
                let cursor = SourceCursor {
                    file_identity: "prop:1".to_owned(),
                    byte_offset: ByteOffset::new((end as u64) * 256),
                    fingerprint: format!("fp-{end}"),
                    parser_version: 9,
                    db_cursor: None,
                };
                let batch = SourceBatch {
                    sessions: std::slice::from_ref(&sess),
                    messages: slice,
                    actions: &batch_acts,
                    action_exit_updates: &[],
                    new_cursor: &cursor,
                    now_unix: 1_700_200_000 + (end as i64),
                    reconcile_full_source: false,
                };
                let (_, reps) = commit_ingest_and_experience_atomic(
                    &pool_incr,
                    "codex",
                    &src,
                    &batch,
                    IngestExtractMode::OnlineAppend,
                    budget,
                )
                .map_err(|e| TestCaseError::fail(e.to_string()))?;

                if reps.iter().any(|r| r.deferred_over_budget) {
                    return Err(TestCaseError::fail(
                        "unexpected budget overflow in normal slice",
                    ));
                }
                pos = end;
                step_idx += 1;
            }

            let pool_full = open_prop_pool(&tmp.path().join("full.db"))?;
            let full_cursor = SourceCursor {
                file_identity: "prop:1".to_owned(),
                byte_offset: ByteOffset::new((all_msgs.len() as u64) * 256),
                fingerprint: format!("fp-{}", all_msgs.len()),
                parser_version: 9,
                db_cursor: None,
            };
            let full_batch = SourceBatch {
                sessions: std::slice::from_ref(&sess),
                messages: &all_msgs,
                actions: &all_acts,
                action_exit_updates: &[],
                new_cursor: &full_cursor,
                now_unix: 1_700_200_999,
                reconcile_full_source: false,
            };
            let _ = commit_ingest_and_experience_atomic(
                &pool_full,
                "codex",
                &src,
                &full_batch,
                IngestExtractMode::PrefixPenetratingRecompute {
                    from_turn: TurnSeq::new(0),
                },
                budget,
            )
            .map_err(|e| TestCaseError::fail(e.to_string()))?;

            let state_incr = dump_canonical_state(&pool_incr)?;
            let state_full = dump_canonical_state(&pool_full)?;

            if state_incr.1 != state_full.1 {
                return Err(TestCaseError::fail(
                    "experience_candidates diverged between sliding-window and full recompute",
                ));
            }
            if state_incr.0 != state_full.0 {
                return Err(TestCaseError::fail(
                    "merged decisions chain diverged between sliding-window and full recompute",
                ));
            }
            if state_incr.2 != state_full.2 {
                return Err(TestCaseError::fail(
                    "decision_evidence diverged between sliding-window and full recompute",
                ));
            }
            Ok(())
        },
    )?;
    Ok(())
}

#[test]
fn long_session_slid_out_abandonment_followed_by_restoration_matches_full_recompute()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let repo_dir = tmp.path().join("long-repo");
    fs::create_dir_all(repo_dir.join(".git"))?;
    let scope = resolve_scope(&repo_dir)?;
    let src = SourceId::parse("long.jsonl")?;
    let sess = StagedSession {
        session_id: SessionId::parse("sess-prop")?,
        repo_id: scope.repo_id.clone(),
        worktree_id: scope.worktree_id.clone(),
        subpath: scope.subpath.clone(),
        timestamp: 1_700_100_000,
    };

    let mut all_msgs = Vec::with_capacity(65);
    // Turn 2: unconfirmed abandonment that will slide deep outside the 8-turn sliding window!
    for seq in 1..=65_u32 {
        let text = match seq {
            2 => "暂时放弃方案 `plan_x_compaction` 的旧实现".to_owned(),
            64 => "明确恢复使用 `plan_x_compaction` 作为增量归并策略，以后统一以 `plan_x_compaction` 为准".to_owned(),
            _ => format!("常规第 {seq} 轮迭代：补充基准测试与文档检查"),
        };
        all_msgs.push(
            build_staged_msg(&scope, seq, &text).map_err(|e| format!("msg build error: {e:?}"))?,
        );
    }

    let budget = WindowBudget {
        recent_turns: 8,
        max_tool_output_bytes: 16 * 1024,
        max_candidate_span_turns: 3,
        max_online_window_bytes: 512 * 1024,
    };

    let pool_incr = open_prop_pool(&tmp.path().join("long-incr.db"))
        .map_err(|e| format!("open incr: {e:?}"))?;
    for (idx, msg) in all_msgs.iter().enumerate() {
        let seq = u32::try_from(idx + 1).unwrap_or(1);
        let cursor = SourceCursor {
            file_identity: "long:1".to_owned(),
            byte_offset: ByteOffset::new(u64::from(seq) * 256),
            fingerprint: format!("fp-{seq}"),
            parser_version: 9,
            db_cursor: None,
        };
        let batch = SourceBatch {
            sessions: std::slice::from_ref(&sess),
            messages: std::slice::from_ref(msg),
            actions: &[],
            action_exit_updates: &[],
            new_cursor: &cursor,
            now_unix: 1_700_200_000 + i64::from(seq),
            reconcile_full_source: false,
        };
        let _ = commit_ingest_and_experience_atomic(
            &pool_incr,
            "codex",
            &src,
            &batch,
            IngestExtractMode::OnlineAppend,
            budget,
        )?;
    }

    let pool_full = open_prop_pool(&tmp.path().join("long-full.db"))
        .map_err(|e| format!("open full: {e:?}"))?;
    let full_cursor = SourceCursor {
        file_identity: "long:1".to_owned(),
        byte_offset: ByteOffset::new(65 * 256),
        fingerprint: "fp-65".to_owned(),
        parser_version: 9,
        db_cursor: None,
    };
    let full_batch = SourceBatch {
        sessions: std::slice::from_ref(&sess),
        messages: &all_msgs,
        actions: &[],
        action_exit_updates: &[],
        new_cursor: &full_cursor,
        now_unix: 1_700_200_999,
        reconcile_full_source: false,
    };
    let _ = commit_ingest_and_experience_atomic(
        &pool_full,
        "codex",
        &src,
        &full_batch,
        IngestExtractMode::PrefixPenetratingRecompute {
            from_turn: TurnSeq::new(0),
        },
        budget,
    )?;

    assert_eq!(
        dump_canonical_state(&pool_incr).map_err(|e| format!("dump incr: {e:?}"))?,
        dump_canonical_state(&pool_full).map_err(|e| format!("dump full: {e:?}"))?
    );

    let engine = ProjectExperienceEngine::new();
    let resp = engine.query_project(
        &pool_incr,
        &ProjectQueryRequest {
            cwd: repo_dir,
            host: "codex".to_owned(),
            session_id: SessionId::parse("q-long")?,
            prompt: "检查 plan_x_compaction 策略".to_owned(),
            mode: QueryMode::HookPrompt,
            max_items: 5,
            max_context_chars: 1200,
            include_global_rules: false,
        },
    )?;
    assert_eq!(resp.items.len(), 1);
    assert!(!resp.formatted_context.contains("CAUTION"));
    assert!(resp.formatted_context.contains("plan_x_compaction"));
    Ok(())
}
