//! Regression test verifying cross-segment command failure -> successful retry equivalence
//! across online append, offline full-session ingest, and full state rebuild (`AGENTS.md` §4.3).
#![forbid(unsafe_code)]

use proptest::test_runner::TestCaseError;
use std::fs;
use std::path::Path;

use rsvu_core::{
    ByteOffset, MessageId, ResolvedScope, SessionId, SourceId, TurnSeq, resolve_scope,
};
use rsvu_experience::{IngestExtractMode, WindowBudget, commit_ingest_and_experience_atomic};
use rsvu_ingest::fts5_code_zh_callback;
use rsvu_storage::{
    MemoryBudget, SourceBatch, SourceCursor, StagedAction, StagedMessage, StagedSession,
    StoragePool, TokenizerKind,
};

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
fn cross_segment_command_retry_matches_across_online_offline_and_full_rebuild()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let repo_dir = tmp.path().join("seg-retry-repo");
    fs::create_dir_all(repo_dir.join(".git"))?;
    let scope = resolve_scope(&repo_dir)?;
    let src = SourceId::parse("seg.jsonl")?;
    let sid = SessionId::parse("sess-prop")?;
    let sess = StagedSession {
        session_id: sid.clone(),
        repo_id: scope.repo_id.clone(),
        worktree_id: scope.worktree_id.clone(),
        subpath: scope.subpath.clone(),
        timestamp: 1_700_100_000,
    };

    let mut all_msgs = Vec::with_capacity(45);
    let mut all_acts = Vec::new();
    for seq in 1..=45_u32 {
        all_msgs.push(
            build_staged_msg(&scope, seq, &format!("常规第 {seq} 轮构建调试"))
                .map_err(|e| format!("{e:?}"))?,
        );
        if seq == 30 || seq == 41 {
            all_acts.push(StagedAction {
                session_id: sid.clone(),
                action_id: format!("act-{seq}"),
                repo_id: scope.repo_id.clone(),
                worktree_id: scope.worktree_id.clone(),
                turn_seq: TurnSeq::new(seq),
                action_kind: "command".to_owned(),
                rel_path: None,
                command_name: Some("cargo test cross_seg_target".to_owned()),
                exit_code: Some(if seq == 30 { 101 } else { 0 }),
                reverted: false,
                evidence_offset: ByteOffset::new(u64::from(seq) * 256 + 7),
                created_at: 1_700_100_000 + i64::from(seq),
            });
        }
    }

    let budget = WindowBudget::default();
    let pool_online =
        open_prop_pool(&tmp.path().join("online.db")).map_err(|e| format!("{e:?}"))?;
    for seq in 1..=45_u32 {
        let idx = (seq - 1) as usize;
        let acts: Vec<StagedAction> = all_acts
            .iter()
            .filter(|a| a.turn_seq == TurnSeq::new(seq))
            .cloned()
            .collect();
        let cur = SourceCursor {
            file_identity: "seg:1".to_owned(),
            byte_offset: ByteOffset::new(u64::from(seq) * 256),
            fingerprint: format!("fp-{seq}"),
            parser_version: 9,
            db_cursor: None,
        };
        let batch = SourceBatch {
            sessions: std::slice::from_ref(&sess),
            messages: std::slice::from_ref(&all_msgs[idx]),
            actions: &acts,
            action_exit_updates: &[],
            new_cursor: &cur,
            now_unix: 1_700_200_000 + i64::from(seq),
            reconcile_full_source: false,
        };
        let _ = commit_ingest_and_experience_atomic(
            &pool_online,
            "codex",
            &src,
            &batch,
            IngestExtractMode::OnlineAppend,
            budget,
        )?;
    }

    let full_cur = SourceCursor {
        file_identity: "seg:1".to_owned(),
        byte_offset: ByteOffset::new(45 * 256),
        fingerprint: "fp-45".to_owned(),
        parser_version: 9,
        db_cursor: None,
    };
    let full_batch = SourceBatch {
        sessions: std::slice::from_ref(&sess),
        messages: &all_msgs,
        actions: &all_acts,
        action_exit_updates: &[],
        new_cursor: &full_cur,
        now_unix: 1_700_200_999,
        reconcile_full_source: false,
    };

    let pool_offline =
        open_prop_pool(&tmp.path().join("offline.db")).map_err(|e| format!("{e:?}"))?;
    let _ = commit_ingest_and_experience_atomic(
        &pool_offline,
        "codex",
        &src,
        &full_batch,
        IngestExtractMode::OfflineCatchup { segment_turns: 32 },
        budget,
    )?;

    let pool_rebuild =
        open_prop_pool(&tmp.path().join("rebuild.db")).map_err(|e| format!("{e:?}"))?;
    let _ = commit_ingest_and_experience_atomic(
        &pool_rebuild,
        "codex",
        &src,
        &full_batch,
        IngestExtractMode::PrefixPenetratingRecompute {
            from_turn: TurnSeq::new(0),
        },
        budget,
    )?;

    let s_online = dump_canonical_state(&pool_online).map_err(|e| format!("{e:?}"))?;
    let s_offline = dump_canonical_state(&pool_offline).map_err(|e| format!("{e:?}"))?;
    let s_rebuild = dump_canonical_state(&pool_rebuild).map_err(|e| format!("{e:?}"))?;
    assert_eq!(s_online, s_offline);
    assert_eq!(s_online, s_rebuild);
    assert!(
        s_online.0.is_empty(),
        "resolved command retry within 16-turn horizon must leave zero active failure decisions"
    );
    Ok(())
}
