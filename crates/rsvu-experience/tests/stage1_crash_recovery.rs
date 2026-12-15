//! Fault-injected crash recovery, half-line truncation, and replay idempotency (`DRS-198`).

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::Path;

use rsvu_core::{RsvuError, SessionId, SourceId, resolve_scope};
use rsvu_experience::{
    IngestExtractMode, ScopedSearchRequest, SearchHit, WindowBudget, ingest_codex_file_and_extract,
    search_project_with_conn,
};
use rsvu_ingest::{
    ExclusionPolicy, IngestFaultHook, IngestOptions, Redactor, fts5_code_zh_callback,
    ingest_codex_jsonl_file_with_options,
};
use rsvu_storage::{
    CustomTokenizer, MemoryBudget, StoragePool, TokenizerKind, verify_fts_integrity,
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

#[derive(Debug, PartialEq, Eq)]
struct FullDbSnapshot {
    progress: Vec<(String, String, i64, String)>,
    messages: Vec<(String, String, u32, String)>,
    candidates: Vec<(String, String, String, String)>,
    decisions: Vec<(Option<String>, String, String, String)>,
    evidence_offsets: Vec<(String, i64)>,
    decision_search_hits: Vec<SearchHit>,
    fts_search_hits: Vec<SearchHit>,
}

fn capture_snapshot(pool: &StoragePool, repo: &Path) -> Result<FullDbSnapshot, RsvuError> {
    let run_s = |query: &str, sid: &str| -> Result<Vec<SearchHit>, RsvuError> {
        let resp = pool.with_reader(|r| {
            search_project_with_conn(
                r,
                &ScopedSearchRequest {
                    cwd: repo.to_path_buf(),
                    host: "codex".to_owned(),
                    session_id: SessionId::parse(sid)?,
                    query: query.to_owned(),
                    limit: 10,
                    include_global_rules: false,
                },
            )
        })?;
        Ok(resp.hits)
    };
    let decision_search_hits = run_s("rule:crash-b", "snap-q-dec")?;
    let fts_search_hits = run_s("事务", "snap-q-fts")?;
    pool.with_reader(|r| {
        let mut st_prog = r
            .prepare("SELECT host, source_id, byte_offset, fingerprint FROM source_progress ORDER BY host, source_id")
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        let progress = st_prog
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)))
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;

        let mut st_msg = r
            .prepare("SELECT session_id, message_id, turn_seq, redacted_content FROM messages ORDER BY turn_seq, message_id")
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        let messages = st_msg
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)))
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;

        let mut st_cand = r
            .prepare("SELECT COALESCE(topic_key, ''), candidate_kind, status, claim_text FROM experience_candidates ORDER BY turn_seq, id")
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        let candidates = st_cand
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)))
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;

        let mut st_dec = r
            .prepare("SELECT topic_key, status, confirmation_state, summary_text FROM decisions ORDER BY topic_key, status, decision_id")
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        let decisions = st_dec
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)))
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;

        let mut st_ev = r
            .prepare("SELECT message_id, evidence_offset FROM decision_evidence ORDER BY message_id, evidence_offset")
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        let evidence_offsets = st_ev
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;

        Ok(FullDbSnapshot {
            progress,
            messages,
            candidates,
            decisions,
            evidence_offsets,
            decision_search_hits,
            fts_search_hits,
        })
    })
}

#[test]
fn crash_fault_injection_half_line_truncation_and_replay_remain_idempotent()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let repo = tmp.path().join("crash-repo");
    fs::create_dir_all(repo.join(".git"))?;
    let scope = resolve_scope(&repo)?;
    let exclusion = ExclusionPolicy::with_standard_defaults();
    let redactor = Redactor::new_default()?;

    let jsonl = tmp.path().join("crash.jsonl");
    let lines = [
        serde_json::json!({
            "timestamp": "2026-12-10T10:00:00Z",
            "type": "session_meta",
            "payload": { "session_id": "s-crash", "cwd": repo.to_string_lossy() }
        })
        .to_string(),
        serde_json::json!({
            "timestamp": "2026-12-10T10:00:01Z",
            "role": "user",
            "id": "m-1",
            "content": "以后统一使用 rule:crash-a：事务必须原子提交"
        })
        .to_string(),
        serde_json::json!({
            "timestamp": "2026-12-10T10:00:02Z",
            "role": "user",
            "id": "m-2",
            "content": "暂时放弃方案 rule:crash-b 的旧写法"
        })
        .to_string(),
        serde_json::json!({
            "timestamp": "2026-12-10T10:00:03Z",
            "role": "user",
            "id": "m-3",
            "content": "明确恢复使用 rule:crash-b，以后统一以 rule:crash-b 为准"
        })
        .to_string(),
    ];

    let full_prefix = lines[..3].join("\n") + "\n";
    let split_idx = lines[3]
        .char_indices()
        .map(|(i, _)| i)
        .rfind(|&i| i > 0 && i <= 28)
        .unwrap_or(10);
    let half_tail = &lines[3][..split_idx];
    fs::write(&jsonl, format!("{full_prefix}{half_tail}"))?;

    let opts_small_batch = IngestOptions {
        batch_size: 1,
        default_workdir: Some(repo.clone()),
        ..IngestOptions::default()
    };
    let src = SourceId::parse("crash.jsonl")?;

    let full_jsonl = tmp.path().join("clean.jsonl");
    fs::write(&full_jsonl, lines.join("\n") + "\n")?;
    let pool_clean = open_pool(&tmp.path().join("clean.db"))?;
    let _ = ingest_codex_file_and_extract(
        &pool_clean,
        &full_jsonl,
        &src,
        &scope,
        &exclusion,
        &redactor,
        100,
        &opts_small_batch,
        IngestExtractMode::OfflineCatchup { segment_turns: 4 },
        WindowBudget::default(),
    )?;

    let crash_db_path = tmp.path().join("crashed.db");
    let seed_jsonl = tmp.path().join("crash-seed.jsonl");
    fs::write(
        &seed_jsonl,
        [
            serde_json::json!({
                "timestamp": "2026-12-10T09:59:00Z",
                "type": "session_meta",
                "payload": { "session_id": "s-old", "cwd": repo.to_string_lossy() }
            })
            .to_string(),
            lines[1].clone(),
            lines[2].clone(),
        ]
        .join("\n")
            + "\n",
    )?;
    {
        let pool_crash_pre = open_pool(&crash_db_path)?;
        let _ = ingest_codex_jsonl_file_with_options(
            &pool_crash_pre,
            &seed_jsonl,
            &src,
            &scope,
            &exclusion,
            &redactor,
            99,
            &opts_small_batch,
        )?;
        let aborted = ingest_codex_jsonl_file_with_options(
            &pool_crash_pre,
            &full_jsonl,
            &src,
            &scope,
            &exclusion,
            &redactor,
            100,
            &IngestOptions {
                fault_hook: IngestFaultHook::AbortAfterFirstReconcileBatch,
                ..opts_small_batch.clone()
            },
        );
        assert!(
            matches!(aborted, Err(RsvuError::Cancelled)),
            "expected RsvuError::Cancelled from fault hook, got: {aborted:?}"
        );
        drop(pool_crash_pre);
    }

    // Simulate process restart by reopening the crashed DB from disk.
    let pool_crash = open_pool(&crash_db_path)?;
    let truncated_recovery = tmp.path().join("crash-trunc.jsonl");
    fs::write(&truncated_recovery, format!("{full_prefix}{half_tail}"))?;
    let mut crashed_half = ingest_codex_file_and_extract(
        &pool_crash,
        &truncated_recovery,
        &src,
        &scope,
        &exclusion,
        &redactor,
        101,
        &opts_small_batch,
        IngestExtractMode::OfflineCatchup { segment_turns: 4 },
        WindowBudget::default(),
    )?;
    assert!(crashed_half.pending_incomplete_bytes > 0);

    OpenOptions::new()
        .append(true)
        .open(&truncated_recovery)?
        .write_all((lines[3][split_idx..].to_owned() + "\n").as_bytes())?;

    crashed_half = ingest_codex_file_and_extract(
        &pool_crash,
        &truncated_recovery,
        &src,
        &scope,
        &exclusion,
        &redactor,
        102,
        &opts_small_batch,
        IngestExtractMode::OfflineCatchup { segment_turns: 4 },
        WindowBudget::default(),
    )?;
    assert_eq!(crashed_half.pending_incomplete_bytes, 0);

    let _ = ingest_codex_file_and_extract(
        &pool_crash,
        &truncated_recovery,
        &src,
        &scope,
        &exclusion,
        &redactor,
        103,
        &opts_small_batch,
        IngestExtractMode::OfflineCatchup { segment_turns: 4 },
        WindowBudget::default(),
    )?;
    pool_crash.with_writer(verify_fts_integrity)?;

    assert_eq!(
        capture_snapshot(&pool_crash, &repo)?,
        capture_snapshot(&pool_clean, &repo)?
    );
    Ok(())
}
