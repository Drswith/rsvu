//! Regression tests ensuring OpenCode batch window & scope lookups use indexed seeks (`DRS-224`).
#![forbid(unsafe_code)]

use std::fs;
use std::process::Command;
use std::time::Instant;

use rusqlite::{Connection, params};
use serde_json::json;

use rsvu_core::{RsvuError, SourceId};
use rsvu_experience::{IngestExtractMode, WindowBudget, ingest_opencode_sqlite_and_extract};
use rsvu_ingest::{ExclusionPolicy, OpencodeIngestOptions, Redactor, fts5_code_zh_callback};
use rsvu_storage::{
    CustomTokenizer, ExternalSyncOutcome, MemoryBudget, StoragePool, TokenizerKind,
};

fn open_pool(db_path: &std::path::Path) -> Result<StoragePool, RsvuError> {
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
fn opencode_turn_window_lookup_uses_scoped_index_and_avoids_table_scan()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let db_path = tmp.path().join("plan.db");
    let pool = open_pool(&db_path)?;

    pool.with_reader(|conn| {
        let mut st_msg = conn
            .prepare(
                "EXPLAIN QUERY PLAN
                 SELECT turn_seq FROM messages
                 WHERE host = ?1 AND source_id = ?2 AND session_id = ?3 AND message_id = ?4
                 LIMIT 1",
            )
            .map_err(|e| RsvuError::Storage {
                category: "sqlite_test",
                detail: e.to_string(),
            })?;
        let msg_plans: Vec<String> = st_msg
            .query_map(params!["opencode", "src", "s1", "m1"], |r| r.get::<_, String>(3))
            .map_err(|e| RsvuError::Storage {
                category: "sqlite_test",
                detail: e.to_string(),
            })?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| RsvuError::Storage {
                category: "sqlite_test",
                detail: e.to_string(),
            })?;
        assert!(
            !msg_plans.is_empty()
                && msg_plans.iter().all(|d| {
                    let up = d.to_ascii_uppercase();
                    up.contains("SEARCH") && !up.contains("SCAN")
                }),
            "expected indexed SEARCH without SCAN for messages lookup, got {msg_plans:?}"
        );

        let mut st_scope = conn
            .prepare(
                "EXPLAIN QUERY PLAN
                 SELECT 1 FROM opencode_session_scopes
                 WHERE host = ?1 AND source_id = ?2 AND session_id = ?3
                 LIMIT 1",
            )
            .map_err(|e| RsvuError::Storage {
                category: "sqlite_test",
                detail: e.to_string(),
            })?;
        let scope_plans: Vec<String> = st_scope
            .query_map(params!["opencode", "src", "s1"], |r| r.get::<_, String>(3))
            .map_err(|e| RsvuError::Storage {
                category: "sqlite_test",
                detail: e.to_string(),
            })?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| RsvuError::Storage {
                category: "sqlite_test",
                detail: e.to_string(),
            })?;
        assert!(
            !scope_plans.is_empty()
                && scope_plans.iter().all(|d| {
                    let up = d.to_ascii_uppercase();
                    up.contains("SEARCH") && !up.contains("SCAN")
                }),
            "expected indexed SEARCH without SCAN for opencode_session_scopes lookup, got {scope_plans:?}"
        );
        Ok(())
    })?;
    Ok(())
}

#[test]
fn opencode_multi_session_2400_parts_reconcile_update_and_delete_fast()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let repo = tmp.path().join("repo");
    fs::create_dir_all(&repo)?;
    Command::new("git")
        .current_dir(&repo)
        .args(["init"])
        .output()?;
    Command::new("git")
        .current_dir(&repo)
        .args(["config", "user.email", "t@rsvu.local"])
        .output()?;
    Command::new("git")
        .current_dir(&repo)
        .args(["config", "user.name", "T"])
        .output()?;
    fs::write(repo.join("README.md"), "seed\n")?;
    Command::new("git")
        .current_dir(&repo)
        .args(["add", "README.md"])
        .output()?;
    Command::new("git")
        .current_dir(&repo)
        .args(["commit", "-m", "init"])
        .output()?;

    let oc_db = tmp.path().join("opencode.db");
    let conn = Connection::open(&oc_db)?;
    conn.execute_batch(
        "PRAGMA journal_mode = WAL;
         PRAGMA synchronous = OFF;
         CREATE TABLE project (id TEXT PRIMARY KEY, worktree TEXT, time_created INTEGER);
         CREATE TABLE session (id TEXT PRIMARY KEY, project_id TEXT, directory TEXT, time_created INTEGER);
         CREATE TABLE message (id TEXT PRIMARY KEY, session_id TEXT, time_created INTEGER, data TEXT);
         CREATE TABLE part (id TEXT PRIMARY KEY, message_id TEXT, session_id TEXT, time_created INTEGER, data TEXT);
         CREATE INDEX idx_part_session ON part(session_id);",
    )?;
    conn.execute(
        "INSERT INTO project(id, worktree, time_created) VALUES('p-1', ?1, 1765600000000)",
        params![repo.to_string_lossy().as_ref()],
    )?;
    let tx = conn.unchecked_transaction()?;
    for s_idx in 0..24_usize {
        let sid = format!("oc-s-{s_idx:03}");
        tx.execute(
            "INSERT INTO session(id, project_id, directory, time_created) VALUES(?1, 'p-1', ?2, ?3)",
            params![&sid, repo.to_string_lossy().as_ref(), 1_765_600_000_000_i64],
        )?;
        for m_idx in 0..50_usize {
            let mid = format!("oc-m-{s_idx:03}-{m_idx:03}");
            let role = if m_idx % 2 == 0 { "user" } else { "assistant" };
            tx.execute(
                "INSERT INTO message(id, session_id, time_created, data) VALUES(?1, ?2, ?3, ?4)",
                params![
                    &mid,
                    &sid,
                    1_765_600_001_000_i64 + i64::try_from(m_idx).unwrap_or(0),
                    json!({"role": role, "path": {"cwd": repo.to_string_lossy()}}).to_string()
                ],
            )?;
            // 2 indexed parts per message -> 24 * 50 * 2 = 2,400 parts (1,600 text + 800 tool)
            let p1 = format!("prt-{s_idx:03}-{m_idx:03}-a");
            let p2 = format!("prt-{s_idx:03}-{m_idx:03}-b");
            tx.execute(
                "INSERT INTO part(id, message_id, session_id, time_created, data) VALUES(?1, ?2, ?3, ?4, ?5)",
                params![
                    &p1,
                    &mid,
                    &sid,
                    1_765_600_001_100_i64,
                    json!({"type": "text", "text": format!("Session {s_idx} turn {m_idx} scaling note.")}).to_string()
                ],
            )?;
            let second_json = if m_idx % 3 == 0 {
                json!({
                    "type": "tool",
                    "callID": format!("call-{s_idx}-{m_idx}"),
                    "tool": "bash",
                    "state": {
                        "status": "completed",
                        "input": {"command": "cargo check --workspace"},
                        "output": "Finished dev",
                        "metadata": {"exit": 0}
                    }
                })
                .to_string()
            } else {
                json!({"type": "text", "text": format!("Detail {s_idx}-{m_idx} checked cleanly.")})
                    .to_string()
            };
            tx.execute(
                "INSERT INTO part(id, message_id, session_id, time_created, data) VALUES(?1, ?2, ?3, ?4, ?5)",
                params![&p2, &mid, &sid, 1_765_600_001_200_i64, second_json],
            )?;
        }
    }
    tx.commit()?;
    drop(conn);

    let rsvu_db = tmp.path().join("rsvu.db");
    let pool = open_pool(&rsvu_db)?;
    let src = SourceId::parse("oc-scale")?;
    let exclusion = ExclusionPolicy::with_standard_defaults();
    let redactor = Redactor::new_default()?;
    let opts = OpencodeIngestOptions::default();

    let t0 = Instant::now();
    let rep1 = ingest_opencode_sqlite_and_extract(
        &pool,
        &oc_db,
        &src,
        &exclusion,
        &redactor,
        1_765_600_100,
        &opts,
        IngestExtractMode::OfflineCatchup { segment_turns: 32 },
        WindowBudget::default(),
    )?;
    assert_eq!(rep1.outcome, ExternalSyncOutcome::Completed);
    assert_eq!(rep1.messages_upserted, 2400);
    assert!(
        t0.elapsed().as_secs_f64() < 30.0,
        "2400-part OpenCode ingest took too long: {:?}",
        t0.elapsed()
    );

    // Mutate one part and delete one part, then reconcile
    let conn2 = Connection::open(&oc_db)?;
    conn2.execute(
        "UPDATE part SET data = ?1 WHERE id = 'prt-000-000-a'",
        params![
            json!({"type": "text", "text": "Updated session 0 turn 0 scaling note."}).to_string()
        ],
    )?;
    conn2.execute("DELETE FROM part WHERE id = 'prt-000-001-a'", [])?;
    drop(conn2);

    let rep2 = ingest_opencode_sqlite_and_extract(
        &pool,
        &oc_db,
        &src,
        &exclusion,
        &redactor,
        1_765_600_200,
        &opts,
        IngestExtractMode::OnlineAppend,
        WindowBudget::default(),
    )?;
    assert_eq!(rep2.outcome, ExternalSyncOutcome::Completed);
    assert_eq!(rep2.messages_updated, 1);
    assert_eq!(rep2.messages_deleted, 1);
    Ok(())
}
