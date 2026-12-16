//! Round 3 regression tests for `DRS-206` PR #14 P0 findings (`P0-1`, `P0-2`).
#![forbid(unsafe_code)]

use std::fs;
use std::path::Path;
use std::process::Command;

use rusqlite::{Connection, params};
use serde_json::json;

use rsvu_core::{RsvuError, SessionId, SourceId};
use rsvu_experience::{
    IngestExtractMode, ScopedSearchRequest, WindowBudget, ingest_opencode_sqlite_and_extract,
    search_project_with_conn,
};
use rsvu_ingest::{
    ExclusionPolicy, OPENCODE_HOST, OpencodeIngestOptions, Redactor, fts5_code_zh_callback,
};
use rsvu_storage::{
    CustomTokenizer, ExternalOpenConfig, MemoryBudget, StoragePool, TokenizerKind,
    open_readonly_query_connection_with_tokenizer,
};

fn init_git_repo(dir: &Path) -> Result<(), Box<dyn std::error::Error>> {
    fs::create_dir_all(dir)?;
    for args in [
        &["init"][..],
        &["config", "user.email", "t@rsvu.local"][..],
        &["config", "user.name", "T"][..],
    ] {
        Command::new("git").current_dir(dir).args(args).output()?;
    }
    fs::write(dir.join("README.md"), "seed\n")?;
    Command::new("git")
        .current_dir(dir)
        .args(["add", "README.md"])
        .output()?;
    Command::new("git")
        .current_dir(dir)
        .args(["commit", "-m", "init"])
        .output()?;
    Ok(())
}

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

fn open_ro(db_path: &Path) -> Result<Connection, RsvuError> {
    open_readonly_query_connection_with_tokenizer(
        db_path,
        4096,
        500,
        Some(CustomTokenizer {
            name: "rsvu_code_zh",
            callback: fts5_code_zh_callback,
        }),
    )
}

fn search_hits(
    ro: &Connection,
    cwd: &Path,
    query: &str,
) -> Result<usize, Box<dyn std::error::Error>> {
    let res = search_project_with_conn(
        ro,
        &ScopedSearchRequest {
            cwd: cwd.to_path_buf(),
            host: OPENCODE_HOST.to_owned(),
            session_id: SessionId::parse("reg3-q")?,
            query: query.to_owned(),
            limit: 10,
            include_global_rules: false,
        },
    )?;
    Ok(res.hits.len())
}

fn count_like(ro: &Connection, needle: &str) -> Result<i64, Box<dyn std::error::Error>> {
    let pat = format!("%{needle}%");
    Ok(ro.query_row(
        "SELECT COUNT(*) FROM messages WHERE redacted_content LIKE ?1",
        params![pat],
        |r| r.get(0),
    )?)
}

fn create_opencode_schema(c: &Connection) -> Result<(), Box<dyn std::error::Error>> {
    c.execute_batch(
        "PRAGMA journal_mode = DELETE;
         CREATE TABLE project (id TEXT PRIMARY KEY, worktree TEXT NOT NULL);
         CREATE TABLE session (id TEXT PRIMARY KEY, project_id TEXT, directory TEXT NOT NULL, time_created INTEGER NOT NULL);
         CREATE TABLE message (id TEXT PRIMARY KEY, session_id TEXT NOT NULL, time_created INTEGER NOT NULL, data TEXT NOT NULL);
         CREATE TABLE part (id TEXT PRIMARY KEY, message_id TEXT NOT NULL, session_id TEXT NOT NULL, time_created INTEGER NOT NULL, data TEXT NOT NULL);",
    )?;
    Ok(())
}

#[test]
fn opencode_late_excluded_message_metadata_purges_default_workdir_part()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let repo_a = tmp.path().join("repo_late");
    init_git_repo(&repo_a)?;
    let ssh_dir = repo_a.join(".ssh");
    fs::create_dir_all(&ssh_dir)?;

    let oc_db = tmp.path().join("oc_late_msg.db");
    {
        let c = Connection::open(&oc_db)?;
        create_opencode_schema(&c)?;
        c.execute(
            "INSERT INTO part (id, message_id, session_id, time_created, data)
             VALUES ('pt-late', 'm-late', 's-late', 1775100020, ?1)",
            params![json!({"type":"text","text":"lateexclcanary6611 token"}).to_string()],
        )?;
    }

    let local_db = tmp.path().join("rsvu_late_msg.db");
    let pool = open_pool(&local_db)?;
    let excl = ExclusionPolicy::with_standard_defaults();
    let red = Redactor::new_default()?;
    let sid = SourceId::parse("oc-late-1")?;
    let opts = OpencodeIngestOptions {
        default_workdir: Some(repo_a.clone()),
        ..OpencodeIngestOptions::default()
    };

    let rep1 = ingest_opencode_sqlite_and_extract(
        &pool,
        &oc_db,
        &sid,
        &excl,
        &red,
        1_775_100_100,
        &opts,
        IngestExtractMode::OnlineAppend,
        WindowBudget::default(),
    )?;
    assert_eq!(rep1.messages_upserted, 1);

    let ro = open_ro(&local_db)?;
    assert_eq!(search_hits(&ro, &repo_a, "lateexclcanary6611")?, 1);

    // Later add excluded `message` metadata without modifying `part`.
    {
        let c = Connection::open(&oc_db)?;
        c.execute(
            "INSERT INTO message (id, session_id, time_created, data)
             VALUES ('m-late', 's-late', 1775100010, ?1)",
            params![json!({"role":"user","path":{"cwd": ssh_dir}}).to_string()],
        )?;
    }

    let rep2 = ingest_opencode_sqlite_and_extract(
        &pool,
        &oc_db,
        &sid,
        &excl,
        &red,
        1_775_100_200,
        &opts,
        IngestExtractMode::OnlineAppend,
        WindowBudget::default(),
    )?;
    assert_eq!(rep2.messages_deleted, 1);
    assert_eq!(count_like(&ro, "lateexclcanary6611")?, 0);
    assert_eq!(search_hits(&ro, &repo_a, "lateexclcanary6611")?, 0);
    let stage_rows: i64 =
        ro.query_row("SELECT COUNT(*) FROM opencode_stage_meta", [], |r| r.get(0))?;
    assert_eq!(stage_rows, 0);
    Ok(())
}

#[test]
fn opencode_single_long_session_update_and_delete_reconcile_cleanly()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let repo = tmp.path().join("repo_long_sess");
    init_git_repo(&repo)?;

    let oc_db = tmp.path().join("oc_long_sess.db");
    {
        let c = Connection::open(&oc_db)?;
        create_opencode_schema(&c)?;
        c.execute(
            "INSERT INTO project (id, worktree) VALUES ('p1', ?1)",
            params![repo.to_string_lossy()],
        )?;
        c.execute(
            "INSERT INTO session (id, project_id, directory, time_created)
             VALUES ('sess-long-1', 'p1', ?1, 1775200000)",
            params![repo.to_string_lossy()],
        )?;
        let tx = c.unchecked_transaction()?;
        for i in 0..180_u32 {
            let mid = format!("msg-{i:03}");
            let pid = format!("pt-{i:03}");
            let txt = format!("canonical rule longturnmarker{i:03} always use");
            tx.execute(
                "INSERT INTO message (id, session_id, time_created, data)
                 VALUES (?1, 'sess-long-1', ?2, ?3)",
                params![
                    mid,
                    1_775_200_000_i64 + i64::from(i),
                    json!({"role":"user","path":{"cwd": repo}}).to_string(),
                ],
            )?;
            tx.execute(
                "INSERT INTO part (id, message_id, session_id, time_created, data)
                 VALUES (?1, ?2, 'sess-long-1', ?3, ?4)",
                params![
                    pid,
                    mid,
                    1_775_200_000_i64 + i64::from(i),
                    json!({"type":"text","text": txt}).to_string(),
                ],
            )?;
        }
        tx.commit()?;
    }

    let local_db = tmp.path().join("rsvu_long_sess.db");
    let pool = open_pool(&local_db)?;
    let excl = ExclusionPolicy::with_standard_defaults();
    let red = Redactor::new_default()?;
    let sid = SourceId::parse("oc-long-1")?;
    let opts = OpencodeIngestOptions {
        open_config: ExternalOpenConfig {
            max_batch_rows: 16,
            ..ExternalOpenConfig::default()
        },
        ..OpencodeIngestOptions::default()
    };

    let rep1 = ingest_opencode_sqlite_and_extract(
        &pool,
        &oc_db,
        &sid,
        &excl,
        &red,
        1_775_200_500,
        &opts,
        IngestExtractMode::OnlineAppend,
        WindowBudget::default(),
    )?;
    assert_eq!(rep1.messages_upserted, 180);

    let cands_before: i64 = {
        let ro = open_ro(&local_db)?;
        ro.query_row(
            "SELECT COUNT(*) FROM experience_candidates WHERE source_id = ?1",
            params![sid.as_str()],
            |r| r.get(0),
        )?
    };
    assert!(cands_before >= 180);
    let decs_before: i64 = {
        let ro = open_ro(&local_db)?;
        ro.query_row("SELECT COUNT(*) FROM decisions", [], |r| r.get(0))?
    };
    assert!(decs_before >= 180);

    {
        let c = Connection::open(&oc_db)?;
        c.execute(
            "UPDATE part SET data = ?1 WHERE id = 'pt-005'",
            params![
                json!({"type":"text","text":"canonical rule longturnupdated005 always use"})
                    .to_string()
            ],
        )?;
        c.execute(
            "DELETE FROM part WHERE id IN ('pt-000', 'pt-170', 'pt-179')",
            [],
        )?;
    }

    let rep2 = ingest_opencode_sqlite_and_extract(
        &pool,
        &oc_db,
        &sid,
        &excl,
        &red,
        1_775_200_600,
        &opts,
        IngestExtractMode::OnlineAppend,
        WindowBudget::default(),
    )?;
    assert_eq!(rep2.messages_updated, 1);
    assert_eq!(rep2.messages_deleted, 3);

    let ro = open_ro(&local_db)?;
    for gone in [
        "longturnmarker000",
        "longturnmarker005",
        "longturnmarker170",
        "longturnmarker179",
    ] {
        assert_eq!(count_like(&ro, gone)?, 0);
        assert_eq!(search_hits(&ro, &repo, gone)?, 0);
        let pat = format!("%{gone}%");
        let cand_hits: i64 = ro.query_row(
            "SELECT COUNT(*) FROM experience_candidates WHERE source_id = ?1 AND claim_text LIKE ?2",
            params![sid.as_str(), pat],
            |r| r.get(0),
        )?;
        assert_eq!(cand_hits, 0);
        let dec_hits: i64 = ro.query_row(
            "SELECT COUNT(*) FROM decisions WHERE summary_text LIKE ?1",
            params![pat],
            |r| r.get(0),
        )?;
        assert_eq!(dec_hits, 0);
    }
    assert_eq!(search_hits(&ro, &repo, "longturnupdated005")?, 1);
    for kept in [
        "longturnupdated005",
        "longturnmarker001",
        "longturnmarker100",
        "longturnmarker178",
    ] {
        let pat = format!("%{kept}%");
        let dec_hits: i64 = ro.query_row(
            "SELECT COUNT(*) FROM decisions WHERE status = 'active' AND summary_text LIKE ?1",
            params![pat],
            |r| r.get(0),
        )?;
        assert!(dec_hits >= 1);
    }
    for kept in [
        "longturnmarker001",
        "longturnmarker100",
        "longturnmarker178",
    ] {
        assert_eq!(search_hits(&ro, &repo, kept)?, 1);
    }
    let stale_cand_cnt: i64 = ro.query_row(
        "SELECT COUNT(*) FROM experience_candidates
         WHERE source_id = ?1 AND (turn_seq = 0 OR turn_seq = 170 OR turn_seq = 179)",
        params![sid.as_str()],
        |r| r.get(0),
    )?;
    assert_eq!(stale_cand_cnt, 0);
    let stage_rows: i64 =
        ro.query_row("SELECT COUNT(*) FROM opencode_stage_meta", [], |r| r.get(0))?;
    assert_eq!(stage_rows, 0);
    Ok(())
}
