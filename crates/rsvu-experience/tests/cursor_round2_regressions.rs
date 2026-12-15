//! PR #13 Round 2 P0 regression tests for atomic Cursor composer reconciliation (`DRS-205`).
#![forbid(unsafe_code)]

use std::fs;
use std::path::Path;

use rusqlite::{Connection, params};
use serde_json::json;

use rsvu_core::{RsvuError, SessionId, SourceId};
use rsvu_experience::{
    IngestExtractMode, ScopedSearchRequest, WindowBudget, ingest_cursor_sqlite_and_extract,
    search_project_with_conn,
};
use rsvu_ingest::{
    CURSOR_HOST, CursorIngestOptions, ExclusionPolicy, Redactor, fts5_code_zh_callback,
};
use rsvu_storage::{
    CustomTokenizer, ExternalSyncOutcome, MemoryBudget, StoragePool, TokenizerKind,
    open_readonly_query_connection_with_tokenizer,
};

fn init_git(dir: &Path) -> Result<(), Box<dyn std::error::Error>> {
    fs::create_dir_all(dir)?;
    for args in [
        &["init"][..],
        &["config", "user.email", "t@rsvu.local"][..],
        &["config", "user.name", "T"][..],
    ] {
        std::process::Command::new("git")
            .current_dir(dir)
            .args(args)
            .output()?;
    }
    fs::write(dir.join("README.md"), "seed\n")?;
    std::process::Command::new("git")
        .current_dir(dir)
        .args(["add", "README.md"])
        .output()?;
    std::process::Command::new("git")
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

#[test]
fn pending_composer_reconciliation_recovers_after_external_busy_defer()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let repo_a = tmp.path().join("repo_a");
    let repo_b = tmp.path().join("repo_b");
    init_git(&repo_a)?;
    init_git(&repo_b)?;

    let ext_db = tmp.path().join("busy_move.vscdb");
    let ext = Connection::open(&ext_db)?;
    ext.execute_batch(
        "PRAGMA journal_mode = DELETE;
         CREATE TABLE cursorDiskKV (key TEXT PRIMARY KEY, value BLOB);",
    )?;
    ext.execute(
        "INSERT INTO cursorDiskKV (key, value) VALUES (?1, ?2)",
        params![
            "composerData:c-busy",
            json!({ "workspacePath": repo_a }).to_string()
        ],
    )?;
    ext.execute(
        "INSERT INTO cursorDiskKV (key, value) VALUES (?1, ?2)",
        params![
            "bubbleId:c-busy:b1",
            json!({
                "type": 1,
                "text": "拍板确认：busymove_canary_key",
                "createdAt": 1_765_500_010_000_i64
            })
            .to_string()
        ],
    )?;

    let local_db = tmp.path().join("local_busy.db");
    let pool = open_pool(&local_db)?;
    let sid = SourceId::parse("busy-move-src")?;
    let excl = ExclusionPolicy::with_standard_defaults();
    let red = Redactor::new_default()?;
    let mut opts = CursorIngestOptions::default();
    opts.open_config.busy_timeout_ms = 20;

    let r1 = ingest_cursor_sqlite_and_extract(
        &pool,
        &ext_db,
        &sid,
        &excl,
        &red,
        1_765_500_100,
        &opts,
        IngestExtractMode::OnlineAppend,
        WindowBudget::default(),
    )?;
    assert_eq!(r1.messages_upserted, 1);

    // Move composerData in external DB, then simulate crash after Phase A queued pending composer.
    ext.execute(
        "UPDATE cursorDiskKV SET value = ?2 WHERE key = ?1",
        params![
            "composerData:c-busy",
            json!({ "workspacePath": repo_b }).to_string()
        ],
    )?;
    pool.with_writer(|w| {
        w.execute(
            "INSERT OR IGNORE INTO cursor_pending_composers (host, source_id, composer_id)
             VALUES (?1, ?2, ?3)",
            params![CURSOR_HOST, sid.as_str(), "c-busy"],
        )
        .map_err(|e| RsvuError::Storage {
            category: "seed_pend",
            detail: e.to_string(),
        })?;
        Ok(())
    })?;

    // Hold an EXCLUSIVE lock so restaging defers WITHOUT clearing cursor_pending_composers.
    ext.execute_batch("BEGIN EXCLUSIVE;")?;
    let r_busy = ingest_cursor_sqlite_and_extract(
        &pool,
        &ext_db,
        &sid,
        &excl,
        &red,
        1_765_500_200,
        &opts,
        IngestExtractMode::OnlineAppend,
        WindowBudget::default(),
    )?;
    assert!(matches!(r_busy.outcome, ExternalSyncOutcome::Deferred(_)));
    let still_pending: i64 = pool.with_reader(|r| {
        r.query_row("SELECT COUNT(*) FROM cursor_pending_composers", [], |x| {
            x.get(0)
        })
        .map_err(|e| RsvuError::Storage {
            category: "pend_cnt",
            detail: e.to_string(),
        })
    })?;
    assert_eq!(still_pending, 1);
    ext.execute_batch("COMMIT;")?;

    // Once external lock releases, pending composer drains and moves bubble cleanly to repo_b.
    let r_rec = ingest_cursor_sqlite_and_extract(
        &pool,
        &ext_db,
        &sid,
        &excl,
        &red,
        1_765_500_300,
        &opts,
        IngestExtractMode::OnlineAppend,
        WindowBudget::default(),
    )?;
    assert_eq!(r_rec.outcome, ExternalSyncOutcome::Completed);
    let ro = open_readonly_query_connection_with_tokenizer(
        &local_db,
        4096,
        500,
        Some(CustomTokenizer {
            name: "rsvu_code_zh",
            callback: fts5_code_zh_callback,
        }),
    )?;
    assert!(
        search_project_with_conn(
            &ro,
            &ScopedSearchRequest {
                cwd: repo_a,
                host: CURSOR_HOST.to_owned(),
                session_id: SessionId::parse("qa")?,
                query: "busymove_canary_key".to_owned(),
                limit: 5,
                include_global_rules: false,
            },
        )?
        .hits
        .is_empty()
    );
    assert_eq!(
        search_project_with_conn(
            &ro,
            &ScopedSearchRequest {
                cwd: repo_b,
                host: CURSOR_HOST.to_owned(),
                session_id: SessionId::parse("qb")?,
                query: "busymove_canary_key".to_owned(),
                limit: 5,
                include_global_rules: false,
            },
        )?
        .hits
        .len(),
        1
    );
    Ok(())
}
