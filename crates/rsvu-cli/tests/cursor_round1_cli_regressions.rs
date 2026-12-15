//! PR #13 Round 1 P0/P1 CLI regressions: distinct Cursor default SourceId & explicit session IDs (`DRS-205`).
#![forbid(unsafe_code)]

use std::fs;
use std::io::Write;
use std::process::{Command, Stdio};

use rusqlite::{Connection, params};
use serde_json::{Value, json};

#[test]
fn two_cursor_dbs_with_identical_basenames_isolate_default_source_id()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let ws1 = tmp.path().join("ws1");
    let ws2 = tmp.path().join("ws2");
    let repo1 = tmp.path().join("repo1");
    let repo2 = tmp.path().join("repo2");
    for d in [&ws1, &ws2, &repo1, &repo2] {
        fs::create_dir_all(d)?;
    }

    let db1 = ws1.join("state.vscdb");
    let db2 = ws2.join("state.vscdb");
    for (db, cid, bid, repo, text) in [
        (&db1, "c1", "b1", &repo1, "ws1_distinct_source_token"),
        (&db2, "c2", "b2", &repo2, "ws2_distinct_source_token"),
    ] {
        let c = Connection::open(db)?;
        c.execute_batch(
            "PRAGMA journal_mode = WAL; CREATE TABLE cursorDiskKV (key TEXT PRIMARY KEY, value BLOB);",
        )?;
        c.execute(
            "INSERT INTO cursorDiskKV (key, value) VALUES (?1, ?2)",
            params![
                format!("composerData:{cid}"),
                json!({ "workspacePath": repo }).to_string()
            ],
        )?;
        c.execute(
            "INSERT INTO cursorDiskKV (key, value) VALUES (?1, ?2)",
            params![
                format!("bubbleId:{cid}:{bid}"),
                json!({ "type": 1, "text": text, "createdAt": 1_765_500_000_000_i64 }).to_string()
            ],
        )?;
    }

    let rsvu_db = tmp.path().join("shared_rsvu.db");
    for db in [&db1, &db2] {
        let out = Command::new(env!("CARGO_BIN_EXE_rsvu"))
            .args(["ingest-cursor", "--db"])
            .arg(&rsvu_db)
            .args(["--cursor-db"])
            .arg(db)
            .output()?;
        assert!(
            out.status.success(),
            "ingest-cursor failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }

    let conn = Connection::open(&rsvu_db)?;
    let msg_count: i64 = conn.query_row("SELECT COUNT(*) FROM messages", [], |r| r.get(0))?;
    let src_count: i64 = conn.query_row(
        "SELECT COUNT(DISTINCT source_id) FROM messages WHERE host = 'cursor'",
        [],
        |r| r.get(0),
    )?;
    assert_eq!((msg_count, src_count), (2, 2));
    Ok(())
}

#[test]
fn hook_cursor_requires_explicit_session_id_and_fails_open()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let repo = tmp.path().join("repo");
    fs::create_dir_all(&repo)?;
    let audit_file = tmp.path().join("missing_sess_audit.json");
    let payload = json!({
        "hook_event_name": "beforeSubmitPrompt",
        "cwd": repo,
        "prompt": "check explicit session"
    });

    let mut child = Command::new(env!("CARGO_BIN_EXE_rsvu"))
        .args(["hook-cursor", "--audit-json"])
        .arg(&audit_file)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    child
        .stdin
        .take()
        .ok_or("stdin")?
        .write_all(payload.to_string().as_bytes())?;
    let out = child.wait_with_output()?;
    assert!(out.status.success());

    let resp: Value = serde_json::from_slice(&out.stdout)?;
    assert_eq!(resp["continue"], json!(true));
    assert!(resp.get("additional_context").is_none());

    let audit: Value = serde_json::from_str(&fs::read_to_string(&audit_file)?)?;
    assert_eq!(audit["degraded_reason"], json!("missing_session_id"));
    Ok(())
}

#[test]
fn ingest_cursor_rejects_relative_cursor_db_path() -> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let rsvu_db = tmp.path().join("rsvu.db");
    let out = Command::new(env!("CARGO_BIN_EXE_rsvu"))
        .args(["ingest-cursor", "--db"])
        .arg(&rsvu_db)
        .args(["--cursor-db", "state.vscdb"])
        .output()?;
    assert!(!out.status.success());
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("--cursor-db"), "unexpected stderr: {err}");
    Ok(())
}
