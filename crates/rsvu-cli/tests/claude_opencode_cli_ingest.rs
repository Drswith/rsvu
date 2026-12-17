//! CLI path validation, flag exclusivity, and default `SourceId` collision-isolation tests
//! for `ingest-claude` and `ingest-opencode` (`DRS-206`).
#![forbid(unsafe_code)]

use std::fs;
use std::path::Path;
use std::process::Command;

use rusqlite::Connection;

fn init_git(dir: &Path) -> Result<(), Box<dyn std::error::Error>> {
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

fn run_cli(args: &[&str]) -> Result<std::process::Output, Box<dyn std::error::Error>> {
    Ok(Command::new(env!("CARGO_BIN_EXE_rsvu"))
        .args(args)
        .output()?)
}

#[test]
fn ingest_claude_and_opencode_reject_relative_or_conflicting_flags_and_isolate_sources()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let repo = tmp.path().join("repo");
    init_git(&repo)?;
    let db = tmp.path().join("cli_ingest.db");
    let db_s = db.to_string_lossy().into_owned();
    let repo_s = repo.to_string_lossy().into_owned();

    assert!(
        !run_cli(&[
            "ingest-claude",
            "--db",
            &db_s,
            "--jsonl",
            "relative.jsonl",
            "--cwd",
            &repo_s
        ])?
        .status
        .success()
    );
    assert!(
        !run_cli(&[
            "ingest-opencode",
            "--db",
            &db_s,
            "--opencode-db",
            &repo.join("a.db").to_string_lossy(),
            "--jsonl",
            &repo.join("b.jsonl").to_string_lossy()
        ])?
        .status
        .success()
    );
    assert!(
        !run_cli(&["ingest-opencode", "--db", &db_s])?
            .status
            .success()
    );

    let sub1 = tmp.path().join("src1/transcript.jsonl");
    let sub2 = tmp.path().join("src2/transcript.jsonl");
    fs::create_dir_all(sub1.parent().ok_or("p1")?)?;
    fs::create_dir_all(sub2.parent().ok_or("p2")?)?;
    fs::write(
        &sub1,
        format!(
            r#"{{"type":"user","uuid":"u1","sessionId":"s1","cwd":"{}","message":{{"role":"user","content":"拍板确认：cli_same_name_one"}}}}"#,
            repo.display()
        ) + "\n",
    )?;
    fs::write(
        &sub2,
        format!(
            r#"{{"type":"user","uuid":"u2","sessionId":"s2","cwd":"{}","message":{{"role":"user","content":"拍板确认：cli_same_name_two"}}}}"#,
            repo.display()
        ) + "\n",
    )?;

    for p in [&sub1, &sub2] {
        let out = run_cli(&[
            "ingest-claude",
            "--db",
            &db_s,
            "--jsonl",
            &p.to_string_lossy(),
            "--cwd",
            &repo_s,
        ])?;
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
    }

    let conn = Connection::open(&db)?;
    let distinct_sources: i64 = conn.query_row(
        "SELECT COUNT(DISTINCT source_id) FROM source_progress WHERE host = 'claude-code'",
        [],
        |r| r.get(0),
    )?;
    assert_eq!(distinct_sources, 2);

    // Verify `rsvu ingest-opencode --opencode-db <v2_db>` auto-detects v2 and stays idempotent.
    let v2_db = tmp.path().join("opencode_v2_cli.db");
    {
        let oc = Connection::open(&v2_db)?;
        oc.execute_batch(
            "PRAGMA journal_mode = WAL;
             CREATE TABLE project (id TEXT PRIMARY KEY, worktree TEXT NOT NULL);
             CREATE TABLE session_v2 (id TEXT PRIMARY KEY, project_id TEXT, directory TEXT NOT NULL, path TEXT, time_created INTEGER NOT NULL);
             CREATE TABLE session_message (id TEXT PRIMARY KEY, session_id TEXT NOT NULL, type TEXT NOT NULL, seq INTEGER NOT NULL, time_created INTEGER NOT NULL, data TEXT NOT NULL);
             CREATE TABLE session_part (message_id TEXT NOT NULL, session_id TEXT NOT NULL, ordinal INTEGER NOT NULL, type TEXT NOT NULL, call_id TEXT, time_created INTEGER NOT NULL, data TEXT NOT NULL, PRIMARY KEY(message_id, ordinal));",
        )?;
        oc.execute(
            "INSERT INTO project (id, worktree) VALUES ('p1', ?1)",
            rusqlite::params![&repo_s],
        )?;
        oc.execute(
            "INSERT INTO session_v2 (id, project_id, directory, path, time_created) VALUES ('sv2-1', 'p1', ?1, NULL, 1765600000000)",
            rusqlite::params![&repo_s],
        )?;
        oc.execute(
            "INSERT INTO session_message (id, session_id, type, seq, time_created, data) VALUES ('mv2-1', 'sv2-1', 'user', 1, 1765600001000, '{\"text\":\"Decided: cli_opencode_v2_canary\"}')",
            [],
        )?;
    }
    let v2_s = v2_db.to_string_lossy().into_owned();
    let out1 = run_cli(&["ingest-opencode", "--db", &db_s, "--opencode-db", &v2_s])?;
    assert!(
        out1.status.success(),
        "{}",
        String::from_utf8_lossy(&out1.stderr)
    );
    let rep1: serde_json::Value = serde_json::from_slice(&out1.stdout)?;
    assert_eq!(rep1["detected_schema"], "v2");
    assert_eq!(rep1["outcome"], "Completed");
    assert_eq!(rep1["messages_upserted"], 1);

    let out2 = run_cli(&["ingest-opencode", "--db", &db_s, "--opencode-db", &v2_s])?;
    assert!(
        out2.status.success(),
        "{}",
        String::from_utf8_lossy(&out2.stderr)
    );
    let rep2: serde_json::Value = serde_json::from_slice(&out2.stdout)?;
    assert_eq!(rep2["detected_schema"], "v2");
    assert_eq!(rep2["messages_upserted"], 0);
    assert_eq!(rep2["messages_updated"], 0);
    assert_eq!(rep2["messages_deleted"], 0);
    Ok(())
}
