//! Integration tests for OpenCode SQLite WAL / cold-fallback sync, scope moves,
//! busy lock recovery, and OpenCode JSONL streaming (`DRS-206`).
#![forbid(unsafe_code)]

use std::fs;
use std::path::Path;
use std::process::Command;

use rusqlite::{Connection, params};
use serde_json::{Value, json};

use rsvu_core::{RsvuError, SessionId, SourceId, resolve_scope};
use rsvu_experience::{
    EvidenceReadRequest, IngestExtractMode, ScopedSearchRequest, WindowBudget,
    ingest_opencode_jsonl_file_and_extract, ingest_opencode_sqlite_and_extract,
    read_evidence_with_conn, search_project_with_conn,
};
use rsvu_ingest::{
    ExclusionPolicy, IngestOptions, OPENCODE_HOST, OpencodeIngestOptions, Redactor,
    fts5_code_zh_callback, opencode_evidence_offset,
};
use rsvu_storage::{
    CustomTokenizer, ExternalSyncOutcome, MemoryBudget, StoragePool, TokenizerKind,
    open_readonly_query_connection_with_tokenizer,
};

fn setup_worktrees(
    base: &Path,
) -> Result<(std::path::PathBuf, std::path::PathBuf, std::path::PathBuf), Box<dyn std::error::Error>>
{
    let repo_a = base.join("repo_a");
    let repo_a_feat = base.join("repo_a_feat");
    let repo_b = base.join("repo_b");
    fs::create_dir_all(repo_a.join("packages/cache"))?;
    fs::create_dir_all(repo_a.join(".ssh"))?;
    fs::create_dir_all(&repo_b)?;
    for d in [&repo_a, &repo_b] {
        Command::new("git").current_dir(d).args(["init"]).output()?;
        Command::new("git")
            .current_dir(d)
            .args(["config", "user.email", "t@rsvu.local"])
            .output()?;
        Command::new("git")
            .current_dir(d)
            .args(["config", "user.name", "T"])
            .output()?;
        fs::write(d.join("README.md"), "seed\n")?;
        Command::new("git")
            .current_dir(d)
            .args(["add", "README.md"])
            .output()?;
        Command::new("git")
            .current_dir(d)
            .args(["commit", "-m", "init"])
            .output()?;
    }
    Command::new("git")
        .current_dir(&repo_a)
        .args([
            "worktree",
            "add",
            "-b",
            "feat",
            &repo_a_feat.to_string_lossy(),
        ])
        .output()?;
    Ok((repo_a, repo_a_feat, repo_b))
}

fn search_hit_len(
    ro: &Connection,
    cwd: &Path,
    query: &str,
) -> Result<usize, Box<dyn std::error::Error>> {
    let res = search_project_with_conn(
        ro,
        &ScopedSearchRequest {
            cwd: cwd.to_path_buf(),
            host: OPENCODE_HOST.to_owned(),
            session_id: SessionId::parse("q-check")?,
            query: query.to_owned(),
            limit: 5,
            include_global_rules: false,
        },
    )?;
    Ok(res.hits.len())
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

fn populate_opencode_db(db_path: &Path, ds: &Value) -> Result<(), Box<dyn std::error::Error>> {
    let c = Connection::open(db_path)?;
    c.execute_batch(
        "PRAGMA journal_mode = DELETE;
         CREATE TABLE project (id TEXT PRIMARY KEY, worktree TEXT NOT NULL);
         CREATE TABLE session (id TEXT PRIMARY KEY, project_id TEXT, directory TEXT NOT NULL, time_created INTEGER NOT NULL);
         CREATE TABLE message (id TEXT PRIMARY KEY, session_id TEXT NOT NULL, time_created INTEGER NOT NULL, data TEXT NOT NULL);
         CREATE TABLE part (id TEXT PRIMARY KEY, message_id TEXT NOT NULL, session_id TEXT NOT NULL, time_created INTEGER NOT NULL, data TEXT NOT NULL);",
    )?;
    for p in ds["projects"].as_array().ok_or("projects")? {
        c.execute(
            "INSERT INTO project (id, worktree) VALUES (?1, ?2)",
            params![p["id"].as_str(), p["worktree"].as_str()],
        )?;
    }
    for s in ds["sessions"].as_array().ok_or("sessions")? {
        c.execute(
            "INSERT INTO session (id, project_id, directory, time_created) VALUES (?1, ?2, ?3, ?4)",
            params![
                s["id"].as_str(),
                s["project_id"].as_str(),
                s["directory"].as_str(),
                s["time_created"].as_i64()
            ],
        )?;
    }
    for m in ds["messages"].as_array().ok_or("messages")? {
        c.execute(
            "INSERT INTO message (id, session_id, time_created, data) VALUES (?1, ?2, ?3, ?4)",
            params![
                m["id"].as_str(),
                m["session_id"].as_str(),
                m["time_created"].as_i64(),
                serde_json::to_string(&m["data"])?
            ],
        )?;
    }
    for p in ds["phase1_parts"].as_array().ok_or("parts")? {
        c.execute(
            "INSERT INTO part (id, message_id, session_id, time_created, data) VALUES (?1, ?2, ?3, ?4, ?5)",
            params![p["id"].as_str(), p["message_id"].as_str(), p["session_id"].as_str(), p["time_created"].as_i64(), serde_json::to_string(&p["data"])?],
        )?;
    }
    Ok(())
}

#[test]
fn opencode_sqlite_wal_cold_fallback_reconcile_move_and_busy_defer()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let (repo_a, repo_a_feat, repo_b) = setup_worktrees(tmp.path())?;
    let fixture_root =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/frozen/opencode_v1");
    let ds_raw = fs::read_to_string(fixture_root.join("sources/opencode_dataset.json"))?
        .replace("__REPO_A_MAIN__", &repo_a.to_string_lossy())
        .replace("__REPO_A_FEAT__", &repo_a_feat.to_string_lossy())
        .replace("__REPO_B_MAIN__", &repo_b.to_string_lossy())
        .replace("__REPO_A_SSH__", &repo_a.join(".ssh").to_string_lossy());
    let ds: Value = serde_json::from_str(&ds_raw)?;

    let oc_cold = tmp.path().join("opencode_cold.db");
    populate_opencode_db(&oc_cold, &ds)?;
    let local_db = tmp.path().join("rsvu_oc.db");
    let pool = open_pool(&local_db)?;
    let excl = ExclusionPolicy::with_standard_defaults();
    let red = Redactor::new_default()?;
    let mut opts = OpencodeIngestOptions::default();
    opts.open_config.busy_timeout_ms = 25;
    let sid = SourceId::parse("oc-src-1")?;

    let r1 = ingest_opencode_sqlite_and_extract(
        &pool,
        &oc_cold,
        &sid,
        &excl,
        &red,
        1_765_600_100,
        &opts,
        IngestExtractMode::OnlineAppend,
        WindowBudget::default(),
    )?;
    assert_eq!(r1.outcome, ExternalSyncOutcome::Completed);
    assert_eq!(r1.external_journal_mode.to_ascii_lowercase(), "delete");

    let ro = open_readonly_query_connection_with_tokenizer(
        &local_db,
        4096,
        500,
        Some(CustomTokenizer {
            name: "rsvu_code_zh",
            callback: fts5_code_zh_callback,
        }),
    )?;
    assert_eq!(search_hit_len(&ro, &repo_a, "998877665544332211")?, 0);
    let oc_raw_secret: i64 = ro.query_row(
        "SELECT COUNT(*) FROM messages WHERE redacted_content LIKE '%OpenCodeSecret998877665544332211%'",
        [],
        |r| r.get(0),
    )?;
    assert_eq!(oc_raw_secret, 0);
    let oc_redacted: i64 = ro.query_row(
        "SELECT COUNT(*) FROM messages WHERE host = ?1 AND redacted_content LIKE '%[REDACTED:%'",
        params![OPENCODE_HOST],
        |r| r.get(0),
    )?;
    assert!(oc_redacted >= 1);
    assert_eq!(
        search_hit_len(&ro, &repo_a, "opencodesshexcludedcanary88")?,
        0
    );
    assert_eq!(search_hit_len(&ro, &repo_a, "opencoderepobisolation44")?, 0);

    let c = Connection::open(&oc_cold)?;
    for p in ds["phase2_upserts"].as_array().ok_or("phase2_upserts")? {
        c.execute(
            "INSERT OR REPLACE INTO part (id, message_id, session_id, time_created, data) VALUES (?1, ?2, ?3, ?4, ?5)",
            params![p["id"].as_str(), p["message_id"].as_str(), p["session_id"].as_str(), p["time_created"].as_i64(), serde_json::to_string(&p["data"])?],
        )?;
    }
    for del_id in ds["phase2_deletes"].as_array().ok_or("phase2_deletes")? {
        c.execute("DELETE FROM part WHERE id = ?1", params![del_id.as_str()])?;
    }
    c.execute(
        "UPDATE session SET directory = ?1, project_id = 'proj-b' WHERE id = 'oc-sess-feat'",
        params![repo_b.to_string_lossy()],
    )?;
    c.execute(
        "UPDATE message SET data = ?1 WHERE id = 'oc-msg-f1'",
        params![json!({"role": "user", "path": {"cwd": repo_b}}).to_string()],
    )?;

    c.execute_batch("BEGIN EXCLUSIVE;")?;
    let r_busy = ingest_opencode_sqlite_and_extract(
        &pool,
        &oc_cold,
        &sid,
        &excl,
        &red,
        1_765_600_200,
        &opts,
        IngestExtractMode::OnlineAppend,
        WindowBudget::default(),
    )?;
    assert!(matches!(r_busy.outcome, ExternalSyncOutcome::Deferred(_)));
    c.execute_batch("COMMIT;")?;

    let r2 = ingest_opencode_sqlite_and_extract(
        &pool,
        &oc_cold,
        &sid,
        &excl,
        &red,
        1_765_600_300,
        &opts,
        IngestExtractMode::OnlineAppend,
        WindowBudget::default(),
    )?;
    assert_eq!(r2.outcome, ExternalSyncOutcome::Completed);

    assert_eq!(
        search_hit_len(&ro, &repo_a, "obsoleteopencodedraftmarker55")?,
        0
    );
    assert_eq!(search_hit_len(&ro, &repo_a_feat, "ocwtfeaturecanary33")?, 0);
    assert_eq!(search_hit_len(&ro, &repo_b, "ocwtfeaturecanary33")?, 1);

    let ev = read_evidence_with_conn(
        &ro,
        &EvidenceReadRequest {
            cwd: repo_a.clone(),
            host: OPENCODE_HOST.to_owned(),
            source_id: sid,
            session_id: SessionId::parse("oc-sess-main")?,
            evidence_offset: opencode_evidence_offset("prt-001-decision"),
            context_before: 1,
            context_after: 1,
            max_chars: 1024,
            allow_cross_project: false,
        },
    )?;
    assert_eq!(ev.target_message_id, "prt-001-decision");

    let oc_jsonl = tmp.path().join("oc_stream.jsonl");
    fs::write(
        &oc_jsonl,
        fs::read_to_string(fixture_root.join("sources/opencode_stream.jsonl"))?
            .replace("__REPO_A_MAIN__", &repo_a.to_string_lossy()),
    )?;
    let sc_cache = resolve_scope(&repo_a.join("packages/cache"))?;
    let r_jl = ingest_opencode_jsonl_file_and_extract(
        &pool,
        &oc_jsonl,
        &SourceId::parse("oc-jsonl-src")?,
        &sc_cache,
        &excl,
        &red,
        1_765_610_100,
        &IngestOptions {
            default_workdir: Some(repo_a.join("packages/cache")),
            ..IngestOptions::default()
        },
        IngestExtractMode::OnlineAppend,
        WindowBudget::default(),
    )?;
    assert_eq!(r_jl.messages_upserted, 3);
    assert_eq!(
        search_hit_len(&ro, &repo_a, "opencodeenvexcludedcanary66")?,
        0
    );
    Ok(())
}
