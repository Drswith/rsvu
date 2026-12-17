//! End-to-end integration tests for OpenCode v2 SQLite schema (`session_v2` /
//! `session_message` / `session_part`), WAL & cold fallback, scope moves,
//! fail-closed deleted/excluded workdirs, secret redaction, and idempotency (`DRS-212`).
#![forbid(unsafe_code)]

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use rusqlite::{Connection, params};
use serde_json::json;

use rsvu_core::{RsvuError, SessionId, SourceId};
use rsvu_experience::{
    EvidenceReadRequest, IngestExtractMode, ScopedSearchRequest, WindowBudget,
    ingest_opencode_sqlite_and_extract, read_evidence_with_conn, search_project_with_conn,
};
use rsvu_ingest::{
    ExclusionPolicy, OPENCODE_HOST, OpencodeIngestOptions, OpencodeSchemaVersion, Redactor,
    fts5_code_zh_callback, opencode_evidence_offset,
};
use rsvu_storage::{
    CustomTokenizer, ExternalSyncOutcome, MemoryBudget, StoragePool, TokenizerKind,
    open_readonly_query_connection_with_tokenizer,
};

fn setup_repos(base: &Path) -> Result<(PathBuf, PathBuf, PathBuf), Box<dyn std::error::Error>> {
    let repo_a = base.join("repo_a");
    let repo_a_wt = base.join("repo_a_wt");
    let repo_b = base.join("repo_b");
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
            &repo_a_wt.to_string_lossy(),
        ])
        .output()?;
    Ok((repo_a, repo_a_wt, repo_b))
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

fn search_hits(
    ro: &Connection,
    cwd: &Path,
    query: &str,
) -> Result<Vec<String>, Box<dyn std::error::Error>> {
    let res = search_project_with_conn(
        ro,
        &ScopedSearchRequest {
            cwd: cwd.to_path_buf(),
            host: OPENCODE_HOST.to_owned(),
            session_id: SessionId::parse("q-v2")?,
            query: query.to_owned(),
            limit: 10,
            include_global_rules: false,
        },
    )?;
    Ok(res.hits.into_iter().map(|h| h.summary_text).collect())
}

fn create_v2_schema(c: &Connection, journal_mode: &str) -> Result<(), rusqlite::Error> {
    c.execute_batch(&format!(
        "PRAGMA journal_mode = {journal_mode};
         CREATE TABLE project (
             id TEXT PRIMARY KEY,
             worktree TEXT NOT NULL,
             time_created INTEGER NOT NULL
         );
         CREATE TABLE worktree (
             project_id TEXT NOT NULL,
             directory TEXT NOT NULL,
             time_created INTEGER NOT NULL,
             PRIMARY KEY(project_id, directory)
         );
         CREATE TABLE session_v2 (
             id TEXT PRIMARY KEY,
             project_id TEXT NOT NULL,
             directory TEXT NOT NULL,
             path TEXT,
             title TEXT,
             version TEXT NOT NULL,
             time_created INTEGER NOT NULL,
             time_updated INTEGER NOT NULL
         );
         CREATE TABLE session_message (
             id TEXT PRIMARY KEY,
             session_id TEXT NOT NULL,
             type TEXT NOT NULL,
             seq INTEGER NOT NULL,
             time_created INTEGER NOT NULL,
             time_updated INTEGER NOT NULL,
             data TEXT NOT NULL,
             UNIQUE(session_id, seq)
         );
         CREATE TABLE session_part (
             message_id TEXT NOT NULL,
             session_id TEXT NOT NULL,
             ordinal INTEGER NOT NULL,
             type TEXT NOT NULL,
             call_id TEXT,
             time_created INTEGER NOT NULL,
             time_updated INTEGER NOT NULL,
             data TEXT NOT NULL,
             PRIMARY KEY(message_id, ordinal)
         );"
    ))
}

#[test]
fn opencode_v2_wal_e2e_lifecycle_isolation_move_and_idempotency()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let (repo_a, repo_a_wt, repo_b) = setup_repos(tmp.path())?;
    let deleted_dir = tmp.path().join("deleted_repo");
    let oc_v2 = tmp.path().join("opencode_v2_wal.db");
    let c = Connection::open(&oc_v2)?;
    create_v2_schema(&c, "WAL")?;

    let ra = repo_a.to_string_lossy().into_owned();
    let rwt = repo_a_wt.to_string_lossy().into_owned();
    let rb = repo_b.to_string_lossy().into_owned();
    let rdel = deleted_dir.to_string_lossy().into_owned();

    c.execute(
        "INSERT INTO project (id, worktree, time_created) VALUES
         ('proj-a', ?1, 1765600000000),
         ('proj-b', ?2, 1765600000000),
         ('proj-del', ?3, 1765600000000)",
        params![&ra, &rb, &rdel],
    )?;
    c.execute(
        "INSERT INTO session_v2 (id, project_id, directory, path, title, version, time_created, time_updated) VALUES
         ('oc2-sess-a', 'proj-a', ?1, NULL, 'Main', '2.5.1', 1765600000000, 1765600000000),
         ('oc2-sess-wt', 'proj-a', ?2, NULL, 'Feat', '2.5.1', 1765600010000, 1765600010000),
         ('oc2-sess-b', 'proj-b', ?3, NULL, 'RepoB', '2.5.1', 1765600020000, 1765600020000),
         ('oc2-sess-del', 'proj-del', ?4, NULL, 'Deleted', '2.5.1', 1765600030000, 1765600030000)",
        params![&ra, &rwt, &rb, &rdel],
    )?;

    // Session A: user decision + assistant with session_part (tool + text + reasoning) + inline fallback + excluded .ssh attachment
    c.execute(
        "INSERT INTO session_message VALUES
         ('m-a-1', 'oc2-sess-a', 'user', 1, 1765600001000, 1765600001000, ?1),
         ('m-a-2', 'oc2-sess-a', 'assistant', 2, 1765600002000, 1765600002000, '{}'),
         ('m-a-3', 'oc2-sess-a', 'assistant', 3, 1765600003000, 1765600003000, ?2),
         ('m-a-4', 'oc2-sess-a', 'user', 4, 1765600004000, 1765600004000, ?3),
         ('m-a-5', 'oc2-sess-a', 'idle', 5, 1765600005000, 1765600005000, '{\"outcome\":\"completed\"}'),
         ('m-a-6', 'oc2-sess-a', 'user', 6, 1765600006000, 1765600006000, ?4)",
        params![
            json!({"text": "Decided: use keyset pagination v2marker_alpha; token sk-proj-secret1234567890abcdef1234"}).to_string(),
            json!({"content": [
                {"type": "reasoning", "text": "internal thought v2reasoning_skip"},
                {"type": "text", "text": "Confirmed v2inline_beta works cleanly."}
            ]}).to_string(),
            json!({"text": "Leak check v2ssh_excluded_canary99", "files": [repo_a.join(".ssh/id_rsa").to_string_lossy()]}).to_string(),
            json!({"text": "Leak check v2fileuri_excluded_canary88", "files": [{"url": format!("file://{}/%2Essh/id_ed25519?raw=1#frag", repo_a.display())}]}).to_string(),
        ],
    )?;
    c.execute(
        "INSERT INTO session_part VALUES
         ('m-a-2', 'oc2-sess-a', 0, 'reasoning', NULL, 1765600002100, 1765600002100, '{\"type\":\"reasoning\",\"text\":\"skip\"}'),
         ('m-a-2', 'oc2-sess-a', 1, 'tool', 'c-a-1', 1765600002200, 1765600002200, ?1),
         ('m-a-2', 'oc2-sess-a', 2, 'text', NULL, 1765600002300, 1765600002300, ?2)",
        params![
            json!({"id": "c-a-1", "name": "shell", "state": {"status": "completed", "input": {"command": "cargo check --locked"}, "content": [{"type": "text", "text": "v2tool_gamma finished 0 errors"}], "metadata": {"exit": 0}}}).to_string(),
            json!({"type": "text", "text": "v2draft_obsolete_delta"}).to_string(),
        ],
    )?;

    // Worktree & RepoB & Deleted sessions
    c.execute(
        "INSERT INTO session_message VALUES
         ('m-wt-1', 'oc2-sess-wt', 'user', 1, 1765600011000, 1765600011000, ?1),
         ('m-b-1', 'oc2-sess-b', 'user', 1, 1765600021000, 1765600021000, ?2),
         ('m-del-1', 'oc2-sess-del', 'user', 1, 1765600031000, 1765600031000, ?3)",
        params![
            json!({"text": "Worktree marker v2wt_move_epsilon"}).to_string(),
            json!({"text": "RepoB isolation v2repob_zeta"}).to_string(),
            json!({"text": "Deleted dir v2deleted_eta"}).to_string(),
        ],
    )?;

    let local_db = tmp.path().join("rsvu_v2.db");
    let pool = open_pool(&local_db)?;
    let excl = ExclusionPolicy::with_standard_defaults();
    let red = Redactor::new_default()?;
    let mut opts = OpencodeIngestOptions::default();
    opts.open_config.max_batch_rows = 2; // exercise multi-page keyset cursor
    opts.open_config.busy_timeout_ms = 25;
    let sid = SourceId::parse("oc-v2-wal")?;

    let r1 = ingest_opencode_sqlite_and_extract(
        &pool,
        &oc_v2,
        &sid,
        &excl,
        &red,
        1_765_600_100,
        &opts,
        IngestExtractMode::OfflineCatchup { segment_turns: 32 },
        WindowBudget::default(),
    )?;
    assert_eq!(r1.outcome, ExternalSyncOutcome::Completed);
    assert_eq!(r1.detected_schema, Some(OpencodeSchemaVersion::V2));
    assert_eq!(r1.external_journal_mode, "wal");
    assert_eq!(r1.messages_upserted, 6); // m-a-1, c-a-1, m-a-2:2, m-a-3 inline, m-wt-1, m-b-1 (m-a-4 excluded, m-del-1 unresolvable)

    let ro = open_readonly_query_connection_with_tokenizer(
        &local_db,
        4096,
        500,
        Some(CustomTokenizer {
            name: "rsvu_code_zh",
            callback: fts5_code_zh_callback,
        }),
    )?;

    assert_eq!(search_hits(&ro, &repo_a, "v2marker_alpha")?.len(), 1);
    assert_eq!(search_hits(&ro, &repo_a, "v2inline_beta")?.len(), 1);
    assert_eq!(search_hits(&ro, &repo_a, "v2tool_gamma")?.len(), 1);
    assert!(search_hits(&ro, &repo_a, "v2reasoning_skip")?.is_empty());
    assert!(search_hits(&ro, &repo_a, "v2ssh_excluded_canary99")?.is_empty());
    assert!(search_hits(&ro, &repo_a, "v2fileuri_excluded_canary88")?.is_empty());
    assert!(search_hits(&ro, &repo_a, "v2repob_zeta")?.is_empty());
    assert!(search_hits(&ro, &repo_a, "v2deleted_eta")?.is_empty());
    assert!(search_hits(&ro, &repo_a, "secret1234567890abcdef1234")?.is_empty());

    let raw_secret_cnt: i64 = ro.query_row(
        "SELECT COUNT(*) FROM messages WHERE redacted_content LIKE '%sk-proj-secret1234567890abcdef1234%'",
        [],
        |r| r.get(0),
    )?;
    assert_eq!(raw_secret_cnt, 0);

    // Verify evidence lookup works on v2m: user message and v2p: part
    let ev = read_evidence_with_conn(
        &ro,
        &EvidenceReadRequest {
            cwd: repo_a.clone(),
            host: OPENCODE_HOST.to_owned(),
            source_id: sid.clone(),
            session_id: SessionId::parse("oc2-sess-a")?,
            evidence_offset: opencode_evidence_offset("v2m:m-a-1"),
            context_before: 1,
            context_after: 1,
            max_chars: 1024,
            allow_cross_project: false,
        },
    )?;
    assert_eq!(ev.target_message_id, "v2m:m-a-1");

    // Idempotent second run before any mutation -> zero deltas
    let r_idem = ingest_opencode_sqlite_and_extract(
        &pool,
        &oc_v2,
        &sid,
        &excl,
        &red,
        1_765_600_120,
        &opts,
        IngestExtractMode::OnlineAppend,
        WindowBudget::default(),
    )?;
    assert_eq!(r_idem.outcome, ExternalSyncOutcome::Completed);
    assert_eq!(r_idem.messages_upserted, 0);
    assert_eq!(r_idem.messages_updated, 0);
    assert_eq!(r_idem.messages_deleted, 0);

    // Phase 2: update a part, delete a part, and move oc2-sess-wt -> repo_b
    c.execute(
        "UPDATE session_part SET data = ?1 WHERE message_id = 'm-a-2' AND ordinal = 2",
        params![json!({"type": "text", "text": "v2updated_theta"}).to_string()],
    )?;
    c.execute(
        "DELETE FROM session_part WHERE message_id = 'm-a-2' AND ordinal = 1",
        [],
    )?;
    c.execute(
        "UPDATE session_v2 SET directory = ?1, project_id = 'proj-b' WHERE id = 'oc2-sess-wt'",
        params![&rb],
    )?;

    let r2 = ingest_opencode_sqlite_and_extract(
        &pool,
        &oc_v2,
        &sid,
        &excl,
        &red,
        1_765_600_200,
        &opts,
        IngestExtractMode::OnlineAppend,
        WindowBudget::default(),
    )?;
    assert_eq!(r2.outcome, ExternalSyncOutcome::Completed);
    assert_eq!(r2.messages_updated, 2); // m-a-2:2 updated + m-wt-1 scope moved to repo_b
    assert_eq!(r2.messages_deleted, 1); // m-a-2:1 deleted

    assert!(search_hits(&ro, &repo_a, "v2draft_obsolete_delta")?.is_empty());
    assert!(search_hits(&ro, &repo_a, "v2tool_gamma")?.is_empty());
    assert_eq!(search_hits(&ro, &repo_a, "v2updated_theta")?.len(), 1);
    assert!(search_hits(&ro, &repo_a_wt, "v2wt_move_epsilon")?.is_empty());
    assert_eq!(search_hits(&ro, &repo_b, "v2wt_move_epsilon")?.len(), 1);

    Ok(())
}

#[test]
fn opencode_v2_delete_journal_cold_snapshot_fallback_works()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let (repo_a, _, _) = setup_repos(tmp.path())?;
    let oc_cold = tmp.path().join("opencode_v2_cold.db");
    let c = Connection::open(&oc_cold)?;
    create_v2_schema(&c, "DELETE")?;
    let ra = repo_a.to_string_lossy().into_owned();
    c.execute(
        "INSERT INTO project (id, worktree, time_created) VALUES ('p1', ?1, 1765600000000)",
        params![&ra],
    )?;
    c.execute(
        "INSERT INTO session_v2 VALUES ('s-cold', 'p1', ?1, NULL, 'Cold', '2.5.1', 1765600000000, 1765600000000)",
        params![&ra],
    )?;
    c.execute(
        "INSERT INTO session_message VALUES ('m-cold', 's-cold', 'user', 1, 1765600001000, 1765600001000, ?1)",
        params![json!({"text": "Cold fallback v2cold_canary"}).to_string()],
    )?;
    drop(c);

    let local_db = tmp.path().join("rsvu_cold.db");
    let pool = open_pool(&local_db)?;
    let excl = ExclusionPolicy::with_standard_defaults();
    let red = Redactor::new_default()?;
    let sid = SourceId::parse("oc-v2-cold")?;
    let mut opts = OpencodeIngestOptions::default();
    opts.open_config.busy_timeout_ms = 25;

    // Exclusive lock on non-WAL DB must cleanly defer without failing or mutating cursors.
    let c_lock = Connection::open(&oc_cold)?;
    c_lock.execute_batch("BEGIN EXCLUSIVE;")?;
    let rep_busy = ingest_opencode_sqlite_and_extract(
        &pool,
        &oc_cold,
        &sid,
        &excl,
        &red,
        1_765_600_050,
        &opts,
        IngestExtractMode::OnlineAppend,
        WindowBudget::default(),
    )?;
    assert!(matches!(rep_busy.outcome, ExternalSyncOutcome::Deferred(_)));
    c_lock.execute_batch("COMMIT;")?;
    drop(c_lock);

    let rep = ingest_opencode_sqlite_and_extract(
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
    assert_eq!(rep.outcome, ExternalSyncOutcome::Completed);
    assert_eq!(rep.detected_schema, Some(OpencodeSchemaVersion::V2));
    assert_eq!(rep.external_journal_mode, "delete");
    assert!(rep.telemetry.used_backup_fallback);
    assert_eq!(rep.messages_upserted, 1);
    Ok(())
}
