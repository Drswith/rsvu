//! Round 2 regression tests for `DRS-206` PR #14 P0/P1 findings (`P0-1`, `P0-2`, `P0-3`, `P1-2`).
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
    CustomTokenizer, ExternalSyncOutcome, MemoryBudget, StoragePool, TokenizerKind,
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
            session_id: SessionId::parse("reg2-q")?,
            query: query.to_owned(),
            limit: 10,
            include_global_rules: false,
        },
    )?;
    Ok(res.hits.len())
}

fn count_matching(
    ro: &Connection,
    sql_where: &str,
    arg: &str,
) -> Result<i64, Box<dyn std::error::Error>> {
    let sql = format!("SELECT COUNT(*) FROM messages WHERE {sql_where}");
    Ok(ro.query_row(&sql, params![arg], |r| r.get(0))?)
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
fn opencode_stage_meta_never_persists_excluded_paths_or_survives_after_ingest()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let safe_repo = tmp.path().join("safe_repo");
    init_git_repo(&safe_repo)?;
    let ssh_dir = safe_repo.join(".ssh");
    fs::create_dir_all(&ssh_dir)?;

    let oc_db = tmp.path().join("oc_privacy.db");
    {
        let c = Connection::open(&oc_db)?;
        create_opencode_schema(&c)?;
        c.execute(
            "INSERT INTO project (id, worktree) VALUES ('p-ok', ?1), ('p-ssh', ?2)",
            params![safe_repo.to_string_lossy(), ssh_dir.to_string_lossy()],
        )?;
        c.execute(
            "INSERT INTO session (id, project_id, directory, time_created)
             VALUES ('s-ok', 'p-ok', ?1, 1775000000), ('s-ssh', 'p-ssh', '', 1775000001)",
            params![safe_repo.to_string_lossy()],
        )?;
        c.execute(
            "INSERT INTO message (id, session_id, time_created, data)
             VALUES ('m-ok', 's-ok', 1775000010, ?1), ('m-ssh', 's-ssh', 1775000011, ?2)",
            params![
                json!({"role":"user","path":{"cwd": safe_repo}}).to_string(),
                json!({"role":"user","path":{"cwd": ssh_dir}}).to_string(),
            ],
        )?;
        c.execute(
            "INSERT INTO part (id, message_id, session_id, time_created, data)
             VALUES ('pt-ok', 'm-ok', 's-ok', 1775000020, ?1),
                    ('pt-ssh', 'm-ssh', 's-ssh', 1775000021, ?2)",
            params![
                json!({"type":"text","text":"normalopencode2211 rule"}).to_string(),
                json!({"type":"text","text":"secretsshorchid9911 private"}).to_string(),
            ],
        )?;
    }

    let local_db = tmp.path().join("rsvu_priv.db");
    let pool = open_pool(&local_db)?;
    let excl = ExclusionPolicy::with_standard_defaults();
    let red = Redactor::new_default()?;
    let sid = SourceId::parse("oc-priv-1")?;
    let mut opts = OpencodeIngestOptions {
        default_workdir: Some(safe_repo.clone()),
        ..OpencodeIngestOptions::default()
    };
    opts.open_config.busy_timeout_ms = 25;

    let rep = ingest_opencode_sqlite_and_extract(
        &pool,
        &oc_db,
        &sid,
        &excl,
        &red,
        1_775_000_100,
        &opts,
        IngestExtractMode::OnlineAppend,
        WindowBudget::default(),
    )?;
    assert_eq!(rep.outcome, ExternalSyncOutcome::Completed);
    assert!(rep.excluded_records >= 1);

    let ro = open_ro(&local_db)?;
    assert_eq!(
        count_matching(&ro, "redacted_content LIKE ?1", "%secretsshorchid9911%")?,
        0
    );
    assert_eq!(search_hits(&ro, &safe_repo, "secretsshorchid9911")?, 0);
    assert_eq!(search_hits(&ro, &safe_repo, "normalopencode2211")?, 1);
    let stage_rows: i64 =
        ro.query_row("SELECT COUNT(*) FROM opencode_stage_meta", [], |r| r.get(0))?;
    assert_eq!(stage_rows, 0);

    // Even when external DB exclusive lock triggers Deferred, opencode_stage_meta is wiped cleanly.
    let locker = Connection::open(&oc_db)?;
    locker.execute_batch("BEGIN EXCLUSIVE;")?;
    let def_rep = ingest_opencode_sqlite_and_extract(
        &pool,
        &oc_db,
        &sid,
        &excl,
        &red,
        1_775_000_200,
        &opts,
        IngestExtractMode::OnlineAppend,
        WindowBudget::default(),
    )?;
    assert!(matches!(def_rep.outcome, ExternalSyncOutcome::Deferred(_)));
    let stage_after_defer: i64 =
        ro.query_row("SELECT COUNT(*) FROM opencode_stage_meta", [], |r| r.get(0))?;
    assert_eq!(stage_after_defer, 0);
    locker.execute_batch("ROLLBACK;")?;
    Ok(())
}

#[test]
fn opencode_missing_session_default_workdir_reconciles_on_config_and_policy_change()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let repo_a = tmp.path().join("repo_alpha");
    let repo_b = tmp.path().join("repo_beta_vault");
    init_git_repo(&repo_a)?;
    init_git_repo(&repo_b)?;

    let oc_db = tmp.path().join("oc_orphan.db");
    {
        let c = Connection::open(&oc_db)?;
        create_opencode_schema(&c)?;
        c.execute(
            "INSERT INTO part (id, message_id, session_id, time_created, data)
             VALUES ('pt-orphan', 'm-orphan', 's-missing', 1775000020, ?1)",
            params![json!({"type":"text","text":"orphanmarker3344 policy"}).to_string()],
        )?;
    }

    let local_db = tmp.path().join("rsvu_orphan.db");
    let pool = open_pool(&local_db)?;
    let mut excl = ExclusionPolicy::with_standard_defaults();
    let red = Redactor::new_default()?;
    let sid = SourceId::parse("oc-orphan-1")?;

    let opts_a = OpencodeIngestOptions {
        default_workdir: Some(repo_a.clone()),
        ..OpencodeIngestOptions::default()
    };
    let rep1 = ingest_opencode_sqlite_and_extract(
        &pool,
        &oc_db,
        &sid,
        &excl,
        &red,
        1_775_000_300,
        &opts_a,
        IngestExtractMode::OnlineAppend,
        WindowBudget::default(),
    )?;
    assert_eq!(rep1.messages_upserted, 1);

    let ro = open_ro(&local_db)?;
    assert_eq!(search_hits(&ro, &repo_a, "orphanmarker3344")?, 1);
    assert_eq!(search_hits(&ro, &repo_b, "orphanmarker3344")?, 0);

    // Move missing-session default_workdir from repo_a to repo_b without altering `part`.
    let opts_b = OpencodeIngestOptions {
        default_workdir: Some(repo_b.clone()),
        ..OpencodeIngestOptions::default()
    };
    let rep2 = ingest_opencode_sqlite_and_extract(
        &pool,
        &oc_db,
        &sid,
        &excl,
        &red,
        1_775_000_400,
        &opts_b,
        IngestExtractMode::OnlineAppend,
        WindowBudget::default(),
    )?;
    assert!(rep2.messages_updated >= 1 || rep2.messages_upserted >= 1);
    assert_eq!(search_hits(&ro, &repo_a, "orphanmarker3344")?, 0);
    assert_eq!(search_hits(&ro, &repo_b, "orphanmarker3344")?, 1);

    // Tighten exclusion policy to block repo_beta_vault without altering `part`.
    excl.add_excluded_component("comp:beta-vault", "repo_beta_vault");
    let rep3 = ingest_opencode_sqlite_and_extract(
        &pool,
        &oc_db,
        &sid,
        &excl,
        &red,
        1_775_000_500,
        &opts_b,
        IngestExtractMode::OnlineAppend,
        WindowBudget::default(),
    )?;
    assert_eq!(rep3.messages_deleted, 1);
    assert_eq!(
        count_matching(&ro, "redacted_content LIKE ?1", "%orphanmarker3344%")?,
        0
    );
    assert_eq!(search_hits(&ro, &repo_b, "orphanmarker3344")?, 0);
    Ok(())
}

#[test]
fn opencode_cross_session_message_hijack_rejected_with_valid_session_and_default_workdir()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let repo_a = tmp.path().join("repo_a");
    let repo_b = tmp.path().join("repo_b");
    init_git_repo(&repo_a)?;
    init_git_repo(&repo_b)?;

    let oc_db = tmp.path().join("oc_cross_strict.db");
    {
        let c = Connection::open(&oc_db)?;
        create_opencode_schema(&c)?;
        c.execute(
            "INSERT INTO project (id, worktree) VALUES ('p-a', ?1), ('p-b', ?2)",
            params![repo_a.to_string_lossy(), repo_b.to_string_lossy()],
        )?;
        c.execute(
            "INSERT INTO session (id, project_id, directory, time_created)
             VALUES ('s-victim', 'p-a', ?1, 1775000000), ('s-atk', 'p-b', ?2, 1775000001)",
            params![repo_a.to_string_lossy(), repo_b.to_string_lossy()],
        )?;
        c.execute(
            "INSERT INTO message (id, session_id, time_created, data)
             VALUES ('msg-owned-by-atk', 's-atk', 1775000010, ?1)",
            params![json!({"role":"user","path":{"cwd": repo_b}}).to_string()],
        )?;
        c.execute(
            "INSERT INTO part (id, message_id, session_id, time_created, data)
             VALUES ('pt-hijack', 'msg-owned-by-atk', 's-victim', 1775000020, ?1)",
            params![json!({"type":"text","text":"strictownership7788 token"}).to_string()],
        )?;
    }

    let local_db = tmp.path().join("rsvu_cross_strict.db");
    let pool = open_pool(&local_db)?;
    let excl = ExclusionPolicy::with_standard_defaults();
    let red = Redactor::new_default()?;
    let sid = SourceId::parse("oc-cross-strict")?;
    let opts = OpencodeIngestOptions {
        default_workdir: Some(repo_a.clone()),
        ..OpencodeIngestOptions::default()
    };

    let rep = ingest_opencode_sqlite_and_extract(
        &pool,
        &oc_db,
        &sid,
        &excl,
        &red,
        1_775_000_600,
        &opts,
        IngestExtractMode::OnlineAppend,
        WindowBudget::default(),
    )?;
    assert_eq!(rep.messages_upserted, 0);
    assert!(rep.excluded_records >= 1);

    let ro = open_ro(&local_db)?;
    assert_eq!(
        count_matching(&ro, "redacted_content LIKE ?1", "%strictownership7788%")?,
        0
    );
    assert_eq!(search_hits(&ro, &repo_a, "strictownership7788")?, 0);
    assert_eq!(search_hits(&ro, &repo_b, "strictownership7788")?, 0);
    Ok(())
}

#[test]
fn opencode_extract_batch_and_report_stay_bounded_across_many_sessions()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let repo = tmp.path().join("repo_many");
    init_git_repo(&repo)?;

    let oc_db = tmp.path().join("oc_many.db");
    {
        let c = Connection::open(&oc_db)?;
        create_opencode_schema(&c)?;
        c.execute(
            "INSERT INTO project (id, worktree) VALUES ('p1', ?1)",
            params![repo.to_string_lossy()],
        )?;
        let tx = c.unchecked_transaction()?;
        for i in 0..150_u32 {
            let sid = format!("sess-{i:03}");
            let mid = format!("msg-{i:03}");
            let pid = format!("pt-{i:03}");
            let txt = format!("boundeditem{i:03} verified");
            tx.execute(
                "INSERT INTO session (id, project_id, directory, time_created)
                 VALUES (?1, 'p1', ?2, ?3)",
                params![
                    sid,
                    repo.to_string_lossy(),
                    1_775_000_000_i64 + i64::from(i)
                ],
            )?;
            tx.execute(
                "INSERT INTO message (id, session_id, time_created, data)
                 VALUES (?1, ?2, ?3, ?4)",
                params![
                    mid,
                    sid,
                    1_775_000_000_i64 + i64::from(i),
                    json!({"role":"user","path":{"cwd": repo}}).to_string(),
                ],
            )?;
            tx.execute(
                "INSERT INTO part (id, message_id, session_id, time_created, data)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                params![
                    pid,
                    mid,
                    sid,
                    1_775_000_000_i64 + i64::from(i),
                    json!({"type":"text","text": txt}).to_string(),
                ],
            )?;
        }
        tx.commit()?;
    }

    let local_db = tmp.path().join("rsvu_many.db");
    let pool = open_pool(&local_db)?;
    let excl = ExclusionPolicy::with_standard_defaults();
    let red = Redactor::new_default()?;
    let sid = SourceId::parse("oc-many-1")?;
    let opts = OpencodeIngestOptions {
        open_config: rsvu_storage::ExternalOpenConfig {
            max_batch_rows: 16,
            ..rsvu_storage::ExternalOpenConfig::default()
        },
        ..OpencodeIngestOptions::default()
    };

    let rep = ingest_opencode_sqlite_and_extract(
        &pool,
        &oc_db,
        &sid,
        &excl,
        &red,
        1_775_001_000,
        &opts,
        IngestExtractMode::OnlineAppend,
        WindowBudget::default(),
    )?;
    assert_eq!(rep.messages_upserted, 150);
    assert!(rep.windows.len() <= 64);

    let ro = open_ro(&local_db)?;
    let total_msgs: i64 = ro.query_row(
        "SELECT COUNT(*) FROM messages WHERE host = ?1 AND source_id = ?2",
        params![OPENCODE_HOST, sid.as_str()],
        |r| r.get(0),
    )?;
    assert_eq!(total_msgs, 150);
    let stage_rows: i64 =
        ro.query_row("SELECT COUNT(*) FROM opencode_stage_meta", [], |r| r.get(0))?;
    assert_eq!(stage_rows, 0);
    Ok(())
}
