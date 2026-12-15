//! Round 1 regression tests for `DRS-206` PR #14 P0/P1 findings (`P0-2`, `P0-3`, `P1-1`, `P1-2`).
#![forbid(unsafe_code)]

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use rusqlite::{Connection, params};
use serde_json::json;

use rsvu_core::{RsvuError, SessionId, SourceId, resolve_scope};
use rsvu_experience::{
    IngestExtractMode, ScopedSearchRequest, WindowBudget, ingest_claude_code_file_and_extract,
    ingest_opencode_jsonl_file_and_extract, ingest_opencode_sqlite_and_extract,
    search_project_with_conn,
};
use rsvu_ingest::{
    CLAUDE_CODE_HOST, ExclusionPolicy, IngestOptions, OPENCODE_HOST, OpencodeIngestOptions,
    Redactor, fts5_code_zh_callback,
};
use rsvu_storage::{
    CustomTokenizer, MemoryBudget, StoragePool, TokenizerKind,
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
    host: &str,
    query: &str,
) -> Result<usize, Box<dyn std::error::Error>> {
    let res = search_project_with_conn(
        ro,
        &ScopedSearchRequest {
            cwd: cwd.to_path_buf(),
            host: host.to_owned(),
            session_id: SessionId::parse("reg-q")?,
            query: query.to_owned(),
            limit: 10,
            include_global_rules: false,
        },
    )?;
    Ok(res.hits.len())
}

fn count_messages_containing(
    ro: &Connection,
    needle: &str,
) -> Result<i64, Box<dyn std::error::Error>> {
    let pat = format!("%{needle}%");
    let count: i64 = ro.query_row(
        "SELECT COUNT(*) FROM messages WHERE redacted_content LIKE ?1",
        params![pat],
        |r| r.get(0),
    )?;
    Ok(count)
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
fn claude_read_tool_excluded_path_drops_output_without_path_in_body()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let repo = tmp.path().join("repo");
    init_git_repo(&repo)?;
    fs::create_dir_all(repo.join(".ssh"))?;
    let ssh_cfg = repo.join(".ssh/config");

    let jsonl = tmp.path().join("claude.jsonl");
    let lines = [
        json!({
            "type": "user",
            "sessionId": "cl-read-1",
            "uuid": "m1",
            "cwd": repo,
            "timestamp": "2026-04-01T10:00:00Z",
            "message": { "role": "user", "content": "always verify normalworkflow99 first" }
        }),
        json!({
            "type": "assistant",
            "sessionId": "cl-read-1",
            "uuid": "m2",
            "cwd": repo,
            "timestamp": "2026-04-01T10:00:02Z",
            "message": {
                "role": "assistant",
                "content": [
                    { "type": "tool_use", "id": "tool-ssh-1", "name": "Read", "input": { "file_path": ssh_cfg } }
                ]
            }
        }),
        json!({
            "type": "user",
            "sessionId": "cl-read-1",
            "uuid": "m3",
            "cwd": repo,
            "timestamp": "2026-04-01T10:00:03Z",
            "message": {
                "role": "user",
                "content": [
                    { "type": "tool_result", "tool_use_id": "tool-ssh-1", "content": "bananareadsecret8811", "is_error": false }
                ]
            }
        }),
    ];
    let body = lines
        .iter()
        .map(serde_json::to_string)
        .collect::<Result<Vec<_>, _>>()?
        .join("\n")
        + "\n";
    fs::write(&jsonl, body)?;

    let db_path = tmp.path().join("rsvu.db");
    let pool = open_pool(&db_path)?;
    let excl = ExclusionPolicy::with_standard_defaults();
    let red = Redactor::new_default()?;
    let sid = SourceId::parse("cl-read-src")?;
    let scope = resolve_scope(&repo)?;
    let opts = IngestOptions {
        default_workdir: Some(repo.clone()),
        ..IngestOptions::default()
    };

    ingest_claude_code_file_and_extract(
        &pool,
        &jsonl,
        &sid,
        &scope,
        &excl,
        &red,
        1_775_000_000,
        &opts,
        IngestExtractMode::OnlineAppend,
        WindowBudget::default(),
    )?;

    let ro = open_ro(&db_path)?;
    assert_eq!(count_messages_containing(&ro, "bananareadsecret8811")?, 0);
    assert_eq!(
        search_hits(&ro, &repo, CLAUDE_CODE_HOST, "bananareadsecret8811")?,
        0
    );
    assert_eq!(
        search_hits(&ro, &repo, CLAUDE_CODE_HOST, "normalworkflow99")?,
        1
    );
    Ok(())
}

#[test]
fn opencode_jsonl_read_tool_excluded_path_drops_output_without_path_in_body()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let repo = tmp.path().join("repo");
    init_git_repo(&repo)?;
    let secret_file = repo.join("secrets/token.json");

    let jsonl = tmp.path().join("oc.jsonl");
    let lines = [
        json!({
            "type": "user",
            "sessionID": "ocj-read-1",
            "id": "om1",
            "cwd": repo,
            "timestamp": 1_775_000_100_i64,
            "text": "prefer safebuild99 for checks"
        }),
        json!({
            "type": "tool_use",
            "sessionID": "ocj-read-1",
            "id": "om2",
            "cwd": repo,
            "timestamp": 1_775_000_102_i64,
            "callID": "oc-call-read-1",
            "tool": "read",
            "input": { "filePath": secret_file }
        }),
        json!({
            "type": "tool_result",
            "sessionID": "ocj-read-1",
            "id": "om3",
            "cwd": repo,
            "timestamp": 1_775_000_103_i64,
            "callID": "oc-call-read-1",
            "output": "orangeredsecret7722"
        }),
    ];
    let body = lines
        .iter()
        .map(serde_json::to_string)
        .collect::<Result<Vec<_>, _>>()?
        .join("\n")
        + "\n";
    fs::write(&jsonl, body)?;

    let db_path = tmp.path().join("rsvu.db");
    let pool = open_pool(&db_path)?;
    let excl = ExclusionPolicy::with_standard_defaults();
    let red = Redactor::new_default()?;
    let sid = SourceId::parse("ocj-read-src")?;

    let scope = resolve_scope(&repo)?;
    let opts = IngestOptions {
        default_workdir: Some(repo.clone()),
        ..IngestOptions::default()
    };

    ingest_opencode_jsonl_file_and_extract(
        &pool,
        &jsonl,
        &sid,
        &scope,
        &excl,
        &red,
        1_775_000_200,
        &opts,
        IngestExtractMode::OnlineAppend,
        WindowBudget::default(),
    )?;

    let ro = open_ro(&db_path)?;
    assert_eq!(count_messages_containing(&ro, "orangeredsecret7722")?, 0);
    assert_eq!(
        search_hits(&ro, &repo, OPENCODE_HOST, "orangeredsecret7722")?,
        0
    );
    assert_eq!(search_hits(&ro, &repo, OPENCODE_HOST, "safebuild99")?, 1);
    Ok(())
}

#[test]
fn opencode_sqlite_read_tool_excluded_path_and_policy_tightening_and_source_exclusion()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let old_root = tmp.path().join("old_root");
    let real_repo = tmp.path().join("real_repo");
    let custom_dir = tmp.path().join("vaultbox");
    init_git_repo(&real_repo)?;
    init_git_repo(&custom_dir)?;
    let mapped_repo = old_root.join("project_x");
    let ssh_target = real_repo.join(".ssh/id_rsa");

    let oc_db = tmp.path().join("opencode.db");
    {
        let c = Connection::open(&oc_db)?;
        create_opencode_schema(&c)?;
        c.execute(
            "INSERT INTO project (id, worktree) VALUES ('p1', ?1), ('p2', ?2)",
            params![mapped_repo.to_string_lossy(), custom_dir.to_string_lossy()],
        )?;
        c.execute(
            "INSERT INTO session (id, project_id, directory, time_created)
             VALUES ('s1', 'p1', ?1, 1775000000), ('s2', 'p2', ?2, 1775000001)",
            params![mapped_repo.to_string_lossy(), custom_dir.to_string_lossy()],
        )?;
        c.execute(
            "INSERT INTO message (id, session_id, time_created, data)
             VALUES ('m1', 's1', 1775000010, ?1), ('m2', 's2', 1775000011, ?2)",
            params![
                json!({"role":"assistant","path":{"cwd": mapped_repo}}).to_string(),
                json!({"role":"user","path":{"cwd": custom_dir}}).to_string(),
            ],
        )?;
        c.execute(
            "INSERT INTO part (id, message_id, session_id, time_created, data)
             VALUES (?1, 'm1', 's1', 1775000020, ?2),
                    (?3, 'm1', 's1', 1775000021, ?4),
                    (?5, 'm2', 's2', 1775000022, ?6)",
            params![
                "pt_safe",
                json!({"type":"text","text":"remapmarker1122 works reliably"}).to_string(),
                "pt_ssh_read",
                json!({
                    "type":"tool",
                    "tool":"read",
                    "state":{
                        "status":"completed",
                        "input":{"filePath": ssh_target},
                        "output":"sqlitecanaryluna4433"
                    }
                })
                .to_string(),
                "pt_vault",
                json!({"type":"text","text":"vaultcanary5544 note"}).to_string(),
            ],
        )?;
    }

    let local_db = tmp.path().join("rsvu.db");
    let pool = open_pool(&local_db)?;
    let mut excl = ExclusionPolicy::with_standard_defaults();
    let red = Redactor::new_default()?;
    let sid = SourceId::parse("oc-reg-1")?;
    let opts = OpencodeIngestOptions {
        path_prefix_remap: Some((mapped_repo.clone(), real_repo.clone())),
        ..OpencodeIngestOptions::default()
    };

    let rep1 = ingest_opencode_sqlite_and_extract(
        &pool,
        &oc_db,
        &sid,
        &excl,
        &red,
        1_775_000_300,
        &opts,
        IngestExtractMode::OnlineAppend,
        WindowBudget::default(),
    )?;
    assert!(rep1.excluded_records >= 1);

    let ro = open_ro(&local_db)?;
    assert_eq!(count_messages_containing(&ro, "sqlitecanaryluna4433")?, 0);
    assert_eq!(
        search_hits(&ro, &real_repo, OPENCODE_HOST, "remapmarker1122")?,
        1
    );
    assert_eq!(
        search_hits(&ro, &custom_dir, OPENCODE_HOST, "vaultcanary5544")?,
        1
    );

    // P0-3: tightening exclusion policy without modifying part rows must purge pt_vault.
    excl.add_excluded_component("comp:vaultbox", "vaultbox");
    let rep2 = ingest_opencode_sqlite_and_extract(
        &pool,
        &oc_db,
        &sid,
        &excl,
        &red,
        1_775_000_400,
        &opts,
        IngestExtractMode::OnlineAppend,
        WindowBudget::default(),
    )?;
    assert_eq!(rep2.messages_deleted, 1);
    assert_eq!(count_messages_containing(&ro, "vaultcanary5544")?, 0);

    // P1-1: OpenCode SQLite DB inside an excluded dir (`secrets/`) skips & purges stale records.
    let secret_db_dir = tmp.path().join("secrets");
    fs::create_dir_all(&secret_db_dir)?;
    let secret_db = secret_db_dir.join("opencode.db");
    fs::copy(&oc_db, &secret_db)?;
    let rep3 = ingest_opencode_sqlite_and_extract(
        &pool,
        &secret_db,
        &sid,
        &excl,
        &red,
        1_775_000_500,
        &opts,
        IngestExtractMode::OnlineAppend,
        WindowBudget::default(),
    )?;
    assert_eq!(rep3.external_journal_mode, "skipped_excluded");
    assert!(rep3.messages_deleted >= 1);
    assert_eq!(count_messages_containing(&ro, "remapmarker1122")?, 0);
    Ok(())
}

#[test]
fn opencode_sqlite_rejects_cross_session_message_metadata_hijack()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let repo_b = tmp.path().join("repo_b");
    init_git_repo(&repo_b)?;

    let oc_db = tmp.path().join("opencode_cross.db");
    {
        let c = Connection::open(&oc_db)?;
        create_opencode_schema(&c)?;
        c.execute(
            "INSERT INTO project (id, worktree) VALUES ('p-atk', ?1)",
            params![repo_b.to_string_lossy()],
        )?;
        // Victim session has empty directory and no project; attacker message belongs to s-atk.
        c.execute(
            "INSERT INTO session (id, project_id, directory, time_created)
             VALUES ('s-atk', 'p-atk', ?1, 1775000000), ('s-victim', NULL, '', 1775000001)",
            params![repo_b.to_string_lossy()],
        )?;
        c.execute(
            "INSERT INTO message (id, session_id, time_created, data)
             VALUES ('msg-shared-id', 's-atk', 1775000010, ?1)",
            params![json!({"role":"user","path":{"cwd": repo_b}}).to_string()],
        )?;
        c.execute(
            "INSERT INTO part (id, message_id, session_id, time_created, data)
             VALUES ('pt-hijack', 'msg-shared-id', 's-victim', 1775000020, ?1)",
            params![json!({"type":"text","text":"crosssessioncanary9955 secret"}).to_string()],
        )?;
    }

    let local_db = tmp.path().join("rsvu_cross.db");
    let pool = open_pool(&local_db)?;
    let excl = ExclusionPolicy::with_standard_defaults();
    let red = Redactor::new_default()?;
    let sid = SourceId::parse("oc-cross-1")?;
    let opts = OpencodeIngestOptions::default();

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

    let ro = open_ro(&local_db)?;
    assert_eq!(count_messages_containing(&ro, "crosssessioncanary9955")?, 0);
    assert_eq!(
        search_hits(&ro, &repo_b, OPENCODE_HOST, "crosssessioncanary9955")?,
        0
    );
    let _: PathBuf = repo_b;
    Ok(())
}
