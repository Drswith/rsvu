//! End-to-end verification of `DRS-208` pre-migration hard gate, 4-host exclusion/tombstone
//! enforcement, and `forget-session` zero-resurrection behavior.
#![forbid(unsafe_code)]

use std::fs;
use std::path::Path;
use std::process::Command;

use rusqlite::{Connection, params};
use serde_json::{Value, json};

fn rsvu_bin() -> &'static str {
    env!("CARGO_BIN_EXE_rsvu")
}

fn init_git(dir: &Path) -> Result<(), Box<dyn std::error::Error>> {
    fs::create_dir_all(dir)?;
    for args in [
        &["init"][..],
        &["config", "user.email", "t@rsvu.local"][..],
        &["config", "user.name", "T"][..],
    ] {
        let out = Command::new("git").current_dir(dir).args(args).output()?;
        assert!(out.status.success(), "git {args:?} failed");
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

fn run_ok(args: &[&str]) -> Result<Value, Box<dyn std::error::Error>> {
    let out = Command::new(rsvu_bin()).args(args).output()?;
    assert!(
        out.status.success(),
        "rsvu {args:?} failed: stderr={}",
        String::from_utf8_lossy(&out.stderr)
    );
    Ok(serde_json::from_slice(&out.stdout)?)
}

fn run_search(db: &str, cwd: &str, query: &str) -> Result<Value, Box<dyn std::error::Error>> {
    run_ok(&[
        "search",
        "--db",
        db,
        "--cwd",
        cwd,
        "--host",
        "codex",
        "--session",
        "probe-1",
        "--query",
        query,
    ])
}

fn run_fail(args: &[&str]) -> Result<std::process::Output, Box<dyn std::error::Error>> {
    let out = Command::new(rsvu_bin()).args(args).output()?;
    assert!(!out.status.success(), "expected failure for rsvu {args:?}");
    Ok(out)
}

fn write_jsonl(path: &Path, rows: &[Value]) -> Result<(), Box<dyn std::error::Error>> {
    let body = rows
        .iter()
        .map(serde_json::to_string)
        .collect::<Result<Vec<_>, _>>()?
        .join("\n");
    fs::write(path, format!("{body}\n"))?;
    Ok(())
}

#[test]
fn pre_migration_gate_blocks_until_migrate_then_enforces_four_hosts_and_forget()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let base = tmp.path();
    let repo_ok = base.join("repo-ok");
    let repo_secret = base.join("secret-vault");
    init_git(&repo_ok)?;
    init_git(&repo_secret)?;

    let db = base.join("rsvu.db");
    let db_s = db.to_string_lossy().into_owned();
    let ok_s = repo_ok.to_string_lossy().into_owned();
    run_ok(&["init-db", "--db", &db_s])?;

    let codex_jsonl = base.join("codex.jsonl");
    write_jsonl(
        &codex_jsonl,
        &[
            json!({"timestamp":"2026-04-02T10:00:00Z","type":"session_meta","payload":{"id":"cdx-keep","cwd":repo_ok}}),
            json!({"timestamp":"2026-04-02T10:00:02Z","type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"canonical rule keepcodex4411 always enable WAL"}]}}),
            json!({"timestamp":"2026-04-02T10:00:10Z","type":"session_meta","payload":{"id":"cdx-tomb","cwd":repo_ok}}),
            json!({"timestamp":"2026-04-02T10:00:12Z","type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"tombstonedtoken9901 should vanish"}]}}),
        ],
    )?;
    let claude_jsonl = base.join("claude.jsonl");
    write_jsonl(
        &claude_jsonl,
        &[
            json!({"type":"user","sessionId":"cl-blocked","uuid":"cm1","cwd":repo_ok,"timestamp":"2026-04-02T10:01:00Z","message":{"role":"user","content":"claudeblockedtoken7722 blocked by alias"}}),
        ],
    )?;

    let cursor_db = base.join("cursor.vscdb");
    {
        let c = Connection::open(&cursor_db)?;
        c.execute_batch("PRAGMA journal_mode = WAL; CREATE TABLE cursorDiskKV (key TEXT PRIMARY KEY, value BLOB);")?;
        c.execute(
            "INSERT INTO cursorDiskKV (key, value) VALUES (?1, ?2), (?3, ?4), (?5, ?6), (?7, ?8)",
            params![
                "composerData:cur-keep",
                json!({"composerId":"cur-keep","workspacePath":repo_ok,"createdAt":1_775_300_000_i64}).to_string(),
                "bubbleId:cur-keep:b1",
                json!({"bubbleId":"b1","type":1,"text":"cursorkeeptoken3311 keep in repo","createdAt":1_775_300_010_i64}).to_string(),
                "composerData:cur-wild-gone",
                json!({"composerId":"cur-wild-gone","workspacePath":repo_ok,"createdAt":1_775_300_020_i64}).to_string(),
                "bubbleId:cur-wild-gone:b2",
                json!({"bubbleId":"b2","type":1,"text":"wildgonecursor8812 blocked by tombstone","createdAt":1_775_300_030_i64}).to_string(),
            ],
        )?;
    }

    let oc_db = base.join("opencode.db");
    {
        let c = Connection::open(&oc_db)?;
        c.execute_batch(
            "PRAGMA journal_mode = WAL;
             CREATE TABLE project (id TEXT PRIMARY KEY, worktree TEXT NOT NULL);
             CREATE TABLE session (id TEXT PRIMARY KEY, project_id TEXT, directory TEXT NOT NULL, time_created INTEGER NOT NULL);
             CREATE TABLE message (id TEXT PRIMARY KEY, session_id TEXT NOT NULL, time_created INTEGER NOT NULL, data TEXT NOT NULL);
             CREATE TABLE part (id TEXT PRIMARY KEY, message_id TEXT NOT NULL, session_id TEXT NOT NULL, time_created INTEGER NOT NULL, data TEXT NOT NULL);",
        )?;
        c.execute(
            "INSERT INTO project (id, worktree) VALUES ('p-ok', ?1), ('p-sec', ?2)",
            params![&ok_s, &repo_secret.to_string_lossy().into_owned()],
        )?;
        c.execute("INSERT INTO session (id, project_id, directory, time_created) VALUES ('oc-keep', 'p-ok', ?1, 100), ('oc-sec', 'p-sec', ?2, 101)", params![&ok_s, &repo_secret.to_string_lossy().into_owned()])?;
        c.execute("INSERT INTO message (id, session_id, time_created, data) VALUES ('om1', 'oc-keep', 100, ?1), ('om2', 'oc-sec', 101, ?2)", params![json!({"role":"user","path":{"cwd":repo_ok}}).to_string(), json!({"role":"user","path":{"cwd":repo_secret}}).to_string()])?;
        c.execute("INSERT INTO part (id, message_id, session_id, time_created, data) VALUES ('op1', 'om1', 'oc-keep', 100, ?1), ('op2', 'om2', 'oc-sec', 101, ?2)", params![json!({"type":"text","text":"opencodekeeptoken5511 always keep"}).to_string(), json!({"type":"text","text":"secretprojtoken6611 must be dropped"}).to_string()])?;
    }

    // Hard gate rejects ingest & daemon & import before migration runs.
    run_fail(&[
        "ingest-codex",
        "--db",
        &db_s,
        "--file",
        &codex_jsonl.to_string_lossy(),
        "--cwd",
        &ok_s,
        "--require-migrated-policy",
    ])?;
    run_fail(&[
        "ingest-claude",
        "--db",
        &db_s,
        "--jsonl",
        &claude_jsonl.to_string_lossy(),
        "--cwd",
        &ok_s,
        "--require-migrated-policy",
    ])?;
    run_fail(&[
        "ingest-cursor",
        "--db",
        &db_s,
        "--cursor-db",
        &cursor_db.to_string_lossy(),
        "--require-migrated-policy",
    ])?;
    run_fail(&[
        "ingest-opencode",
        "--db",
        &db_s,
        "--opencode-db",
        &oc_db.to_string_lossy(),
        "--require-migrated-policy",
    ])?;
    run_fail(&[
        "import-legacy-assets",
        "--db",
        &db_s,
        "--repo",
        &ok_s,
        "--require-migrated-policy",
    ])?;
    run_fail(&[
        "daemon",
        "--db",
        &db_s,
        "--runtime-dir",
        &base.join("rt").to_string_lossy(),
        "--require-migrated-policy",
    ])?;

    let leg_cfg = base.join("legacy-cfg");
    let leg_idx = base.join("legacy-idx");
    fs::create_dir_all(&leg_cfg)?;
    fs::create_dir_all(&leg_idx)?;
    fs::write(
        leg_cfg.join("config.toml"),
        "[index]\nexclude_projects = [\"secret-vault\"]\nexclude_harnesses = [\"claude\"]\n",
    )?;
    fs::write(
        leg_cfg.join("policy.json"),
        r#"{"ignore":["*/.claude/jobs/*"]}"#,
    )?;
    fs::write(
        leg_cfg.join("tombstones"),
        "codex:cdx-tomb\ncur-wild-gone\n",
    )?;

    let mig = run_ok(&[
        "migrate-legacy-policy",
        "--db",
        &db_s,
        "--legacy-config-dir",
        &leg_cfg.to_string_lossy(),
        "--legacy-index-dir",
        &leg_idx.to_string_lossy(),
    ])?;
    assert_eq!(mig["policy_migrated"], true);

    run_ok(&[
        "ingest-codex",
        "--db",
        &db_s,
        "--file",
        &codex_jsonl.to_string_lossy(),
        "--cwd",
        &ok_s,
        "--source-id",
        "src-cdx",
        "--require-migrated-policy",
    ])?;
    run_ok(&[
        "ingest-claude",
        "--db",
        &db_s,
        "--jsonl",
        &claude_jsonl.to_string_lossy(),
        "--cwd",
        &ok_s,
        "--source-id",
        "src-cl",
        "--require-migrated-policy",
    ])?;
    run_ok(&[
        "ingest-cursor",
        "--db",
        &db_s,
        "--cursor-db",
        &cursor_db.to_string_lossy(),
        "--source-id",
        "src-cur",
        "--require-migrated-policy",
    ])?;
    run_ok(&[
        "ingest-opencode",
        "--db",
        &db_s,
        "--opencode-db",
        &oc_db.to_string_lossy(),
        "--source-id",
        "src-oc",
        "--require-migrated-policy",
    ])?;

    for blocked in [
        "tombstonedtoken9901",
        "claudeblockedtoken7722",
        "wildgonecursor8812",
        "secretprojtoken6611",
    ] {
        let hit = run_search(&db_s, &ok_s, blocked)?;
        assert_eq!(
            hit["hits"].as_array().map_or(99, Vec::len),
            0,
            "blocked token {blocked} leaked"
        );
    }
    for kept in [
        "keepcodex4411",
        "cursorkeeptoken3311",
        "opencodekeeptoken5511",
    ] {
        let hit = run_search(&db_s, &ok_s, kept)?;
        assert!(
            !hit["hits"].as_array().is_none_or(Vec::is_empty),
            "expected hit for {kept}"
        );
    }

    // Forget kept codex session and ensure subsequent re-ingest cannot resurrect it.
    run_ok(&[
        "forget-session",
        "--db",
        &db_s,
        "--host",
        "codex",
        "--source-id",
        "src-cdx",
        "--session",
        "cdx-keep",
    ])?;
    run_ok(&[
        "ingest-codex",
        "--db",
        &db_s,
        "--file",
        &codex_jsonl.to_string_lossy(),
        "--cwd",
        &ok_s,
        "--source-id",
        "src-cdx",
        "--mode",
        "rebuild",
        "--require-migrated-policy",
    ])?;
    let after_forget = run_search(&db_s, &ok_s, "keepcodex4411")?;
    assert_eq!(after_forget["hits"].as_array().map_or(99, Vec::len), 0);
    Ok(())
}

#[test]
fn migrate_purges_preexisting_excluded_project_artifacts_and_honors_custom_policy_file()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let base = tmp.path();
    let pre_proj = base.join("pre-excluded-proj");
    let priv_proj = base.join("private-project");
    let custom_glob_dir = base.join("custom-secret-glob").join("work");
    init_git(&pre_proj)?;
    init_git(&priv_proj)?;
    init_git(&custom_glob_dir)?;
    fs::create_dir_all(priv_proj.join(".deja"))?;
    write_jsonl(
        &priv_proj.join(".deja/memory.jsonl"),
        &[json!({"id":"priv-1","kind":"decision","text":"privatebasename9988 must purge cleanly"})],
    )?;
    let pre_s = pre_proj.to_string_lossy().into_owned();
    let db = base.join("rsvu.db");
    let db_s = db.to_string_lossy().into_owned();
    run_ok(&["init-db", "--db", &db_s])?;
    run_ok(&[
        "import-legacy-assets",
        "--db",
        &db_s,
        "--repo",
        &priv_proj.to_string_lossy(),
    ])?;

    let pre_jsonl = base.join("pre.jsonl");
    write_jsonl(
        &pre_jsonl,
        &[
            json!({"timestamp":"2026-04-02T10:00:00Z","type":"session_meta","payload":{"id":"cdx-pre","cwd":pre_proj}}),
            json!({"timestamp":"2026-04-02T10:00:02Z","type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"canonical rule preexcluded9911 always isolate"}]}}),
            json!({"timestamp":"2026-04-02T10:00:04Z","type":"response_item","payload":{"type":"function_call","call_id":"call-1","name":"shell","arguments":json!({"command":"cat README.md"}).to_string()}}),
            json!({"timestamp":"2026-04-02T10:00:05Z","type":"response_item","payload":{"type":"function_call_output","call_id":"call-1","output":"ok"}}),
        ],
    )?;
    run_ok(&[
        "ingest-codex",
        "--db",
        &db_s,
        "--file",
        &pre_jsonl.to_string_lossy(),
        "--cwd",
        &pre_s,
        "--source-id",
        "src-pre",
    ])?;

    let leg_cfg = base.join("legacy-cfg");
    let leg_idx = base.join("legacy-idx");
    fs::create_dir_all(leg_cfg.join("custom"))?;
    fs::create_dir_all(&leg_idx)?;
    fs::write(
        leg_cfg.join("config.toml"),
        format!(
            "[index]\npolicy_file = \"custom/my-policy.json\"\nexclude_projects = [{:?}, \"private-project\"]\n",
            pre_s
        ),
    )?;
    fs::write(
        leg_cfg.join("custom/my-policy.json"),
        r#"{"ignore":["*/custom-secret-glob/*"]}"#,
    )?;

    let mig = run_ok(&[
        "migrate-legacy-policy",
        "--db",
        &db_s,
        "--legacy-config-dir",
        &leg_cfg.to_string_lossy(),
        "--legacy-index-dir",
        &leg_idx.to_string_lossy(),
    ])?;
    assert_eq!(mig["policy_migrated"], true);
    assert!(mig["purged_existing_messages"].as_u64().unwrap_or(0) >= 1);

    let conn = Connection::open(&db)?;
    for tbl in [
        "messages",
        "actions",
        "experience_candidates",
        "decisions",
        "decision_evidence",
        "sessions",
        "scope_path_registry",
    ] {
        let cnt: i64 = conn.query_row(&format!("SELECT COUNT(*) FROM {tbl}"), [], |r| r.get(0))?;
        assert_eq!(cnt, 0, "expected {tbl} purged to 0 rows, got {cnt}");
    }

    let custom_jsonl = base.join("custom.jsonl");
    write_jsonl(
        &custom_jsonl,
        &[
            json!({"timestamp":"2026-04-02T10:01:00Z","type":"session_meta","payload":{"id":"cdx-glob","cwd":custom_glob_dir}}),
            json!({"timestamp":"2026-04-02T10:01:02Z","type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"customglobblocked4422 must not ingest"}]}}),
        ],
    )?;
    run_ok(&[
        "ingest-codex",
        "--db",
        &db_s,
        "--file",
        &custom_jsonl.to_string_lossy(),
        "--cwd",
        &custom_glob_dir.to_string_lossy(),
        "--source-id",
        "src-glob",
        "--require-migrated-policy",
    ])?;
    let hit = run_search(
        &db_s,
        &custom_glob_dir.to_string_lossy(),
        "customglobblocked4422",
    )?;
    assert_eq!(hit["hits"].as_array().map_or(99, Vec::len), 0);
    Ok(())
}
