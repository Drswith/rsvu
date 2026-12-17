//! Four-host auto-discovery, `rsvu sync`, and `rsvu ingest-claude-dir` E2E tests (`DRS-214`).
#![forbid(unsafe_code)]

use std::fs;
use std::os::unix::fs::symlink;
use std::path::Path;
use std::process::{Command, Output};

use rusqlite::{Connection, TransactionBehavior, params};
use serde_json::{Value, json};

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

fn run_cli(args: &[&str]) -> Result<Output, Box<dyn std::error::Error>> {
    Ok(Command::new(env!("CARGO_BIN_EXE_rsvu"))
        .args(args)
        .output()?)
}

fn run_search_hits(
    db: &Path,
    cwd: &Path,
    query: &str,
) -> Result<Value, Box<dyn std::error::Error>> {
    let db_s = db.to_string_lossy().into_owned();
    let cwd_s = cwd.to_string_lossy().into_owned();
    let out = run_cli(&[
        "search",
        "--db",
        &db_s,
        "--cwd",
        &cwd_s,
        "--host",
        "cli",
        "--session",
        "sync-e2e",
        "--query",
        query,
    ])?;
    assert!(
        out.status.success(),
        "search failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    Ok(serde_json::from_slice(&out.stdout)?)
}

fn setup_cursor_vscdb(
    path: &Path,
    repo_a: &Path,
    deleted_wt: &Path,
) -> Result<(), Box<dyn std::error::Error>> {
    if let Some(p) = path.parent() {
        fs::create_dir_all(p)?;
    }
    let c = Connection::open(path)?;
    c.execute_batch(
        "PRAGMA journal_mode = WAL; CREATE TABLE cursorDiskKV (key TEXT PRIMARY KEY, value BLOB);",
    )?;
    for (cid, bid, ws, text) in [
        ("c-live", "b-live", repo_a, "Decided: zxqcursqllive"),
        (
            "c-excl",
            "b-excl",
            repo_a,
            "Read private key from .ssh/id_rsa",
        ),
        ("c-gone", "b-gone", deleted_wt, "Decided: wyvgonedel3"),
    ] {
        c.execute(
            "INSERT INTO cursorDiskKV (key, value) VALUES (?1, ?2)",
            params![
                format!("composerData:{cid}"),
                json!({ "workspacePath": ws }).to_string()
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
    Ok(())
}

fn setup_opencode_v2_db(
    path: &Path,
    repo_a: &Path,
    deleted_wt: &Path,
    wal_mode: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    if let Some(p) = path.parent() {
        fs::create_dir_all(p)?;
    }
    let c = Connection::open(path)?;
    let pragma = if wal_mode {
        "PRAGMA journal_mode = WAL;"
    } else {
        "PRAGMA journal_mode = DELETE;"
    };
    c.execute_batch(&format!(
        "{pragma}
         CREATE TABLE project (id TEXT PRIMARY KEY, worktree TEXT NOT NULL);
         CREATE TABLE session_v2 (id TEXT PRIMARY KEY, project_id TEXT, directory TEXT NOT NULL, path TEXT, time_created INTEGER NOT NULL);
         CREATE TABLE session_message (id TEXT PRIMARY KEY, session_id TEXT NOT NULL, type TEXT NOT NULL, seq INTEGER NOT NULL, time_created INTEGER NOT NULL, data TEXT NOT NULL);
         CREATE TABLE session_part (message_id TEXT NOT NULL, session_id TEXT NOT NULL, ordinal INTEGER NOT NULL, type TEXT NOT NULL, call_id TEXT, time_created INTEGER NOT NULL, data TEXT NOT NULL, PRIMARY KEY(message_id, ordinal));"
    ))?;
    c.execute(
        "INSERT INTO project (id, worktree) VALUES ('p-live', ?1)",
        params![repo_a.to_string_lossy().as_ref()],
    )?;
    c.execute(
        "INSERT INTO session_v2 (id, project_id, directory, path, time_created) VALUES ('sv2-live', 'p-live', ?1, NULL, 1765600000000)",
        params![repo_a.to_string_lossy().as_ref()],
    )?;
    c.execute(
        "INSERT INTO session_message (id, session_id, type, seq, time_created, data) VALUES ('mv2-live', 'sv2-live', 'user', 1, 1765600001000, '{\"text\":\"Decided: zxqocvtwolive\"}')",
        [],
    )?;
    c.execute(
        "INSERT INTO session_v2 (id, project_id, directory, path, time_created) VALUES ('sv2-gone', NULL, ?1, NULL, 1765600002000)",
        params![deleted_wt.to_string_lossy().as_ref()],
    )?;
    c.execute(
        "INSERT INTO session_message (id, session_id, type, seq, time_created, data) VALUES ('mv2-gone', 'sv2-gone', 'user', 1, 1765600003000, '{\"text\":\"Decided: wyvgonedel5\"}')",
        [],
    )?;
    Ok(())
}

#[test]
fn sync_discovers_four_hosts_skips_deleted_worktrees_and_is_idempotent()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let base = fs::canonicalize(tmp.path())?;
    let fake_home = base.join("home");
    let repo_a = base.join("ws-alpha");
    let repo_b = base.join("ws-beta");
    let deleted_wt = base.join("ws-deleted-worktree");
    init_git(&repo_a)?;
    init_git(&repo_b)?;
    fs::create_dir_all(&deleted_wt)?;

    // 1. Codex logs (live + deleted + symlink rejected)
    let codex_day = fake_home.join(".codex/sessions/2026/02/01");
    fs::create_dir_all(&codex_day)?;
    fs::write(
        codex_day.join("rollout-live.jsonl"),
        format!(
            "{{\"type\":\"session_meta\",\"payload\":{{\"id\":\"cx-live\",\"cwd\":\"{}\"}}}}\n{{\"type\":\"response_item\",\"payload\":{{\"type\":\"message\",\"role\":\"user\",\"content\":[{{\"type\":\"input_text\",\"text\":\"Decided: zxqcodexlive\"}}]}}}}\n",
            repo_a.display()
        ),
    )?;
    fs::write(
        codex_day.join("rollout-gone.jsonl"),
        format!(
            "{{\"type\":\"session_meta\",\"payload\":{{\"id\":\"cx-gone\",\"cwd\":\"{}\"}}}}\n{{\"type\":\"response_item\",\"payload\":{{\"type\":\"message\",\"role\":\"user\",\"content\":[{{\"type\":\"input_text\",\"text\":\"Decided: wyvgonedel1\"}}]}}}}\n",
            deleted_wt.display()
        ),
    )?;
    let outside_jsonl = base.join("outside.jsonl");
    fs::write(&outside_jsonl, "{}\n")?;
    symlink(&outside_jsonl, codex_day.join("rollout-link.jsonl"))?;

    // 2. Claude Code logs (nested + deleted + symlink rejected)
    let claude_proj = fake_home.join(".claude/projects/-nested-proj");
    fs::create_dir_all(&claude_proj)?;
    fs::write(
        claude_proj.join("cc-live.jsonl"),
        format!(
            "{{\"type\":\"user\",\"uuid\":\"u1\",\"sessionId\":\"cc-live-1\",\"cwd\":\"{}\",\"message\":{{\"role\":\"user\",\"content\":\"Decided: zxqclaudelive\"}}}}\n",
            repo_a.display()
        ),
    )?;
    fs::write(
        claude_proj.join("cc-gone.jsonl"),
        format!(
            "{{\"type\":\"user\",\"uuid\":\"u2\",\"sessionId\":\"cc-gone-1\",\"cwd\":\"{}\",\"message\":{{\"role\":\"user\",\"content\":\"Decided: wyvgonedel2\"}}}}\n",
            deleted_wt.display()
        ),
    )?;
    symlink(&outside_jsonl, claude_proj.join("cc-link.jsonl"))?;

    // 3. Cursor SQLite + Cursor CLI transcripts (cwd absent, resolved from encoded folder)
    let cursor_db = if cfg!(target_os = "macos") {
        fake_home.join("Library/Application Support/Cursor/User/globalStorage/state.vscdb")
    } else {
        fake_home.join(".config/Cursor/User/globalStorage/state.vscdb")
    };
    setup_cursor_vscdb(&cursor_db, &repo_a, &deleted_wt)?;

    let encode = |p: &Path| {
        p.to_string_lossy()
            .trim_start_matches('/')
            .replace('/', "-")
    };
    let cur_live_dir = fake_home
        .join(".cursor/projects")
        .join(encode(&repo_a))
        .join("agent-transcripts/aaaa1111-1111-1111-1111-111111111111");
    let cur_gone_dir = fake_home
        .join(".cursor/projects")
        .join(encode(&deleted_wt))
        .join("agent-transcripts/bbbb2222-2222-2222-2222-222222222222");
    let cur_dup_dir = fake_home
        .join(".cursor/projects")
        .join(encode(&repo_a))
        .join("agent-transcripts/c-live");
    fs::create_dir_all(&cur_live_dir)?;
    fs::create_dir_all(&cur_gone_dir)?;
    fs::create_dir_all(&cur_dup_dir)?;
    fs::write(
        cur_live_dir.join("aaaa1111-1111-1111-1111-111111111111.jsonl"),
        "{\"role\":\"user\",\"message\":{\"content\":[{\"type\":\"text\",\"text\":\"Decided: zxqcurjsonllive\"}]}}\n",
    )?;
    fs::write(
        cur_dup_dir.join("c-live.jsonl"),
        "{\"role\":\"user\",\"message\":{\"content\":[{\"type\":\"text\",\"text\":\"Decided: dup_c_live_ignored\"}]}}\n",
    )?;
    fs::write(
        cur_gone_dir.join("bbbb2222-2222-2222-2222-222222222222.jsonl"),
        "{\"role\":\"user\",\"message\":{\"content\":[{\"type\":\"text\",\"text\":\"Decided: wyvgonedel4\"}]}}\n",
    )?;

    // 4. OpenCode v2 SQLite
    let oc_db = fake_home.join(".local/share/opencode/opencode.db");
    setup_opencode_v2_db(&oc_db, &repo_a, &deleted_wt, true)?;

    // Remove the deleted worktree before running sync!
    fs::remove_dir_all(&deleted_wt)?;

    let rsvu_db = base.join("rsvu_sync_e2e.db");
    let rsvu_db_s = rsvu_db.to_string_lossy().into_owned();
    let home_s = fake_home.to_string_lossy().into_owned();

    // Fail-closed check: --require-migrated-policy without prior migration must fail.
    let gated = run_cli(&[
        "sync",
        "--db",
        &rsvu_db_s,
        "--home-dir",
        &home_s,
        "--dry-run",
        "--require-migrated-policy",
    ])?;
    assert!(!gated.status.success());
    assert!(!rsvu_db.exists());

    // Dry-run preview must not create DB and must report counts accurately.
    let dry = run_cli(&[
        "sync",
        "--db",
        &rsvu_db_s,
        "--home-dir",
        &home_s,
        "--dry-run",
    ])?;
    assert!(
        dry.status.success(),
        "{}",
        String::from_utf8_lossy(&dry.stderr)
    );
    assert!(!rsvu_db.exists());
    let dry_json: Value = serde_json::from_slice(&dry.stdout)?;
    assert_eq!(dry_json["dry_run"], true);
    assert_eq!(dry_json["ingested"], 0);
    assert!(dry_json["discovered"].as_u64().unwrap_or(0) >= 8);
    assert!(dry_json["skipped_unresolvable_scope"].as_u64().unwrap_or(0) >= 3);

    // Pass 1: sync all four hosts.
    let pass1 = run_cli(&["sync", "--db", &rsvu_db_s, "--home-dir", &home_s])?;
    assert!(
        pass1.status.success(),
        "{}",
        String::from_utf8_lossy(&pass1.stderr)
    );
    let rep1: Value = serde_json::from_slice(&pass1.stdout)?;
    assert_eq!(rep1["dry_run"], false);
    assert_eq!(rep1["deferred"], 0);
    assert!(rep1["ingested"].as_u64().unwrap_or(0) >= 5);
    assert!(rep1["skipped_unresolvable_scope"].as_u64().unwrap_or(0) >= 3);
    assert!(rep1["excluded"].as_u64().unwrap_or(0) >= 1);
    assert!(rep1["hosts"]["cursor"]["excluded"].as_u64().unwrap_or(0) >= 1);
    assert_eq!(rep1["hosts"]["cursor"]["files_skipped_duplicate"], 1);
    assert!(rep1["messages_upserted"].as_u64().unwrap_or(0) >= 5);
    assert_eq!(rep1["hosts"]["opencode"]["detected_schema"], "v2");

    // Verify all 5 live tokens are recallable in repo_a, deleted tokens are absent, and repo_b stays isolated.
    for live_tok in [
        "zxqcodexlive",
        "zxqclaudelive",
        "zxqcursqllive",
        "zxqcurjsonllive",
        "zxqocvtwolive",
    ] {
        let hits_a = run_search_hits(&rsvu_db, &repo_a, live_tok)?;
        assert!(
            !hits_a["hits"].as_array().ok_or("hits array")?.is_empty(),
            "expected recall hit for {live_tok} in repo_a"
        );
        let hits_b = run_search_hits(&rsvu_db, &repo_b, live_tok)?;
        assert!(
            hits_b["hits"].as_array().ok_or("hits array")?.is_empty(),
            "unexpected cross-repo leak for {live_tok} into repo_b"
        );
    }
    let db_conn = Connection::open(&rsvu_db)?;
    let dup_cursor_rows: i64 = db_conn.query_row(
        "SELECT COUNT(*) FROM messages WHERE host = 'cursor' AND session_id = 'c-live'",
        [],
        |r| r.get(0),
    )?;
    assert_eq!(dup_cursor_rows, 1);
    let leaked_deleted: i64 = db_conn.query_row(
        "SELECT COUNT(*) FROM messages WHERE redacted_content LIKE '%wyvgonedel%'",
        [],
        |r| r.get(0),
    )?;
    assert_eq!(leaked_deleted, 0);
    for gone_tok in [
        "wyvgonedel1",
        "wyvgonedel2",
        "wyvgonedel3",
        "wyvgonedel4",
        "wyvgonedel5",
    ] {
        let hits_a = run_search_hits(&rsvu_db, &repo_a, gone_tok)?;
        assert!(hits_a["hits"].as_array().ok_or("hits array")?.is_empty());
    }

    // Pass 2: repeat sync must be completely idempotent.
    let pass2 = run_cli(&["sync", "--db", &rsvu_db_s, "--home-dir", &home_s])?;
    assert!(
        pass2.status.success(),
        "{}",
        String::from_utf8_lossy(&pass2.stderr)
    );
    let rep2: Value = serde_json::from_slice(&pass2.stdout)?;
    assert_eq!(rep2["messages_upserted"], 0);
    assert_eq!(rep2["messages_updated"], 0);
    assert_eq!(rep2["messages_deleted"], 0);
    Ok(())
}

#[test]
fn sync_host_filter_and_sqlite_busy_defer_never_abort() -> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let base = fs::canonicalize(tmp.path())?;
    let fake_home = base.join("home");
    let repo = base.join("repo");
    let gone = base.join("gone");
    init_git(&repo)?;
    fs::create_dir_all(&gone)?;

    let codex_dir = fake_home.join(".codex/sessions");
    let claude_dir = fake_home.join(".claude/projects/p1");
    fs::create_dir_all(&codex_dir)?;
    fs::create_dir_all(&claude_dir)?;
    fs::write(
        codex_dir.join("s1.jsonl"),
        format!(
            "{{\"type\":\"session_meta\",\"payload\":{{\"id\":\"cx1\",\"cwd\":\"{}\"}}}}\n{{\"type\":\"response_item\",\"payload\":{{\"type\":\"message\",\"role\":\"user\",\"content\":[{{\"type\":\"input_text\",\"text\":\"Decided: filter_codex_only\"}}]}}}}\n",
            repo.display()
        ),
    )?;
    fs::write(
        claude_dir.join("c1.jsonl"),
        format!(
            "{{\"type\":\"user\",\"uuid\":\"u1\",\"sessionId\":\"cc1\",\"cwd\":\"{}\",\"message\":{{\"role\":\"user\",\"content\":\"Decided: filter_claude_only\"}}}}\n",
            repo.display()
        ),
    )?;
    let oc_db = fake_home.join(".local/share/opencode/opencode.db");
    setup_opencode_v2_db(&oc_db, &repo, &gone, false)?;
    fs::remove_dir_all(&gone)?;

    let rsvu_db = base.join("filter_busy.db");
    let rsvu_db_s = rsvu_db.to_string_lossy().into_owned();
    let home_s = fake_home.to_string_lossy().into_owned();

    // Filter only codex + claude; opencode stays untouched.
    let filtered = run_cli(&[
        "sync",
        "--db",
        &rsvu_db_s,
        "--home-dir",
        &home_s,
        "--host",
        "codex,claude",
    ])?;
    assert!(
        filtered.status.success(),
        "{}",
        String::from_utf8_lossy(&filtered.stderr)
    );
    let rep_f: Value = serde_json::from_slice(&filtered.stdout)?;
    assert_eq!(rep_f["hosts"]["opencode"]["sources_discovered"], 0);
    assert_eq!(rep_f["hosts"]["codex"]["messages_upserted"], 1);
    assert_eq!(rep_f["hosts"]["claude_code"]["messages_upserted"], 1);

    // Hold an exclusive write lock on DELETE-journal OpenCode DB and sync opencode: must defer gracefully.
    let mut lock_conn = Connection::open(&oc_db)?;
    let tx = lock_conn.transaction_with_behavior(TransactionBehavior::Exclusive)?;
    tx.execute(
        "UPDATE session_message SET seq = seq WHERE id = 'mv2-live'",
        [],
    )?;

    let deferred_out = run_cli(&[
        "sync",
        "--db",
        &rsvu_db_s,
        "--home-dir",
        &home_s,
        "--host",
        "opencode",
    ])?;
    assert!(
        deferred_out.status.success(),
        "{}",
        String::from_utf8_lossy(&deferred_out.stderr)
    );
    let rep_def: Value = serde_json::from_slice(&deferred_out.stdout)?;
    assert_eq!(rep_def["deferred"], 1);
    assert_eq!(rep_def["hosts"]["opencode"]["deferred"], 1);
    tx.rollback()?;

    // Also verify standalone `ingest-claude-dir` skips symlinks & deleted worktree and is idempotent.
    let cc_db = base.join("cc_dir_only.db");
    let cc_db_s = cc_db.to_string_lossy().into_owned();
    let claude_root_s = fake_home
        .join(".claude/projects")
        .to_string_lossy()
        .into_owned();
    fs::write(
        claude_dir.join("c2-gone.jsonl"),
        format!(
            "{{\"type\":\"user\",\"uuid\":\"u9\",\"sessionId\":\"cc9\",\"cwd\":\"{}\",\"message\":{{\"role\":\"user\",\"content\":\"Decided: cc_gone_msg\"}}}}\n",
            gone.display()
        ),
    )?;
    let out_cc1 = run_cli(&[
        "ingest-claude-dir",
        "--db",
        &cc_db_s,
        "--dir",
        &claude_root_s,
    ])?;
    assert!(
        out_cc1.status.success(),
        "{}",
        String::from_utf8_lossy(&out_cc1.stderr)
    );
    let rep_cc1: Value = serde_json::from_slice(&out_cc1.stdout)?;
    assert_eq!(rep_cc1["files_ingested"], 1);
    assert_eq!(rep_cc1["files_skipped_unresolvable_scope"], 1);
    assert_eq!(rep_cc1["messages_upserted"], 1);

    let out_cc2 = run_cli(&[
        "ingest-claude-dir",
        "--db",
        &cc_db_s,
        "--dir",
        &claude_root_s,
    ])?;
    assert!(out_cc2.status.success());
    let rep_cc2: Value = serde_json::from_slice(&out_cc2.stdout)?;
    assert_eq!(rep_cc2["messages_upserted"], 0);

    // SQLite supersedes previously indexed `cursor-dir-*` transcripts for the same session.
    let mig_db = base.join("cursor_precedence.db");
    let mig_db_s = mig_db.to_string_lossy().into_owned();
    let cur_home = base.join("cur_mig_home");
    let enc = |p: &Path| {
        p.to_string_lossy()
            .trim_start_matches('/')
            .replace('/', "-")
    };
    let cur_proj_dir = cur_home
        .join(".cursor/projects")
        .join(enc(&repo))
        .join("agent-transcripts/c-live");
    fs::create_dir_all(&cur_proj_dir)?;
    fs::write(
        cur_proj_dir.join("c-live.jsonl"),
        "{\"role\":\"user\",\"message\":{\"content\":[{\"type\":\"text\",\"text\":\"Decided: zxqdupsuperseded\"}]}}\n",
    )?;
    let s1 = run_cli(&[
        "sync",
        "--db",
        &mig_db_s,
        "--host",
        "cursor",
        "--home-dir",
        &cur_home.to_string_lossy(),
        "--cursor-dir",
        &cur_home.join(".cursor/projects").to_string_lossy(),
    ])?;
    assert!(
        s1.status.success(),
        "{}",
        String::from_utf8_lossy(&s1.stderr)
    );
    assert!(
        !run_search_hits(&mig_db, &repo, "zxqdupsuperseded")?["hits"]
            .as_array()
            .ok_or("hits")?
            .is_empty()
    );

    let mig_cursor_db = if cfg!(target_os = "macos") {
        cur_home.join("Library/Application Support/Cursor/User/globalStorage/state.vscdb")
    } else {
        cur_home.join(".config/Cursor/User/globalStorage/state.vscdb")
    };
    setup_cursor_vscdb(&mig_cursor_db, &repo, &gone)?;
    let s2 = run_cli(&[
        "sync",
        "--db",
        &mig_db_s,
        "--host",
        "cursor",
        "--home-dir",
        &cur_home.to_string_lossy(),
    ])?;
    assert!(
        s2.status.success(),
        "{}",
        String::from_utf8_lossy(&s2.stderr)
    );
    let rep_mig: Value = serde_json::from_slice(&s2.stdout)?;
    assert!(rep_mig["messages_deleted"].as_u64().unwrap_or(0) >= 1);
    assert_eq!(rep_mig["hosts"]["cursor"]["files_skipped_duplicate"], 1);
    assert!(
        run_search_hits(&mig_db, &repo, "zxqdupsuperseded")?["hits"]
            .as_array()
            .ok_or("hits")?
            .is_empty()
    );
    assert!(
        !run_search_hits(&mig_db, &repo, "zxqcursqllive")?["hits"]
            .as_array()
            .ok_or("hits")?
            .is_empty()
    );
    let row_cnt: i64 = Connection::open(&mig_db)?.query_row(
        "SELECT COUNT(*) FROM messages WHERE host = 'cursor' AND session_id = 'c-live'",
        [],
        |r| r.get(0),
    )?;
    assert_eq!(row_cnt, 1);
    Ok(())
}
