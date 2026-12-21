//! End-to-end subprocess verification of the `rsvu` single binary (Vercel early-delivery gate).

use std::fs;
use std::path::PathBuf;
use std::process::Command;

#[test]
fn subprocess_binary_initializes_wal_db_resolves_scope_and_enforces_hard_heap_limit()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let db_path = tmp.path().join("isolated").join("rsvu.db");
    let repo_root = tmp.path().join("demo-repo");
    let subpkg = repo_root.join("crates").join("engine");
    fs::create_dir_all(repo_root.join(".git"))?;
    fs::create_dir_all(&subpkg)?;

    let bin = env!("CARGO_BIN_EXE_rsvu");
    let output = Command::new(bin)
        .args(["self-check", "--db"])
        .arg(&db_path)
        .arg("--cwd")
        .arg(&subpkg)
        .arg("--verify-nomem-guard")
        .output()?;

    assert!(
        output.status.success(),
        "self-check failed: stderr={}",
        String::from_utf8_lossy(&output.stderr)
    );

    let parsed: serde_json::Value = serde_json::from_slice(&output.stdout)?;
    assert_eq!(parsed["status"], "ok");
    assert_eq!(parsed["real_nomem_guard_verified"], true);
    assert_eq!(parsed["storage"]["journal_mode"], "wal");
    assert_eq!(parsed["storage"]["fts5_enabled"], true);
    assert_eq!(parsed["storage"]["memory_management_enabled"], true);
    assert_eq!(parsed["storage"]["verified_reader_count"], 2);
    assert_eq!(parsed["storage"]["heap"]["hard_limit_bytes"], 33_554_432);
    assert_eq!(parsed["storage"]["heap"]["soft_limit_bytes"], 23_068_672);
    assert_eq!(
        parsed["storage"]["policy_versions"]["fts_tokenizer_version"],
        3
    );
    assert_eq!(parsed["scope"]["is_git"], true);
    assert_eq!(parsed["scope"]["subpath"], "crates/engine");
    Ok(())
}

#[test]
fn init_db_and_missing_db_fail_closed_cleanly() -> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let db_path = tmp.path().join("init.db");
    let bin = env!("CARGO_BIN_EXE_rsvu");

    let ok_out = Command::new(bin)
        .args(["init-db", "--db"])
        .arg(&db_path)
        .output()?;
    assert!(ok_out.status.success());
    let parsed: serde_json::Value = serde_json::from_slice(&ok_out.stdout)?;
    assert_eq!(parsed["journal_mode"], "wal");
    assert_eq!(parsed["memory_management_enabled"], true);
    assert_eq!(parsed["policy_versions"]["fts_tokenizer_version"], 3);

    let verify_sql = rusqlite::Connection::open(&db_path)?;
    let ddl: String = verify_sql.query_row(
        "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'fts_messages'",
        [],
        |r| r.get(0),
    )?;
    assert!(ddl.contains("rsvu_code_zh"), "unexpected FTS DDL: {ddl}");

    let bad_out = Command::new(bin).args(["init-db"]).output()?;
    assert!(!bad_out.status.success());
    Ok(())
}

#[test]
fn hook_prompt_fails_open_with_empty_stdout_when_cwd_missing_or_invalid()
-> Result<(), Box<dyn std::error::Error>> {
    let bin = env!("CARGO_BIN_EXE_rsvu");
    let missing = Command::new(bin)
        .args(["hook-prompt", "--cwd", "/nonexistent/rsvu/path/check"])
        .output()?;
    assert!(missing.status.success());
    assert!(missing.stdout.is_empty());

    let no_args = Command::new(bin).args(["hook-prompt"]).output()?;
    assert!(no_args.status.success());
    assert!(no_args.stdout.is_empty());
    Ok(())
}

#[test]
fn mcp_stdio_stub_exits_without_opening_db() -> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let bin = env!("CARGO_BIN_EXE_rsvu");
    let out = Command::new(bin)
        .current_dir(tmp.path())
        .args(["mcp-stdio"])
        .output()?;
    assert!(!out.status.success());
    assert_eq!(fs::read_dir(tmp.path())?.count(), 0);
    Ok(())
}

#[test]
fn frozen_v1_topology_workspaces_resolve_consistently() -> Result<(), Box<dyn std::error::Error>> {
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let repo_root = manifest_dir
        .parent()
        .and_then(|p| p.parent())
        .ok_or("cannot locate workspace root")?;
    let script = repo_root.join("fixtures/frozen/v1/workspaces/materialize_git_skeleton.sh");

    let tmp = tempfile::tempdir()?;
    let ws_root = tmp.path().join("frozen-ws");
    let mat = Command::new("bash").arg(&script).arg(&ws_root).output()?;
    assert!(
        mat.status.success(),
        "materialize_git_skeleton.sh failed: {}",
        String::from_utf8_lossy(&mat.stderr)
    );
    let paths: serde_json::Value = serde_json::from_slice(&mat.stdout)?;
    let bin = env!("CARGO_BIN_EXE_rsvu");
    let db_path = tmp.path().join("topo.db");

    let check_scope = |key: &str| -> Result<serde_json::Value, Box<dyn std::error::Error>> {
        let p = paths[key].as_str().ok_or("missing topology key")?;
        let out = Command::new(bin)
            .args(["self-check", "--db"])
            .arg(&db_path)
            .args(["--cwd", p])
            .output()?;
        assert!(out.status.success(), "self-check failed for {key}");
        let v: serde_json::Value = serde_json::from_slice(&out.stdout)?;
        Ok(v["scope"].clone())
    };

    let order = check_scope("proj_a_main_order")?;
    let billing = check_scope("proj_a_main_billing")?;
    let wt_feat = check_scope("proj_a_wt_feature")?;
    let alias = check_scope("proj_a_symlink_alias")?;
    let indep = check_scope("proj_b_independent")?;
    let same_name = check_scope("proj_b_same_name")?;
    let scratch = check_scope("scratch_non_git")?;

    assert_eq!(order["repo_id"], billing["repo_id"]);
    assert_eq!(order["worktree_id"], billing["worktree_id"]);
    assert_eq!(order["subpath"], "packages/order-core");
    assert_eq!(billing["subpath"], "packages/billing-sync");

    assert_eq!(order["repo_id"], wt_feat["repo_id"]);
    assert_ne!(order["worktree_id"], wt_feat["worktree_id"]);
    assert_eq!(order, alias);

    assert_ne!(order["repo_id"], indep["repo_id"]);
    assert_ne!(order["repo_id"], same_name["repo_id"]);
    assert_ne!(indep["repo_id"], same_name["repo_id"]);

    assert_eq!(scratch["is_git"], false);
    assert_eq!(scratch["repo_id"], scratch["worktree_id"]);
    Ok(())
}

#[test]
fn self_check_nomem_probe_never_mutates_existing_source_progress()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let db_path = tmp.path().join("preserve.db");
    let bin = env!("CARGO_BIN_EXE_rsvu");

    let init = Command::new(bin)
        .args(["init-db", "--db"])
        .arg(&db_path)
        .output()?;
    assert!(init.status.success());

    let conn = rusqlite::Connection::open(&db_path)?;
    conn.execute(
        "INSERT INTO source_progress (
            host, source_id, file_identity, byte_offset, fingerprint, parser_version, updated_at
        ) VALUES ('selfcheck', 'probe', 'keep-me', 12345, 'fp-keep', 1, 1)",
        [],
    )?;
    drop(conn);

    let out = Command::new(bin)
        .args(["self-check", "--db"])
        .arg(&db_path)
        .arg("--verify-nomem-guard")
        .output()?;
    assert!(
        out.status.success(),
        "self-check failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    let check = rusqlite::Connection::open(&db_path)?;
    let (file_id, offset): (String, i64) = check.query_row(
        "SELECT file_identity, byte_offset FROM source_progress
         WHERE host = 'selfcheck' AND source_id = 'probe'",
        [],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    assert_eq!(file_id, "keep-me");
    assert_eq!(offset, 12345);
    Ok(())
}

#[test]
fn relative_cwd_and_non_utf8_hook_args_behave_safely() -> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let db_path = tmp.path().join("rel.db");
    let bin = env!("CARGO_BIN_EXE_rsvu");

    let rel = Command::new(bin)
        .current_dir(tmp.path())
        .args(["self-check", "--db"])
        .arg(&db_path)
        .args(["--cwd", "relative/subdir"])
        .output()?;
    assert!(!rel.status.success());

    #[cfg(unix)]
    {
        use std::ffi::OsString;
        use std::os::unix::ffi::OsStringExt;
        let non_utf8 = OsString::from_vec(b"/tmp/\xff\xfe/bad".to_vec());
        let hook = Command::new(bin)
            .args(["hook-prompt", "--cwd"])
            .arg(&non_utf8)
            .output()?;
        assert!(hook.status.success());
        assert!(hook.stdout.is_empty());

        let fifo_repo = tmp.path().join("hook-fifo-repo");
        fs::create_dir_all(fifo_repo.join(".git"))?;
        let mk = Command::new("mkfifo")
            .arg(fifo_repo.join(".git").join("commondir"))
            .status()?;
        assert!(mk.success());
        let fifo_hook = Command::new(bin)
            .args(["hook-prompt", "--cwd"])
            .arg(&fifo_repo)
            .output()?;
        assert!(fifo_hook.status.success());
        assert!(fifo_hook.stdout.is_empty());
    }
    Ok(())
}

#[test]
fn ingest_codex_query_project_and_hook_prompt_end_to_end_without_creating_missing_db()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let bin = env!("CARGO_BIN_EXE_rsvu");
    let repo = tmp.path().join("cli-repo");
    fs::create_dir_all(repo.join(".git"))?;

    // Missing DB or empty 0-byte DB on `hook-prompt` must exit 0 with empty stdout and NEVER create/init a DB.
    let missing_db = tmp.path().join("never-create.db");
    let audit_missing = tmp.path().join("audit-missing.json");
    let hook_missing = Command::new(bin)
        .args(["hook-prompt", "--db"])
        .arg(&missing_db)
        .arg("--cwd")
        .arg(&repo)
        .args([
            "--host",
            "codex",
            "--session",
            "s-cli",
            "--prompt",
            "check rule",
            "--audit-json",
        ])
        .arg(&audit_missing)
        .output()?;
    assert!(hook_missing.status.success());
    assert!(hook_missing.stdout.is_empty());
    assert!(!missing_db.exists());
    let missing_json: serde_json::Value = serde_json::from_slice(&fs::read(&audit_missing)?)?;
    assert_eq!(missing_json["degraded_reason"], "db_not_initialized");

    let empty_db = tmp.path().join("empty-0byte.db");
    fs::write(&empty_db, b"")?;
    let audit_empty = tmp.path().join("audit-empty.json");
    let hook_empty = Command::new(bin)
        .args(["hook-prompt", "--db"])
        .arg(&empty_db)
        .arg("--cwd")
        .arg(&repo)
        .args([
            "--host",
            "codex",
            "--session",
            "s-cli",
            "--prompt",
            "check rule",
            "--audit-json",
        ])
        .arg(&audit_empty)
        .output()?;
    assert!(hook_empty.status.success());
    assert!(hook_empty.stdout.is_empty());
    assert_eq!(fs::metadata(&empty_db)?.len(), 0);
    let empty_json: serde_json::Value = serde_json::from_slice(&fs::read(&audit_empty)?)?;
    assert_eq!(empty_json["degraded_reason"], "readonly_open_failed");

    let db_path = tmp.path().join("e2e.db");
    let jsonl = tmp.path().join("sess.jsonl");
    let lines = [
        serde_json::json!({
            "timestamp": "2026-12-10T10:00:00Z",
            "type": "session_meta",
            "payload": { "session_id": "s-cli", "cwd": repo.to_string_lossy() }
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T10:00:05Z",
            "role": "user",
            "id": "m-1",
            "content": "拍板确认：以后订单资格统一以后端返回为准 packages/order/src/qual.rs"
        }),
    ];
    fs::write(
        &jsonl,
        lines
            .iter()
            .map(std::string::ToString::to_string)
            .collect::<Vec<_>>()
            .join("\n")
            + "\n",
    )?;

    let ingest_out = Command::new(bin)
        .args(["ingest-codex", "--db"])
        .arg(&db_path)
        .arg("--file")
        .arg(&jsonl)
        .arg("--cwd")
        .arg(&repo)
        .output()?;
    assert!(
        ingest_out.status.success(),
        "ingest-codex failed: {}",
        String::from_utf8_lossy(&ingest_out.stderr)
    );
    let ingest_json: serde_json::Value = serde_json::from_slice(&ingest_out.stdout)?;
    assert_eq!(ingest_json["messages_upserted"], 1);
    assert_eq!(ingest_json["windows"][0]["candidates_inserted"], 1);

    // Explicit `--host` & `--session` are mandatory for `query-project` and `hook-prompt`.
    let q_missing_host = Command::new(bin)
        .args(["query-project", "--db"])
        .arg(&db_path)
        .arg("--cwd")
        .arg(&repo)
        .output()?;
    assert!(!q_missing_host.status.success());

    let q_out = Command::new(bin)
        .args(["query-project", "--db"])
        .arg(&db_path)
        .arg("--cwd")
        .arg(&repo)
        .args([
            "--host",
            "codex",
            "--session",
            "s-cli",
            "--prompt",
            "修改订单资格校验 qual.rs",
            "--mode",
            "hook",
        ])
        .output()?;
    assert!(q_out.status.success());
    let q_json: serde_json::Value = serde_json::from_slice(&q_out.stdout)?;
    assert_eq!(q_json["items"].as_array().map(Vec::len), Some(1));

    let audit_ok = tmp.path().join("audit-ok.json");
    let hook_ok = Command::new(bin)
        .args(["hook-prompt", "--db"])
        .arg(&db_path)
        .arg("--cwd")
        .arg(&repo)
        .args([
            "--host",
            "codex",
            "--session",
            "s-cli",
            "--prompt",
            "修改订单资格校验 packages/order/src/qual.rs",
            "--audit-json",
        ])
        .arg(&audit_ok)
        .output()?;
    assert!(hook_ok.status.success());
    let hook_stdout = String::from_utf8(hook_ok.stdout)?;
    assert!(hook_stdout.contains("[OBSERVED ") && !hook_stdout.contains("CONFIRMED RULE"));
    assert!(hook_stdout.contains("后端返回为准"));
    let audit_raw = fs::read_to_string(&audit_ok)?;
    assert!(!audit_raw.contains("后端返回为准"));
    assert!(!audit_raw.contains("packages/order/src/qual.rs"));
    let audit_json: serde_json::Value = serde_json::from_str(&audit_raw)?;
    assert!(audit_json["degraded_reason"].is_null());
    assert_eq!(audit_json["items_returned"], 1);
    Ok(())
}
