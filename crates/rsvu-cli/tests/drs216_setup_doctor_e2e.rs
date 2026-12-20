//! End-to-end sandbox acceptance tests for `DRS-216`:
//! `rsvu doctor`, `rsvu setup --from-deja` (`--dry-run`, idempotency, mid-cutover rollback),
//! 4-host real sync/search/hook/recall, legacy zero-mutation verification, and `--rollback`.
#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::fs;
use std::io::Write;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use rsvu_core::sha256_parts;
use rusqlite::{Connection, params};
use serde_json::{Value, json};

fn rsvu_bin() -> &'static str {
    env!("CARGO_BIN_EXE_rsvu")
}

struct DaemonGuard {
    child: Child,
    rt_dir: std::path::PathBuf,
}

impl Drop for DaemonGuard {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = fs::remove_dir_all(&self.rt_dir);
    }
}

fn spawn_daemon_for_home(
    db: &Path,
    rt: &Path,
    home: &Path,
) -> Result<DaemonGuard, Box<dyn std::error::Error>> {
    let sock = rt.join("rsvu.sock");
    let child = Command::new(rsvu_bin())
        .args([
            "daemon",
            "--db",
            &db.to_string_lossy(),
            "--runtime-dir",
            &rt.to_string_lossy(),
            "--home-dir",
            &home.to_string_lossy(),
            "--auto-discover-sources",
            "--require-migrated-policy",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()?;
    let mut guard = DaemonGuard {
        child,
        rt_dir: rt.to_path_buf(),
    };
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if let Some(status) = guard.child.try_wait()? {
            return Err(format!("daemon exited prematurely with {status}").into());
        }
        if sock.exists() {
            return Ok(guard);
        }
        thread::sleep(Duration::from_millis(20));
    }
    Err("daemon socket readiness timed out".into())
}

fn run_ok_raw(args: &[&str]) -> Result<std::process::Output, Box<dyn std::error::Error>> {
    let out = Command::new(rsvu_bin()).args(args).output()?;
    assert!(
        out.status.success(),
        "rsvu {args:?} failed ({}): stdout={}, stderr={}",
        out.status,
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    Ok(out)
}

fn run_ok_json(args: &[&str]) -> Result<Value, Box<dyn std::error::Error>> {
    let out = run_ok_raw(args)?;
    Ok(serde_json::from_slice(&out.stdout)?)
}

fn run_hook_stdin(
    args: &[&str],
    stdin_payload: &Value,
) -> Result<std::process::Output, Box<dyn std::error::Error>> {
    let mut child = Command::new(rsvu_bin())
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    if let Some(mut stdin) = child.stdin.take() {
        stdin.write_all(serde_json::to_string(stdin_payload)?.as_bytes())?;
    }
    let out = child.wait_with_output()?;
    assert!(
        out.status.success(),
        "hook {args:?} failed: stderr={}",
        String::from_utf8_lossy(&out.stderr)
    );
    Ok(out)
}

fn snapshot_tree(root: &Path) -> Result<BTreeMap<String, String>, Box<dyn std::error::Error>> {
    let mut out = BTreeMap::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        if !dir.exists() {
            continue;
        }
        for ent in fs::read_dir(&dir)? {
            let ent = ent?;
            let p = ent.path();
            let rel = p
                .strip_prefix(root)
                .map_err(|e| e.to_string())?
                .to_string_lossy()
                .into_owned();
            let meta = fs::symlink_metadata(&p)?;
            if meta.is_dir() {
                stack.push(p);
            } else if meta.is_file() {
                let bytes = fs::read(&p)?;
                out.insert(rel, sha256_parts(&[&bytes]));
            }
        }
    }
    Ok(out)
}

fn init_git_repo(dir: &Path) -> Result<(), Box<dyn std::error::Error>> {
    fs::create_dir_all(dir)?;
    let st = Command::new("git")
        .args(["init", "-q"])
        .current_dir(dir)
        .status()?;
    assert!(st.success(), "git init failed at {}", dir.display());
    Ok(())
}

fn seed_four_host_sources(
    home: &Path,
    repo_ok: &Path,
    repo_excl: &Path,
) -> Result<std::path::PathBuf, Box<dyn std::error::Error>> {
    let repo_ok_s = repo_ok.to_string_lossy();
    let repo_excl_s = repo_excl.to_string_lossy();

    // 1. Codex CLI JSONL (live + excluded repo)
    let codex_dir = home.join(".codex/sessions/2026/12");
    fs::create_dir_all(&codex_dir)?;
    let codex_live = codex_dir.join("rollout-live.jsonl");
    let codex_turn1 = format!(
        "{}\n{}\n",
        json!({
            "type": "session_meta",
            "timestamp": "2026-12-10T01:00:00Z",
            "payload": { "id": "codex-e2e-live", "cwd": repo_ok_s.as_ref() }
        }),
        json!({
            "type": "response_item",
            "timestamp": "2026-12-10T01:00:05Z",
            "payload": {
                "type": "message",
                "role": "user",
                "content": [{ "type": "input_text", "text": "Confirmed decision: always keep zxqcodexe2e wal checkpoint isolated." }]
            }
        }),
    );
    fs::write(&codex_live, &codex_turn1)?;
    fs::write(
        codex_dir.join("rollout-excl.jsonl"),
        format!(
            "{}\n{}\n",
            json!({
                "type": "session_meta",
                "timestamp": "2026-12-10T01:01:00Z",
                "payload": { "id": "codex-e2e-excl", "cwd": repo_excl_s.as_ref() }
            }),
            json!({
                "type": "response_item",
                "timestamp": "2026-12-10T01:01:05Z",
                "payload": {
                    "type": "message",
                    "role": "user",
                    "content": [{ "type": "input_text", "text": "zxqexclmarker999 private note" }]
                }
            }),
        ),
    )?;

    // 2. Claude Code JSONL
    let claude_dir = home.join(".claude/projects/demo-proj");
    fs::create_dir_all(&claude_dir)?;
    fs::write(
        claude_dir.join("claude-e2e.jsonl"),
        format!(
            "{}\n",
            json!({
                "type": "user",
                "sessionId": "claude-e2e-live",
                "cwd": repo_ok_s.as_ref(),
                "timestamp": "2026-12-10T02:00:00Z",
                "uuid": "cm-1",
                "message": { "role": "user", "content": "Decided: use zxqclaudee2e sandbox pool cleanly." }
            })
        ),
    )?;

    // 3. Cursor SQLite state.vscdb
    let cursor_db = if cfg!(target_os = "macos") {
        home.join("Library/Application Support/Cursor/User/globalStorage/state.vscdb")
    } else {
        home.join(".config/Cursor/User/globalStorage/state.vscdb")
    };
    if let Some(p) = cursor_db.parent() {
        fs::create_dir_all(p)?;
    }
    {
        let c = Connection::open(&cursor_db)?;
        c.execute_batch(
            "PRAGMA journal_mode = WAL; CREATE TABLE cursorDiskKV (key TEXT PRIMARY KEY, value BLOB);",
        )?;
        c.execute(
            "INSERT INTO cursorDiskKV (key, value) VALUES (?1, ?2)",
            params![
                "composerData:cur-e2e",
                json!({ "workspacePath": repo_ok_s.as_ref() }).to_string()
            ],
        )?;
        c.execute(
            "INSERT INTO cursorDiskKV (key, value) VALUES (?1, ?2)",
            params![
                "bubbleId:cur-e2e:b1",
                json!({ "type": 1, "text": "Confirmed rule: zxqcursore2e single hook active", "createdAt": 1_765_500_000_000_i64 }).to_string()
            ],
        )?;
    }

    // 4. OpenCode v2 SQLite
    let oc_db = home.join(".local/share/opencode/opencode.db");
    if let Some(p) = oc_db.parent() {
        fs::create_dir_all(p)?;
    }
    {
        let c = Connection::open(&oc_db)?;
        c.execute_batch(
            "PRAGMA journal_mode = WAL;
             CREATE TABLE project (id TEXT PRIMARY KEY, worktree TEXT NOT NULL);
             CREATE TABLE session_v2 (id TEXT PRIMARY KEY, project_id TEXT, directory TEXT NOT NULL, path TEXT, time_created INTEGER NOT NULL);
             CREATE TABLE session_message (id TEXT PRIMARY KEY, session_id TEXT NOT NULL, type TEXT NOT NULL, seq INTEGER NOT NULL, time_created INTEGER NOT NULL, data TEXT NOT NULL);
             CREATE TABLE session_part (message_id TEXT NOT NULL, session_id TEXT NOT NULL, ordinal INTEGER NOT NULL, type TEXT NOT NULL, call_id TEXT, time_created INTEGER NOT NULL, data TEXT NOT NULL, PRIMARY KEY(message_id, ordinal));",
        )?;
        c.execute(
            "INSERT INTO project (id, worktree) VALUES ('p-e2e', ?1)",
            params![repo_ok_s.as_ref()],
        )?;
        c.execute(
            "INSERT INTO session_v2 (id, project_id, directory, path, time_created) VALUES ('oc-e2e-live', 'p-e2e', ?1, NULL, 1765600000000)",
            params![repo_ok_s.as_ref()],
        )?;
        c.execute(
            "INSERT INTO session_message (id, session_id, type, seq, time_created, data) VALUES ('om-1', 'oc-e2e-live', 'user', 1, 1765600001000, ?1)",
            params![json!({ "text": "Decided: zxqopencodev2e2e short readonly poll" }).to_string()],
        )?;
        c.execute(
            "INSERT INTO session_part (message_id, session_id, ordinal, type, call_id, time_created, data) VALUES ('om-1', 'oc-e2e-live', 0, 'text', NULL, 1765600001000, ?1)",
            params![json!({ "text": "Decided: zxqopencodev2e2e short readonly poll" }).to_string()],
        )?;
    }

    Ok(codex_live)
}

fn seed_legacy_deja_and_clients(
    home: &Path,
    repo_ok: &Path,
    repo_excl: &Path,
) -> Result<BTreeMap<String, Vec<u8>>, Box<dyn std::error::Error>> {
    let leg_cfg = home.join(".config/deja");
    let leg_data = home.join(".local/share/deja");
    let leg_idx = home.join(".cache/deja");
    for d in [&leg_cfg, &leg_data, &leg_idx] {
        fs::create_dir_all(d)?;
    }
    fs::write(
        leg_cfg.join("config.toml"),
        format!("exclude_projects = [\"{}\"]\n", repo_excl.to_string_lossy()),
    )?;
    fs::write(
        leg_data.join("notes.jsonl"),
        format!(
            "{}\n",
            json!({
                "ts": "2026-12-01",
                "project": repo_ok.to_string_lossy(),
                "title": "LegacySetupNote",
                "text": "Always keep zxqlegacynotee2e secret Bearer sk-openaiLegacyToken1234567890abcdef rotated",
                "kind": "decision",
                "state": "active"
            })
        ),
    )?;
    fs::write(leg_idx.join("sentinel.bin"), b"DEJA_CACHE_IMMUTABLE_V0255")?;

    fs::create_dir_all(repo_ok.join(".deja"))?;
    fs::write(
        repo_ok.join(".deja/memory.jsonl"),
        format!(
            "{}\n",
            json!({
                "id": "rm-e2e-1",
                "kind": "decision",
                "text": "LegacyRepoRule zxqrepomeme2e prefer explicit scopes",
                "files": ["src/main.rs"],
                "date": "2026-12-02"
            })
        ),
    )?;

    let codex_dir = home.join(".codex");
    let cursor_dir = home.join(".cursor");
    let claude_dir = home.join(".claude");
    let oc_dir = home.join(".config/opencode");
    let grok_dir = home.join(".grok");
    fs::create_dir_all(&codex_dir)?;
    fs::create_dir_all(&cursor_dir)?;
    fs::create_dir_all(&claude_dir)?;
    fs::create_dir_all(oc_dir.join("plugins"))?;
    fs::create_dir_all(grok_dir.join("hooks"))?;

    let mut orig_files = BTreeMap::new();
    let files: Vec<(&str, std::path::PathBuf, Vec<u8>)> = vec![
        (
            "codex/config.toml",
            codex_dir.join("config.toml"),
            concat!(
                "model = \"gpt-5\"\n\n",
                "[mcp_servers.other_tool]\ncommand = \"/usr/local/bin/other\"\n\n",
                "[mcp_servers.deja]\ncommand = \"/Users/example/.local/bin/deja\"\nargs = [\"mcp\"]\n",
            )
            .as_bytes()
            .to_vec(),
        ),
        (
            "codex/hooks.json",
            codex_dir.join("hooks.json"),
            serde_json::to_vec_pretty(&json!({
                "hooks": {
                    "UserPromptSubmit": [{
                        "hooks": [
                            { "type": "command", "command": "/usr/local/bin/thirdparty-hook", "timeout": 3 },
                            { "type": "command", "command": "/Users/example/.config/deja/bin/deja-hook hook-prompt", "timeout": 5 }
                        ]
                    }]
                }
            }))?,
        ),
        (
            "cursor/mcp.json",
            cursor_dir.join("mcp.json"),
            serde_json::to_vec_pretty(&json!({
                "mcpServers": {
                    "keep_mcp": { "command": "/usr/bin/true", "args": [] },
                    "deja": { "command": "/Users/example/.local/bin/deja", "args": ["mcp"] }
                }
            }))?,
        ),
        (
            "cursor/hooks.json",
            cursor_dir.join("hooks.json"),
            serde_json::to_vec_pretty(&json!({
                "version": 1,
                "hooks": {
                    "beforeSubmitPrompt": [
                        { "command": "/usr/local/bin/cursor-keep" },
                        { "command": "/Users/example/.config/deja/bin/deja-hook cursor-prompt" }
                    ]
                }
            }))?,
        ),
        (
            "claude/settings.json",
            claude_dir.join("settings.json"),
            serde_json::to_vec_pretty(&json!({
                "env": { "CUSTOM_KEEP": "yes" },
                "hooks": {
                    "UserPromptSubmit": [
                        { "hooks": [{ "type": "command", "command": "/usr/local/bin/claude-keep", "timeout": 3 }] },
                        { "hooks": [{ "type": "command", "command": "/Users/example/.config/deja/bin/deja-hook claude-prompt", "timeout": 5 }] }
                    ]
                }
            }))?,
        ),
        (
            "opencode/opencode.json",
            oc_dir.join("opencode.json"),
            serde_json::to_vec_pretty(&json!({
                "theme": "default",
                "mcp": {
                    "keep_oc": { "type": "local", "command": ["/usr/bin/true"] },
                    "deja": { "type": "local", "command": ["/Users/example/.local/bin/deja", "mcp"] }
                }
            }))?,
        ),
        (
            "opencode/plugins/deja.js",
            oc_dir.join("plugins/deja.js"),
            b"// legacy deja plugin bytes\n".to_vec(),
        ),
        (
            "grok/config.toml",
            grok_dir.join("config.toml"),
            concat!(
                "[mcp_servers.deja]\n",
                "command = \"/Users/example/.config/deja/bin/deja-hook\"\n",
                "args = [\"mcp\"]\n\n",
                "[ui.status_line]\n",
                "type = \"command\"\n",
                "command = \"/Users/example/.config/deja/bin/deja-hook statusline\"\n",
            )
            .as_bytes()
            .to_vec(),
        ),
        (
            "grok/user-settings.json",
            grok_dir.join("user-settings.json"),
            serde_json::to_vec_pretty(&json!({
                "mcp": {
                    "servers": [
                        {
                            "id": "keep-grok-mcp",
                            "label": "keep-grok-mcp",
                            "command": "/usr/bin/true",
                            "args": [],
                            "enabled": true,
                            "transport": "stdio"
                        },
                        {
                            "id": "deja",
                            "label": "deja",
                            "command": "/Users/example/.local/bin/deja",
                            "args": ["mcp"],
                            "enabled": true,
                            "transport": "stdio"
                        }
                    ]
                }
            }))?,
        ),
        (
            "grok/hooks/deja.json",
            grok_dir.join("hooks/deja.json"),
            serde_json::to_vec_pretty(&json!({
                "hooks": {
                    "PreToolUse": [{
                        "matcher": "Bash|Read|Edit",
                        "hooks": [{ "type": "command", "command": "/Users/example/.config/deja/bin/deja-hook hook-tool" }]
                    }],
                    "UserPromptSubmit": [{
                        "hooks": [{ "type": "command", "command": "/Users/example/.config/deja/bin/deja-hook hook-prompt" }]
                    }]
                }
            }))?,
        ),
        (
            "grok/hooks/codeisland.json",
            grok_dir.join("hooks/codeisland.json"),
            b"{\"hooks\":{\"PreToolUse\":[]}}\n".to_vec(),
        ),
    ];

    for (k, path, content) in files {
        fs::write(&path, &content)?;
        orig_files.insert(k.to_owned(), content);
    }
    Ok(orig_files)
}

#[test]
fn full_deja_setup_from_migration_four_hosts_doctor_and_byte_exact_rollback()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let base = tmp.path();
    let home = base.join("fake-home");
    let repo_ok = base.join("repo-ok");
    let repo_excl = base.join("secret-excl-repo");
    fs::create_dir_all(&home)?;
    init_git_repo(&repo_ok)?;
    init_git_repo(&repo_excl)?;

    let codex_live = seed_four_host_sources(&home, &repo_ok, &repo_excl)?;
    let orig_clients = seed_legacy_deja_and_clients(&home, &repo_ok, &repo_excl)?;

    let home_s = home.to_string_lossy().into_owned();
    let repo_ok_s = repo_ok.to_string_lossy().into_owned();
    let legacy_cfg_before = snapshot_tree(&home.join(".config/deja"))?;
    let legacy_data_before = snapshot_tree(&home.join(".local/share/deja"))?;
    let legacy_idx_before = snapshot_tree(&home.join(".cache/deja"))?;

    // 1. Pre-migration `rsvu doctor`.
    let pre_doc = run_ok_json(&[
        "doctor",
        "--home-dir",
        &home_s,
        "--repo",
        &repo_ok_s,
        "--json",
    ])?;
    assert_eq!(pre_doc["overall_ok"], true);
    assert_eq!(pre_doc["storage_isolation"]["isolated"], true);
    assert_eq!(pre_doc["privacy_migration"]["db_exists"], false);
    assert_eq!(pre_doc["daemon"]["reachable"], false);
    assert_eq!(pre_doc["sqlite_guard"]["heap_guard_verified"], true);
    assert!(
        pre_doc["host_sources"]["total_sources"]
            .as_u64()
            .unwrap_or(0)
            >= 4
    );
    for c in pre_doc["clients"].as_array().ok_or("clients")? {
        assert_eq!(c["status"], "legacy_only");
    }

    // 2. Dry-run preview must perform ZERO disk writes.
    let dry = run_ok_json(&[
        "setup",
        "--from-deja",
        "--dry-run",
        "--home-dir",
        &home_s,
        "--repo",
        &repo_ok_s,
        "--json",
    ])?;
    assert_eq!(dry["dry_run"], true);
    assert_eq!(dry["isolation"]["isolated"], true);
    assert_eq!(dry["legacy_preview"]["config_found"], true);
    assert_eq!(dry["clients"].as_array().ok_or("clients")?.len(), 5);
    let db_path = Path::new(dry["db_path"].as_str().ok_or("db_path")?).to_path_buf();
    let rt_path = Path::new(dry["runtime_dir"].as_str().ok_or("runtime_dir")?).to_path_buf();
    let backup_root = Path::new(dry["backup_root"].as_str().ok_or("backup_root")?).to_path_buf();
    assert!(!db_path.exists());

    // 3. Apply `rsvu setup --from-deja` and verify idempotency on second run.
    let applied = run_ok_json(&[
        "setup",
        "--from-deja",
        "--home-dir",
        &home_s,
        "--repo",
        &repo_ok_s,
        "--json",
    ])?;
    assert_eq!(applied["dry_run"], false);
    assert_eq!(applied["migrate_policy"]["policy_migrated"], true);
    assert_eq!(applied["clients"].as_array().ok_or("clients")?.len(), 5);
    assert!(applied["sync"]["messages_upserted"].as_u64().unwrap_or(0) >= 4);

    let mf_before = snapshot_tree(&backup_root)?;
    let codex_cfg_txt = fs::read_to_string(home.join(".codex/config.toml"))?;
    let cursor_mcp_txt = fs::read_to_string(home.join(".cursor/mcp.json"))?;
    let oc_cfg_txt = fs::read_to_string(home.join(".config/opencode/opencode.json"))?;
    let grok_toml_txt = fs::read_to_string(home.join(".grok/config.toml"))?;
    let grok_settings_txt = fs::read_to_string(home.join(".grok/user-settings.json"))?;
    assert!(!grok_toml_txt.contains("statusline"));
    assert!(!home.join(".grok/hooks/deja.json").exists());
    assert!(home.join(".grok/hooks/rsvu.json").is_file());
    assert_eq!(
        fs::read(home.join(".grok/hooks/codeisland.json"))?,
        *orig_clients
            .get("grok/hooks/codeisland.json")
            .ok_or("codeisland")?
    );
    for rendered in [
        &codex_cfg_txt,
        &cursor_mcp_txt,
        &oc_cfg_txt,
        &grok_toml_txt,
        &grok_settings_txt,
    ] {
        assert!(
            rendered.contains("--home-dir"),
            "missing --home-dir in {rendered}"
        );
        assert!(
            rendered.contains(&home_s),
            "missing sandbox home in {rendered}"
        );
    }
    let rerun = run_ok_json(&[
        "setup",
        "--from-deja",
        "--home-dir",
        &home_s,
        "--repo",
        &repo_ok_s,
        "--json",
    ])?;
    for c in rerun["clients"].as_array().ok_or("clients")? {
        assert_eq!(c["idempotent_reapply"], true);
        assert_eq!(c["single_hook_verified"], true);
    }
    assert_eq!(snapshot_tree(&backup_root)?, mf_before);

    // 4. Start isolated daemon + run strict `doctor --require-daemon --verify-nomem-guard`.
    let db_s = db_path.to_string_lossy().into_owned();
    let rt_s = rt_path.to_string_lossy().into_owned();
    let daemon = spawn_daemon_for_home(&db_path, &rt_path, &home)?;

    let live_doc = run_ok_raw(&[
        "doctor",
        "--home-dir",
        &home_s,
        "--require-daemon",
        "--verify-nomem-guard",
        "--strict",
        "--json",
    ])?;
    let live_doc_txt = String::from_utf8_lossy(&live_doc.stdout);
    assert!(!live_doc_txt.contains("zxqlegacynotee2e"));
    assert!(!live_doc_txt.contains("sk-openaiLegacyToken1234567890abcdef"));
    let live_doc_j: Value = serde_json::from_slice(&live_doc.stdout)?;
    assert_eq!(live_doc_j["overall_ok"], true);
    assert_eq!(live_doc_j["daemon"]["reachable"], true);
    assert_eq!(live_doc_j["daemon"]["db_path_matches"], true);
    assert_eq!(live_doc_j["daemon"]["policy_migrated"], true);
    assert!(live_doc_j["daemon"]["rss_bytes"].as_u64().unwrap_or(0) > 0);
    if cfg!(target_os = "macos") {
        assert!(
            live_doc_j["daemon"]["physical_footprint_bytes"]
                .as_u64()
                .unwrap_or(0)
                > 0
        );
    }
    assert_eq!(live_doc_j["sqlite_guard"]["nomem_probe_verified"], true);
    for c in live_doc_j["clients"].as_array().ok_or("clients")? {
        assert_eq!(c["status"], "rsvu_only");
    }

    // 5. Verify recall, search, incremental sync, hooks across four hosts, and redaction.
    for kw in [
        "zxqlegacynotee2e",
        "zxqrepomeme2e",
        "zxqcodexe2e",
        "zxqclaudee2e",
        "zxqcursore2e",
        "zxqopencodev2e2e",
    ] {
        let out = run_ok_raw(&[
            "recall",
            "--runtime-dir",
            &rt_s,
            "--cwd",
            &repo_ok_s,
            "--framed",
            kw,
        ])?;
        let text = String::from_utf8_lossy(&out.stdout);
        assert!(
            text.contains("=== RSVU MEMORY RECALL"),
            "missing frame for {kw}"
        );
        assert!(text.contains(kw), "recall missing {kw}: {text}");
        assert!(!text.contains("sk-openaiLegacyToken1234567890abcdef"));
    }
    let excl_check = run_ok_json(&[
        "recall",
        "--runtime-dir",
        &rt_s,
        "--cwd",
        &repo_ok_s,
        "--json",
        "zxqexclmarker999",
    ])?;
    assert_eq!(excl_check["hits"].as_array().ok_or("hits")?.len(), 0);
    let ro_conn = Connection::open(&db_path)?;
    let excl_db_rows: i64 = ro_conn.query_row(
        "SELECT COUNT(*) FROM messages WHERE redacted_content LIKE '%zxqexclmarker999%'",
        [],
        |r| r.get(0),
    )?;
    assert_eq!(excl_db_rows, 0);

    let search_hit = run_ok_json(&[
        "search",
        "--runtime-dir",
        &rt_s,
        "--cwd",
        &repo_ok_s,
        "--host",
        "codex",
        "--session",
        "e2e-cli",
        "--query",
        "zxqopencodev2e2e",
    ])?;
    assert!(!search_hit["hits"].as_array().ok_or("hits")?.is_empty());

    // Invoke all 4 host hooks against live daemon.
    let h_codex = run_hook_stdin(
        &["hook-codex", "--runtime-dir", &rt_s],
        &json!({ "cwd": repo_ok_s.as_str(), "session_id": "hc-1", "prompt": "zxqcodexe2e" }),
    )?;
    assert!(!h_codex.stdout.is_empty());
    let h_cursor = run_hook_stdin(
        &["hook-cursor", "--runtime-dir", &rt_s],
        &json!({ "workspace_roots": [repo_ok_s.as_str()], "conversation_id": "hcur-1", "prompt": "zxqcursore2e" }),
    )?;
    assert!(!h_cursor.stdout.is_empty());
    let h_claude = run_hook_stdin(
        &["hook-claude", "--runtime-dir", &rt_s],
        &json!({ "cwd": repo_ok_s.as_str(), "session_id": "hcl-1", "prompt": "zxqclaudee2e" }),
    )?;
    assert!(!h_claude.stdout.is_empty());
    let h_oc = run_hook_stdin(
        &[
            "hook-opencode",
            "--runtime-dir",
            &rt_s,
            "--cwd",
            &repo_ok_s,
            "--session",
            "hoc-1",
            "--prompt",
            "zxqopencodev2e2e",
        ],
        &json!({}),
    )?;
    assert!(!h_oc.stdout.is_empty());
    let h_grok_prompt = run_hook_stdin(
        &[
            "hook-grok",
            "--runtime-dir",
            &rt_s,
            "--event",
            "UserPromptSubmit",
        ],
        &json!({ "cwd": repo_ok_s.as_str(), "session_id": "hgrok-1", "prompt": "zxqcodexe2e" }),
    )?;
    assert!(!h_grok_prompt.stdout.is_empty());
    let h_grok_tool = run_hook_stdin(
        &["hook-grok", "--runtime-dir", &rt_s, "--event", "PreToolUse"],
        &json!({
            "cwd": repo_ok_s.as_str(),
            "session_id": "hgrok-2",
            "tool_name": "Edit",
            "tool_input": { "file_path": repo_ok.join("src/main.rs").to_string_lossy() }
        }),
    )?;
    assert!(h_grok_tool.status.success());

    // Append new turn -> incremental sync -> recall.
    let mut f = fs::OpenOptions::new().append(true).open(&codex_live)?;
    writeln!(
        f,
        "{}",
        json!({
            "type": "response_item",
            "timestamp": "2026-12-10T01:02:00Z",
            "payload": {
                "type": "message",
                "role": "user",
                "content": [{ "type": "input_text", "text": "Confirmed: zxqincrsyncnew216 works immediately." }]
            }
        })
    )?;
    let inc = run_ok_json(&[
        "sync",
        "--db",
        &db_s,
        "--home-dir",
        &home_s,
        "--require-migrated-policy",
    ])?;
    assert!(inc["messages_upserted"].as_u64().unwrap_or(0) >= 1);
    let recalled_inc = run_ok_raw(&[
        "recall",
        "--runtime-dir",
        &rt_s,
        "--cwd",
        &repo_ok_s,
        "--framed",
        "zxqincrsyncnew216",
    ])?;
    assert!(String::from_utf8_lossy(&recalled_inc.stdout).contains("zxqincrsyncnew216"));

    // 6. Legacy deja storage must remain 100% untouched byte-for-byte.
    assert_eq!(
        snapshot_tree(&home.join(".config/deja"))?,
        legacy_cfg_before
    );
    assert_eq!(
        snapshot_tree(&home.join(".local/share/deja"))?,
        legacy_data_before
    );
    assert_eq!(snapshot_tree(&home.join(".cache/deja"))?, legacy_idx_before);

    // 7. One-command rollback & byte-for-byte client restoration check.
    let rb = run_ok_json(&["setup", "--rollback", "--home-dir", &home_s, "--json"])?;
    assert_eq!(rb["rollback"], true);
    assert_eq!(rb["rollbacks"].as_array().ok_or("rollbacks")?.len(), 5);
    for item in rb["rollbacks"].as_array().ok_or("rollbacks")? {
        assert_eq!(item["all_sha256_matched"], true);
    }
    assert!(!home.join(".grok/hooks/rsvu.json").exists());

    let check_paths = [
        ("codex/config.toml", home.join(".codex/config.toml")),
        ("codex/hooks.json", home.join(".codex/hooks.json")),
        ("cursor/mcp.json", home.join(".cursor/mcp.json")),
        ("cursor/hooks.json", home.join(".cursor/hooks.json")),
        ("claude/settings.json", home.join(".claude/settings.json")),
        (
            "opencode/opencode.json",
            home.join(".config/opencode/opencode.json"),
        ),
        (
            "opencode/plugins/deja.js",
            home.join(".config/opencode/plugins/deja.js"),
        ),
        ("grok/config.toml", home.join(".grok/config.toml")),
        (
            "grok/user-settings.json",
            home.join(".grok/user-settings.json"),
        ),
        ("grok/hooks/deja.json", home.join(".grok/hooks/deja.json")),
        (
            "grok/hooks/codeisland.json",
            home.join(".grok/hooks/codeisland.json"),
        ),
    ];
    for (k, p) in check_paths {
        let actual = fs::read(&p)?;
        let expected = orig_clients.get(k).ok_or(k)?;
        assert_eq!(&actual, expected, "restored bytes mismatch for {k}");
    }
    assert_eq!(
        snapshot_tree(&home.join(".config/deja"))?,
        legacy_cfg_before
    );
    assert_eq!(
        snapshot_tree(&home.join(".local/share/deja"))?,
        legacy_data_before
    );
    assert_eq!(snapshot_tree(&home.join(".cache/deja"))?, legacy_idx_before);
    drop(daemon);
    let _ = fs::remove_dir_all(&rt_path);
    Ok(())
}

#[cfg(unix)]
#[test]
fn setup_mid_cutover_failure_auto_rolls_back_prior_clients()
-> Result<(), Box<dyn std::error::Error>> {
    use std::os::unix::fs::symlink;

    let tmp = tempfile::tempdir()?;
    let home = tmp.path().join("rollback-home");
    let outside = tmp.path().join("outside-secret-settings.json");
    fs::create_dir_all(home.join(".codex"))?;
    fs::create_dir_all(home.join(".cursor"))?;
    fs::create_dir_all(home.join(".claude"))?;

    let orig_codex_toml = b"[mcp_servers.deja]\ncommand = \"/usr/local/bin/deja\"\n";
    let orig_codex_hooks = serde_json::to_vec_pretty(&json!({
        "hooks": {
            "UserPromptSubmit": [{ "hooks": [{ "type": "command", "command": "/usr/local/bin/deja-hook", "timeout": 5 }] }]
        }
    }))?;
    let orig_cursor_mcp = serde_json::to_vec_pretty(&json!({
        "mcpServers": { "deja": { "command": "/usr/local/bin/deja" } }
    }))?;
    let orig_cursor_hooks = serde_json::to_vec_pretty(&json!({
        "version": 1,
        "hooks": { "beforeSubmitPrompt": [{ "command": "/usr/local/bin/deja-hook" }] }
    }))?;

    fs::write(home.join(".codex/config.toml"), orig_codex_toml)?;
    fs::write(home.join(".codex/hooks.json"), &orig_codex_hooks)?;
    fs::write(home.join(".cursor/mcp.json"), &orig_cursor_mcp)?;
    fs::write(home.join(".cursor/hooks.json"), &orig_cursor_hooks)?;

    // Symlinked settings.json inside third client (`claude-code`) triggers mid-cutover failure
    // during backup AFTER codex and cursor have already been applied cleanly.
    fs::write(&outside, b"{}")?;
    symlink(&outside, home.join(".claude/settings.json"))?;

    let home_s = home.to_string_lossy().into_owned();
    let res = Command::new(rsvu_bin())
        .args([
            "setup",
            "--clients",
            "codex,cursor,claude-code",
            "--skip-sync",
            "--home-dir",
            &home_s,
            "--json",
        ])
        .output()?;
    assert!(
        !res.status.success(),
        "expected failure on symlinked claude settings.json"
    );
    let stderr = String::from_utf8_lossy(&res.stderr);
    assert!(stderr.contains("auto_rolled_back"), "stderr={stderr}");
    assert!(stderr.contains("codex"), "stderr={stderr}");
    assert!(stderr.contains("cursor"), "stderr={stderr}");

    assert_eq!(fs::read(home.join(".codex/config.toml"))?, orig_codex_toml);
    assert_eq!(fs::read(home.join(".codex/hooks.json"))?, orig_codex_hooks);
    assert_eq!(fs::read(home.join(".cursor/mcp.json"))?, orig_cursor_mcp);
    assert_eq!(
        fs::read(home.join(".cursor/hooks.json"))?,
        orig_cursor_hooks
    );
    Ok(())
}

#[test]
fn setup_and_doctor_reject_backup_root_overlapping_legacy_dirs()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let home = tmp.path().join("iso-home");
    let leg_idx = home.join(".cache/deja");
    let leg_idx_vu = home.join(".cache/deja-vu");
    fs::create_dir_all(&leg_idx)?;
    fs::create_dir_all(&leg_idx_vu)?;
    fs::create_dir_all(home.join(".codex"))?;
    fs::write(home.join(".codex/config.toml"), b"model = \"gpt-5\"\n")?;

    let home_s = home.to_string_lossy().into_owned();
    for bad_backup in [
        leg_idx.join("cutover-backups"),
        leg_idx_vu.join("cutover-backups"),
    ] {
        let bad_bak_s = bad_backup.to_string_lossy().into_owned();
        let setup_res = Command::new(rsvu_bin())
            .args([
                "setup",
                "--from-deja",
                "--skip-sync",
                "--home-dir",
                &home_s,
                "--backup-root",
                &bad_bak_s,
                "--json",
            ])
            .output()?;
        assert!(!setup_res.status.success());
        assert!(
            !bad_backup.exists(),
            "backup_root must not be created on isolation rejection"
        );

        let doc_res = Command::new(rsvu_bin())
            .args([
                "doctor",
                "--home-dir",
                &home_s,
                "--backup-root",
                &bad_bak_s,
                "--json",
            ])
            .output()?;
        assert!(!doc_res.status.success());
        let doc_j: Value = serde_json::from_slice(&doc_res.stdout)?;
        assert_eq!(doc_j["overall_ok"], false);
        assert_eq!(doc_j["storage_isolation"]["isolated"], false);
    }

    let bad_db = leg_idx_vu.join("rsvu.db");
    let bad_db_s = bad_db.to_string_lossy().into_owned();
    let bad_db_setup = Command::new(rsvu_bin())
        .args([
            "setup",
            "--from-deja",
            "--skip-sync",
            "--home-dir",
            &home_s,
            "--db",
            &bad_db_s,
            "--json",
        ])
        .output()?;
    assert!(!bad_db_setup.status.success());
    assert!(!bad_db.exists());
    Ok(())
}

#[test]
fn setup_doctor_and_cutover_reject_overlapping_client_dirs()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let home = tmp.path().join("client-iso-home");
    let leg_cfg = home.join(".config/deja");
    let leg_idx = home.join(".cache/deja");
    let leg_idx_vu = home.join(".cache/deja-vu");
    fs::create_dir_all(&leg_cfg)?;
    fs::create_dir_all(&leg_idx)?;
    fs::create_dir_all(&leg_idx_vu)?;
    fs::write(leg_cfg.join("config.toml"), b"exclude_projects = []\n")?;
    let sentinel = leg_idx.join("config.toml");
    fs::write(&sentinel, b"# legacy marker must stay untouched\n")?;

    let home_s = home.to_string_lossy().into_owned();
    let leg_idx_s = leg_idx.to_string_lossy().into_owned();
    let leg_idx_vu_s = leg_idx_vu.to_string_lossy().into_owned();
    let setup_res = Command::new(rsvu_bin())
        .args([
            "setup",
            "--clients",
            "codex",
            "--codex-client-dir",
            &leg_idx_s,
            "--skip-sync",
            "--home-dir",
            &home_s,
            "--json",
        ])
        .output()?;
    assert!(
        !setup_res.status.success(),
        "setup must reject overlapping client_dir"
    );
    assert_eq!(
        fs::read(&sentinel)?,
        b"# legacy marker must stay untouched\n"
    );
    assert!(!leg_idx.join("hooks.json").exists());

    let doc_res = Command::new(rsvu_bin())
        .args([
            "doctor",
            "--home-dir",
            &home_s,
            "--codex-client-dir",
            &leg_idx_vu_s,
            "--json",
        ])
        .output()?;
    assert!(
        !doc_res.status.success(),
        "doctor must fail when a client_dir overlaps legacy deja dirs"
    );
    let doc_j: Value = serde_json::from_slice(&doc_res.stdout)?;
    assert_eq!(doc_j["overall_ok"], false);
    assert_eq!(doc_j["storage_isolation"]["isolated"], false);

    // Direct `cutover apply` must also fail closed at Gate 1 when `--client-dir` overlaps legacy.
    let db = tmp.path().join("safe/rsvu.db");
    let rt = tmp.path().join("safe-rt");
    let bak = tmp.path().join("safe-bak");
    fs::create_dir_all(&rt)?;
    run_ok_raw(&[
        "migrate-legacy-policy",
        "--db",
        &db.to_string_lossy(),
        "--legacy-config-dir",
        &leg_cfg.to_string_lossy(),
        "--legacy-index-dir",
        &leg_idx_s,
    ])?;
    run_ok_raw(&[
        "cutover",
        "backup",
        "--client",
        "codex",
        "--client-dir",
        &leg_idx_s,
        "--backup-dir",
        &bak.to_string_lossy(),
    ])?;
    let apply_res = Command::new(rsvu_bin())
        .args([
            "cutover",
            "apply",
            "--client",
            "codex",
            "--client-dir",
            &leg_idx_s,
            "--backup-dir",
            &bak.to_string_lossy(),
            "--db",
            &db.to_string_lossy(),
            "--runtime-dir",
            &rt.to_string_lossy(),
            "--rsvu-bin",
            rsvu_bin(),
            "--legacy-config-dir",
            &leg_cfg.to_string_lossy(),
            "--legacy-index-dir",
            &leg_idx_s,
        ])
        .output()?;
    assert!(
        !apply_res.status.success(),
        "cutover apply must refuse overlapping --client-dir"
    );
    assert_eq!(
        fs::read(&sentinel)?,
        b"# legacy marker must stay untouched\n"
    );
    Ok(())
}

struct SocketShutdownGuard {
    socket_path: std::path::PathBuf,
    runtime_dir: std::path::PathBuf,
}

impl Drop for SocketShutdownGuard {
    fn drop(&mut self) {
        if let Ok(mut ipc) =
            rsvu_ipc::IpcClient::connect(&self.socket_path, Duration::from_millis(800))
        {
            let _ = ipc.call(rsvu_ipc::IpcRequest::DrainAndStop { timeout_ms: 1500 });
        }
        let lock_path = self.runtime_dir.join("daemon.lock");
        let deadline = Instant::now() + Duration::from_secs(2);
        while Instant::now() < deadline {
            let sock_gone = !self.socket_path.exists();
            let lock_free = !lock_path.exists()
                || matches!(
                    rsvu_ipc::AdvisoryLock::try_acquire_exclusive(&lock_path),
                    Ok(Some(_))
                );
            if sock_gone && lock_free {
                break;
            }
            thread::sleep(Duration::from_millis(25));
        }
        let _ = fs::remove_dir_all(&self.runtime_dir);
    }
}

struct ChildGuard(Child);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn setup_forwards_source_overrides_to_mcp_and_daemon() -> Result<(), Box<dyn std::error::Error>> {
    use std::io::{BufRead, BufReader};
    use std::sync::mpsc;

    let tmp = tempfile::tempdir()?;
    let home = tmp.path().join("override-home");
    let repo = home.join("work/override-repo");
    init_git_repo(&repo)?;
    let repo_s = repo.to_string_lossy().into_owned();

    // Seed legacy cfg so `--from-deja` marks privacy migrated.
    let leg_cfg = home.join(".config/deja");
    fs::create_dir_all(&leg_cfg)?;
    fs::write(leg_cfg.join("config.toml"), b"exclude_projects = []\n")?;

    // Client dirs for codex & cursor so both MCP configs are rendered.
    fs::create_dir_all(home.join(".codex"))?;
    fs::create_dir_all(home.join(".cursor"))?;

    // Default codex dir inside home contains an ignored session that must NOT replace override.
    let default_codex_dir = home.join(".codex/sessions");
    fs::create_dir_all(&default_codex_dir)?;
    fs::write(
        default_codex_dir.join("rollout-default.jsonl"),
        format!(
            "{}\n{}\n",
            json!({
                "type": "session_meta",
                "timestamp": "2026-12-10T01:00:00Z",
                "payload": { "id": "codex-default-ign", "cwd": repo_s.as_str() }
            }),
            json!({
                "type": "response_item",
                "timestamp": "2026-12-10T01:00:05Z",
                "payload": {
                    "type": "message",
                    "role": "user",
                    "content": [{ "type": "input_text", "text": "Confirmed rule: zxqdefaultignored01 never picked up." }]
                }
            }),
        ),
    )?;

    // Explicit `--codex-dir` outside `home`.
    let custom_codex_dir = tmp.path().join("custom-codex-sessions");
    fs::create_dir_all(&custom_codex_dir)?;
    fs::write(
        custom_codex_dir.join("rollout-init.jsonl"),
        format!(
            "{}\n{}\n",
            json!({
                "type": "session_meta",
                "timestamp": "2026-12-10T01:10:00Z",
                "payload": { "id": "codex-custom-init", "cwd": repo_s.as_str() }
            }),
            json!({
                "type": "response_item",
                "timestamp": "2026-12-10T01:10:05Z",
                "payload": {
                    "type": "message",
                    "role": "user",
                    "content": [{ "type": "input_text", "text": "Confirmed decision: zxqcustominit01 from override source." }]
                }
            }),
        ),
    )?;

    let home_s = home.to_string_lossy().into_owned();
    let custom_codex_s = custom_codex_dir.to_string_lossy().into_owned();
    let setup_rep = run_ok_json(&[
        "setup",
        "--from-deja",
        "--home-dir",
        &home_s,
        "--clients",
        "codex,cursor",
        "--codex-dir",
        &custom_codex_s,
        "--project-cwd",
        &repo_s,
        "--json",
    ])?;
    let db_path = setup_rep["db_path"]
        .as_str()
        .ok_or("missing db_path in setup output")?;
    let rt_dir = std::path::PathBuf::from(
        setup_rep["runtime_dir"]
            .as_str()
            .ok_or("missing runtime_dir in setup output")?,
    );
    let _daemon_guard = SocketShutdownGuard {
        socket_path: rt_dir.join("rsvu.sock"),
        runtime_dir: rt_dir,
    };

    let codex_toml = fs::read_to_string(home.join(".codex/config.toml"))?;
    assert!(
        codex_toml.contains("--watch-codex-dir"),
        "codex config.toml missing --watch-codex-dir: {codex_toml}"
    );
    assert!(
        codex_toml.contains(custom_codex_s.as_str()),
        "codex config.toml missing custom codex path: {codex_toml}"
    );

    let cursor_mcp: Value =
        serde_json::from_str(&fs::read_to_string(home.join(".cursor/mcp.json"))?)?;
    let rendered_args: Vec<String> = cursor_mcp["mcpServers"]["rsvu"]["args"]
        .as_array()
        .ok_or("missing cursor mcpServers.rsvu.args")?
        .iter()
        .map(|v| v.as_str().map(str::to_owned).ok_or("non-string mcp arg"))
        .collect::<Result<_, _>>()?;
    assert!(rendered_args.iter().any(|a| a == "--watch-codex-dir"));
    assert!(rendered_args.iter().any(|a| a == &custom_codex_s));

    // Launch `rsvu` using the exact rendered MCP args and verify live daemon watches `custom_codex_dir`.
    let mut mcp_guard = ChildGuard(
        Command::new(rsvu_bin())
            .args(&rendered_args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()?,
    );
    let mut mcp_stdin = mcp_guard.0.stdin.take().ok_or("missing mcp stdin")?;
    let mcp_stdout = mcp_guard.0.stdout.take().ok_or("missing mcp stdout")?;
    let (tx, rx) = mpsc::channel::<String>();
    thread::spawn(move || {
        for line in BufReader::new(mcp_stdout).lines().map_while(Result::ok) {
            if !line.trim().is_empty() && tx.send(line).is_err() {
                break;
            }
        }
    });

    let call_mcp = |stdin: &mut std::process::ChildStdin,
                    payload: &Value|
     -> Result<Value, Box<dyn std::error::Error>> {
        writeln!(stdin, "{}", serde_json::to_string(payload)?)?;
        stdin.flush()?;
        let raw = rx.recv_timeout(Duration::from_secs(8))?;
        Ok(serde_json::from_str(&raw)?)
    };

    let init_resp = call_mcp(
        &mut mcp_stdin,
        &json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2024-11-05",
                "capabilities": {},
                "clientInfo": { "name": "drs216-e2e", "version": "0.1" }
            }
        }),
    )?;
    assert_eq!(init_resp["id"], 1);

    let doc_live = run_ok_json(&[
        "doctor",
        "--home-dir",
        &home_s,
        "--require-daemon",
        "--json",
    ])?;
    let _ = doc_live["socket_path"]
        .as_str()
        .ok_or("missing socket_path in doctor output")?;

    // Initial sync must have indexed `zxqcustominit01` and ignored default home codex dir.
    let init_hits = call_mcp(
        &mut mcp_stdin,
        &json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": { "name": "rsvu_search", "arguments": { "query": "zxqcustominit01", "limit": 5 } }
        }),
    )?;
    assert!(
        !init_hits["result"]["structuredContent"]["hits"]
            .as_array()
            .ok_or("missing hits array")?
            .is_empty()
    );

    thread::sleep(Duration::from_millis(200));
    fs::write(
        custom_codex_dir.join("rollout-live.jsonl"),
        format!(
            "{}\n{}\n",
            json!({
                "type": "session_meta",
                "timestamp": "2026-12-10T01:20:00Z",
                "payload": { "id": "codex-custom-live", "cwd": repo_s.as_str() }
            }),
            json!({
                "type": "response_item",
                "timestamp": "2026-12-10T01:20:05Z",
                "payload": {
                    "type": "message",
                    "role": "user",
                    "content": [{ "type": "input_text", "text": "Confirmed rule: zxqcustomoverridelive02 caught by watched override." }]
                }
            }),
        ),
    )?;
    fs::write(
        default_codex_dir.join("rollout-default-late.jsonl"),
        format!(
            "{}\n{}\n",
            json!({
                "type": "session_meta",
                "timestamp": "2026-12-10T01:21:00Z",
                "payload": { "id": "codex-default-late", "cwd": repo_s.as_str() }
            }),
            json!({
                "type": "response_item",
                "timestamp": "2026-12-10T01:21:05Z",
                "payload": {
                    "type": "message",
                    "role": "user",
                    "content": [{ "type": "input_text", "text": "Confirmed rule: zxqdefaultlateignored02 must remain excluded." }]
                }
            }),
        ),
    )?;

    let deadline = Instant::now() + Duration::from_secs(10);
    let mut seq = 10_i64;
    loop {
        seq += 1;
        let resp = call_mcp(
            &mut mcp_stdin,
            &json!({
                "jsonrpc": "2.0",
                "id": seq,
                "method": "tools/call",
                "params": {
                    "name": "rsvu_search",
                    "arguments": { "query": "zxqcustomoverridelive02", "limit": 5 }
                }
            }),
        )?;
        let hits = resp["result"]["structuredContent"]["hits"]
            .as_array()
            .ok_or("missing structuredContent.hits")?;
        if !hits.is_empty() {
            break;
        }
        if Instant::now() >= deadline {
            return Err(
                "timed out waiting for MCP-spawned daemon to ingest --codex-dir override".into(),
            );
        }
        thread::sleep(Duration::from_millis(120));
    }

    let ign_search = run_ok_json(&[
        "search",
        "--db",
        db_path,
        "--cwd",
        &repo_s,
        "--host",
        "codex",
        "--session",
        "e2e-check",
        "--query",
        "zxqdefaultignored01",
        "--json",
    ])?;
    assert!(
        ign_search["hits"]
            .as_array()
            .ok_or("missing search hits")?
            .is_empty(),
        "default home codex dir must not be synced when --codex-dir override is active"
    );
    let ign_late = run_ok_json(&[
        "search",
        "--db",
        db_path,
        "--cwd",
        &repo_s,
        "--host",
        "codex",
        "--session",
        "e2e-check",
        "--query",
        "zxqdefaultlateignored02",
        "--json",
    ])?;
    assert!(
        ign_late["hits"]
            .as_array()
            .ok_or("missing late search hits")?
            .is_empty(),
        "default home codex dir must not be watched when --codex-dir override is active"
    );

    drop(mcp_stdin);
    let _ = mcp_guard.0.wait();
    Ok(())
}
