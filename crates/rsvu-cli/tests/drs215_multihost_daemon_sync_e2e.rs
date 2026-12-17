//! End-to-end tests for `rsvu daemon` multi-host FSEvents + external WAL polling,
//! `mcp-stdio --auto-discover-sources` cold-start passthrough, zero hot-query writes,
//! and `cutover apply` auto-discovery wiring (`DRS-215`).
#![forbid(unsafe_code)]

use std::fs::{self, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::Path;
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::mpsc::{self, Receiver};
use std::thread;
use std::time::{Duration, Instant, UNIX_EPOCH};

use rsvu_core::SessionId;
use rsvu_ipc::{IpcClient, IpcRequest, RequestContext, SearchScopeMode};
use rusqlite::{Connection, params};
use serde_json::{Value, json};

fn rsvu_bin() -> &'static str {
    env!("CARGO_BIN_EXE_rsvu")
}

fn run_ok(args: &[&str]) -> Result<Value, Box<dyn std::error::Error>> {
    let out = Command::new(rsvu_bin()).args(args).output()?;
    if !out.status.success() {
        return Err(format!(
            "rsvu {:?} failed ({:?}): {}",
            args,
            out.status.code(),
            String::from_utf8_lossy(&out.stderr)
        )
        .into());
    }
    Ok(serde_json::from_slice(&out.stdout)?)
}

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

fn spawn_line_reader<R: std::io::Read + Send + 'static>(reader: R) -> Receiver<String> {
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        let mut br = BufReader::new(reader);
        loop {
            let mut line = String::new();
            match br.read_line(&mut line) {
                Ok(0) | Err(_) => break,
                Ok(_) => {
                    let trimmed = line.trim_end_matches(['\r', '\n']).to_owned();
                    if tx.send(trimmed).is_err() {
                        break;
                    }
                }
            }
        }
    });
    rx
}

struct McpProc {
    child: Child,
    stdin: ChildStdin,
    stdout_rx: Receiver<String>,
}

impl McpProc {
    fn call_json(&mut self, payload: &Value) -> Result<Value, Box<dyn std::error::Error>> {
        let raw = serde_json::to_string(payload)?;
        self.stdin.write_all(raw.as_bytes())?;
        self.stdin.write_all(b"\n")?;
        self.stdin.flush()?;
        let line = self.stdout_rx.recv_timeout(Duration::from_secs(6))?;
        Ok(serde_json::from_str(&line)?)
    }

    fn search_hits(
        &mut self,
        id: i64,
        query: &str,
    ) -> Result<Vec<Value>, Box<dyn std::error::Error>> {
        let resp = self.call_json(&json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": "tools/call",
            "params": {
                "name": "rsvu_search",
                "arguments": { "query": query, "limit": 5 }
            }
        }))?;
        Ok(resp["result"]["structuredContent"]["hits"]
            .as_array()
            .cloned()
            .unwrap_or_default())
    }
}

fn spawn_mcp_client(
    rt_dir: &Path,
    db_path: &Path,
    cwd: &Path,
    host: &str,
    session: &str,
    home_dir: &Path,
) -> Result<McpProc, Box<dyn std::error::Error>> {
    let mut child = Command::new(rsvu_bin())
        .args(["mcp-stdio", "--runtime-dir"])
        .arg(rt_dir)
        .args(["--spawn-db"])
        .arg(db_path)
        .args(["--cwd"])
        .arg(cwd)
        .args(["--host", host, "--session", session])
        .args([
            "--require-migrated-policy",
            "--auto-discover-sources",
            "--connect-timeout-ms",
            "5000",
            "--reconnect-timeout-ms",
            "3000",
            "--external-poll-ms",
            "200",
            "--home-dir",
        ])
        .arg(home_dir)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    let stdin = child.stdin.take().ok_or("missing mcp stdin")?;
    let stdout_rx = spawn_line_reader(child.stdout.take().ok_or("missing mcp stdout")?);
    let mut proc = McpProc {
        child,
        stdin,
        stdout_rx,
    };
    let init = proc.call_json(&json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {}
    }))?;
    if init.get("result").is_none() {
        return Err(format!("mcp initialize failed: {init}").into());
    }
    Ok(proc)
}

fn setup_empty_cursor_wal(path: &Path) -> Result<Connection, Box<dyn std::error::Error>> {
    if let Some(p) = path.parent() {
        fs::create_dir_all(p)?;
    }
    let c = Connection::open(path)?;
    c.execute_batch(
        "PRAGMA journal_mode = WAL;
         CREATE TABLE IF NOT EXISTS cursorDiskKV (key TEXT PRIMARY KEY, value BLOB);",
    )?;
    Ok(c)
}

fn setup_empty_opencode_v2_wal(path: &Path) -> Result<Connection, Box<dyn std::error::Error>> {
    if let Some(p) = path.parent() {
        fs::create_dir_all(p)?;
    }
    let c = Connection::open(path)?;
    c.execute_batch(
        "PRAGMA journal_mode = WAL;
         CREATE TABLE IF NOT EXISTS project (id TEXT PRIMARY KEY, worktree TEXT NOT NULL);
         CREATE TABLE IF NOT EXISTS session_v2 (id TEXT PRIMARY KEY, project_id TEXT, directory TEXT NOT NULL, path TEXT, time_created INTEGER NOT NULL);
         CREATE TABLE IF NOT EXISTS session_message (id TEXT PRIMARY KEY, session_id TEXT NOT NULL, type TEXT NOT NULL, seq INTEGER NOT NULL, time_created INTEGER NOT NULL, data TEXT NOT NULL);
         CREATE TABLE IF NOT EXISTS session_part (message_id TEXT NOT NULL, session_id TEXT NOT NULL, ordinal INTEGER NOT NULL, type TEXT NOT NULL, call_id TEXT, time_created INTEGER NOT NULL, data TEXT NOT NULL, PRIMARY KEY(message_id, ordinal));",
    )?;
    Ok(c)
}

fn wal_write_footprint(db_path: &Path) -> (u64, u128, u64, u128) {
    let wal_path = db_path.with_extension("db-wal");
    let stat = |p: &Path| -> (u64, u128) {
        let Ok(m) = fs::symlink_metadata(p) else {
            return (0, 0);
        };
        let ns = m
            .modified()
            .ok()
            .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
            .map_or(0, |d| d.as_nanos());
        (m.len(), ns)
    };
    let (dl, dm) = stat(db_path);
    let (wl, wm) = stat(&wal_path);
    (dl, dm, wl, wm)
}

#[test]
fn mcp_stdio_cold_start_auto_discover_syncs_four_hosts_and_keeps_zero_hot_writes()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let base = fs::canonicalize(tmp.path())?;
    let fake_home = base.join("home");
    let rsvu_state = base.join("rsvu_state");
    let rt_dir = rsvu_state.join("rt");
    let rsvu_db = rsvu_state.join("rsvu.db");
    let repo_a = base.join("repo-alpha");
    let repo_b = base.join("repo-beta");
    let deleted_wt = base.join("repo-deleted");
    init_git(&repo_a)?;
    init_git(&repo_b)?;
    fs::create_dir_all(&deleted_wt)?;
    fs::create_dir_all(&rt_dir)?;

    let codex_dir = fake_home.join(".codex/sessions/2026/02/10");
    let claude_dir = fake_home.join(".claude/projects/-proj-a");
    let cursor_db = if cfg!(target_os = "macos") {
        fake_home.join("Library/Application Support/Cursor/User/globalStorage/state.vscdb")
    } else {
        fake_home.join(".config/Cursor/User/globalStorage/state.vscdb")
    };
    let oc_db = fake_home.join(".local/share/opencode/opencode.db");
    fs::create_dir_all(&codex_dir)?;
    fs::create_dir_all(&claude_dir)?;

    let encode = |p: &Path| {
        p.to_string_lossy()
            .trim_start_matches('/')
            .replace('/', "-")
    };
    let cur_cli_live = fake_home
        .join(".cursor/projects")
        .join(encode(&repo_a))
        .join("agent-transcripts/dddd1111-1111-1111-1111-111111111111");
    let cur_cli_dup = fake_home
        .join(".cursor/projects")
        .join(encode(&repo_a))
        .join("agent-transcripts/cur-wal-1");
    fs::create_dir_all(&cur_cli_live)?;
    fs::create_dir_all(&cur_cli_dup)?;

    let cur_conn = setup_empty_cursor_wal(&cursor_db)?;
    let oc_conn = setup_empty_opencode_v2_wal(&oc_db)?;

    // Fail-closed: before policy migration, --require-migrated-policy must refuse cold start.
    run_ok(&["init-db", "--db", &rsvu_db.to_string_lossy()])?;
    let mut blocked_child = Command::new(rsvu_bin())
        .args(["mcp-stdio", "--runtime-dir"])
        .arg(&rt_dir)
        .args(["--spawn-db"])
        .arg(&rsvu_db)
        .args([
            "--cwd",
            &repo_a.to_string_lossy(),
            "--host",
            "codex",
            "--session",
            "blocked-cold",
            "--require-migrated-policy",
            "--auto-discover-sources",
            "--home-dir",
            &fake_home.to_string_lossy(),
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    drop(blocked_child.stdin.take());
    let blocked_status = blocked_child.wait()?;
    assert!(!blocked_status.success());

    // Migrate empty legacy privacy policy to unlock auto-discovery daemon spawn.
    let leg_cfg = base.join("leg_cfg");
    let leg_idx = base.join("leg_idx");
    fs::create_dir_all(&leg_cfg)?;
    fs::create_dir_all(&leg_idx)?;
    fs::write(leg_cfg.join("config.toml"), "exclude_projects = []\n")?;
    run_ok(&[
        "migrate-legacy-policy",
        "--db",
        &rsvu_db.to_string_lossy(),
        "--legacy-config-dir",
        &leg_cfg.to_string_lossy(),
        "--legacy-index-dir",
        &leg_idx.to_string_lossy(),
    ])?;

    // Cold start single-instance daemon via mcp-stdio --spawn-db --auto-discover-sources.
    let mut mcp_a = spawn_mcp_client(&rt_dir, &rsvu_db, &repo_a, "codex", "s-alpha", &fake_home)?;
    let mut mcp_b = spawn_mcp_client(
        &rt_dir,
        &rsvu_db,
        &repo_b,
        "claude-code",
        "s-beta",
        &fake_home,
    )?;

    // Give macOS FSEvents stream a brief moment before creating incremental host payloads.
    thread::sleep(Duration::from_millis(200));

    // Delete `deleted_wt` before appending a log referencing it so deleted-worktree stays unindexed.
    fs::remove_dir_all(&deleted_wt)?;

    // 1. Codex live + deleted worktree JSONL
    fs::write(
        codex_dir.join("rollout-live.jsonl"),
        format!(
            "{}\n{}\n",
            json!({"type":"session_meta","payload":{"id":"cx-d-live","cwd":repo_a}}),
            json!({"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"Decided: dmn215codexlive"}]}})
        ),
    )?;
    fs::write(
        codex_dir.join("rollout-gone.jsonl"),
        format!(
            "{}\n{}\n",
            json!({"type":"session_meta","payload":{"id":"cx-d-gone","cwd":deleted_wt}}),
            json!({"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"Decided: dmn215deletedonly"}]}})
        ),
    )?;

    // 2. Claude Code JSONL
    {
        let mut f = OpenOptions::new()
            .create(true)
            .append(true)
            .open(claude_dir.join("cc-live.jsonl"))?;
        writeln!(
            f,
            "{}",
            json!({"type":"user","uuid":"cc-u1","sessionId":"cc-d-1","cwd":repo_a,"message":{"role":"user","content":"Decided: dmn215claudelive"}})
        )?;
        f.flush()?;
    }

    // 3. Cursor WAL SQLite + CLI JSONL (distinct live + overlapping `cur-wal-1`)
    cur_conn.execute(
        "INSERT INTO cursorDiskKV (key, value) VALUES (?1, ?2)",
        params![
            "composerData:cur-wal-1",
            json!({ "workspacePath": repo_a }).to_string()
        ],
    )?;
    cur_conn.execute(
        "INSERT INTO cursorDiskKV (key, value) VALUES (?1, ?2)",
        params![
            "bubbleId:cur-wal-1:b1",
            json!({ "type": 1, "text": "Decided: dmn215cursqllive", "createdAt": 1_765_500_000_000_i64 }).to_string()
        ],
    )?;
    fs::write(
        cur_cli_live.join("dddd1111-1111-1111-1111-111111111111.jsonl"),
        "{\"role\":\"user\",\"message\":{\"content\":[{\"type\":\"text\",\"text\":\"Decided: dmn215curjsonllive\"}]}}\n",
    )?;
    fs::write(
        cur_cli_dup.join("cur-wal-1.jsonl"),
        "{\"role\":\"user\",\"message\":{\"content\":[{\"type\":\"text\",\"text\":\"Decided: dmn215curdupignored\"}]}}\n",
    )?;

    // 4. OpenCode v2 WAL SQLite
    oc_conn.execute(
        "INSERT INTO project (id, worktree) VALUES ('p-a', ?1)",
        params![repo_a.to_string_lossy().as_ref()],
    )?;
    oc_conn.execute(
        "INSERT INTO session_v2 (id, project_id, directory, path, time_created) VALUES ('oc-wal-1', 'p-a', ?1, NULL, 1765600000000)",
        params![repo_a.to_string_lossy().as_ref()],
    )?;
    oc_conn.execute(
        "INSERT INTO session_message (id, session_id, type, seq, time_created, data) VALUES ('m-oc-1', 'oc-wal-1', 'user', 1, 1765600001000, '{\"text\":\"Decided: dmn215ocvtwolive\"}')",
        [],
    )?;

    let live_tokens = [
        "dmn215codexlive",
        "dmn215claudelive",
        "dmn215cursqllive",
        "dmn215curjsonllive",
        "dmn215ocvtwolive",
    ];
    let deadline = Instant::now() + Duration::from_secs(12);
    let mut seq_id = 10_i64;
    loop {
        let mut all_found = true;
        for tok in &live_tokens {
            seq_id += 1;
            if mcp_a.search_hits(seq_id, tok)?.is_empty() {
                all_found = false;
                break;
            }
        }
        if all_found {
            break;
        }
        if Instant::now() >= deadline {
            return Err("timed out waiting for four-host background incremental sync".into());
        }
        thread::sleep(Duration::from_millis(120));
    }

    // Verify deleted worktree isolation, cross-repo isolation, and Cursor session dedup.
    assert!(mcp_a.search_hits(101, "dmn215deletedonly")?.is_empty());
    assert!(mcp_a.search_hits(102, "dmn215curdupignored")?.is_empty());
    for tok in &live_tokens {
        seq_id += 1;
        assert!(
            mcp_b.search_hits(seq_id, tok)?.is_empty(),
            "cross-project leak for {tok}"
        );
    }
    let dup_cnt: i64 = Connection::open(&rsvu_db)?.query_row(
        "SELECT COUNT(*) FROM messages WHERE host = 'cursor' AND session_id = 'cur-wal-1'",
        [],
        |r| r.get(0),
    )?;
    assert_eq!(dup_cnt, 1);

    // Hot-query zero DB+WAL write verification across >2 external poll intervals.
    thread::sleep(Duration::from_millis(350));
    let before = wal_write_footprint(&rsvu_db);
    let sock = rsvu_ipc::RuntimePaths::resolve(Some(&rt_dir))?.socket_path;
    let mut ipc = IpcClient::connect(&sock, Duration::from_secs(3))?;
    for i in 0..20_u32 {
        let _ = ipc.call(IpcRequest::Search {
            ctx: RequestContext {
                cwd: repo_a.clone(),
                host: "codex".to_owned(),
                session_id: SessionId::parse(&format!("hot-{i}"))?,
            },
            query: "dmn215codexlive".to_owned(),
            limit: 5,
            include_global_rules: false,
            scope_mode: SearchScopeMode::CurrentProject,
        })?;
        thread::sleep(Duration::from_millis(30));
    }
    let after = wal_write_footprint(&rsvu_db);
    assert_eq!(
        before, after,
        "hot queries + idle external polling must write 0 bytes to DB+WAL"
    );

    // Verify cutover apply emits `--auto-discover-sources` into client MCP configs.
    let cdx_cfg_dir = base.join("cdx_client_cfg");
    let bak_dir = base.join("cdx_bak");
    let leg_data = base.join("leg_data");
    fs::create_dir_all(&cdx_cfg_dir)?;
    fs::create_dir_all(&leg_data)?;
    run_ok(&[
        "cutover",
        "backup",
        "--client",
        "codex",
        "--client-dir",
        &cdx_cfg_dir.to_string_lossy(),
        "--backup-dir",
        &bak_dir.to_string_lossy(),
    ])?;
    run_ok(&[
        "cutover",
        "apply",
        "--client",
        "codex",
        "--client-dir",
        &cdx_cfg_dir.to_string_lossy(),
        "--backup-dir",
        &bak_dir.to_string_lossy(),
        "--db",
        &rsvu_db.to_string_lossy(),
        "--runtime-dir",
        &rt_dir.to_string_lossy(),
        "--rsvu-bin",
        rsvu_bin(),
        "--legacy-config-dir",
        &leg_cfg.to_string_lossy(),
        "--legacy-data-dir",
        &leg_data.to_string_lossy(),
        "--legacy-index-dir",
        &leg_idx.to_string_lossy(),
    ])?;
    let toml_out = fs::read_to_string(cdx_cfg_dir.join("config.toml"))?;
    assert!(toml_out.contains("\"--auto-discover-sources\""));

    let _ = ipc.call(IpcRequest::DrainAndStop { timeout_ms: 1500 });
    drop(mcp_a.stdin);
    drop(mcp_b.stdin);
    let _ = mcp_a.child.wait();
    let _ = mcp_b.child.wait();
    Ok(())
}
