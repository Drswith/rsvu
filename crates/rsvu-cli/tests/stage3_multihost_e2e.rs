//! Stage 3 multi-host (`codex`, `cursor`, `claude-code`, `opencode`) end-to-end binary
//! and memory-profile (`baseline` vs `expanded`) integration tests (`DRS-207`).
#![forbid(unsafe_code)]

use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::{self, Receiver};
use std::time::{Duration, Instant};

use rusqlite::{Connection, params};
use serde_json::{Value, json};

struct MultiHostEnv {
    repo_a_main: PathBuf,
    repo_a_feat: PathBuf,
    repo_b_main: PathBuf,
    rsvu_db: PathBuf,
}

fn rsvu_bin() -> &'static str {
    env!("CARGO_BIN_EXE_rsvu")
}

fn run_git(dir: &Path, args: &[&str]) -> Result<(), Box<dyn std::error::Error>> {
    let out = Command::new("git").current_dir(dir).args(args).output()?;
    if !out.status.success() {
        return Err(format!("git {args:?} failed").into());
    }
    Ok(())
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

fn run_ok(args: &[&str]) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
    let out = Command::new(rsvu_bin()).args(args).output()?;
    if !out.status.success() {
        return Err(format!(
            "rsvu {args:?} failed: {}",
            String::from_utf8_lossy(&out.stderr)
        )
        .into());
    }
    Ok(out.stdout)
}

fn setup_four_host_db(base: &Path) -> Result<MultiHostEnv, Box<dyn std::error::Error>> {
    let repo_a_main = base.join("repo_a_main");
    let repo_a_feat = base.join("repo_a_feat");
    let repo_b_main = base.join("repo_b_main");
    fs::create_dir_all(repo_a_main.join(".ssh"))?;
    fs::create_dir_all(&repo_b_main)?;
    for repo in [&repo_a_main, &repo_b_main] {
        run_git(repo, &["init"])?;
        run_git(repo, &["config", "user.email", "t@rsvu.local"])?;
        run_git(repo, &["config", "user.name", "Test"])?;
        fs::write(repo.join("README.md"), "seed\n")?;
        run_git(repo, &["add", "README.md"])?;
        run_git(repo, &["commit", "-m", "init"])?;
    }
    let feat_s = repo_a_feat.to_string_lossy().into_owned();
    run_git(&repo_a_main, &["worktree", "add", "-b", "feat", &feat_s])?;

    let db = base.join("rsvu.db");
    let (db_s, a_s, b_s) = (
        db.to_string_lossy(),
        repo_a_main.to_string_lossy(),
        repo_b_main.to_string_lossy(),
    );

    let codex_jsonl = base.join("codex.jsonl");
    write_jsonl(
        &codex_jsonl,
        &[
            json!({"timestamp":"2026-04-02T10:00:00Z","type":"session_meta","payload":{"id":"cdx-s1","cwd":repo_a_main}}),
            json!({"timestamp":"2026-04-02T10:00:05Z","type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"canonical rule `cache_token_stage3` always use WAL pool"}]}}),
        ],
    )?;
    run_ok(&[
        "ingest-codex",
        "--db",
        &db_s,
        "--file",
        &codex_jsonl.to_string_lossy(),
        "--cwd",
        &a_s,
        "--source-id",
        "src-codex",
    ])?;

    let claude_jsonl = base.join("claude.jsonl");
    write_jsonl(
        &claude_jsonl,
        &[
            json!({"type":"user","sessionId":"cl-s1","uuid":"cm1","cwd":repo_b_main,"timestamp":"2026-04-02T10:01:00Z","message":{"role":"user","content":"canonical rule repobonlyrule99 always use in repo_b"}}),
        ],
    )?;
    run_ok(&[
        "ingest-claude",
        "--db",
        &db_s,
        "--jsonl",
        &claude_jsonl.to_string_lossy(),
        "--cwd",
        &b_s,
        "--source-id",
        "src-claude",
    ])?;

    let cursor_db = base.join("cursor.vscdb");
    {
        let c = Connection::open(&cursor_db)?;
        c.execute_batch("PRAGMA journal_mode = WAL; CREATE TABLE cursorDiskKV (key TEXT PRIMARY KEY, value BLOB);")?;
        c.execute(
            "INSERT INTO cursorDiskKV (key, value) VALUES (?1, ?2), (?3, ?4)",
            params![
                "composerData:cur-feat",
                json!({"composerId":"cur-feat","workspacePath":repo_a_feat,"createdAt":1_775_300_000_i64}).to_string(),
                "bubbleId:cur-feat:b1",
                json!({"bubbleId":"b1","type":1,"text":"cursorfeatnote8811 stay isolated in feat worktree","createdAt":1_775_300_010_i64}).to_string(),
            ],
        )?;
    }
    run_ok(&[
        "ingest-cursor",
        "--db",
        &db_s,
        "--cursor-db",
        &cursor_db.to_string_lossy(),
        "--source-id",
        "src-cursor",
    ])?;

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
            "INSERT INTO project (id, worktree) VALUES ('p1', ?1)",
            params![a_s.as_ref()],
        )?;
        c.execute("INSERT INTO session (id, project_id, directory, time_created) VALUES ('oc-s1', 'p1', ?1, 1775300100)", params![a_s.as_ref()])?;
        c.execute("INSERT INTO message (id, session_id, time_created, data) VALUES ('om1', 'oc-s1', 1775300110, ?1)", params![json!({"role":"user","path":{"cwd":repo_a_main}}).to_string()])?;
        c.execute("INSERT INTO part (id, message_id, session_id, time_created, data) VALUES ('op1', 'om1', 'oc-s1', 1775300120, ?1)", params![json!({"type":"text","text":"canonical rule opencodewal7722 always use"}).to_string()])?;
    }
    run_ok(&[
        "ingest-opencode",
        "--db",
        &db_s,
        "--opencode-db",
        &oc_db.to_string_lossy(),
        "--source-id",
        "src-opencode",
    ])?;

    Ok(MultiHostEnv {
        repo_a_main,
        repo_a_feat,
        repo_b_main,
        rsvu_db: db,
    })
}

struct McpClient {
    child: Child,
    rx: Receiver<Value>,
}

impl McpClient {
    fn spawn(
        rt: &Path,
        host: &str,
        cwd: &Path,
        session: &str,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let mut child = Command::new(rsvu_bin())
            .args([
                "mcp-stdio",
                "--runtime-dir",
                &rt.to_string_lossy(),
                "--host",
                host,
                "--cwd",
                &cwd.to_string_lossy(),
                "--session",
                session,
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()?;
        let stdout = child.stdout.take().ok_or("mcp stdout")?;
        let (tx, rx) = mpsc::channel();
        std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines().map_while(Result::ok) {
                if let Ok(v) = serde_json::from_str::<Value>(&line) {
                    let _ = tx.send(v);
                }
            }
        });
        Ok(Self { child, rx })
    }

    fn send(&mut self, msg: &Value) -> Result<(), Box<dyn std::error::Error>> {
        let stdin = self.child.stdin.as_mut().ok_or("mcp stdin")?;
        writeln!(stdin, "{}", serde_json::to_string(msg)?)?;
        stdin.flush()?;
        Ok(())
    }

    fn recv_id(&self, id: u64) -> Result<Value, Box<dyn std::error::Error>> {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let v = self
                .rx
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))?;
            if v.get("id").and_then(Value::as_u64) == Some(id) {
                return Ok(v);
            }
        }
    }

    fn call_tool(
        &mut self,
        id: u64,
        name: &str,
        args: Value,
    ) -> Result<Value, Box<dyn std::error::Error>> {
        self.send(&json!({"jsonrpc":"2.0","id":id,"method":"tools/call","params":{"name":name,"arguments":args}}))?;
        self.recv_id(id)
    }

    fn close_and_reap(mut self) -> Result<(), Box<dyn std::error::Error>> {
        drop(self.child.stdin.take());
        let st = self.child.wait()?;
        if !st.success() {
            return Err(format!("mcp-stdio exited with {st:?}").into());
        }
        Ok(())
    }
}

#[test]
fn self_check_verifies_baseline_and_expanded_profiles_with_nomem_guard()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let base_db = tmp.path().join("base.db");
    let exp_db = tmp.path().join("exp.db");

    for (db, profile, w_kib, r_cnt, hard_mib) in [
        (&base_db, "baseline", -8192_i64, 2_u64, 32_u64),
        (&exp_db, "expanded", -16384_i64, 3_u64, 44_u64),
    ] {
        let raw = run_ok(&[
            "self-check",
            "--db",
            &db.to_string_lossy(),
            "--memory-profile",
            profile,
            "--verify-nomem-guard",
        ])?;
        let v: Value = serde_json::from_slice(&raw)?;
        assert_eq!(v["memory_profile"], json!(profile));
        assert_eq!(v["real_nomem_guard_verified"], json!(true));
        assert_eq!(v["storage"]["writer_cache_size_pragma"], json!(w_kib));
        assert_eq!(v["storage"]["reader_cache_size_pragma"], json!(-4096));
        assert_eq!(v["storage"]["verified_reader_count"], json!(r_cnt));
        assert_eq!(
            v["storage"]["heap"]["hard_limit_bytes"],
            json!(hard_mib * 1024 * 1024)
        );
    }

    let bad = Command::new(rsvu_bin())
        .args([
            "self-check",
            "--db",
            &exp_db.to_string_lossy(),
            "--memory-profile",
            "bogus",
        ])
        .output()?;
    assert!(!bad.status.success());
    Ok(())
}

#[test]
fn four_hosts_mcp_hooks_cancel_and_clean_reap_end_to_end() -> Result<(), Box<dyn std::error::Error>>
{
    let tmp = tempfile::tempdir()?;
    let env = setup_four_host_db(tmp.path())?;
    let rt = tmp.path().join("rt");
    fs::create_dir_all(&rt)?;

    let mut daemon = Command::new(rsvu_bin())
        .args([
            "daemon",
            "--runtime-dir",
            &rt.to_string_lossy(),
            "--db",
            &env.rsvu_db.to_string_lossy(),
            "--memory-profile",
            "expanded",
            "--test-slow-query-steps",
            "150000000",
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()?;
    let sock = rt.join("rsvu.sock");
    let start = Instant::now();
    while !sock.exists() && start.elapsed() < Duration::from_secs(10) {
        std::thread::sleep(Duration::from_millis(25));
    }
    assert!(sock.exists(), "daemon socket failed to appear");

    let run = (|| -> Result<(), Box<dyn std::error::Error>> {
        let mut codex = McpClient::spawn(&rt, "codex", &env.repo_a_main, "s-cdx")?;
        let mut cursor = McpClient::spawn(&rt, "cursor", &env.repo_a_feat, "s-cur")?;
        let mut claude = McpClient::spawn(&rt, "claude-code", &env.repo_a_main, "s-cl")?;
        let mut opencode = McpClient::spawn(&rt, "opencode", &env.repo_b_main, "s-oc")?;

        for client in [&mut codex, &mut cursor, &mut claude, &mut opencode] {
            client.send(&json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2024-11-05"}}))?;
            assert!(client.recv_id(1)?["result"]["serverInfo"]["name"].is_string());
            client.send(&json!({"jsonrpc":"2.0","method":"notifications/initialized"}))?;
            client.send(&json!({"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}))?;
            assert_eq!(
                client.recv_id(2)?["result"]["tools"]
                    .as_array()
                    .map(Vec::len),
                Some(4)
            );
        }

        let ctx_cl = claude.call_tool(
            3,
            "rsvu_project_context",
            json!({"prompt":"cache_token_stage3","max_items":5}),
        )?;
        let ctx_str = serde_json::to_string(&ctx_cl["result"]["structuredContent"])?;
        assert!(ctx_str.contains("cache_token_stage3"));
        assert!(!ctx_str.contains("repobonlyrule99"));

        let s_cdx = codex.call_tool(
            3,
            "rsvu_search",
            json!({"query":"opencodewal7722","limit":5}),
        )?;
        let hits = s_cdx["result"]["structuredContent"]["hits"]
            .as_array()
            .ok_or("hits")?;
        assert!(!hits.is_empty());
        let ev = &hits[0]["evidence"][0];
        assert_eq!(ev["host"], json!("opencode"));
        let ev_res = codex.call_tool(
            4,
            "rsvu_read_evidence",
            json!({
                "host": ev["host"],
                "source_id": ev["source_id"],
                "session_id": ev["session_id"],
                "evidence_offset": ev["evidence_offset"],
            }),
        )?;
        assert_eq!(ev_res["result"]["isError"], json!(false));

        let s_cur = cursor.call_tool(
            3,
            "rsvu_search",
            json!({"query":"cursorfeatnote8811","limit":5}),
        )?;
        assert_eq!(
            s_cur["result"]["structuredContent"]["hits"]
                .as_array()
                .map(Vec::len),
            Some(1)
        );
        let s_oc = opencode.call_tool(
            3,
            "rsvu_search",
            json!({"query":"repobonlyrule99","limit":5}),
        )?;
        assert_eq!(
            s_oc["result"]["structuredContent"]["hits"]
                .as_array()
                .map(Vec::len),
            Some(1)
        );

        codex.send(&json!({"jsonrpc":"2.0","id":99,"method":"tools/call","params":{"name":"rsvu_search","arguments":{"query":"__rsvu_test_slow_query__"}}}))?;
        std::thread::sleep(Duration::from_millis(60));
        codex.send(
            &json!({"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":99}}),
        )?;
        codex.send(&json!({"jsonrpc":"2.0","id":100,"method":"ping"}))?;
        let ping_resp = codex.recv_id(100)?;
        assert_eq!(ping_resp["id"], json!(100));
        assert!(codex.rx.recv_timeout(Duration::from_millis(200)).is_err());
        assert_eq!(
            claude.call_tool(
                4,
                "rsvu_search",
                json!({"query":"opencodewal7722","limit":5})
            )?["result"]["isError"],
            json!(false)
        );

        verify_four_hooks(&rt, &env)?;
        for client in [codex, cursor, claude, opencode] {
            client.close_and_reap()?;
        }
        Ok(())
    })();

    let _ = daemon.kill();
    let _ = daemon.wait();
    run
}

fn verify_four_hooks(rt: &Path, env: &MultiHostEnv) -> Result<(), Box<dyn std::error::Error>> {
    let rt_s = rt.to_string_lossy();
    let hp = Command::new(rsvu_bin())
        .args([
            "hook-prompt",
            "--runtime-dir",
            &rt_s,
            "--cwd",
            &env.repo_a_main.to_string_lossy(),
            "--host",
            "codex",
            "--session",
            "hk-cdx",
            "--prompt",
            "cache_token_stage3",
            "--timeout-ms",
            "1500",
        ])
        .output()?;
    assert!(hp.status.success());
    let hp_out = String::from_utf8_lossy(&hp.stdout);
    assert!(
        hp_out.contains("cache_token_stage3"),
        "hook-prompt stdout={hp_out:?} stderr={:?}",
        String::from_utf8_lossy(&hp.stderr)
    );

    for (subcmd, payload) in [
        (
            "hook-cursor",
            json!({"hook_event_name":"beforeSubmitPrompt","workspace_roots":[env.repo_a_main],"conversation_id":"hk-cur","prompt":"cache_token_stage3"}),
        ),
        (
            "hook-claude",
            json!({"hook_event_name":"UserPromptSubmit","cwd":env.repo_a_main,"session_id":"hk-cl","prompt":"cache_token_stage3"}),
        ),
        (
            "hook-opencode",
            json!({"hook_event_name":"prompt","cwd":env.repo_a_main,"session_id":"hk-oc","prompt":"cache_token_stage3"}),
        ),
    ] {
        let mut child = Command::new(rsvu_bin())
            .args([subcmd, "--runtime-dir", &rt_s, "--timeout-ms", "1500"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()?;
        child
            .stdin
            .as_mut()
            .ok_or("stdin")?
            .write_all(payload.to_string().as_bytes())?;
        let out = child.wait_with_output()?;
        assert!(out.status.success(), "{subcmd} failed");
        let txt = String::from_utf8_lossy(&out.stdout);
        assert!(
            txt.contains("cache_token_stage3"),
            "{subcmd} stdout={txt:?}"
        );
    }
    Ok(())
}
