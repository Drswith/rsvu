//! Regression tests for `DRS-215` Codex review findings & `-shm` self-trigger guard.

use std::fs;
use std::io::Write;
use std::path::Path;
use std::process::Command;
use std::thread;
use std::time::{Duration, Instant};

use rsvu_core::{SourceId, resolve_scope};
use rsvu_daemon::{DaemonConfig, DaemonServer, ExternalSqliteWatchConfig, WatchSourceConfig};
use rsvu_experience::{IngestExtractMode, WindowBudget, ingest_codex_file_and_extract};
use rsvu_ingest::{ExclusionPolicy, IngestOptions, Redactor};
use rsvu_ipc::{IpcClient, IpcRequest, RuntimePaths};
use rsvu_storage::{MemoryBudget, StoragePool};
use rusqlite::{Connection, params};

fn init_git(dir: &Path) -> Result<(), Box<dyn std::error::Error>> {
    fs::create_dir_all(dir)?;
    for args in [
        vec!["init"],
        vec!["config", "user.email", "test@example.com"],
        vec!["config", "user.name", "Test"],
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

#[test]
fn legacy_daemon_source_id_migrates_in_place_without_duplicate_messages()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let base = fs::canonicalize(tmp.path())?;
    let rt_dir = base.join("rt");
    fs::create_dir_all(&rt_dir)?;
    let paths = RuntimePaths::resolve(Some(&rt_dir))?;

    let repo = base.join("repo");
    init_git(&repo)?;
    let watch_root = base.join("codex-sessions");
    let jsonl = watch_root.join("2026/02/10/rollout-legacy.jsonl");
    fs::create_dir_all(jsonl.parent().ok_or("missing parent")?)?;
    {
        let mut f = fs::File::create(&jsonl)?;
        writeln!(
            f,
            "{}",
            serde_json::json!({
                "timestamp": "2026-12-16T01:00:00Z",
                "type": "session_meta",
                "payload": { "session_id": "leg-sess-1", "cwd": repo.to_string_lossy() }
            })
        )?;
        writeln!(
            f,
            "{}",
            serde_json::json!({
                "timestamp": "2026-12-16T01:00:01Z",
                "role": "user",
                "id": "m-leg-1",
                "content": "Decided: drs215legacysourcetok preserve legacy progress"
            })
        )?;
    }

    let db_path = base.join("rsvu.db");
    let pool = StoragePool::open(&db_path, MemoryBudget::default())?;
    let scope = resolve_scope(&repo)?;
    let legacy_sid = SourceId::parse("2026/02/10/rollout-legacy.jsonl")?;
    ingest_codex_file_and_extract(
        &pool,
        &jsonl,
        &legacy_sid,
        &scope,
        &ExclusionPolicy::with_standard_defaults(),
        &Redactor::new_default()?,
        1_765_000_000,
        &IngestOptions {
            default_workdir: Some(repo.clone()),
            ..IngestOptions::default()
        },
        IngestExtractMode::OnlineAppend,
        WindowBudget::default(),
    )?;
    drop(pool);

    let mut cfg = DaemonConfig::with_defaults(paths.clone(), db_path);
    cfg.reconcile_interval_secs = 0;
    cfg.watch_sources.push(WatchSourceConfig {
        root_dir: watch_root,
        host: "codex".to_owned(),
        default_workdir: Some(repo),
        path_prefix_remap: None,
    });
    let mut server = DaemonServer::bind_and_start(cfg)?;
    let ctrl = server.controller();
    let srv = thread::spawn(move || server.run());

    let deadline = Instant::now() + Duration::from_secs(6);
    let mut migrated = false;
    while Instant::now() < deadline {
        migrated = ctrl.pool().with_reader(|r| {
            let new_cnt: i64 = r
                .query_row(
                    "SELECT COUNT(*) FROM messages WHERE host = 'codex' AND source_id LIKE 'codex-dir-%'",
                    [],
                    |row| row.get(0),
                )
                .map_err(|e| rsvu_core::RsvuError::SelfCheckFailed(e.to_string()))?;
            let old_cnt: i64 = r
                .query_row(
                    "SELECT COUNT(*) FROM messages WHERE host = 'codex' AND source_id = '2026/02/10/rollout-legacy.jsonl'",
                    [],
                    |row| row.get(0),
                )
                .map_err(|e| rsvu_core::RsvuError::SelfCheckFailed(e.to_string()))?;
            Ok(new_cnt == 1 && old_cnt == 0)
        })?;
        if migrated {
            break;
        }
        thread::sleep(Duration::from_millis(30));
    }
    assert!(
        migrated,
        "legacy daemon source_id must migrate to codex-dir-* without duplicate rows"
    );

    let total_msgs: i64 = ctrl.pool().with_reader(|r| {
        r.query_row("SELECT COUNT(*) FROM messages", [], |row| row.get(0))
            .map_err(|e| rsvu_core::RsvuError::SelfCheckFailed(e.to_string()))
    })?;
    assert_eq!(total_msgs, 1);

    let mut client = IpcClient::connect(&paths.socket_path, Duration::from_secs(3))?;
    let _ = client.call(IpcRequest::DrainAndStop { timeout_ms: 1000 })?;
    srv.join().map_err(|_| "server join")??;
    Ok(())
}

#[test]
fn explicit_sqlite_source_created_after_startup_is_retained_and_synced_without_shm_loop()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let base = fs::canonicalize(tmp.path())?;
    let rt_dir = base.join("rt");
    fs::create_dir_all(&rt_dir)?;
    let paths = RuntimePaths::resolve(Some(&rt_dir))?;

    let repo = base.join("repo");
    init_git(&repo)?;
    let delayed_cur_db = base.join("cursor/globalStorage/state.vscdb");
    let db_path = base.join("rsvu.db");

    let mut cfg = DaemonConfig::with_defaults(paths.clone(), db_path);
    cfg.reconcile_interval_secs = 0;
    cfg.external_poll_interval_ms = 120;
    cfg.external_sqlite_sources.push(ExternalSqliteWatchConfig {
        db_path: delayed_cur_db.clone(),
        host: "cursor".to_owned(),
        default_workdir: None,
        path_prefix_remap: None,
    });
    let mut server = DaemonServer::bind_and_start(cfg)?;
    let ctrl = server.controller();
    let srv = thread::spawn(move || server.run());

    // Create and populate the explicit external DB *after* daemon startup.
    thread::sleep(Duration::from_millis(180));
    fs::create_dir_all(delayed_cur_db.parent().ok_or("missing parent")?)?;
    {
        let conn = Connection::open(&delayed_cur_db)?;
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             CREATE TABLE cursorDiskKV (key TEXT PRIMARY KEY, value BLOB);",
        )?;
        conn.execute(
            "INSERT INTO cursorDiskKV (key, value) VALUES (?1, ?2)",
            params![
                "composerData:late-1",
                serde_json::json!({ "workspacePath": repo }).to_string()
            ],
        )?;
        conn.execute(
            "INSERT INTO cursorDiskKV (key, value) VALUES (?1, ?2)",
            params![
                "bubbleId:late-1:b1",
                serde_json::json!({
                    "type": 1,
                    "text": "Decided: drs215delayedcursortok synced cleanly",
                    "createdAt": 1_765_700_000_000_i64
                })
                .to_string()
            ],
        )?;
    }

    let deadline = Instant::now() + Duration::from_secs(6);
    let mut msg_cnt = 0_i64;
    while Instant::now() < deadline {
        msg_cnt = ctrl.pool().with_reader(|r| {
            r.query_row(
                "SELECT COUNT(*) FROM messages WHERE host = 'cursor' AND session_id = 'late-1'",
                [],
                |row| row.get(0),
            )
            .map_err(|e| rsvu_core::RsvuError::SelfCheckFailed(e.to_string()))
        })?;
        if msg_cnt == 1 {
            break;
        }
        thread::sleep(Duration::from_millis(40));
    }
    assert_eq!(
        msg_cnt, 1,
        "explicit SQLite DB created after startup must be picked up"
    );

    // Touch `-shm` and wait across >3 external poll intervals; verify sync_gen stays steady (no self-trigger loop).
    let gen_before: i64 = ctrl.pool().with_reader(|r| {
        r.query_row("SELECT MAX(sync_gen) FROM external_pk_state", [], |row| {
            row.get(0)
        })
        .map_err(|e| rsvu_core::RsvuError::SelfCheckFailed(e.to_string()))
    })?;
    let shm_path = base.join("cursor/globalStorage/state.vscdb-shm");
    if shm_path.exists() {
        let f = fs::OpenOptions::new().write(true).open(&shm_path)?;
        drop(f);
    }
    thread::sleep(Duration::from_millis(450));
    let gen_after: i64 = ctrl.pool().with_reader(|r| {
        r.query_row("SELECT MAX(sync_gen) FROM external_pk_state", [], |row| {
            row.get(0)
        })
        .map_err(|e| rsvu_core::RsvuError::SelfCheckFailed(e.to_string()))
    })?;
    assert_eq!(
        gen_before, gen_after,
        "-shm touch and idle polls must not re-sync unchanged external DB"
    );

    let mut client = IpcClient::connect(&paths.socket_path, Duration::from_secs(3))?;
    let _ = client.call(IpcRequest::DrainAndStop { timeout_ms: 1000 })?;
    srv.join().map_err(|_| "server join")??;
    Ok(())
}

#[test]
fn pending_explicit_sqlite_at_standard_location_beats_auto_discover_fallback_scope()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let base = fs::canonicalize(tmp.path())?;
    let rt_dir = base.join("rt");
    let fake_home = base.join("home");
    fs::create_dir_all(&rt_dir)?;
    fs::create_dir_all(&fake_home)?;
    let paths = RuntimePaths::resolve(Some(&rt_dir))?;

    let repo = base.join("repo");
    init_git(&repo)?;
    let std_cur_db = if cfg!(target_os = "macos") {
        fake_home.join("Library/Application Support/Cursor/User/globalStorage/state.vscdb")
    } else {
        fake_home.join(".config/Cursor/User/globalStorage/state.vscdb")
    };
    let db_path = base.join("rsvu.db");

    let mut cfg = DaemonConfig::with_defaults(paths.clone(), db_path);
    cfg.reconcile_interval_secs = 0;
    cfg.external_poll_interval_ms = 120;
    cfg.auto_discover_sources = true;
    cfg.auto_discover_home = Some(fake_home);
    cfg.external_sqlite_sources.push(ExternalSqliteWatchConfig {
        db_path: std_cur_db.clone(),
        host: "cursor".to_owned(),
        default_workdir: Some(repo),
        path_prefix_remap: None,
    });
    let mut server = DaemonServer::bind_and_start(cfg)?;
    let ctrl = server.controller();
    let srv = thread::spawn(move || server.run());

    // Create DB at standard home path AFTER startup with NO workspacePath so only explicit `default_workdir` resolves it.
    thread::sleep(Duration::from_millis(180));
    fs::create_dir_all(std_cur_db.parent().ok_or("missing parent")?)?;
    {
        let conn = Connection::open(&std_cur_db)?;
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             CREATE TABLE cursorDiskKV (key TEXT PRIMARY KEY, value BLOB);",
        )?;
        conn.execute(
            "INSERT INTO cursorDiskKV (key, value) VALUES (?1, ?2)",
            params![
                "bubbleId:std-late-1:b1",
                serde_json::json!({
                    "type": 1,
                    "text": "Decided: drs215explicitbeatsauto explicit default_workdir",
                    "createdAt": 1_765_800_000_000_i64
                })
                .to_string()
            ],
        )?;
    }

    let deadline = Instant::now() + Duration::from_secs(6);
    let mut msg_cnt = 0_i64;
    while Instant::now() < deadline {
        msg_cnt = ctrl.pool().with_reader(|r| {
            r.query_row(
                "SELECT COUNT(*) FROM messages WHERE host = 'cursor' AND session_id = 'std-late-1'",
                [],
                |row| row.get(0),
            )
            .map_err(|e| rsvu_core::RsvuError::SelfCheckFailed(e.to_string()))
        })?;
        if msg_cnt == 1 {
            break;
        }
        thread::sleep(Duration::from_millis(40));
    }
    assert_eq!(
        msg_cnt, 1,
        "pending explicit config must beat auto-discovery fallback"
    );

    let mut client = IpcClient::connect(&paths.socket_path, Duration::from_secs(3))?;
    let _ = client.call(IpcRequest::DrainAndStop { timeout_ms: 1000 })?;
    srv.join().map_err(|_| "server join")??;
    Ok(())
}
