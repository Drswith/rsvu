//! PR #13 Round 1 P0/P1 regression tests for Cursor extraction, search isolation, and evidence budget (`DRS-205`).
#![forbid(unsafe_code)]

use std::fs;
use std::path::Path;

use rusqlite::{Connection, params};
use serde_json::json;

use rsvu_core::{ByteOffset, MessageId, RsvuError, SessionId, SourceId, TurnSeq, resolve_scope};
use rsvu_experience::{
    EvidenceReadRequest, IngestExtractMode, ScopedSearchRequest, WindowBudget,
    ingest_cursor_sqlite_and_extract, read_evidence_with_conn, search_project_with_conn,
};
use rsvu_ingest::{
    CURSOR_HOST, CursorIngestOptions, ExclusionPolicy, Redactor, fts5_code_zh_callback,
};
use rsvu_storage::{
    CustomTokenizer, MemoryBudget, StagedAction, StagedMessage, StoragePool, TokenizerKind,
    open_readonly_query_connection_with_tokenizer, upsert_external_records_on_conn,
};

fn init_git(dir: &Path) -> Result<(), Box<dyn std::error::Error>> {
    fs::create_dir_all(dir)?;
    for args in [
        &["init"][..],
        &["config", "user.email", "t@rsvu.local"][..],
        &["config", "user.name", "T"][..],
    ] {
        std::process::Command::new("git")
            .current_dir(dir)
            .args(args)
            .output()?;
    }
    fs::write(dir.join("README.md"), "seed\n")?;
    std::process::Command::new("git")
        .current_dir(dir)
        .args(["add", "README.md"])
        .output()?;
    std::process::Command::new("git")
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

#[test]
fn action_lookup_never_leaks_cross_worktree_message_sharing_session_and_turn()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let wt_a = tmp.path().join("repo_a");
    let wt_b = tmp.path().join("repo_b");
    init_git(&wt_a)?;
    std::process::Command::new("git")
        .current_dir(&wt_a)
        .args(["worktree", "add", "-b", "wt-b", &wt_b.to_string_lossy()])
        .output()?;

    let sc_a = resolve_scope(&wt_a)?;
    let sc_b = resolve_scope(&wt_b)?;
    let db_path = tmp.path().join("leak_p01.db");
    let pool = open_pool(&db_path)?;
    let sid = SourceId::parse("shared-src")?;
    let shared_sess = SessionId::parse("shared-sess-id")?;

    pool.with_writer(|w| {
        let msg_b = StagedMessage {
            session_id: shared_sess.clone(),
            message_id: MessageId::parse("m-b-private")?,
            repo_id: sc_b.repo_id.clone(),
            worktree_id: sc_b.worktree_id.clone(),
            subpath: None,
            turn_seq: TurnSeq::new(0),
            role: "user".to_owned(),
            created_at: 1_765_500_000,
            byte_offset: ByteOffset::new(100),
            byte_len: 42,
            content_hash: "hb".to_owned(),
            redacted_content: "secret_worktree_b_only_canary".to_owned(),
            summary: "secret_worktree_b_only_canary".to_owned(),
        };
        let act_a = StagedAction {
            session_id: shared_sess.clone(),
            action_id: "act-a".to_owned(),
            repo_id: sc_a.repo_id.clone(),
            worktree_id: sc_a.worktree_id.clone(),
            turn_seq: TurnSeq::new(0),
            action_kind: "edit".to_owned(),
            rel_path: Some("src/target_only_a.rs".to_owned()),
            command_name: None,
            exit_code: None,
            reverted: false,
            evidence_offset: ByteOffset::new(200),
            created_at: 1_765_500_000,
        };
        upsert_external_records_on_conn(w, "cursor", &sid, &[msg_b], &[act_a])?;
        Ok(())
    })?;

    let ro = open_readonly_query_connection_with_tokenizer(
        &db_path,
        4096,
        500,
        Some(CustomTokenizer {
            name: "rsvu_code_zh",
            callback: fts5_code_zh_callback,
        }),
    )?;
    let res = search_project_with_conn(
        &ro,
        &ScopedSearchRequest {
            cwd: wt_a,
            host: "cursor".to_owned(),
            session_id: SessionId::parse("caller-a")?,
            query: "src/target_only_a.rs".to_owned(),
            limit: 5,
            include_global_rules: false,
        },
    )?;
    let serialized = serde_json::to_string(&res)?;
    assert!(!serialized.contains("secret_worktree_b_only_canary"));
    Ok(())
}

#[test]
fn composer_workspace_move_null_payload_and_stale_action_cleanup_reconcile_cleanly()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let repo_a = tmp.path().join("repo_a");
    let repo_b = tmp.path().join("repo_b");
    let ssh_dir = repo_a.join(".ssh");
    init_git(&repo_a)?;
    init_git(&repo_b)?;
    fs::create_dir_all(&ssh_dir)?;

    let ext_db = tmp.path().join("state.vscdb");
    let ext = Connection::open(&ext_db)?;
    ext.execute_batch(
        "PRAGMA journal_mode = WAL;
         CREATE TABLE cursorDiskKV (key TEXT PRIMARY KEY, value BLOB);",
    )?;
    ext.execute(
        "INSERT INTO cursorDiskKV (key, value) VALUES (?1, ?2)",
        params![
            "composerData:comp-move",
            json!({ "workspacePath": repo_a }).to_string()
        ],
    )?;
    ext.execute(
        "INSERT INTO cursorDiskKV (key, value) VALUES (?1, ?2)",
        params![
            "bubbleId:comp-move:b-1",
            json!({
                "type": 1,
                "text": "拍板确认：moverule_alpha_token 编辑 src/keep.rs",
                "createdAt": 1_765_500_010_000_i64,
                "toolResults": [
                    { "toolCallId": "act-keep", "name": "edit_file", "params": { "target_file": "src/keep.rs" } },
                    { "toolCallId": "act-drop", "name": "edit_file", "params": { "target_file": "src/drop_me.rs" } }
                ]
            })
            .to_string()
        ],
    )?;
    ext.execute(
        "INSERT INTO cursorDiskKV (key, value) VALUES (?1, ?2)",
        params![
            "bubbleId:comp-move:b-null",
            json!({
                "type": 1,
                "text": "null_purge_canary_token 待设为 NULL",
                "createdAt": 1_765_500_020_000_i64
            })
            .to_string()
        ],
    )?;

    let local_db = tmp.path().join("local.db");
    let pool = open_pool(&local_db)?;
    let sid = SourceId::parse("move-src")?;
    let excl = ExclusionPolicy::with_standard_defaults();
    let red = Redactor::new_default()?;
    let opts = CursorIngestOptions::default();

    let r1 = ingest_cursor_sqlite_and_extract(
        &pool,
        &ext_db,
        &sid,
        &excl,
        &red,
        1_765_500_100,
        &opts,
        IngestExtractMode::OnlineAppend,
        WindowBudget::default(),
    )?;
    assert_eq!(r1.messages_upserted, 2);
    assert_eq!(r1.actions_upserted, 2);

    // Move composerData from repo_a -> repo_b, prune act-drop from b-1, set b-null to SQL NULL.
    ext.execute(
        "UPDATE cursorDiskKV SET value = ?2 WHERE key = ?1",
        params![
            "composerData:comp-move",
            json!({ "workspacePath": repo_b }).to_string()
        ],
    )?;
    ext.execute(
        "UPDATE cursorDiskKV SET value = ?2 WHERE key = ?1",
        params![
            "bubbleId:comp-move:b-1",
            json!({
                "type": 1,
                "text": "拍板确认：moverule_alpha_token 编辑 src/keep.rs",
                "createdAt": 1_765_500_010_000_i64,
                "toolResults": [
                    { "toolCallId": "act-keep", "name": "edit_file", "params": { "target_file": "src/keep.rs" } }
                ]
            })
            .to_string()
        ],
    )?;
    ext.execute(
        "UPDATE cursorDiskKV SET value = NULL WHERE key = ?1",
        params!["bubbleId:comp-move:b-null"],
    )?;

    let r2 = ingest_cursor_sqlite_and_extract(
        &pool,
        &ext_db,
        &sid,
        &excl,
        &red,
        1_765_500_200,
        &opts,
        IngestExtractMode::OnlineAppend,
        WindowBudget::default(),
    )?;
    assert!(r2.messages_deleted >= 1);

    let ro = open_readonly_query_connection_with_tokenizer(
        &local_db,
        4096,
        500,
        Some(CustomTokenizer {
            name: "rsvu_code_zh",
            callback: fts5_code_zh_callback,
        }),
    )?;
    let in_a = search_project_with_conn(
        &ro,
        &ScopedSearchRequest {
            cwd: repo_a.clone(),
            host: CURSOR_HOST.to_owned(),
            session_id: SessionId::parse("qa")?,
            query: "moverule_alpha_token".to_owned(),
            limit: 5,
            include_global_rules: false,
        },
    )?;
    assert!(in_a.hits.is_empty(), "moved rule must vanish from repo_a");

    let in_b = search_project_with_conn(
        &ro,
        &ScopedSearchRequest {
            cwd: repo_b.clone(),
            host: CURSOR_HOST.to_owned(),
            session_id: SessionId::parse("qb")?,
            query: "moverule_alpha_token".to_owned(),
            limit: 5,
            include_global_rules: false,
        },
    )?;
    assert_eq!(in_b.hits.len(), 1, "moved rule must appear in repo_b");

    let null_res = search_project_with_conn(
        &ro,
        &ScopedSearchRequest {
            cwd: repo_b.clone(),
            host: CURSOR_HOST.to_owned(),
            session_id: SessionId::parse("qb2")?,
            query: "null_purge_canary".to_owned(),
            limit: 5,
            include_global_rules: false,
        },
    )?;
    assert!(null_res.hits.is_empty(), "NULL bubble must be purged");
    let null_rows: i64 = pool.with_reader(|r| {
        r.query_row(
            "SELECT COUNT(*) FROM messages WHERE message_id = 'b-null'",
            [],
            |x| x.get(0),
        )
        .map_err(|e| RsvuError::Storage {
            category: "null_cnt",
            detail: e.to_string(),
        })
    })?;
    assert_eq!(null_rows, 0);

    let drop_cnt: i64 = pool.with_reader(|r| {
        r.query_row(
            "SELECT COUNT(*) FROM actions WHERE action_id = 'act-drop'",
            [],
            |x| x.get(0),
        )
        .map_err(|e| RsvuError::Storage {
            category: "act_drop",
            detail: e.to_string(),
        })
    })?;
    assert_eq!(drop_cnt, 0, "stale removed action must be deleted");

    // Moving composer into excluded .ssh directory must purge remaining messages from repo_b.
    ext.execute(
        "UPDATE cursorDiskKV SET value = ?2 WHERE key = ?1",
        params![
            "composerData:comp-move",
            json!({ "workspacePath": ssh_dir }).to_string()
        ],
    )?;
    let _r3 = ingest_cursor_sqlite_and_extract(
        &pool,
        &ext_db,
        &sid,
        &excl,
        &red,
        1_765_500_300,
        &opts,
        IngestExtractMode::OnlineAppend,
        WindowBudget::default(),
    )?;
    let after_ssh = search_project_with_conn(
        &ro,
        &ScopedSearchRequest {
            cwd: repo_b,
            host: CURSOR_HOST.to_owned(),
            session_id: SessionId::parse("qb3")?,
            query: "moverule_alpha_token".to_owned(),
            limit: 5,
            include_global_rules: false,
        },
    )?;
    assert!(after_ssh.hits.is_empty());
    Ok(())
}

#[test]
fn read_evidence_strictly_respects_max_chars_with_large_neighbors()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let repo = tmp.path().join("repo_budget");
    init_git(&repo)?;
    let sc = resolve_scope(&repo)?;
    let db_path = tmp.path().join("ev_budget.db");
    let pool = open_pool(&db_path)?;
    let sid = SourceId::parse("b-src")?;
    let sess = SessionId::parse("b-sess")?;

    pool.with_writer(|w| {
        let m0 = StagedMessage {
            session_id: sess.clone(),
            message_id: MessageId::parse("m0")?,
            repo_id: sc.repo_id.clone(),
            worktree_id: sc.worktree_id.clone(),
            subpath: None,
            turn_seq: TurnSeq::new(0),
            role: "user".to_owned(),
            created_at: 100,
            byte_offset: ByteOffset::new(10),
            byte_len: 120,
            content_hash: "h0".to_owned(),
            redacted_content: "N".repeat(120),
            summary: "N".to_owned(),
        };
        let m1 = StagedMessage {
            session_id: sess.clone(),
            message_id: MessageId::parse("m1")?,
            repo_id: sc.repo_id.clone(),
            worktree_id: sc.worktree_id.clone(),
            subpath: None,
            turn_seq: TurnSeq::new(1),
            role: "assistant".to_owned(),
            created_at: 101,
            byte_offset: ByteOffset::new(20),
            byte_len: 100,
            content_hash: "h1".to_owned(),
            redacted_content: "T".repeat(100),
            summary: "T".to_owned(),
        };
        upsert_external_records_on_conn(w, "cursor", &sid, &[m0, m1], &[])?;
        Ok(())
    })?;

    let ro = open_readonly_query_connection_with_tokenizer(
        &db_path,
        4096,
        500,
        Some(CustomTokenizer {
            name: "rsvu_code_zh",
            callback: fts5_code_zh_callback,
        }),
    )?;
    let ev = read_evidence_with_conn(
        &ro,
        &EvidenceReadRequest {
            cwd: repo,
            host: "cursor".to_owned(),
            source_id: sid,
            session_id: sess,
            evidence_offset: ByteOffset::new(20),
            context_before: 2,
            context_after: 2,
            max_chars: 128,
            allow_cross_project: false,
        },
    )?;
    let total_chars: usize = ev
        .messages
        .iter()
        .map(|m| m.redacted_content.chars().count())
        .sum();
    assert!(
        total_chars <= 128,
        "exceeded max_chars budget: {total_chars}"
    );
    assert!(ev.truncated);
    assert!(ev.messages.iter().any(|m| m.is_target));
    Ok(())
}
