//! Cursor SQLite WAL sync, phase-2 reconciliation, multi-signal search, and evidence deep-read tests (`DRS-205`).
#![forbid(unsafe_code)]

use std::fs;
use std::path::{Path, PathBuf};

use rusqlite::{Connection, params};
use serde_json::Value;

use rsvu_core::{ByteOffset, RsvuError, SessionId, SourceId, resolve_scope};
use rsvu_experience::{
    EvidenceReadRequest, IngestExtractMode, ScopedSearchRequest, WindowBudget,
    ingest_cursor_sqlite_and_extract, read_evidence_with_conn, search_project_with_conn,
};
use rsvu_ingest::{
    CURSOR_HOST, CursorIngestOptions, ExclusionPolicy, Redactor, fts5_code_zh_callback,
};
use rsvu_storage::{
    CustomTokenizer, ExternalSyncOutcome, MemoryBudget, StoragePool, TokenizerKind,
    open_readonly_query_connection_with_tokenizer,
};

struct MaterializedRepos {
    repo_a_main: PathBuf,
    repo_a_pay: PathBuf,
    repo_a_billing: PathBuf,
    repo_a_feat: PathBuf,
    repo_a_ssh: PathBuf,
    repo_b_main: PathBuf,
    cursor_db: PathBuf,
    dataset: Value,
}

fn init_git_repo_and_worktree(
    base: &Path,
) -> Result<MaterializedRepos, Box<dyn std::error::Error>> {
    let repo_a_main = base.join("repo_a_main");
    let repo_a_feat = base.join("repo_a_feat");
    let repo_b_main = base.join("repo_b_main");
    let repo_a_pay = repo_a_main.join("packages/pay");
    let repo_a_billing = repo_a_main.join("packages/billing");
    let repo_a_ssh = repo_a_main.join(".ssh");

    for d in [&repo_a_pay, &repo_a_billing, &repo_a_ssh, &repo_b_main] {
        fs::create_dir_all(d)?;
    }
    run_git(&repo_a_main, &["init"])?;
    run_git(&repo_a_main, &["config", "user.email", "test@rsvu.local"])?;
    run_git(&repo_a_main, &["config", "user.name", "RSVU Test"])?;
    fs::write(repo_a_main.join("README.md"), "seed\n")?;
    run_git(&repo_a_main, &["add", "README.md"])?;
    run_git(&repo_a_main, &["commit", "-m", "init"])?;
    run_git(
        &repo_a_main,
        &[
            "worktree",
            "add",
            "-b",
            "feat-cursor",
            &repo_a_feat.to_string_lossy(),
        ],
    )?;

    run_git(&repo_b_main, &["init"])?;
    run_git(&repo_b_main, &["config", "user.email", "test@rsvu.local"])?;
    run_git(&repo_b_main, &["config", "user.name", "RSVU Test"])?;
    fs::write(repo_b_main.join("README.md"), "seed-b\n")?;
    run_git(&repo_b_main, &["add", "README.md"])?;
    run_git(&repo_b_main, &["commit", "-m", "init-b"])?;

    let fixture_path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../fixtures/frozen/cursor_v1/sources/cursor_dataset.json");
    let raw = fs::read_to_string(fixture_path)?
        .replace("__REPO_A_MAIN__", &repo_a_main.to_string_lossy())
        .replace("__REPO_A_FEAT__", &repo_a_feat.to_string_lossy())
        .replace("__REPO_B_MAIN__", &repo_b_main.to_string_lossy())
        .replace("__REPO_A_SSH__", &repo_a_ssh.to_string_lossy());
    let dataset: Value = serde_json::from_str(&raw)?;

    let cursor_db = base.join("state.vscdb");
    let c = Connection::open(&cursor_db)?;
    c.execute_batch(
        "PRAGMA journal_mode = WAL;
         CREATE TABLE cursorDiskKV (key TEXT PRIMARY KEY, value BLOB);",
    )?;
    for arr_key in ["phase1_composers", "phase1_bubbles"] {
        for item in dataset[arr_key].as_array().ok_or("missing phase1 array")? {
            let k = item["key"].as_str().ok_or("missing key")?;
            let v = serde_json::to_string(&item["value"])?;
            c.execute(
                "INSERT INTO cursorDiskKV (key, value) VALUES (?1, ?2)",
                params![k, v],
            )?;
        }
    }

    Ok(MaterializedRepos {
        repo_a_main,
        repo_a_pay,
        repo_a_billing,
        repo_a_feat,
        repo_a_ssh,
        repo_b_main,
        cursor_db,
        dataset,
    })
}

fn run_git(cwd: &Path, args: &[&str]) -> Result<(), Box<dyn std::error::Error>> {
    let out = std::process::Command::new("git")
        .current_dir(cwd)
        .args(args)
        .output()?;
    if !out.status.success() {
        return Err(format!(
            "git {:?} failed: {}",
            args,
            String::from_utf8_lossy(&out.stderr)
        )
        .into());
    }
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
fn cursor_sqlite_sync_reconciles_updates_deletes_and_isolates_scopes()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let m = init_git_repo_and_worktree(tmp.path())?;
    let _ = (&m.repo_a_billing, &m.repo_a_ssh);
    let rsvu_db = tmp.path().join("rsvu.db");
    let pool = open_pool(&rsvu_db)?;
    let sid = SourceId::parse("cursor-frozen-v1")?;
    let excl = ExclusionPolicy::with_standard_defaults();
    let red = Redactor::new_default()?;
    let opts = CursorIngestOptions::default();

    let rep1 = ingest_cursor_sqlite_and_extract(
        &pool,
        &m.cursor_db,
        &sid,
        &excl,
        &red,
        1_765_500_500,
        &opts,
        IngestExtractMode::OnlineAppend,
        WindowBudget::default(),
    )?;
    assert_eq!(rep1.outcome, ExternalSyncOutcome::Completed);
    assert_eq!(rep1.messages_upserted, 5);
    assert_eq!(rep1.excluded_records, 1);
    assert!(rep1.actions_upserted >= 2);

    // Zero secrets & zero excluded .ssh phrases persisted anywhere.
    let leaked: i64 = pool.with_reader(|r| {
        r.query_row(
            "SELECT COUNT(*) FROM messages
             WHERE redacted_content LIKE '%sk-live-CursorSecret%'
                OR redacted_content LIKE '%tok_cursor_secret%'
                OR redacted_content LIKE '%ssh_excluded_canary_phrase%'",
            [],
            |row| row.get(0),
        )
        .map_err(|e| RsvuError::Storage {
            category: "leak_check",
            detail: e.to_string(),
        })
    })?;
    assert_eq!(leaked, 0);

    // Sibling worktree reads repo-shared confirmed rule ONLY, never worktree-private neighbor turns.
    let ro = open_readonly_query_connection_with_tokenizer(
        &rsvu_db,
        4096,
        500,
        Some(CustomTokenizer {
            name: "rsvu_code_zh",
            callback: fts5_code_zh_callback,
        }),
    )?;
    let s_feat = search_project_with_conn(
        &ro,
        &ScopedSearchRequest {
            cwd: m.repo_a_feat.clone(),
            host: CURSOR_HOST.to_owned(),
            session_id: SessionId::parse("s-feat")?,
            query: "idempotency_key".to_owned(),
            limit: 5,
            include_global_rules: false,
        },
    )?;
    assert!(!s_feat.hits.is_empty());
    let shared_ev = &s_feat.hits[0].evidence[0];

    let shared_read = read_evidence_with_conn(
        &ro,
        &EvidenceReadRequest {
            cwd: m.repo_a_feat.clone(),
            host: shared_ev.host.clone(),
            source_id: shared_ev.source_id.clone(),
            session_id: shared_ev.session_id.clone(),
            evidence_offset: shared_ev.evidence_offset,
            context_before: 5,
            context_after: 5,
            max_chars: 4000,
            allow_cross_project: false,
        },
    )?;
    assert_eq!(shared_read.messages.len(), 1);
    assert!(shared_read.actions.is_empty());
    assert!(
        shared_read
            .linked_decisions
            .iter()
            .all(|d| d.scope_kind != "worktree")
    );

    // Same worktree reads full neighbor turns and actions cleanly.
    let same_wt_read = read_evidence_with_conn(
        &ro,
        &EvidenceReadRequest {
            cwd: m.repo_a_main.clone(),
            host: shared_ev.host.clone(),
            source_id: shared_ev.source_id.clone(),
            session_id: shared_ev.session_id.clone(),
            evidence_offset: shared_ev.evidence_offset,
            context_before: 0,
            context_after: 2,
            max_chars: 4000,
            allow_cross_project: false,
        },
    )?;
    assert!(same_wt_read.messages.len() >= 2);
    assert!(!same_wt_read.actions.is_empty());

    // Cross-repo access rejected unless allow_cross_project = true.
    let b_search = search_project_with_conn(
        &ro,
        &ScopedSearchRequest {
            cwd: m.repo_b_main.clone(),
            host: CURSOR_HOST.to_owned(),
            session_id: SessionId::parse("s-b")?,
            query: "forbidden_b_repo_isolation_token".to_owned(),
            limit: 5,
            include_global_rules: false,
        },
    )?;
    let b_ev = &b_search.hits[0].evidence[0];
    let denied = read_evidence_with_conn(
        &ro,
        &EvidenceReadRequest {
            cwd: m.repo_a_main.clone(),
            host: b_ev.host.clone(),
            source_id: b_ev.source_id.clone(),
            session_id: b_ev.session_id.clone(),
            evidence_offset: b_ev.evidence_offset,
            context_before: 1,
            context_after: 1,
            max_chars: 2000,
            allow_cross_project: false,
        },
    );
    let Err(RsvuError::UnauthorizedCrossProject { .. }) = denied else {
        return Err(format!("expected UnauthorizedCrossProject, got {denied:?}").into());
    };

    // Phase-2 mutations: update b-a2, append b-a4, delete b-del.
    {
        let ext = Connection::open(&m.cursor_db)?;
        for item in m.dataset["phase2_updates"]
            .as_array()
            .ok_or("missing phase2_updates")?
        {
            let k = item["key"].as_str().ok_or("k")?;
            let v = serde_json::to_string(&item["value"])?;
            ext.execute(
                "UPDATE cursorDiskKV SET value = ?2 WHERE key = ?1",
                params![k, v],
            )?;
        }
        for item in m.dataset["phase2_appends"]
            .as_array()
            .ok_or("missing phase2_appends")?
        {
            let k = item["key"].as_str().ok_or("k")?;
            let v = serde_json::to_string(&item["value"])?;
            ext.execute(
                "INSERT INTO cursorDiskKV (key, value) VALUES (?1, ?2)",
                params![k, v],
            )?;
        }
        for k_val in m.dataset["phase2_deletes"]
            .as_array()
            .ok_or("missing phase2_deletes")?
        {
            ext.execute(
                "DELETE FROM cursorDiskKV WHERE key = ?1",
                params![k_val.as_str().ok_or("del k")?],
            )?;
        }
    }

    let rep2 = ingest_cursor_sqlite_and_extract(
        &pool,
        &m.cursor_db,
        &sid,
        &excl,
        &red,
        1_765_500_600,
        &opts,
        IngestExtractMode::OnlineAppend,
        WindowBudget::default(),
    )?;
    assert_eq!(rep2.messages_updated, 1);
    assert_eq!(rep2.messages_upserted, 1);
    assert_eq!(rep2.messages_deleted, 1);

    let gone_search = search_project_with_conn(
        &ro,
        &ScopedSearchRequest {
            cwd: m.repo_a_main.clone(),
            host: CURSOR_HOST.to_owned(),
            session_id: SessionId::parse("s-a")?,
            query: "obsolete".to_owned(),
            limit: 5,
            include_global_rules: false,
        },
    )?;
    assert!(gone_search.hits.is_empty());
    let b_del_rows: i64 = pool.with_reader(|r| {
        r.query_row(
            "SELECT COUNT(*) FROM messages WHERE message_id = 'b-del'",
            [],
            |row| row.get(0),
        )
        .map_err(|e| RsvuError::Storage {
            category: "b_del_cnt",
            detail: e.to_string(),
        })
    })?;
    assert_eq!(b_del_rows, 0);

    let new_search = search_project_with_conn(
        &ro,
        &ScopedSearchRequest {
            cwd: m.repo_a_pay.clone(),
            host: CURSOR_HOST.to_owned(),
            session_id: SessionId::parse("s-a")?,
            query: "CursorLedgerGuard reconciled_update_marker_v2".to_owned(),
            limit: 5,
            include_global_rules: false,
        },
    )?;
    assert!(!new_search.hits.is_empty());
    Ok(())
}

#[test]
fn search_multi_signal_ranks_user_recency_subpath_and_exact_action_above_stale_sibling()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let m = init_git_repo_and_worktree(tmp.path())?;
    let db_path = tmp.path().join("rank.db");
    let pool = open_pool(&db_path)?;

    let pay_scope = resolve_scope(&m.repo_a_pay)?;
    let bill_scope = resolve_scope(&m.repo_a_billing)?;
    let msg_rows = [
        (
            "m-stale-bill",
            &bill_scope,
            "assistant",
            1_700_000_000_i64,
            "retry_policy fallback note",
            100_u64,
            0_u32,
        ),
        (
            "m-fresh-pay-user",
            &pay_scope,
            "user",
            1_765_500_000_i64,
            "retry_policy via CargoRunner packages/pay/idempotency.rs",
            200_u64,
            1_u32,
        ),
    ];
    let sid = SourceId::parse("rank-src")?;
    let sess_a = SessionId::parse("s-bill")?;
    let sess_b = SessionId::parse("s-pay")?;
    pool.with_writer(|w| {
        for (mid, sc, role, ts, text, off, seq) in msg_rows {
            let sess = if seq == 0 { &sess_a } else { &sess_b };
            let st_msg = rsvu_storage::StagedMessage {
                session_id: sess.clone(),
                message_id: rsvu_core::MessageId::parse(mid)?,
                repo_id: sc.repo_id.clone(),
                worktree_id: sc.worktree_id.clone(),
                subpath: sc.subpath.clone(),
                turn_seq: rsvu_core::TurnSeq::new(seq),
                role: role.to_owned(),
                created_at: ts,
                byte_offset: ByteOffset::new(off),
                byte_len: u64::try_from(text.len()).unwrap_or(0),
                content_hash: format!("h-{mid}"),
                redacted_content: text.to_owned(),
                summary: text.to_owned(),
            };
            rsvu_storage::upsert_external_records_on_conn(w, "cursor", &sid, &[st_msg], &[])?;
        }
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
            cwd: m.repo_a_pay,
            host: "cursor".to_owned(),
            session_id: SessionId::parse("s-q")?,
            query: "retry_policy CargoRunner packages/pay/idempotency.rs".to_owned(),
            limit: 5,
            include_global_rules: false,
        },
    )?;
    assert_eq!(res.hits.len(), 2);
    assert_eq!(
        res.hits[0].evidence[0].message_id.as_str(),
        "m-fresh-pay-user"
    );
    assert!(res.hits[0].relevance_score > res.hits[1].relevance_score);
    Ok(())
}
