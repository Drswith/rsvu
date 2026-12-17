//! Regressions for PR #31 Codex Review fixes (`DRS-213`):
//! 1. Empty-query and cross-project recall never resurface superseded topic-note messages.
//! 2. `--harness` and `--since` filters apply before `LIMIT` so high-ranked noise never starves hits.
#![forbid(unsafe_code)]

use rusqlite::params;

use rsvu_core::{SessionId, resolve_scope};
use rsvu_experience::{
    NoteScopeKind, NoteWriteRequest, RecallQueryRequest, parse_note_topic_key, recall_with_conn,
    write_confirmed_note,
};
use rsvu_ingest::{ExclusionPolicy, Redactor, fts5_code_zh_callback};
use rsvu_storage::{
    CustomTokenizer, MemoryBudget, StoragePool, TokenizerKind,
    open_readonly_query_connection_with_tokenizer,
};

fn open_test_pool(
    db_path: &std::path::Path,
) -> Result<(StoragePool, rusqlite::Connection), Box<dyn std::error::Error>> {
    let pool = StoragePool::open_with_tokenizer(
        db_path,
        MemoryBudget::default(),
        TokenizerKind::RsvuCodeZhV1,
        Some(CustomTokenizer {
            name: "rsvu_code_zh",
            callback: fts5_code_zh_callback,
        }),
    )?;
    let ro = open_readonly_query_connection_with_tokenizer(
        db_path,
        4096,
        1000,
        Some(CustomTokenizer {
            name: "rsvu_code_zh",
            callback: fts5_code_zh_callback,
        }),
    )?;
    Ok((pool, ro))
}

#[test]
fn superseded_note_never_resurfaces_in_empty_or_cross_project_recall()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let repo = tmp.path().join("repo-note");
    std::fs::create_dir_all(&repo)?;
    let db_path = tmp.path().join("notes.db");
    let (pool, ro) = open_test_pool(&db_path)?;

    let exclusion = ExclusionPolicy::with_standard_defaults();
    let redactor = Redactor::new_default()?;
    let topic = Some(parse_note_topic_key("rule:ci-cmd")?);

    let _ = write_confirmed_note(
        &pool,
        &exclusion,
        &redactor,
        &NoteWriteRequest {
            cwd: repo.clone(),
            scope_kind: NoteScopeKind::Repo,
            title: None,
            text: "OBSOLETE_ALPHA_LEGACY use legacy check script".to_owned(),
            topic_key: topic.clone(),
        },
        1_767_200_000,
    )?;
    let _ = write_confirmed_note(
        &pool,
        &exclusion,
        &redactor,
        &NoteWriteRequest {
            cwd: repo.clone(),
            scope_kind: NoteScopeKind::Repo,
            title: None,
            text: "CURRENT_BETA_MODERN use cargo test --workspace --locked".to_owned(),
            topic_key: topic,
        },
        1_767_200_100,
    )?;

    for cross in [false, true] {
        let empty_resp = recall_with_conn(
            &ro,
            &RecallQueryRequest {
                cwd: repo.clone(),
                host: "cli".to_owned(),
                session_id: SessionId::parse("cli-1")?,
                query: String::new(),
                limit: 20,
                offset: 0,
                include_global_rules: true,
                allow_cross_project: cross,
                harness_filter: None,
                since_unix: None,
            },
        )?;
        let joined: String = empty_resp
            .hits
            .iter()
            .map(|h| h.summary_text.as_str())
            .collect::<Vec<_>>()
            .join("\n");
        assert!(joined.contains("CURRENT_BETA_MODERN"));
        assert!(
            !joined.contains("OBSOLETE_ALPHA_LEGACY"),
            "superseded note leaked with allow_cross_project={cross}: {joined}"
        );
    }

    let xproj_kw = recall_with_conn(
        &ro,
        &RecallQueryRequest {
            cwd: repo,
            host: "cli".to_owned(),
            session_id: SessionId::parse("cli-2")?,
            query: "OBSOLETE_ALPHA_LEGACY".to_owned(),
            limit: 10,
            offset: 0,
            include_global_rules: true,
            allow_cross_project: true,
            harness_filter: None,
            since_unix: None,
        },
    )?;
    assert!(xproj_kw.hits.is_empty());
    Ok(())
}

fn seed_err(e: rusqlite::Error) -> rsvu_core::RsvuError {
    rsvu_core::RsvuError::Storage {
        category: "test_seed",
        detail: e.to_string(),
    }
}

#[test]
fn harness_and_since_filters_apply_before_candidate_limit() -> Result<(), Box<dyn std::error::Error>>
{
    let tmp = tempfile::tempdir()?;
    let repo = tmp.path().join("repo-filter");
    std::fs::create_dir_all(&repo)?;
    let scope = resolve_scope(&repo)?;
    let db_path = tmp.path().join("filters.db");
    let (pool, ro) = open_test_pool(&db_path)?;

    pool.with_writer(|conn| {
        let tx = conn.transaction().map_err(seed_err)?;
        for (host, sid, sess, count, base_ts) in [
            ("cursor", "src-cur", "cur-sess", 85_i64, 1_767_100_000_i64),
            ("codex", "src-cdx", "cdx-sess", 2_i64, 1_767_200_000_i64),
        ] {
            tx.execute(
                "INSERT INTO sessions (host, source_id, session_id, repo_id, worktree_id, subpath, started_at, updated_at, pending_recompute)
                 VALUES (?1, ?2, ?3, ?4, ?5, NULL, ?6, ?6, 0)",
                params![host, sid, sess, scope.repo_id.as_str(), scope.worktree_id.as_str(), base_ts],
            ).map_err(seed_err)?;
            for idx in 0..count {
                let mid = format!("{host}-m-{idx}");
                let body = format!("shared_token_zeta shared_token_zeta match from {host} item {idx}");
                tx.execute(
                    "INSERT INTO messages (host, source_id, session_id, message_id, repo_id, worktree_id, turn_seq, role, created_at, byte_offset, byte_len, content_hash, redacted_content, summary)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 'user', ?8, ?9, 64, 'h', ?10, ?10)",
                    params![host, sid, sess, mid, scope.repo_id.as_str(), scope.worktree_id.as_str(), idx, base_ts + idx, idx * 100, body],
                ).map_err(seed_err)?;
                let rowid = tx.last_insert_rowid();
                tx.execute(
                    "INSERT INTO fts_messages(rowid, redacted_content) VALUES (?1, ?2)",
                    params![rowid, body],
                ).map_err(seed_err)?;
            }
        }
        tx.commit().map_err(seed_err)?;
        Ok(())
    })?;

    for (cross, query) in [
        (false, "shared_token_zeta"),
        (true, "shared_token_zeta"),
        (false, ""),
        (true, ""),
    ] {
        let by_harness = recall_with_conn(
            &ro,
            &RecallQueryRequest {
                cwd: repo.clone(),
                host: "cli".to_owned(),
                session_id: SessionId::parse("cli-h")?,
                query: query.to_owned(),
                limit: 10,
                offset: 0,
                include_global_rules: false,
                allow_cross_project: cross,
                harness_filter: Some("codex".to_owned()),
                since_unix: None,
            },
        )?;
        assert_eq!(
            by_harness.hits.len(),
            2,
            "expected both codex hits for cross={cross}, query='{query}'"
        );
        assert!(by_harness.hits.iter().all(|h| h.host == "codex"));
    }

    let by_since = recall_with_conn(
        &ro,
        &RecallQueryRequest {
            cwd: repo,
            host: "cli".to_owned(),
            session_id: SessionId::parse("cli-s")?,
            query: "shared_token_zeta".to_owned(),
            limit: 10,
            offset: 0,
            include_global_rules: false,
            allow_cross_project: false,
            harness_filter: None,
            since_unix: Some(1_767_190_000),
        },
    )?;
    assert_eq!(by_since.hits.len(), 2);
    assert!(by_since.hits.iter().all(|h| h.created_at >= 1_767_190_000));
    Ok(())
}
