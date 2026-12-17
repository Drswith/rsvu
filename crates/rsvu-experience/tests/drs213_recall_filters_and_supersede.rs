//! Regressions for PR #31 Codex Review fixes (`DRS-213`):
//! 1. Empty-query and cross-project recall never resurface superseded topic-note messages.
//! 2. `--harness` and `--since` filters apply before `LIMIT` so high-ranked noise never starves hits.
#![forbid(unsafe_code)]

use rusqlite::params;

use rsvu_core::{SessionId, resolve_scope};
use rsvu_experience::{
    NoteScopeKind, NoteWriteRequest, RecallQueryRequest, SessionShowRequest, parse_note_topic_key,
    read_session_turns_with_conn, recall_with_conn, write_confirmed_note,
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

#[test]
fn show_prefix_filters_scope_and_harness_before_limit() -> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let repo_a = tmp.path().join("repo-a");
    let repo_b = tmp.path().join("repo-b");
    std::fs::create_dir_all(&repo_a)?;
    std::fs::create_dir_all(&repo_b)?;
    let scope_a = resolve_scope(&repo_a)?;
    let scope_b = resolve_scope(&repo_b)?;
    let db_path = tmp.path().join("show-pre.db");
    let (pool, ro) = open_test_pool(&db_path)?;

    pool.with_writer(|conn| {
        let tx = conn.transaction().map_err(seed_err)?;
        // Older target codex session in repo_a
        tx.execute(
            "INSERT INTO sessions (host, source_id, session_id, repo_id, worktree_id, subpath, started_at, updated_at, pending_recompute)
             VALUES ('codex', 'src-a', 'shared-pre-target', ?1, ?2, NULL, 1000, 1000, 0)",
            params![scope_a.repo_id.as_str(), scope_a.worktree_id.as_str()],
        )
        .map_err(seed_err)?;
        tx.execute(
            "INSERT INTO messages (host, source_id, session_id, message_id, repo_id, worktree_id, turn_seq, role, created_at, byte_offset, byte_len, content_hash, redacted_content, summary)
             VALUES ('codex', 'src-a', 'shared-pre-target', 'm1', ?1, ?2, 0, 'user', 1000, 0, 16, 'h1', 'target turn body', 'target turn body')",
            params![scope_a.repo_id.as_str(), scope_a.worktree_id.as_str()],
        )
        .map_err(seed_err)?;

        // 40 newer same-prefix sessions in repo_b
        for i in 0..40_i64 {
            let sid = format!("shared-pre-other-{i}");
            tx.execute(
                "INSERT INTO sessions (host, source_id, session_id, repo_id, worktree_id, subpath, started_at, updated_at, pending_recompute)
                 VALUES ('codex', 'src-b', ?1, ?2, ?3, NULL, ?4, ?4, 0)",
                params![sid, scope_b.repo_id.as_str(), scope_b.worktree_id.as_str(), 2000 + i],
            )
            .map_err(seed_err)?;
        }
        // 40 newer same-prefix cursor sessions in repo_a
        for i in 0..40_i64 {
            let sid = format!("shared-pre-cursor-{i}");
            tx.execute(
                "INSERT INTO sessions (host, source_id, session_id, repo_id, worktree_id, subpath, started_at, updated_at, pending_recompute)
                 VALUES ('cursor', 'src-ac', ?1, ?2, ?3, NULL, ?4, ?4, 0)",
                params![sid, scope_a.repo_id.as_str(), scope_a.worktree_id.as_str(), 3000 + i],
            )
            .map_err(seed_err)?;
        }
        tx.commit().map_err(seed_err)?;
        Ok(())
    })?;

    let shown = read_session_turns_with_conn(
        &ro,
        &SessionShowRequest {
            cwd: repo_a,
            session_query: "shared-pre-".to_owned(),
            harness_filter: Some("codex".to_owned()),
            from_turn: None,
            from_offset: None,
            limit: 10,
            max_chars: 4000,
            allow_cross_project: false,
        },
    )?;
    assert_eq!(shown.session_id.as_str(), "shared-pre-target");
    assert_eq!(shown.messages[0].redacted_content, "target turn body");
    Ok(())
}

#[test]
fn cross_project_no_global_excludes_global_note_backing_messages()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let repo = tmp.path().join("repo-ng");
    std::fs::create_dir_all(&repo)?;
    let db_path = tmp.path().join("no-global.db");
    let (pool, ro) = open_test_pool(&db_path)?;

    let exclusion = ExclusionPolicy::with_standard_defaults();
    let redactor = Redactor::new_default()?;
    let _ = write_confirmed_note(
        &pool,
        &exclusion,
        &redactor,
        &NoteWriteRequest {
            cwd: repo.clone(),
            scope_kind: NoteScopeKind::Global,
            title: None,
            text: "GLOBAL_SECRET_TOKEN_XYZ never run force push".to_owned(),
            topic_key: None,
        },
        1_767_220_000,
    )?;

    for query in ["GLOBAL_SECRET_TOKEN_XYZ", ""] {
        let excluded = recall_with_conn(
            &ro,
            &RecallQueryRequest {
                cwd: repo.clone(),
                host: "cli".to_owned(),
                session_id: SessionId::parse("cli-ng")?,
                query: query.to_owned(),
                limit: 10,
                offset: 0,
                include_global_rules: false,
                allow_cross_project: true,
                harness_filter: None,
                since_unix: None,
            },
        )?;
        assert!(
            excluded.hits.is_empty(),
            "global note leaked under --all --no-global for query '{query}': {:?}",
            excluded.hits
        );
    }
    Ok(())
}

#[test]
fn show_filters_messages_actions_and_decisions_by_scope_when_session_migrates()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let repo_a = tmp.path().join("repo-scope-a");
    let repo_b = tmp.path().join("repo-scope-b");
    std::fs::create_dir_all(&repo_a)?;
    std::fs::create_dir_all(&repo_b)?;
    let scope_a = rsvu_core::resolve_scope(&repo_a)?;
    let scope_b = rsvu_core::resolve_scope(&repo_b)?;
    let db_path = tmp.path().join("show-scope.db");
    let (pool, ro) = open_test_pool(&db_path)?;

    pool.with_writer(|conn| {
        let tx = conn.transaction().map_err(seed_err)?;
        tx.execute(
            "INSERT INTO sessions (host, source_id, session_id, repo_id, worktree_id, subpath, started_at, updated_at, pending_recompute)
             VALUES ('codex', 'src-mix', 'sess-migrated', ?1, ?2, NULL, 1000, 2000, 0)",
            params![scope_b.repo_id.as_str(), scope_b.worktree_id.as_str()],
        )
        .map_err(seed_err)?;
        tx.execute(
            "INSERT INTO messages (host, source_id, session_id, message_id, repo_id, worktree_id, turn_seq, role, created_at, byte_offset, byte_len, content_hash, redacted_content, summary)
             VALUES
               ('codex', 'src-mix', 'sess-migrated', 'm-a', ?1, ?2, 0, 'user', 1000, 0, 10, 'ha', 'SECRET_REPO_A_TURN', 'SECRET_REPO_A_TURN'),
               ('codex', 'src-mix', 'sess-migrated', 'm-b', ?3, ?4, 1, 'user', 2000, 100, 10, 'hb', 'VISIBLE_REPO_B_TURN', 'VISIBLE_REPO_B_TURN')",
            params![
                scope_a.repo_id.as_str(),
                scope_a.worktree_id.as_str(),
                scope_b.repo_id.as_str(),
                scope_b.worktree_id.as_str()
            ],
        )
        .map_err(seed_err)?;
        tx.execute(
            "INSERT INTO actions (host, source_id, session_id, action_id, repo_id, worktree_id, turn_seq, action_kind, rel_path, command_name, exit_code, reverted, evidence_offset, created_at)
             VALUES
               ('codex', 'src-mix', 'sess-migrated', 'act-a', ?1, ?2, 0, 'edit', 'secret_a.rs', NULL, 0, 0, 0, 1000),
               ('codex', 'src-mix', 'sess-migrated', 'act-b', ?3, ?4, 1, 'edit', 'visible_b.rs', NULL, 0, 0, 100, 2000)",
            params![
                scope_a.repo_id.as_str(),
                scope_a.worktree_id.as_str(),
                scope_b.repo_id.as_str(),
                scope_b.worktree_id.as_str()
            ],
        )
        .map_err(seed_err)?;
        tx.execute(
            "INSERT INTO decisions (decision_id, scope_kind, repo_id, worktree_id, topic_key, confirmation_state, status, superseded_by, valid_from, valid_until, rule_version, summary_text)
             VALUES
               ('dec-a', 'repo', ?1, ?2, 'topic:a', 'confirmed', 'active', NULL, 1000, NULL, 1, 'DECISION_SECRET_A'),
               ('dec-b', 'repo', ?3, ?4, 'topic:b', 'confirmed', 'active', NULL, 2000, NULL, 1, 'DECISION_VISIBLE_B')",
            params![
                scope_a.repo_id.as_str(),
                scope_a.worktree_id.as_str(),
                scope_b.repo_id.as_str(),
                scope_b.worktree_id.as_str()
            ],
        )
        .map_err(seed_err)?;
        tx.execute(
            "INSERT INTO decision_evidence (decision_id, host, source_id, session_id, message_id, evidence_offset, created_at)
             VALUES
               ('dec-a', 'codex', 'src-mix', 'sess-migrated', 'm-a', 0, 1000),
               ('dec-b', 'codex', 'src-mix', 'sess-migrated', 'm-b', 100, 2000)",
            [],
        )
        .map_err(seed_err)?;
        tx.commit().map_err(seed_err)?;
        Ok(())
    })?;

    let isolated = read_session_turns_with_conn(
        &ro,
        &SessionShowRequest {
            cwd: repo_b.clone(),
            session_query: "sess-migrated".to_owned(),
            harness_filter: None,
            from_turn: None,
            from_offset: None,
            limit: 20,
            max_chars: 4000,
            allow_cross_project: false,
        },
    )?;
    assert_eq!(isolated.total_messages, 1);
    assert_eq!(isolated.messages.len(), 1);
    assert_eq!(isolated.messages[0].redacted_content, "VISIBLE_REPO_B_TURN");
    assert_eq!(isolated.actions.len(), 1);
    assert_eq!(
        isolated.actions[0].rel_path.as_deref(),
        Some("visible_b.rs")
    );
    assert_eq!(isolated.linked_decisions.len(), 1);
    assert_eq!(
        isolated.linked_decisions[0].summary_text,
        "DECISION_VISIBLE_B"
    );

    let all = read_session_turns_with_conn(
        &ro,
        &SessionShowRequest {
            cwd: repo_b,
            session_query: "sess-migrated".to_owned(),
            harness_filter: None,
            from_turn: None,
            from_offset: None,
            limit: 20,
            max_chars: 4000,
            allow_cross_project: true,
        },
    )?;
    assert_eq!(all.total_messages, 2);
    assert_eq!(all.messages.len(), 2);
    assert_eq!(all.actions.len(), 2);
    assert_eq!(all.linked_decisions.len(), 2);
    Ok(())
}

#[test]
fn show_paginates_non_monotonic_sqlite_offsets_chronologically()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let repo = tmp.path().join("repo-cursor-page");
    std::fs::create_dir_all(&repo)?;
    let scope = rsvu_core::resolve_scope(&repo)?;
    let db_path = tmp.path().join("show-cursor-page.db");
    let (pool, ro) = open_test_pool(&db_path)?;

    pool.with_writer(|conn| {
        let tx = conn.transaction().map_err(seed_err)?;
        tx.execute(
            "INSERT INTO sessions (host, source_id, session_id, repo_id, worktree_id, subpath, started_at, updated_at, pending_recompute)
             VALUES ('cursor', 'src-cur', 'sess-hash-off', ?1, ?2, NULL, 1000, 3000, 0)",
            params![scope.repo_id.as_str(), scope.worktree_id.as_str()],
        )
        .map_err(seed_err)?;
        tx.execute(
            "INSERT INTO messages (host, source_id, session_id, message_id, repo_id, worktree_id, turn_seq, role, created_at, byte_offset, byte_len, content_hash, redacted_content, summary)
             VALUES
               ('cursor', 'src-cur', 'sess-hash-off', 'b1', ?1, ?2, 1, 'user', 1000, 900, 10, 'h1', 'turn-1-high-hash', 'turn-1-high-hash'),
               ('cursor', 'src-cur', 'sess-hash-off', 'b2', ?1, ?2, 2, 'assistant', 2000, 200, 10, 'h2', 'turn-2-low-hash', 'turn-2-low-hash'),
               ('cursor', 'src-cur', 'sess-hash-off', 'b3', ?1, ?2, 3, 'user', 3000, 500, 10, 'h3', 'turn-3-mid-hash', 'turn-3-mid-hash')",
            params![scope.repo_id.as_str(), scope.worktree_id.as_str()],
        )
        .map_err(seed_err)?;
        tx.commit().map_err(seed_err)?;
        Ok(())
    })?;

    let page1 = read_session_turns_with_conn(
        &ro,
        &SessionShowRequest {
            cwd: repo.clone(),
            session_query: "sess-hash-off".to_owned(),
            harness_filter: Some("cursor".to_owned()),
            from_turn: None,
            from_offset: None,
            limit: 1,
            max_chars: 4000,
            allow_cross_project: false,
        },
    )?;
    assert!(page1.truncated);
    assert_eq!(page1.messages.len(), 1);
    assert_eq!(page1.messages[0].evidence_offset, 900);
    let hint = rsvu_experience::format_session_show_human(&page1);
    assert!(hint.contains("pass --offset 901 to continue"));

    let page2 = read_session_turns_with_conn(
        &ro,
        &SessionShowRequest {
            cwd: repo.clone(),
            session_query: "sess-hash-off".to_owned(),
            harness_filter: Some("cursor".to_owned()),
            from_turn: None,
            from_offset: Some(rsvu_core::ByteOffset::new(901)),
            limit: 10,
            max_chars: 4000,
            allow_cross_project: false,
        },
    )?;
    assert_eq!(page2.messages.len(), 2);
    assert_eq!(page2.messages[0].turn_seq, 2);
    assert_eq!(page2.messages[0].evidence_offset, 200);
    assert_eq!(page2.messages[1].turn_seq, 3);
    assert_eq!(page2.messages[1].evidence_offset, 500);

    let exact_from_turn2 = read_session_turns_with_conn(
        &ro,
        &SessionShowRequest {
            cwd: repo,
            session_query: "sess-hash-off".to_owned(),
            harness_filter: None,
            from_turn: None,
            from_offset: Some(rsvu_core::ByteOffset::new(200)),
            limit: 10,
            max_chars: 4000,
            allow_cross_project: false,
        },
    )?;
    assert_eq!(exact_from_turn2.messages.len(), 2);
    assert_eq!(exact_from_turn2.messages[0].turn_seq, 2);
    assert_eq!(exact_from_turn2.messages[1].turn_seq, 3);
    Ok(())
}

#[test]
fn note_rejects_excluded_path_references_before_persistence()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let repo = tmp.path().join("repo-note-excl");
    let secret_dir = tmp.path().join("excluded-secrets");
    std::fs::create_dir_all(&repo)?;
    std::fs::create_dir_all(&secret_dir)?;
    let secret_file = secret_dir.join("key.pem");
    std::fs::write(&secret_file, "dummy")?;

    let db_path = tmp.path().join("note-excl.db");
    let (pool, ro) = open_test_pool(&db_path)?;

    let mut exclusion = ExclusionPolicy::with_standard_defaults();
    exclusion.add_excluded_prefix("test-secret", &secret_dir);
    let redactor = Redactor::new_default()?;

    // Rejected via title on global note
    let title_err = write_confirmed_note(
        &pool,
        &exclusion,
        &redactor,
        &NoteWriteRequest {
            cwd: repo.clone(),
            scope_kind: NoteScopeKind::Global,
            title: Some(secret_file.to_string_lossy().into_owned()),
            text: "Remember key policy".to_owned(),
            topic_key: None,
        },
        1_767_230_000,
    );
    assert!(matches!(
        title_err,
        Err(rsvu_core::RsvuError::Storage {
            category: "privacy_excluded",
            ..
        })
    ));

    // Rejected via symlink alias in caller's cwd on repo note
    #[cfg(unix)]
    {
        let alias = repo.join("alias_secret");
        std::os::unix::fs::symlink(&secret_dir, &alias)?;
        let alias_err = write_confirmed_note(
            &pool,
            &exclusion,
            &redactor,
            &NoteWriteRequest {
                cwd: repo.clone(),
                scope_kind: NoteScopeKind::Repo,
                title: None,
                text: "inspect alias_secret later".to_owned(),
                topic_key: None,
            },
            1_767_230_001,
        );
        assert!(matches!(
            alias_err,
            Err(rsvu_core::RsvuError::Storage {
                category: "privacy_excluded",
                ..
            })
        ));
    }

    let count: i64 = ro.query_row("SELECT COUNT(*) FROM decisions", [], |r| r.get(0))?;
    assert_eq!(count, 0);

    // Rejected via explicit topic key referencing excluded path (`path:/...`)
    let topic_path_err = write_confirmed_note(
        &pool,
        &exclusion,
        &redactor,
        &NoteWriteRequest {
            cwd: repo.clone(),
            scope_kind: NoteScopeKind::Repo,
            title: None,
            text: "Harmless note body".to_owned(),
            topic_key: Some(rsvu_core::TopicKey::from_persisted(&format!(
                "path:{}",
                secret_file.to_string_lossy()
            ))?),
        },
        1_767_230_002,
    );
    assert!(matches!(
        topic_path_err,
        Err(rsvu_core::RsvuError::Storage {
            category: "privacy_excluded",
            ..
        })
    ));

    // Secret in explicit topic key is redacted before persistence and preserves topic supersede
    let raw_secret = "sk-openaiFakeToken1234567890abcdef";
    let secret_topic = rsvu_core::TopicKey::from_persisted(&format!("rule:{raw_secret}"))?;
    let first_note = write_confirmed_note(
        &pool,
        &exclusion,
        &redactor,
        &NoteWriteRequest {
            cwd: repo.clone(),
            scope_kind: NoteScopeKind::Repo,
            title: None,
            text: "First rotated token note".to_owned(),
            topic_key: Some(secret_topic.clone()),
        },
        1_767_230_003,
    )?;
    assert!(first_note.redacted);
    assert!(
        !first_note
            .topic_key
            .as_ref()
            .is_some_and(|t| t.as_str().contains(raw_secret))
    );

    let second_note = write_confirmed_note(
        &pool,
        &exclusion,
        &redactor,
        &NoteWriteRequest {
            cwd: repo.clone(),
            scope_kind: NoteScopeKind::Repo,
            title: None,
            text: "Second rotated token note".to_owned(),
            topic_key: Some(secret_topic),
        },
        1_767_230_004,
    )?;
    let listed = rsvu_experience::list_confirmed_notes_with_conn(
        &ro,
        &rsvu_experience::NoteListRequest {
            cwd: repo,
            include_global: true,
            global_only: false,
            limit: 10,
        },
    )?;
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].decision_id, second_note.decision_id);
    assert!(
        !listed[0]
            .topic_key
            .as_ref()
            .is_some_and(|t| t.as_str().contains(raw_secret))
    );
    Ok(())
}

#[test]
fn cross_project_recall_preserves_action_backed_matches() -> Result<(), Box<dyn std::error::Error>>
{
    let tmp = tempfile::tempdir()?;
    let repo_a = tmp.path().join("repo-act-a");
    let repo_b = tmp.path().join("repo-act-b");
    std::fs::create_dir_all(&repo_a)?;
    std::fs::create_dir_all(&repo_b)?;
    let scope_b = rsvu_core::resolve_scope(&repo_b)?;
    let db_path = tmp.path().join("xproj-action.db");
    let (pool, ro) = open_test_pool(&db_path)?;

    pool.with_writer(|conn| {
        let tx = conn.transaction().map_err(seed_err)?;
        tx.execute(
            "INSERT INTO sessions (host, source_id, session_id, repo_id, worktree_id, subpath, started_at, updated_at, pending_recompute)
             VALUES ('codex', 'src-xb', 'sess-act-b', ?1, ?2, NULL, 1000, 1000, 0)",
            params![scope_b.repo_id.as_str(), scope_b.worktree_id.as_str()],
        )
        .map_err(seed_err)?;
        tx.execute(
            "INSERT INTO messages (host, source_id, session_id, message_id, repo_id, worktree_id, turn_seq, role, created_at, byte_offset, byte_len, content_hash, redacted_content, summary)
             VALUES ('codex', 'src-xb', 'sess-act-b', 'm-xb', ?1, ?2, 0, 'assistant', 1000, 0, 20, 'hxb', 'Run the verification suite now.', 'Run the verification suite now.')",
            params![scope_b.repo_id.as_str(), scope_b.worktree_id.as_str()],
        )
        .map_err(seed_err)?;
        tx.execute(
            "INSERT INTO actions (host, source_id, session_id, action_id, repo_id, worktree_id, turn_seq, action_kind, rel_path, command_name, exit_code, reverted, evidence_offset, created_at)
             VALUES ('codex', 'src-xb', 'sess-act-b', 'act-xb', ?1, ?2, 0, 'command', NULL, 'cargo test --locked', 0, 0, 0, 1000)",
            params![scope_b.repo_id.as_str(), scope_b.worktree_id.as_str()],
        )
        .map_err(seed_err)?;
        tx.commit().map_err(seed_err)?;
        Ok(())
    })?;

    let scoped_b = recall_with_conn(
        &ro,
        &RecallQueryRequest {
            cwd: repo_b,
            host: "cli".to_owned(),
            session_id: SessionId::parse("cli-xb")?,
            query: "cargo".to_owned(),
            limit: 10,
            offset: 0,
            include_global_rules: true,
            allow_cross_project: false,
            harness_filter: None,
            since_unix: None,
        },
    )?;
    assert_eq!(scoped_b.hits.len(), 1);
    assert_eq!(scoped_b.hits[0].session_id.as_str(), "sess-act-b");

    let xproj = recall_with_conn(
        &ro,
        &RecallQueryRequest {
            cwd: repo_a,
            host: "cli".to_owned(),
            session_id: SessionId::parse("cli-xa")?,
            query: "cargo".to_owned(),
            limit: 10,
            offset: 0,
            include_global_rules: true,
            allow_cross_project: true,
            harness_filter: None,
            since_unix: None,
        },
    )?;
    assert_eq!(xproj.hits.len(), 1);
    assert_eq!(xproj.hits[0].session_id.as_str(), "sess-act-b");
    Ok(())
}
