//! Integration regressions and EQP audits for high-frequency FTS5 bounding (`DRS-219`).

use std::fs;
use std::path::Path;

use rsvu_core::{ResolvedScope, RsvuError, SessionId, resolve_scope};
use rsvu_experience::{
    ScopedSearchRequest, scoped_fts_anchor_rowid_sql, scoped_fts_bounded_anchored_sql,
    scoped_fts_bounded_sql, search_project_with_conn,
};
use rsvu_ingest::fts5_code_zh_callback;
use rsvu_storage::{
    CustomTokenizer, MemoryBudget, StoragePool, TokenizerKind,
    open_readonly_query_connection_with_tokenizer,
};
use rusqlite::params;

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

fn open_ro(db_path: &Path) -> Result<rusqlite::Connection, RsvuError> {
    open_readonly_query_connection_with_tokenizer(
        db_path,
        4096,
        1000,
        Some(CustomTokenizer {
            name: "rsvu_code_zh",
            callback: fts5_code_zh_callback,
        }),
    )
}

fn wal_len(db_path: &Path) -> u64 {
    let mut os = db_path.as_os_str().to_os_string();
    os.push("-wal");
    fs::metadata(Path::new(&os)).map_or(0, |m| m.len())
}

#[allow(clippy::too_many_arguments)]
fn insert_msg(
    conn: &rusqlite::Connection,
    scope: &ResolvedScope,
    sess: &str,
    mid: &str,
    seq: i64,
    ts: i64,
    role: &str,
    body: &str,
) -> Result<(), RsvuError> {
    conn.execute(
        "INSERT OR IGNORE INTO sessions (
            host, source_id, session_id, repo_id, worktree_id, subpath, started_at, updated_at, pending_recompute
         ) VALUES ('codex', 'src-219', ?1, ?2, ?3, NULL, ?4, ?4, 0)",
        params![sess, scope.repo_id.as_str(), scope.worktree_id.as_str(), ts],
    )
    .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
    conn.execute(
        "INSERT INTO messages (
            host, source_id, session_id, message_id, repo_id, worktree_id,
            turn_seq, role, created_at, byte_offset, byte_len, content_hash, redacted_content, summary
         ) VALUES ('codex', 'src-219', ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, 'h', ?10, ?10)",
        params![
            sess,
            mid,
            scope.repo_id.as_str(),
            scope.worktree_id.as_str(),
            seq,
            role,
            ts,
            seq * 100,
            i64::try_from(body.len()).unwrap_or(0),
            body
        ],
    )
    .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
    Ok(())
}

#[test]
fn bounded_and_anchored_eqp_avoid_full_messages_and_evidence_scans()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let db_path = tmp.path().join("eqp219.db");
    let pool = open_pool(&db_path)?;
    let ro = open_ro(&db_path)?;

    let assert_plan = |sql: &str, expected_fts_op: &str, anchored: bool| -> Result<(), RsvuError> {
        let eqp_sql = format!("EXPLAIN QUERY PLAN {sql}");
        let mut st = ro
            .prepare(&eqp_sql)
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        let row_mapper = |r: &rusqlite::Row<'_>| r.get::<_, String>(3);
        let details: Vec<String> = if anchored {
            st.query_map(
                params!["\"error\"", "r1", "w1", 5000_i64, 2048_i64],
                row_mapper,
            )
        } else {
            st.query_map(params!["\"error\"", "r1", "w1", 2048_i64], row_mapper)
        }
        .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;

        let joined = details.join("\n");
        assert!(
            joined.contains(expected_fts_op),
            "expected {expected_fts_op} in EQP:\n{joined}"
        );
        let fw_pos = details
            .iter()
            .position(|d| d.contains("SCAN fw"))
            .ok_or_else(|| RsvuError::SelfCheckFailed(format!("missing SCAN fw:\n{joined}")))?;
        let m_pos = details
            .iter()
            .position(|d| d.contains("SEARCH m USING INTEGER PRIMARY KEY"))
            .ok_or_else(|| RsvuError::SelfCheckFailed(format!("missing m PK:\n{joined}")))?;
        assert!(fw_pos < m_pos, "expected SCAN fw before m PK:\n{joined}");
        assert!(
            joined.contains("idx_decision_evidence_msg"),
            "expected idx_decision_evidence_msg:\n{joined}"
        );
        assert!(
            !joined.contains("SCAN m") && !joined.contains("SCAN de2"),
            "unexpected table scan in EQP:\n{joined}"
        );
        Ok(())
    };

    assert_plan(
        scoped_fts_bounded_sql(),
        "VIRTUAL TABLE INDEX 192:M1",
        false,
    )?;
    assert_plan(
        scoped_fts_bounded_anchored_sql(),
        "VIRTUAL TABLE INDEX 192:M1<",
        true,
    )?;

    let anchor_eqp = format!("EXPLAIN QUERY PLAN {}", scoped_fts_anchor_rowid_sql());
    let mut st = ro.prepare(&anchor_eqp)?;
    let anchor_details: Vec<String> = st
        .query_map(params!["r1", "w1"], |r| r.get::<_, String>(3))?
        .collect::<Result<Vec<_>, _>>()?;
    let anchor_joined = anchor_details.join("\n");
    assert!(
        anchor_joined.contains("COVERING INDEX idx_messages_scope_id"),
        "expected covering idx_messages_scope_id in EQP:\n{anchor_joined}"
    );
    assert!(
        !anchor_joined.contains("USE TEMP B-TREE"),
        "unexpected TEMP B-TREE in anchor rowid EQP:\n{anchor_joined}"
    );

    drop(pool);
    Ok(())
}

#[test]
fn highfreq_cross_threshold_recall_drowned_repo_sparse_fallback_and_zero_writes()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let base = fs::canonicalize(tmp.path())?;
    let repo_old = base.join("repo-old");
    let repo_sparse = base.join("repo-sparse");
    let repo_noise = base.join("repo-noise");
    for d in [&repo_old, &repo_sparse, &repo_noise] {
        fs::create_dir_all(d)?;
    }
    let scope_old = resolve_scope(&repo_old)?;
    let scope_sparse = resolve_scope(&repo_sparse)?;
    let scope_noise = resolve_scope(&repo_noise)?;

    let db_path = base.join("scale219.db");
    let pool = open_pool(&db_path)?;

    pool.with_writer(|conn| {
        let tx = conn
            .transaction()
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;

        // 1. Seed repo_old (oldest rowids 1..=8) + one superseded decision message.
        for i in 1..=6_i64 {
            insert_msg(
                &tx,
                &scope_old,
                "s-old",
                &format!("m-old-{i}"),
                i,
                1_700_000_000 + i,
                "user",
                &format!("error cargo failed in legacy target oldtok_{i}"),
            )?;
        }
        insert_msg(
            &tx,
            &scope_old,
            "s-old",
            "m-old-sup",
            7,
            1_700_000_007,
            "user",
            "error cargo supold_hidden should be filtered by superseded decision",
        )?;
        insert_msg(
            &tx,
            &scope_old,
            "s-old",
            "m-old-mix",
            8,
            1_700_000_008,
            "user",
            "error trace for unique_tok_drs219 inside legacy repo",
        )?;
        tx.execute(
            "INSERT INTO decisions (
                decision_id, scope_kind, repo_id, worktree_id, topic_key,
                confirmation_state, status, superseded_by, valid_from, valid_until, rule_version, summary_text
             ) VALUES ('dec-sup-old', 'repo', ?1, ?2, NULL, 'inferred', 'superseded', NULL, 1700000007, NULL, 1, 'obsolete')",
            params![scope_old.repo_id.as_str(), scope_old.worktree_id.as_str()],
        )
        .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        tx.execute(
            "INSERT INTO decision_evidence (
                decision_id, host, source_id, session_id, message_id, evidence_offset, created_at
             ) VALUES ('dec-sup-old', 'codex', 'src-219', 's-old', 'm-old-sup', 700, 1700000007)",
            [],
        )
        .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;

        // 2. Seed repo_sparse oldest 4 hits before 3,500 cross-repo noise messages.
        for i in 1..=4_i64 {
            insert_msg(
                &tx,
                &scope_sparse,
                "s-sp",
                &format!("m-sp-old-{i}"),
                i,
                1_700_000_100 + i,
                "user",
                &format!("error cargo sparse oldest item sparse_{i}"),
            )?;
        }

        // 3. Seed 3,500 noise messages (> 2,048 budget) in repo_noise containing `error` & `cargo`.
        for i in 1..=3_500_i64 {
            insert_msg(
                &tx,
                &scope_noise,
                "s-noise",
                &format!("m-noise-{i}"),
                i,
                1_700_010_000 + i,
                "assistant",
                &format!("error cargo noise item {i} noiseonly_marker"),
            )?;
        }

        // 4. Seed 1 newest message in repo_sparse *after* all noise so its newest rowid jumps into Step 2d.
        insert_msg(
            &tx,
            &scope_sparse,
            "s-sp",
            "m-sp-new",
            5,
            1_700_090_000,
            "assistant",
            "unrelated summary without keyword",
        )?;

        tx.execute("INSERT INTO fts_messages(fts_messages) VALUES('rebuild')", [])
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        tx.commit()
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        Ok(())
    })?;
    drop(pool);

    let ro = open_ro(&db_path)?;
    let before = (fs::metadata(&db_path)?.len(), wal_len(&db_path));

    let make_req =
        |cwd: &Path, query: &str, limit: usize| -> Result<ScopedSearchRequest, RsvuError> {
            Ok(ScopedSearchRequest {
                cwd: cwd.to_path_buf(),
                host: "codex".to_owned(),
                session_id: SessionId::parse("q-219")?,
                query: query.to_owned(),
                limit,
                include_global_rules: false,
            })
        };

    // A. Noise repo single high-freq term works & never leaks old/sparse markers.
    let noise_res = search_project_with_conn(&ro, &make_req(&repo_noise, "error", 10)?)?;
    assert_eq!(noise_res.hits.len(), 10);
    assert!(
        noise_res
            .hits
            .iter()
            .all(|h| !h.summary_text.contains("oldtok_"))
    );

    // B. Drowned legacy repo (> 2,048 newer noise rows) still hits via Step 2c anchor_id jump.
    let old_res = search_project_with_conn(&ro, &make_req(&repo_old, "error", 10)?)?;
    assert!(
        old_res
            .hits
            .iter()
            .any(|h| h.summary_text.contains("oldtok_")),
        "expected repo_old hits after cross-repo drown, got: {:?}",
        old_res.hits
    );
    assert!(
        old_res
            .hits
            .iter()
            .all(|h| !h.summary_text.contains("noiseonly_marker")
                && !h.summary_text.contains("supold_hidden")),
        "unexpected leak or superseded hit in repo_old: {:?}",
        old_res.hits
    );

    // C. Interleaved sparse repo with 1 newest unrelated row still finds old high-freq hits via Step 2d.
    let sparse_res = search_project_with_conn(&ro, &make_req(&repo_sparse, "cargo", 10)?)?;
    assert_eq!(
        sparse_res
            .hits
            .iter()
            .filter(|h| h.summary_text.contains("sparse_"))
            .count(),
        4,
        "expected all 4 sparse hits via recent scope fallback: {:?}",
        sparse_res.hits
    );

    // D. Mixed high-freq + selective rare term uses Step 2a exact narrowing.
    let mix_res =
        search_project_with_conn(&ro, &make_req(&repo_old, "error unique_tok_drs219", 5)?)?;
    assert!(
        mix_res
            .hits
            .iter()
            .any(|h| h.summary_text.contains("unique_tok_drs219")),
        "expected Step 2a selective hit: {:?}",
        mix_res.hits
    );

    let after = (fs::metadata(&db_path)?.len(), wal_len(&db_path));
    assert_eq!(
        before, after,
        "read-only high-freq searches must write 0 bytes"
    );
    Ok(())
}

#[test]
fn late_imported_older_timestamp_session_is_not_truncated_by_created_at_anchor()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let base = fs::canonicalize(tmp.path())?;
    let repo_target = base.join("repo-late-import");
    let repo_noise = base.join("repo-late-noise");
    fs::create_dir_all(&repo_target)?;
    fs::create_dir_all(&repo_noise)?;
    let scope_target = resolve_scope(&repo_target)?;
    let scope_noise = resolve_scope(&repo_noise)?;

    let db_path = base.join("late219.db");
    let pool = open_pool(&db_path)?;
    pool.with_writer(|conn| {
        let tx = conn
            .transaction()
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;

        // 1. First ingest 520 newer-dated unrelated messages in target scope (smaller rowids, higher created_at).
        for i in 1..=520_i64 {
            insert_msg(
                &tx,
                &scope_target,
                "s-newer",
                &format!("m-newer-{i}"),
                i,
                1_750_000_000 + i,
                "assistant",
                &format!("unrelated newer status note {i}"),
            )?;
        }
        // 2. Then backfill an older-timestamped session matching `error` (higher rowid, lower created_at).
        insert_msg(
            &tx,
            &scope_target,
            "s-backfill",
            "m-backfill-1",
            1,
            1_600_000_001,
            "user",
            "error late_backfill_marker older timestamp ingested after newer rows",
        )?;
        // 3. Then ingest 2,500 matching `error` noise messages in another repository (> 2,048 budget).
        for i in 1..=2_500_i64 {
            insert_msg(
                &tx,
                &scope_noise,
                "s-noise",
                &format!("m-noise-{i}"),
                i,
                1_760_000_000 + i,
                "assistant",
                &format!("error cross repo noise {i}"),
            )?;
        }
        tx.execute(
            "INSERT INTO fts_messages(fts_messages) VALUES('rebuild')",
            [],
        )
        .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        tx.commit()
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        Ok(())
    })?;
    drop(pool);

    let ro = open_ro(&db_path)?;
    let res = search_project_with_conn(
        &ro,
        &ScopedSearchRequest {
            cwd: repo_target,
            host: "codex".to_owned(),
            session_id: SessionId::parse("q-late-219")?,
            query: "error".to_owned(),
            limit: 5,
            include_global_rules: false,
        },
    )?;
    assert!(
        res.hits
            .iter()
            .any(|h| h.summary_text.contains("late_backfill_marker")),
        "max-rowid anchor must find backfilled old-timestamp row with higher rowid: {:?}",
        res.hits
    );
    Ok(())
}
