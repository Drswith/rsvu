//! Regression coverage for the 5 composite SQLite indexes added to eliminate
//! quadratic scans during segmented long-session extraction and topic merging.

use rusqlite::params;
use std::path::Path;

use rsvu_core::RsvuError;
use rsvu_experience::scoped_active_decisions_sql;
use rsvu_ingest::fts5_code_zh_callback;
use rsvu_storage::schema::init_schema;
use rsvu_storage::{CustomTokenizer, MemoryBudget, StoragePool, TokenizerKind};

const NEW_INDEXES: [&str; 5] = [
    "idx_actions_session_turn",
    "idx_actions_evidence_offset",
    "idx_candidates_repo_status_topic",
    "idx_candidates_evidence_offset",
    "idx_decisions_repo_scope_topic",
];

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

fn explain_plan(pool: &StoragePool, sql: &str, bind: &[&str]) -> Result<String, RsvuError> {
    let eqp_sql = format!("EXPLAIN QUERY PLAN {sql}");
    let rows = pool.with_reader(|r| {
        let mut st = r
            .prepare(&eqp_sql)
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        let mapped = st
            .query_map(rusqlite::params_from_iter(bind.iter()), |row| {
                row.get::<_, String>(3)
            })
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        mapped
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))
    })?;
    Ok(rows.join("\n"))
}

#[test]
fn five_composite_indexes_exist_recreate_idempotently_and_drive_hot_query_plans()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let pool = open_pool(&tmp.path().join("indexes.db"))?;

    // 1. All 5 indexes exist after fresh init_schema and are recreated if dropped on existing v1 DB.
    for idx in NEW_INDEXES {
        let count: i64 = pool.with_reader(|r| {
            r.query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type = 'index' AND name = ?1",
                params![idx],
                |row| row.get(0),
            )
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))
        })?;
        assert_eq!(count, 1, "missing index {idx} after initial schema init");
    }

    pool.with_writer(|w| {
        w.execute_batch(
            "DROP INDEX IF EXISTS idx_actions_session_turn;
             DROP INDEX IF EXISTS idx_actions_evidence_offset;
             DROP INDEX IF EXISTS idx_candidates_repo_status_topic;
             DROP INDEX IF EXISTS idx_candidates_evidence_offset;
             DROP INDEX IF EXISTS idx_decisions_repo_scope_topic;",
        )
        .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        init_schema(w)
    })?;
    for idx in NEW_INDEXES {
        let count: i64 = pool.with_reader(|r| {
            r.query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type = 'index' AND name = ?1",
                params![idx],
                |row| row.get(0),
            )
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))
        })?;
        assert_eq!(
            count, 1,
            "init_schema did not recreate {idx} on existing v1 DB"
        );
    }

    // 2. load_window_turns actions query uses idx_actions_session_turn without TEMP B-TREE.
    let actions_plan = explain_plan(
        &pool,
        "SELECT turn_seq, action_id FROM actions
         WHERE host = ?1 AND source_id = ?2 AND session_id = ?3
           AND repo_id = ?4 AND worktree_id = ?5 AND turn_seq >= ?6 AND turn_seq <= ?7
         ORDER BY turn_seq ASC, id ASC",
        &["codex", "src-1", "sess-1", "repo-1", "wt-1", "0", "32"],
    )?;
    assert!(
        actions_plan.contains("USING INDEX idx_actions_session_turn"),
        "expected idx_actions_session_turn in:\n{actions_plan}"
    );
    assert!(
        !actions_plan.contains("TEMP B-TREE"),
        "unexpected TEMP B-TREE sort in:\n{actions_plan}"
    );

    // 3. for_each_topic_candidate uses idx_candidates_repo_status_topic + idx_actions_evidence_offset.
    let topic_cand_plan = explain_plan(
        &pool,
        "SELECT c.repo_id
         FROM experience_candidates c
         LEFT JOIN messages m
           ON m.host = c.host AND m.source_id = c.source_id
          AND m.session_id = c.session_id AND m.byte_offset = c.evidence_offset
         LEFT JOIN actions a
           ON a.host = c.host AND a.source_id = c.source_id
          AND a.session_id = c.session_id AND a.evidence_offset = c.evidence_offset
         WHERE c.repo_id = ?1 AND c.status = 'active'
           AND c.candidate_kind LIKE 'confirmed:%' AND c.topic_key = ?2",
        &["repo-1", "cfg:topic_1"],
    )?;
    assert!(
        topic_cand_plan.contains("idx_candidates_repo_status_topic"),
        "expected idx_candidates_repo_status_topic in:\n{topic_cand_plan}"
    );
    assert!(
        topic_cand_plan.contains("idx_messages_evidence_offset"),
        "expected idx_messages_evidence_offset in:\n{topic_cand_plan}"
    );
    assert!(
        topic_cand_plan.contains("idx_actions_evidence_offset"),
        "expected idx_actions_evidence_offset in:\n{topic_cand_plan}"
    );

    // 4. Decision delete & digest snapshot use idx_decisions_repo_scope_topic.
    let delete_dec_plan = explain_plan(
        &pool,
        "DELETE FROM decisions WHERE repo_id = ?1 AND scope_kind = 'repo' AND topic_key = ?2",
        &["repo-1", "cfg:topic_1"],
    )?;
    assert!(
        delete_dec_plan.contains("idx_decisions_repo_scope_topic"),
        "expected idx_decisions_repo_scope_topic in:\n{delete_dec_plan}"
    );

    let digest_plan = explain_plan(
        &pool,
        "SELECT d.decision_id FROM decisions d
         LEFT JOIN decision_evidence e ON e.decision_id = d.decision_id
         WHERE d.repo_id = ?1 AND d.scope_kind = 'repo' AND d.topic_key IS ?2",
        &["repo-1", "cfg:topic_1"],
    )?;
    assert!(
        digest_plan.contains("idx_decisions_repo_scope_topic"),
        "expected idx_decisions_repo_scope_topic in:\n{digest_plan}"
    );

    // 5. Evidence-offset candidate lookup uses idx_candidates_evidence_offset.
    let cand_off_plan = explain_plan(
        &pool,
        "SELECT turn_seq FROM experience_candidates
         WHERE host = ?1 AND source_id = ?2 AND session_id = ?3 AND evidence_offset = ?4",
        &["codex", "src-1", "sess-1", "128"],
    )?;
    assert!(
        cand_off_plan.contains("idx_candidates_evidence_offset"),
        "expected idx_candidates_evidence_offset in:\n{cand_off_plan}"
    );

    // 6. Existing active-decision retrieval plans remain untouched by the new index.
    for inc_glob in [false, true] {
        let active_plan = explain_plan(
            &pool,
            scoped_active_decisions_sql(inc_glob),
            &["repo-1", "wt-1"],
        )?;
        assert!(
            active_plan.contains("USING INDEX idx_decisions_repo_confirmed"),
            "repo branch must still use idx_decisions_repo_confirmed:\n{active_plan}"
        );
        assert!(
            active_plan.contains("USING INDEX idx_decisions_worktree_active"),
            "worktree branch must still use idx_decisions_worktree_active:\n{active_plan}"
        );
        if inc_glob {
            assert!(
                active_plan.contains("USING INDEX idx_decisions_global_only_active"),
                "global branch must still use idx_decisions_global_only_active:\n{active_plan}"
            );
        }
    }

    Ok(())
}
