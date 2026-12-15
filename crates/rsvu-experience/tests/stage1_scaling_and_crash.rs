//! Stage 1 M1 gate tests: cross-project zero pollution and 2x/5x frozen noise scaling
//! (`O(1)` scan, `EXPLAIN QUERY PLAN` index audit, and `VmStep` stability) (`DRS-198`).

use rusqlite::{StatementStatus, params};
use std::path::{Path, PathBuf};
use std::process::Command;

use rsvu_core::{ByteOffset, MessageId, RsvuError, SessionId, SourceId, TurnSeq, resolve_scope};
use rsvu_experience::{
    IngestExtractMode, ProjectExperienceEngine, ProjectQueryRequest, QueryMode,
    ScopedSearchRequest, WindowBudget, commit_ingest_and_experience_atomic,
    ingest_codex_file_and_extract, scoped_active_decisions_sql, scoped_fts_search_sql,
    search_project_with_conn,
};
use rsvu_ingest::{ExclusionPolicy, IngestOptions, Redactor, fts5_code_zh_callback};
use rsvu_storage::schema::read_project_version;
use rsvu_storage::{
    CustomTokenizer, MemoryBudget, SourceBatch, SourceCursor, StagedMessage, StagedSession,
    StoragePool, TokenizerKind,
};

fn frozen_v1_root() -> Result<PathBuf, Box<dyn std::error::Error>> {
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    Ok(manifest_dir
        .parent()
        .and_then(Path::parent)
        .ok_or("cannot locate workspace root")?
        .join("fixtures/frozen/v1"))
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
fn frozen_cross_project_zero_pollution_and_2x_5x_scaling_keep_constant_complexity()
-> Result<(), Box<dyn std::error::Error>> {
    let frozen = frozen_v1_root()?;
    let tmp = tempfile::tempdir()?;
    let ws_root = tmp.path().join("ws");
    let mat = Command::new("bash")
        .arg(frozen.join("workspaces/materialize_git_skeleton.sh"))
        .arg(&ws_root)
        .output()?;
    assert!(mat.status.success());
    let topo: serde_json::Value = serde_json::from_slice(&mat.stdout)?;
    let mat_root = PathBuf::from(topo["root"].as_str().ok_or("missing root")?);
    let dir_a = PathBuf::from(topo["proj_a_main_order"].as_str().ok_or("missing a")?);
    let dir_a_wt2 = PathBuf::from(topo["proj_a_wt_feature"].as_str().ok_or("missing wt2")?);
    let dir_b = PathBuf::from(topo["proj_b_independent"].as_str().ok_or("missing b")?);
    let dir_gamma = PathBuf::from(topo["proj_b_same_name"].as_str().ok_or("missing gamma")?);

    let scope_a = resolve_scope(&dir_a)?;
    let scope_b = resolve_scope(&dir_b)?;
    let pool = open_pool(&tmp.path().join("scale.db"))?;
    let exclusion = ExclusionPolicy::with_standard_defaults();
    let redactor = Redactor::new_default()?;

    let ingest_frozen = |rel: &str, def_dir: &Path| -> Result<(), RsvuError> {
        let def_scope = resolve_scope(def_dir)?;
        let src_path = frozen.join("sources/codex").join(rel);
        let opts = IngestOptions {
            default_workdir: Some(def_dir.to_path_buf()),
            path_prefix_remap: Some((PathBuf::from("/workspace"), mat_root.clone())),
            ..IngestOptions::default()
        };
        let _ = ingest_codex_file_and_extract(
            &pool,
            &src_path,
            &SourceId::parse(rel)?,
            &def_scope,
            &exclusion,
            &redactor,
            1_700_002_000,
            &opts,
            IngestExtractMode::OfflineCatchup { segment_turns: 32 },
            WindowBudget::default(),
        )?;
        Ok(())
    };

    ingest_frozen("project_a/wt_main/sess_a_001_decisions.jsonl", &dir_a)?;
    ingest_frozen("project_a/wt_main/sess_a_002_lifecycle.jsonl", &dir_a)?;
    ingest_frozen("project_a/wt_feature/sess_a_wt2_local.jsonl", &dir_a_wt2)?;
    ingest_frozen("project_b/wt_main/sess_b_001_baseline.jsonl", &dir_b)?;
    ingest_frozen(
        "project_b/same_name_collision/sess_b_collision.jsonl",
        &dir_gamma,
    )?;

    // Warm up both A and B, then reset audit counters.
    let engine = ProjectExperienceEngine::new();
    let query_b = |prompt: &str| -> Result<rsvu_experience::HookPromptResponse, RsvuError> {
        engine.query_project(
            &pool,
            &ProjectQueryRequest {
                cwd: dir_b.clone(),
                host: "codex".to_owned(),
                session_id: SessionId::parse("audit-b")?,
                prompt: prompt.to_owned(),
                mode: QueryMode::HookPrompt,
                max_items: 5,
                max_context_chars: 1200,
                include_global_rules: false,
            },
        )
    };
    let query_a = |prompt: &str| -> Result<rsvu_experience::HookPromptResponse, RsvuError> {
        engine.query_project(
            &pool,
            &ProjectQueryRequest {
                cwd: dir_a.clone(),
                host: "codex".to_owned(),
                session_id: SessionId::parse("audit-a")?,
                prompt: prompt.to_owned(),
                mode: QueryMode::HookPrompt,
                max_items: 5,
                max_context_chars: 1200,
                include_global_rules: false,
            },
        )
    };
    let warm_a = query_a("订单资格 qualification.rs")?;
    let warm_b = query_b("webhook-hmac-sha256")?;
    assert!(!warm_a.cache_hit && !warm_b.cache_hit);
    let b_ver_initial =
        pool.with_reader(|r| read_project_version(r, &scope_b.repo_id, &scope_b.worktree_id))?;
    engine.reset_audit_counters();

    // Repeatedly mutate ONLY Project A and verify B stays untouched (`reloads[B]==0`, `scanned[B]==0`).
    for step in 1..=5_u32 {
        let _ = commit_ingest_and_experience_atomic(
            &pool,
            "codex",
            &SourceId::parse("a-live-append.jsonl")?,
            &SourceBatch {
                sessions: &[StagedSession {
                    session_id: SessionId::parse("sess-a-live")?,
                    repo_id: scope_a.repo_id.clone(),
                    worktree_id: scope_a.worktree_id.clone(),
                    subpath: scope_a.subpath.clone(),
                    timestamp: 1_700_003_000 + i64::from(step),
                }],
                messages: &[StagedMessage {
                    session_id: SessionId::parse("sess-a-live")?,
                    message_id: MessageId::parse(&format!("m-live-{step}"))?,
                    repo_id: scope_a.repo_id.clone(),
                    worktree_id: scope_a.worktree_id.clone(),
                    subpath: scope_a.subpath.clone(),
                    turn_seq: TurnSeq::new(step),
                    role: "user".to_owned(),
                    created_at: 1_700_003_000 + i64::from(step),
                    byte_offset: ByteOffset::new(u64::from(step) * 100),
                    byte_len: 50,
                    content_hash: format!("hl-{step}"),
                    redacted_content: format!("确认规则 rule:live-a-{step}：追加演进 #{step}"),
                    summary: "live".to_owned(),
                }],
                actions: &[],
                action_exit_updates: &[],
                new_cursor: &SourceCursor {
                    file_identity: "live:1".to_owned(),
                    byte_offset: ByteOffset::new(u64::from(step) * 100),
                    fingerprint: format!("lf-{step}"),
                    parser_version: 9,
                    db_cursor: None,
                },
                now_unix: 1_700_003_000 + i64::from(step),
                reconcile_full_source: false,
            },
            IngestExtractMode::OnlineAppend,
            WindowBudget::default(),
        )?;
        let _ = query_a("订单资格 qualification.rs")?;
        let b_res = query_b("webhook-hmac-sha256")?;
        assert!(b_res.cache_hit);
        assert_eq!(b_res.project_version, b_ver_initial);
    }
    let key_b = format!(
        "{}:{}",
        scope_b.repo_id.as_str(),
        scope_b.worktree_id.as_str()
    );
    let snap = engine.audit_snapshot();
    assert_eq!(
        snap.cache_reloads_by_project
            .get(&key_b)
            .copied()
            .unwrap_or(0),
        0
    );
    assert_eq!(
        snap.experience_rows_scanned
            .get(&key_b)
            .copied()
            .unwrap_or(0),
        0
    );

    // Measure 1x -> 2x -> 5x scaling using frozen `scale_noise` corpora.
    let db_totals = || -> Result<(i64, i64, i64, i64), RsvuError> {
        pool.with_reader(|r| {
            let m: i64 = r
                .query_row("SELECT COUNT(*) FROM messages", [], |row| row.get(0))
                .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
            let s: i64 = r
                .query_row("SELECT COUNT(*) FROM sessions", [], |row| row.get(0))
                .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
            let sp: i64 = r
                .query_row("SELECT COUNT(*) FROM source_progress", [], |row| row.get(0))
                .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
            let d: i64 = r
                .query_row("SELECT COUNT(*) FROM decisions", [], |row| row.get(0))
                .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
            Ok((m, s, sp, d))
        })
    };
    let eqp_details: Vec<String> = pool.with_reader(|r| {
        let mut st = r
            .prepare(&format!("EXPLAIN QUERY PLAN {}", scoped_fts_search_sql()))
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        let rows = st
            .query_map(
                params![
                    "\"webhook\"",
                    scope_b.repo_id.as_str(),
                    scope_b.worktree_id.as_str()
                ],
                |row| row.get::<_, String>(3),
            )
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        rows.collect::<Result<Vec<_>, _>>()
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))
    })?;
    let eqp_joined = eqp_details.join("\n");
    assert!(
        eqp_joined.contains("idx_decision_evidence_msg"),
        "expected idx_decision_evidence_msg in EQP:\n{eqp_joined}"
    );
    assert!(
        !eqp_joined.contains("SCAN de2") && !eqp_joined.contains("SCAN m"),
        "unexpected table scan in EQP:\n{eqp_joined}"
    );

    let measure_b_vm = || -> Result<(i32, i32, i32, i32), RsvuError> {
        pool.with_reader(|r| {
            let mut st_dec = r
                .prepare(scoped_active_decisions_sql(false))
                .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
            let _rows = {
                let it = st_dec
                    .query_map(
                        params![scope_b.repo_id.as_str(), scope_b.worktree_id.as_str()],
                        |row| row.get::<_, String>(0),
                    )
                    .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
                it.collect::<Result<Vec<_>, _>>()
                    .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?
            };
            let mut st_fts = r
                .prepare(scoped_fts_search_sql())
                .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
            let _fts_rows = {
                let it = st_fts
                    .query_map(
                        params![
                            "\"webhook\"",
                            scope_b.repo_id.as_str(),
                            scope_b.worktree_id.as_str()
                        ],
                        |row| row.get::<_, String>(0),
                    )
                    .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
                it.collect::<Result<Vec<_>, _>>()
                    .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?
            };
            Ok((
                st_dec.get_status(StatementStatus::VmStep),
                st_dec.get_status(StatementStatus::FullscanStep),
                st_fts.get_status(StatementStatus::VmStep),
                st_fts.get_status(StatementStatus::FullscanStep),
            ))
        })
    };

    let (msgs_1x, sess_1x, src_1x, decs_1x) = db_totals()?;
    let (base_vm, base_full, base_fts_vm, base_fts_full) = measure_b_vm()?;
    assert_eq!(base_full, 0);
    assert_eq!(base_fts_full, 0);

    for rel in [
        "scale_noise/2x/noise_batch_01.jsonl",
        "scale_noise/2x/noise_batch_02.jsonl",
        "scale_noise/2x/noise_batch_03.jsonl",
    ] {
        ingest_frozen(rel, &dir_a)?;
    }
    let (msgs_2x, sess_2x, src_2x, decs_2x) = db_totals()?;
    assert!(
        msgs_2x > msgs_1x && sess_2x > sess_1x && src_2x == src_1x + 3 && decs_2x == decs_1x,
        "2x counts unexpected: 1x=({msgs_1x},{sess_1x},{src_1x},{decs_1x}) 2x=({msgs_2x},{sess_2x},{src_2x},{decs_2x})"
    );
    let (vm_2x, full_2x, fts_vm_2x, fts_full_2x) = measure_b_vm()?;
    assert_eq!(full_2x, 0);
    assert_eq!(fts_full_2x, 0);
    assert!(
        vm_2x <= base_vm + 32,
        "2x VmStep grew: {base_vm} -> {vm_2x}"
    );
    assert!(
        fts_vm_2x <= base_fts_vm + 32,
        "2x FTS VmStep grew: {base_fts_vm} -> {fts_vm_2x}"
    );

    for idx in 1..=12_u32 {
        ingest_frozen(
            &format!("scale_noise/5x/noise_batch_{idx:02}.jsonl"),
            &dir_a,
        )?;
    }
    let (msgs_5x, sess_5x, src_5x, decs_5x) = db_totals()?;
    assert!(
        msgs_5x > msgs_2x && sess_5x > sess_2x && src_5x == src_2x + 12 && decs_5x == decs_1x,
        "5x counts unexpected: 2x=({msgs_2x},{sess_2x},{src_2x},{decs_2x}) 5x=({msgs_5x},{sess_5x},{src_5x},{decs_5x})"
    );
    let (vm_5x, full_5x, fts_vm_5x, fts_full_5x) = measure_b_vm()?;
    assert_eq!(full_5x, 0);
    assert_eq!(fts_full_5x, 0);
    assert!(
        vm_5x <= base_vm + 32,
        "5x VmStep grew: {base_vm} -> {vm_5x}"
    );
    assert!(
        fts_vm_5x <= base_fts_vm + 32,
        "5x FTS VmStep grew: {base_fts_vm} -> {fts_vm_5x}"
    );

    let b_search_5x = pool.with_reader(|r| {
        search_project_with_conn(
            r,
            &ScopedSearchRequest {
                cwd: dir_b.clone(),
                host: "codex".to_owned(),
                session_id: SessionId::parse("audit-b-search")?,
                query: "webhook-hmac-sha256".to_owned(),
                limit: 5,
                include_global_rules: false,
            },
        )
    })?;
    assert!(!b_search_5x.hits.is_empty());

    // Ensure Project B version never changed across all 2x/5x unrelated noise ingestion.
    let b_ver_after_noise =
        pool.with_reader(|r| read_project_version(r, &scope_b.repo_id, &scope_b.worktree_id))?;
    assert_eq!(b_ver_after_noise, b_ver_initial);
    Ok(())
}
