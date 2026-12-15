//! Stage 1 M1 gate tests: cross-project zero pollution, 2x/5x frozen noise scaling (`O(1)` scan
//! & `VmStep`), and fault-injected crash/NOMEM/truncate recovery idempotency (`DRS-198`).

use rusqlite::{StatementStatus, params};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Command;

use rsvu_core::{ByteOffset, MessageId, RsvuError, SessionId, SourceId, TurnSeq, resolve_scope};
use rsvu_experience::{
    IngestExtractMode, ProjectExperienceEngine, ProjectQueryRequest, QueryMode, WindowBudget,
    commit_ingest_and_experience_atomic, ingest_codex_file_and_extract,
    scoped_active_decisions_sql,
};
use rsvu_ingest::{
    ExclusionPolicy, IngestFaultHook, IngestOptions, Redactor, fts5_code_zh_callback,
    ingest_codex_jsonl_file_with_options,
};
use rsvu_storage::schema::read_project_version;
use rsvu_storage::{
    CustomTokenizer, MemoryBudget, SourceBatch, SourceCursor, StagedMessage, StagedSession,
    StoragePool, TokenizerKind, verify_fts_integrity,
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
        let name = src_path.file_name().map_or_else(
            || "f.jsonl".to_owned(),
            |n| n.to_string_lossy().into_owned(),
        );
        let opts = IngestOptions {
            default_workdir: Some(def_dir.to_path_buf()),
            path_prefix_remap: Some((PathBuf::from("/workspace"), mat_root.clone())),
            ..IngestOptions::default()
        };
        let _ = ingest_codex_file_and_extract(
            &pool,
            &src_path,
            &SourceId::parse(&name)?,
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
    let measure_b_vm = || -> Result<(i32, i32), RsvuError> {
        pool.with_reader(|r| {
            let mut st = r
                .prepare(scoped_active_decisions_sql(false))
                .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
            let _rows = {
                let it = st
                    .query_map(
                        params![scope_b.repo_id.as_str(), scope_b.worktree_id.as_str()],
                        |row| row.get::<_, String>(0),
                    )
                    .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
                it.collect::<Result<Vec<_>, _>>()
                    .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?
            };
            Ok((
                st.get_status(StatementStatus::VmStep),
                st.get_status(StatementStatus::FullscanStep),
            ))
        })
    };

    let (base_vm, base_full) = measure_b_vm()?;
    assert_eq!(base_full, 0);

    for rel in [
        "scale_noise/2x/noise_batch_01.jsonl",
        "scale_noise/2x/noise_batch_02.jsonl",
        "scale_noise/2x/noise_batch_03.jsonl",
    ] {
        ingest_frozen(rel, &dir_a)?;
    }
    let (vm_2x, full_2x) = measure_b_vm()?;
    assert_eq!(full_2x, 0);
    assert!(
        vm_2x <= base_vm + 32,
        "2x VmStep grew: {base_vm} -> {vm_2x}"
    );

    for idx in 1..=12_u32 {
        ingest_frozen(
            &format!("scale_noise/5x/noise_batch_{idx:02}.jsonl"),
            &dir_a,
        )?;
    }
    let (vm_5x, full_5x) = measure_b_vm()?;
    assert_eq!(full_5x, 0);
    assert!(
        vm_5x <= base_vm + 32,
        "5x VmStep grew: {base_vm} -> {vm_5x}"
    );

    // Ensure Project B version never changed across all 2x/5x unrelated noise ingestion.
    let b_ver_after_noise =
        pool.with_reader(|r| read_project_version(r, &scope_b.repo_id, &scope_b.worktree_id))?;
    assert_eq!(b_ver_after_noise, b_ver_initial);
    Ok(())
}

#[test]
fn crash_fault_injection_half_line_truncation_and_replay_remain_idempotent()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let repo = tmp.path().join("crash-repo");
    fs::create_dir_all(repo.join(".git"))?;
    let scope = resolve_scope(&repo)?;
    let exclusion = ExclusionPolicy::with_standard_defaults();
    let redactor = Redactor::new_default()?;

    let jsonl = tmp.path().join("crash.jsonl");
    let lines = [
        serde_json::json!({
            "timestamp": "2026-12-10T10:00:00Z",
            "type": "session_meta",
            "payload": { "session_id": "s-crash", "cwd": repo.to_string_lossy() }
        })
        .to_string(),
        serde_json::json!({
            "timestamp": "2026-12-10T10:00:01Z",
            "role": "user",
            "id": "m-1",
            "content": "以后统一使用 rule:crash-a：事务必须原子提交"
        })
        .to_string(),
        serde_json::json!({
            "timestamp": "2026-12-10T10:00:02Z",
            "role": "user",
            "id": "m-2",
            "content": "暂时放弃方案 rule:crash-b 的旧写法"
        })
        .to_string(),
        serde_json::json!({
            "timestamp": "2026-12-10T10:00:03Z",
            "role": "user",
            "id": "m-3",
            "content": "明确恢复使用 rule:crash-b，以后统一以 rule:crash-b 为准"
        })
        .to_string(),
    ];

    // Write 3 complete lines + truncated partial 4th line on a valid UTF-8 boundary.
    let full_prefix = lines[..3].join("\n") + "\n";
    let split_idx = lines[3]
        .char_indices()
        .map(|(i, _)| i)
        .rfind(|&i| i > 0 && i <= 28)
        .unwrap_or(10);
    let half_tail = &lines[3][..split_idx];
    fs::write(&jsonl, format!("{full_prefix}{half_tail}"))?;

    let opts_small_batch = IngestOptions {
        batch_size: 1,
        default_workdir: Some(repo.clone()),
        ..IngestOptions::default()
    };
    let src = SourceId::parse("crash.jsonl")?;

    // Baseline clean ingestion on another DB with complete file.
    let full_jsonl = tmp.path().join("clean.jsonl");
    fs::write(&full_jsonl, lines.join("\n") + "\n")?;
    let pool_clean = open_pool(&tmp.path().join("clean.db"))?;
    let _ = ingest_codex_file_and_extract(
        &pool_clean,
        &full_jsonl,
        &src,
        &scope,
        &exclusion,
        &redactor,
        100,
        &opts_small_batch,
        IngestExtractMode::OfflineCatchup { segment_turns: 4 },
        WindowBudget::default(),
    )?;

    // Faulty ingestion: ingest initial data, then modify line-1 prefix and trigger an aborted reconciliation.
    let pool_crash = open_pool(&tmp.path().join("crashed.db"))?;
    let seed_jsonl = tmp.path().join("crash-seed.jsonl");
    fs::write(
        &seed_jsonl,
        [
            serde_json::json!({
                "timestamp": "2026-12-10T09:59:00Z",
                "type": "session_meta",
                "payload": { "session_id": "s-old", "cwd": repo.to_string_lossy() }
            })
            .to_string(),
            lines[1].clone(),
            lines[2].clone(),
        ]
        .join("\n")
            + "\n",
    )?;
    let _ = ingest_codex_jsonl_file_with_options(
        &pool_crash,
        &seed_jsonl,
        &src,
        &scope,
        &exclusion,
        &redactor,
        99,
        &opts_small_batch,
    )?;
    let aborted = ingest_codex_jsonl_file_with_options(
        &pool_crash,
        &full_jsonl,
        &src,
        &scope,
        &exclusion,
        &redactor,
        100,
        &IngestOptions {
            fault_hook: IngestFaultHook::AbortAfterFirstReconcileBatch,
            ..opts_small_batch.clone()
        },
    );
    assert!(aborted.is_err());

    // Now write 4th-line completion after truncated resume, starting from truncated `jsonl`:
    let truncated_recovery = tmp.path().join("crash-trunc.jsonl");
    fs::write(&truncated_recovery, format!("{full_prefix}{half_tail}"))?;
    let mut crashed_half = ingest_codex_file_and_extract(
        &pool_crash,
        &truncated_recovery,
        &src,
        &scope,
        &exclusion,
        &redactor,
        101,
        &opts_small_batch,
        IngestExtractMode::OfflineCatchup { segment_turns: 4 },
        WindowBudget::default(),
    )?;
    assert!(crashed_half.pending_incomplete_bytes > 0);

    OpenOptions::new()
        .append(true)
        .open(&truncated_recovery)?
        .write_all((lines[3][split_idx..].to_owned() + "\n").as_bytes())?;

    crashed_half = ingest_codex_file_and_extract(
        &pool_crash,
        &truncated_recovery,
        &src,
        &scope,
        &exclusion,
        &redactor,
        102,
        &opts_small_batch,
        IngestExtractMode::OfflineCatchup { segment_turns: 4 },
        WindowBudget::default(),
    )?;
    assert_eq!(crashed_half.pending_incomplete_bytes, 0);

    // Duplicate replay at EOF must produce identical counts (no duplicate rows).
    let _ = ingest_codex_file_and_extract(
        &pool_crash,
        &truncated_recovery,
        &src,
        &scope,
        &exclusion,
        &redactor,
        103,
        &opts_small_batch,
        IngestExtractMode::OfflineCatchup { segment_turns: 4 },
        WindowBudget::default(),
    )?;
    pool_crash.with_writer(verify_fts_integrity)?;

    type DbSnap = (i64, i64, Vec<(Option<String>, String)>);
    let snap_counts = |p: &StoragePool| -> Result<DbSnap, RsvuError> {
        p.with_reader(|r| {
            let m_cnt: i64 = r
                .query_row("SELECT COUNT(*) FROM messages", [], |row| row.get(0))
                .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
            let c_cnt: i64 = r
                .query_row("SELECT COUNT(*) FROM experience_candidates", [], |row| {
                    row.get(0)
                })
                .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
            let mut st = r
                .prepare("SELECT topic_key, status FROM decisions ORDER BY topic_key, status")
                .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
            let decs = st
                .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
                .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
            Ok((m_cnt, c_cnt, decs))
        })
    };
    assert_eq!(snap_counts(&pool_crash)?, snap_counts(&pool_clean)?);
    Ok(())
}
