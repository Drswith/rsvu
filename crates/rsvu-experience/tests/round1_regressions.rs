//! Regression coverage for PR #6 Round-1 findings (indexed zero-full-scan queries,
//! 2x/5x unrelated scaling, cross-project session switch, UTF-8 byte budget, repeated confirmations,
//! scoped privacy purge, and atomic real Codex JSONL catch-up & incremental append).

use rusqlite::{StatementStatus, params};
use std::fs;
use std::path::Path;

use rsvu_core::{
    ByteOffset, MessageId, ResolvedScope, RsvuError, SessionId, SourceId, TurnSeq, resolve_scope,
};
use rsvu_experience::{
    IngestExtractMode, ProjectExperienceEngine, ProjectQueryRequest, QueryMode, WindowBudget,
    commit_ingest_and_experience_atomic, scoped_active_decisions_sql,
    tighten_privacy_purge_path_prefix,
};
use rsvu_ingest::fts5_code_zh_callback;
use rsvu_storage::schema::read_project_version;
use rsvu_storage::{
    CustomTokenizer, MemoryBudget, SourceBatch, SourceCursor, StagedMessage, StagedSession,
    StoragePool, TokenizerKind, verify_fts_integrity,
};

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

fn mk_msg(
    scope: &ResolvedScope,
    sid: &str,
    seq: u32,
    off_seed: u64,
    text: &str,
    ts: i64,
) -> Result<StagedMessage, RsvuError> {
    Ok(StagedMessage {
        session_id: SessionId::parse(sid)?,
        message_id: MessageId::parse(&format!("{sid}-m{seq}-{off_seed}"))?,
        repo_id: scope.repo_id.clone(),
        worktree_id: scope.worktree_id.clone(),
        subpath: scope.subpath.clone(),
        turn_seq: TurnSeq::new(seq),
        role: "user".to_owned(),
        created_at: ts,
        byte_offset: ByteOffset::new(off_seed),
        byte_len: 100,
        content_hash: format!("h-{sid}-{seq}-{off_seed}-{text}"),
        redacted_content: text.to_owned(),
        summary: text.to_owned(),
    })
}

fn mk_sess(scope: &ResolvedScope, sid: &str, ts: i64) -> Result<StagedSession, RsvuError> {
    Ok(StagedSession {
        session_id: SessionId::parse(sid)?,
        repo_id: scope.repo_id.clone(),
        worktree_id: scope.worktree_id.clone(),
        subpath: scope.subpath.clone(),
        timestamp: ts,
    })
}

fn mk_cursor(off: u64, tag: &str) -> SourceCursor {
    SourceCursor {
        file_identity: "r1:1".to_owned(),
        byte_offset: ByteOffset::new(off),
        fingerprint: tag.to_owned(),
        parser_version: 9,
        db_cursor: None,
    }
}

#[test]
fn scoped_query_plan_never_scans_decisions_and_2x_5x_noise_keeps_scan_constant()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let dir_b = tmp.path().join("proj-b");
    let dir_c = tmp.path().join("proj-c");
    fs::create_dir_all(dir_b.join(".git"))?;
    fs::create_dir_all(dir_c.join(".git"))?;
    let scope_b = resolve_scope(&dir_b)?;
    let scope_c = resolve_scope(&dir_c)?;

    let pool = open_pool(&tmp.path().join("plan.db"))?;
    for inc_glob in [false, true] {
        let eqp_sql = format!(
            "EXPLAIN QUERY PLAN {}",
            scoped_active_decisions_sql(inc_glob)
        );
        let plans = pool.with_reader(|r| {
            let mut st = r
                .prepare(&eqp_sql)
                .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
            let rows = st
                .query_map(["repo-x", "wt-x"], |row| row.get::<_, String>(3))
                .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
            rows.collect::<Result<Vec<_>, _>>()
                .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))
        })?;
        let joined = plans.join("\n");
        assert!(
            joined.contains("USING INDEX idx_decisions_repo_confirmed"),
            "repo branch must use idx_decisions_repo_confirmed ({inc_glob}):\n{joined}"
        );
        assert!(
            joined.contains("USING INDEX idx_decisions_worktree_active"),
            "worktree branch must use idx_decisions_worktree_active ({inc_glob}):\n{joined}"
        );
        if inc_glob {
            assert!(
                joined.contains("USING INDEX idx_decisions_global_only_active"),
                "global branch must use partial idx_decisions_global_only_active:\n{joined}"
            );
        } else {
            assert!(
                !joined.contains("idx_decisions_global"),
                "local query must never touch global index:\n{joined}"
            );
        }
        assert!(
            !joined.contains("SCAN decisions"),
            "unexpected full table scan in EQP ({inc_glob}):\n{joined}"
        );
    }

    let measure_b_vm_steps = || -> Result<(i32, i32, usize), RsvuError> {
        pool.with_reader(|r| {
            let mut st = r
                .prepare(scoped_active_decisions_sql(false))
                .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
            let count = {
                let rows = st
                    .query_map(
                        params![scope_b.repo_id.as_str(), scope_b.worktree_id.as_str()],
                        |row| row.get::<_, String>(0),
                    )
                    .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
                rows.collect::<Result<Vec<_>, _>>()
                    .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?
                    .len()
            };
            Ok((
                st.get_status(StatementStatus::VmStep),
                st.get_status(StatementStatus::FullscanStep),
                count,
            ))
        })
    };

    // Seed Project B with 2 active rules.
    let _ = commit_ingest_and_experience_atomic(
        &pool,
        "codex",
        &SourceId::parse("b.jsonl")?,
        &SourceBatch {
            sessions: &[mk_sess(&scope_b, "sb", 10)?],
            messages: &[
                mk_msg(&scope_b, "sb", 1, 100, "以后统一以 B1 为准 rule:b-one", 10)?,
                mk_msg(&scope_b, "sb", 2, 200, "以后统一以 B2 为准 rule:b-two", 11)?,
            ],
            actions: &[],
            action_exit_updates: &[],
            new_cursor: &mk_cursor(200, "b0"),
            now_unix: 11,
            reconcile_full_source: false,
        },
        IngestExtractMode::OnlineAppend,
        WindowBudget::default(),
    )?;

    let engine = ProjectExperienceEngine::new();
    let measure_b_reload_scan = |step: u32| -> Result<u64, RsvuError> {
        let _ = commit_ingest_and_experience_atomic(
            &pool,
            "codex",
            &SourceId::parse("b-tick.jsonl")?,
            &SourceBatch {
                sessions: &[mk_sess(&scope_b, "sb-tick", 50 + i64::from(step))?],
                messages: &[mk_msg(
                    &scope_b,
                    "sb-tick",
                    step,
                    300 + u64::from(step),
                    "常规调试输出",
                    50 + i64::from(step),
                )?],
                actions: &[],
                action_exit_updates: &[],
                new_cursor: &mk_cursor(300 + u64::from(step), &format!("bt-{step}")),
                now_unix: 50 + i64::from(step),
                reconcile_full_source: false,
            },
            IngestExtractMode::OnlineAppend,
            WindowBudget::default(),
        )?;
        engine.reset_audit_counters();
        let _ = engine.query_project(
            &pool,
            &ProjectQueryRequest {
                cwd: dir_b.clone(),
                host: "codex".to_owned(),
                session_id: SessionId::parse("qb")?,
                prompt: format!("检查 rule:b-one 第{step}轮"),
                mode: QueryMode::HookPrompt,
                max_items: 5,
                max_context_chars: 1200,
                include_global_rules: false,
            },
        )?;
        let key_b = format!(
            "{}:{}",
            scope_b.repo_id.as_str(),
            scope_b.worktree_id.as_str()
        );
        Ok(engine
            .audit_snapshot()
            .experience_rows_scanned
            .get(&key_b)
            .copied()
            .unwrap_or(0))
    };

    let base_scan = measure_b_reload_scan(1)?;
    assert_eq!(base_scan, 2);
    let (base_vm, base_fullscan, base_rows) = measure_b_vm_steps()?;
    assert_eq!(base_rows, 2);
    assert_eq!(base_fullscan, 0);

    // Add 100 -> 200 -> 500 unrelated confirmed repo decisions in Project C;
    // Project B's scan count AND SQLite VmStep instruction count MUST stay O(1)!
    let mut seq_cursor = 1_u32;
    for (tick, batch_len) in (2_u32..).zip([100_u32, 100_u32, 300_u32]) {
        let msgs: Vec<StagedMessage> = (0..batch_len)
            .map(|offset| {
                let i = seq_cursor + offset;
                mk_msg(
                    &scope_c,
                    "sc",
                    i,
                    10_000 + u64::from(i),
                    &format!("以后 C 规则统一使用 rule:c-{i}"),
                    200 + i64::from(i),
                )
            })
            .collect::<Result<_, _>>()?;
        seq_cursor += batch_len;
        let _ = commit_ingest_and_experience_atomic(
            &pool,
            "codex",
            &SourceId::parse(&format!("c-{seq_cursor}.jsonl"))?,
            &SourceBatch {
                sessions: &[mk_sess(&scope_c, "sc", 200)?],
                messages: &msgs,
                actions: &[],
                action_exit_updates: &[],
                new_cursor: &mk_cursor(10_000 + u64::from(seq_cursor), &format!("c-{seq_cursor}")),
                now_unix: 300,
                reconcile_full_source: false,
            },
            IngestExtractMode::OnlineAppend,
            WindowBudget::default(),
        )?;
        assert_eq!(measure_b_reload_scan(tick)?, base_scan);
        let (vm_steps, fullscan, rows) = measure_b_vm_steps()?;
        assert_eq!(rows, 2);
        assert_eq!(fullscan, 0);
        assert!(
            vm_steps <= base_vm + 16,
            "SQLite VmStep grew with unrelated Project C history: base={base_vm}, at {seq_cursor}={vm_steps}"
        );
    }
    Ok(())
}

#[test]
fn repeated_confirmed_supersession_shared_evidence_digest_utf8_bytes_and_scope_purge()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let main_wt = tmp.path().join("wt-main");
    let feat_git = main_wt.join(".git/worktrees/feat");
    fs::create_dir_all(&feat_git)?;
    fs::write(feat_git.join("commondir"), "../..\n")?;
    let feat_wt = tmp.path().join("wt-feat");
    fs::create_dir_all(&feat_wt)?;
    fs::write(
        feat_wt.join(".git"),
        format!("gitdir: {}\n", feat_git.display()),
    )?;
    fs::write(
        feat_git.join("gitdir"),
        format!("{}\n", feat_wt.join(".git").display()),
    )?;

    let scope_main = resolve_scope(&main_wt)?;
    let scope_feat = resolve_scope(&feat_wt)?;
    let pool = open_pool(&tmp.path().join("reg1.db"))?;
    let engine = ProjectExperienceEngine::new();

    // P1-1 & P1-2: Confirmed A (t=10) -> Inferred Abandon (t=20) -> Identical Confirmed A (t=30)
    let _ = commit_ingest_and_experience_atomic(
        &pool,
        "codex",
        &SourceId::parse("rep.jsonl")?,
        &SourceBatch {
            sessions: &[mk_sess(&scope_main, "s-rep", 30)?],
            messages: &[
                mk_msg(
                    &scope_main,
                    "s-rep",
                    1,
                    100,
                    "以后统一使用 `cfg_retry` 退避",
                    10,
                )?,
                mk_msg(
                    &scope_main,
                    "s-rep",
                    2,
                    200,
                    "暂时放弃方案 `cfg_retry` 退避",
                    20,
                )?,
            ],
            actions: &[],
            action_exit_updates: &[],
            new_cursor: &mk_cursor(200, "r1"),
            now_unix: 20,
            reconcile_full_source: false,
        },
        IngestExtractMode::OnlineAppend,
        WindowBudget::default(),
    )?;
    let v_before = pool
        .with_reader(|r| read_project_version(r, &scope_feat.repo_id, &scope_feat.worktree_id))?;
    let _ = commit_ingest_and_experience_atomic(
        &pool,
        "codex",
        &SourceId::parse("rep2.jsonl")?,
        &SourceBatch {
            sessions: &[mk_sess(&scope_main, "s-rep2", 30)?],
            messages: &[mk_msg(
                &scope_main,
                "s-rep2",
                1,
                300,
                "以后统一使用 `cfg_retry` 退避",
                30,
            )?],
            actions: &[],
            action_exit_updates: &[],
            new_cursor: &mk_cursor(300, "r2"),
            now_unix: 30,
            reconcile_full_source: false,
        },
        IngestExtractMode::OnlineAppend,
        WindowBudget::default(),
    )?;
    let v_after = pool
        .with_reader(|r| read_project_version(r, &scope_feat.repo_id, &scope_feat.worktree_id))?;
    assert!(
        v_after.shared > v_before.shared,
        "adding identical confirmed evidence must bump shared_version"
    );
    let active_abandoned: i64 = pool.with_reader(|r| {
        r.query_row(
            "SELECT COUNT(*) FROM decisions WHERE topic_key = 'sym:cfg_retry' AND scope_kind = 'worktree' AND status = 'active'",
            [],
            |row| row.get(0),
        )
        .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))
    })?;
    assert_eq!(active_abandoned, 0);

    // P0-5 & P0-6: Purging path prefix on wt_main leaves wt_feat local inferred rule intact,
    // AND purges root-subpath session messages mentioning `packages/secret_dir/key.rs` from FTS!
    let _ = commit_ingest_and_experience_atomic(
        &pool,
        "codex",
        &SourceId::parse("leak.jsonl")?,
        &SourceBatch {
            sessions: &[
                mk_sess(&scope_main, "s-main-root", 40)?,
                mk_sess(&scope_feat, "s-feat-root", 41)?,
            ],
            messages: &[
                mk_msg(
                    &scope_main,
                    "s-main-root",
                    1,
                    400,
                    "以后统一使用 packages/secret_dir/key.rs",
                    40,
                )?,
                mk_msg(
                    &scope_feat,
                    "s-feat-root",
                    1,
                    500,
                    "暂时放弃方案 packages/secret_dir/key.rs",
                    41,
                )?,
            ],
            actions: &[],
            action_exit_updates: &[],
            new_cursor: &mk_cursor(500, "lk"),
            now_unix: 41,
            reconcile_full_source: false,
        },
        IngestExtractMode::OnlineAppend,
        WindowBudget::default(),
    )?;
    let _ = tighten_privacy_purge_path_prefix(
        &pool,
        &scope_main.repo_id,
        &scope_main.worktree_id,
        "packages/secret_dir",
    )?;
    pool.with_writer(verify_fts_integrity)?;
    let fts_hits: i64 = pool.with_reader(|r| {
        r.query_row(
            "SELECT COUNT(*) FROM fts_messages WHERE fts_messages MATCH 'secret_dir'",
            [],
            |row| row.get(0),
        )
        .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))
    })?;
    assert_eq!(
        fts_hits, 1,
        "only wt_feat's message remains; wt_main's message & FTS are gone"
    );
    let feat_resp = engine.query_project(
        &pool,
        &ProjectQueryRequest {
            cwd: feat_wt,
            host: "codex".to_owned(),
            session_id: SessionId::parse("qf")?,
            prompt: "packages/secret_dir/key.rs".to_owned(),
            mode: QueryMode::HookPrompt,
            max_items: 5,
            max_context_chars: 1200,
            include_global_rules: false,
        },
    )?;
    assert_eq!(feat_resp.items.len(), 1);

    // P1-4: 60 Chinese chars = 180 UTF-8 bytes > 100 byte cap even though char_len=60 < 100!
    let cjk_text = format!("拍板确认：规则 rule:cjk-limit {}", "中".repeat(50));
    assert!(cjk_text.chars().count() < 100 && cjk_text.len() > 120);
    let (_, w_cjk) = commit_ingest_and_experience_atomic(
        &pool,
        "codex",
        &SourceId::parse("cjk.jsonl")?,
        &SourceBatch {
            sessions: &[mk_sess(&scope_main, "s-cjk", 60)?],
            messages: &[mk_msg(&scope_main, "s-cjk", 1, 600, &cjk_text, 60)?],
            actions: &[],
            action_exit_updates: &[],
            new_cursor: &mk_cursor(600, "cjk"),
            now_unix: 60,
            reconcile_full_source: false,
        },
        IngestExtractMode::OnlineAppend,
        WindowBudget {
            recent_turns: 4,
            max_tool_output_bytes: 64,
            max_candidate_span_turns: 2,
            max_online_window_bytes: 120,
        },
    )?;
    assert!(w_cjk[0].deferred_over_budget);
    Ok(())
}
