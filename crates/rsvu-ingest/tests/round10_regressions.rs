//! Deterministic Round-10 regression tests covering:
//! - Newly excluded source paths purging prior messages, actions, and FTS5 entries
//! - Explicit `default_workdir` validation/exclusion for cwd-less sessions
//! - Strict cross-worktree confirmed-decision filtering rejecting unconfirmed negations

use std::fs::{self, OpenOptions};
use std::io::Write;

use rsvu_core::{ByteOffset, MessageId, RsvuError, SessionId, SourceId, TurnSeq, resolve_scope};
use rsvu_ingest::{
    ExclusionPolicy, IngestOptions, Redactor, fts5_code_zh_callback, ingest_codex_jsonl_file,
    ingest_codex_jsonl_file_with_options, search_frozen_scope_top5,
};
use rsvu_storage::{
    CustomTokenizer, MemoryBudget, SourceBatch, SourceCursor, StagedMessage, StagedSession,
    StoragePool, TokenizerKind, commit_source_batch, verify_fts_integrity,
};

fn open_code_zh_pool(path: &std::path::Path) -> Result<StoragePool, RsvuError> {
    StoragePool::open_with_tokenizer(
        path,
        MemoryBudget::default(),
        TokenizerKind::RsvuCodeZhV1,
        Some(CustomTokenizer {
            name: "rsvu_code_zh",
            callback: fts5_code_zh_callback,
        }),
    )
}

#[test]
fn round10_newly_excluded_source_file_purges_prior_messages_actions_and_fts()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let db_path = tmp.path().join("r10_source_purge.db");
    let repo = tmp.path().join("repo");
    let source_dir = tmp.path().join("codex_logs/team_a");
    fs::create_dir_all(repo.join(".git"))?;
    fs::create_dir_all(&source_dir)?;
    let scope = resolve_scope(&repo)?;
    let redactor = Redactor::new_default()?;
    let policy_allow = ExclusionPolicy::with_standard_defaults();
    let src = SourceId::parse("team-a.jsonl")?;
    let jsonl = source_dir.join("team-a.jsonl");

    let lines = [
        serde_json::json!({
            "timestamp": "2026-12-10T16:00:00Z",
            "type": "session_meta",
            "payload": { "session_id": "sess-src", "cwd": repo.to_string_lossy() }
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T16:00:01Z",
            "type": "response_item",
            "payload": { "type": "message", "id": "m-src-1", "role": "user", "content": [{"type": "input_text", "text": "SOURCE_PURGE_CANARY indexed initially"}] }
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T16:00:02Z",
            "type": "response_item",
            "payload": {
                "type": "function_call",
                "call_id": "c-src-1",
                "name": "exec_command",
                "arguments": "{\"cmd\":\"cargo test\"}"
            }
        }),
    ];
    fs::write(
        &jsonl,
        lines
            .iter()
            .map(|v| v.to_string())
            .collect::<Vec<_>>()
            .join("\n")
            + "\n",
    )?;

    let pool = open_code_zh_pool(&db_path)?;
    let out1 = ingest_codex_jsonl_file(&pool, &jsonl, &src, &scope, &policy_allow, &redactor, 700)?;
    assert_eq!(
        (out1.commit.messages_upserted, out1.commit.actions_upserted),
        (1, 1)
    );

    // Tighten source policy excluding `source_dir` -> MUST purge messages, actions, sessions, and FTS5!
    let mut policy_deny = ExclusionPolicy::with_standard_defaults();
    policy_deny.add_excluded_prefix("BAN_SOURCE_DIR", &source_dir);
    let out2 = ingest_codex_jsonl_file(&pool, &jsonl, &src, &scope, &policy_deny, &redactor, 701)?;
    assert!(out2.excluded);
    assert!(out2.reconciled);
    assert!(out2.commit.messages_deleted >= 1);
    pool.with_writer(verify_fts_integrity)?;

    pool.with_reader(|r| {
        let msgs: i64 = r
            .query_row("SELECT COUNT(*) FROM messages", [], |row| row.get(0))
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        let acts: i64 = r
            .query_row("SELECT COUNT(*) FROM actions", [], |row| row.get(0))
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        let sess: i64 = r
            .query_row("SELECT COUNT(*) FROM sessions", [], |row| row.get(0))
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        let fts_hits: i64 = r
            .query_row(
                "SELECT COUNT(*) FROM fts_messages WHERE fts_messages MATCH 'SOURCE_PURGE_CANARY'",
                [],
                |row| row.get(0),
            )
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        assert_eq!((msgs, acts, sess, fts_hits), (0, 0, 0, 0));
        Ok(())
    })?;

    // If later un-excluded, cleared cursor triggers full re-index back to 1 message + 1 action.
    let out3 = ingest_codex_jsonl_file(&pool, &jsonl, &src, &scope, &policy_allow, &redactor, 702)?;
    assert!(!out3.excluded);
    assert_eq!(
        (out3.commit.messages_upserted, out3.commit.actions_upserted),
        (1, 1)
    );
    Ok(())
}

#[test]
fn round10_default_workdir_exclusion_blocks_cwdless_sessions_and_purges_on_policy_tighten()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let db_path = tmp.path().join("r10_default_wd.db");
    let repo_a = tmp.path().join("repo_a");
    let repo_b = tmp.path().join("repo_b");
    let ssh_secret = tmp.path().join("vault/.ssh/id_ed25519");
    let alias_a = repo_a.join("alias");
    fs::create_dir_all(repo_a.join(".git"))?;
    fs::create_dir_all(repo_b.join(".git"))?;
    if let Some(parent) = ssh_secret.parent() {
        fs::create_dir_all(parent)?;
    }
    fs::write(&ssh_secret, "SECRET")?;
    #[cfg(unix)]
    std::os::unix::fs::symlink(&ssh_secret, &alias_a)?;

    let scope_a = resolve_scope(&repo_a)?;
    let scope_b = resolve_scope(&repo_b)?;
    let redactor = Redactor::new_default()?;
    let policy_v1 = ExclusionPolicy::with_standard_defaults();
    let src = SourceId::parse("r10-cwdless.jsonl")?;
    let jsonl = tmp.path().join("r10-cwdless.jsonl");

    // Cwd-less session + symlink `cat alias` evaluated against explicit `default_workdir = Some(repo_a)`.
    let batch1 = [
        serde_json::json!({
            "timestamp": "2026-12-10T16:10:00Z",
            "role": "user",
            "session_id": "s-cwdless",
            "id": "m-1",
            "content": "cwdless benign msg 1"
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T16:10:01Z",
            "type": "response_item",
            "session_id": "s-cwdless",
            "payload": {
                "type": "function_call",
                "call_id": "c-alias",
                "name": "exec_command",
                "arguments": "{\"cmd\":\"cat alias\"}"
            }
        }),
    ];
    fs::write(
        &jsonl,
        batch1
            .iter()
            .map(|v| v.to_string())
            .collect::<Vec<_>>()
            .join("\n")
            + "\n",
    )?;

    let pool = open_code_zh_pool(&db_path)?;
    let opts_a = IngestOptions {
        default_workdir: Some(repo_a.clone()),
        ..IngestOptions::default()
    };
    let out1 = ingest_codex_jsonl_file_with_options(
        &pool, &jsonl, &src, &scope_a, &policy_v1, &redactor, 710, &opts_a,
    )?;
    assert_eq!(
        (out1.commit.messages_upserted, out1.commit.actions_upserted),
        (1, 0)
    );

    // Exclude `repo_a` cleanly and append a cwd-less message -> reconciles, purges m-1, blocks m-2!
    let mut policy_v2 = ExclusionPolicy::with_standard_defaults();
    policy_v2.add_excluded_prefix("BAN_REPO_A", &repo_a);
    let m2 = serde_json::json!({
        "timestamp": "2026-12-10T16:10:02Z",
        "role": "user",
        "session_id": "s-cwdless",
        "id": "m-2",
        "content": "DEFAULT_WORKDIR_POLICY_LEAK"
    });
    OpenOptions::new()
        .append(true)
        .open(&jsonl)?
        .write_all(format!("{m2}\n").as_bytes())?;
    let out2 = ingest_codex_jsonl_file_with_options(
        &pool, &jsonl, &src, &scope_a, &policy_v2, &redactor, 711, &opts_a,
    )?;
    assert!(out2.reconciled);
    assert_eq!(out2.commit.messages_upserted, 0);
    pool.with_writer(verify_fts_integrity)?;
    pool.with_reader(|r| {
        let count: i64 = r
            .query_row("SELECT COUNT(*) FROM messages", [], |row| row.get(0))
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        assert_eq!(count, 0);
        Ok(())
    })?;

    // Separate file starting with excluded `default_workdir = Some(ssh_dir)`:
    // cwd-less sessions fail closed, while explicit allowed `repo_b` session succeeds!
    let ssh_dir = tmp.path().join("vault/.ssh");
    let src_b = SourceId::parse("r10-cwdless-b.jsonl")?;
    let jsonl_b = tmp.path().join("r10-cwdless-b.jsonl");
    let lines_b = [
        serde_json::json!({
            "timestamp": "2026-12-10T16:15:00Z",
            "role": "user",
            "session_id": "s-no-cwd",
            "id": "m-blocked",
            "content": "BLOCKED_DEFAULT_SSH"
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T16:15:01Z",
            "type": "session_meta",
            "payload": { "session_id": "s-explicit-b", "cwd": repo_b.to_string_lossy() }
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T16:15:02Z",
            "role": "user",
            "id": "m-allowed-b",
            "content": "explicit repo_b still allowed"
        }),
    ];
    fs::write(
        &jsonl_b,
        lines_b
            .iter()
            .map(|v| v.to_string())
            .collect::<Vec<_>>()
            .join("\n")
            + "\n",
    )?;
    let out_b = ingest_codex_jsonl_file_with_options(
        &pool,
        &jsonl_b,
        &src_b,
        &scope_b,
        &policy_v1,
        &redactor,
        712,
        &IngestOptions {
            default_workdir: Some(ssh_dir.clone()),
            ..IngestOptions::default()
        },
    )?;
    assert_eq!(out_b.commit.messages_upserted, 1);

    // Unchanged policy (`policy_v1`) switching `default_workdir` (`repo_a` -> `.ssh` at EOF & append -> back to `repo_a`).
    let switch_pool = open_code_zh_pool(&tmp.path().join("r10_switch.db"))?;
    let src_c = SourceId::parse("r10-switch.jsonl")?;
    let jsonl_c = tmp.path().join("r10-switch.jsonl");
    let c1 = serde_json::json!({
        "timestamp": "2026-12-10T16:20:00Z",
        "role": "user",
        "session_id": "s-switch",
        "id": "m-sw-1",
        "content": "switch initial allowed message SWITCH_TOKEN_ALPHA"
    });
    fs::write(&jsonl_c, format!("{c1}\n"))?;
    let opts_ssh = IngestOptions {
        default_workdir: Some(ssh_dir),
        ..IngestOptions::default()
    };
    let sw1 = ingest_codex_jsonl_file_with_options(
        &switch_pool,
        &jsonl_c,
        &src_c,
        &scope_a,
        &policy_v1,
        &redactor,
        713,
        &opts_a,
    )?;
    assert_eq!(sw1.commit.messages_upserted, 1);

    let sw2 = ingest_codex_jsonl_file_with_options(
        &switch_pool,
        &jsonl_c,
        &src_c,
        &scope_a,
        &policy_v1,
        &redactor,
        714,
        &opts_ssh,
    )?;
    assert!(sw2.reconciled);
    assert_eq!(sw2.commit.messages_upserted, 0);
    switch_pool.with_writer(verify_fts_integrity)?;
    switch_pool.with_reader(|r| {
        let msgs: i64 = r
            .query_row("SELECT COUNT(*) FROM messages", [], |row| row.get(0))
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        let fts: i64 = r
            .query_row(
                "SELECT COUNT(*) FROM fts_messages WHERE fts_messages MATCH 'SWITCH_TOKEN_ALPHA'",
                [],
                |row| row.get(0),
            )
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        assert_eq!((msgs, fts), (0, 0));
        Ok(())
    })?;

    let c2 = serde_json::json!({
        "timestamp": "2026-12-10T16:20:01Z",
        "role": "user",
        "session_id": "s-switch",
        "id": "m-sw-2",
        "content": "switch appended blocked message SWITCH_TOKEN_BETA"
    });
    OpenOptions::new()
        .append(true)
        .open(&jsonl_c)?
        .write_all(format!("{c2}\n").as_bytes())?;
    let sw3 = ingest_codex_jsonl_file_with_options(
        &switch_pool,
        &jsonl_c,
        &src_c,
        &scope_a,
        &policy_v1,
        &redactor,
        715,
        &opts_ssh,
    )?;
    assert_eq!(sw3.commit.messages_upserted, 0);
    switch_pool.with_reader(|r| {
        let msgs: i64 = r
            .query_row("SELECT COUNT(*) FROM messages", [], |row| row.get(0))
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        let fts: i64 = r
            .query_row(
                "SELECT COUNT(*) FROM fts_messages WHERE fts_messages MATCH 'SWITCH_TOKEN_ALPHA OR SWITCH_TOKEN_BETA'",
                [],
                |row| row.get(0),
            )
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        assert_eq!((msgs, fts), (0, 0));
        Ok(())
    })?;

    let sw4 = ingest_codex_jsonl_file_with_options(
        &switch_pool,
        &jsonl_c,
        &src_c,
        &scope_a,
        &policy_v1,
        &redactor,
        716,
        &opts_a,
    )?;
    assert!(sw4.reconciled);
    assert_eq!(sw4.commit.messages_upserted, 2);
    switch_pool.with_writer(verify_fts_integrity)?;
    Ok(())
}

#[test]
fn round10_cross_worktree_search_rejects_unconfirmed_negated_statements()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let pool = open_code_zh_pool(&tmp.path().join("r10_confirmed.db"))?;
    let wt_main = tmp.path().join("repo_main");
    let wt_feat = tmp.path().join("repo_feat");
    fs::create_dir_all(wt_main.join(".git"))?;
    fs::create_dir_all(&wt_feat)?;
    fs::write(
        wt_feat.join(".git"),
        format!(
            "gitdir: {}\n",
            wt_main.join(".git/worktrees/feat").display()
        ),
    )?;
    fs::create_dir_all(wt_main.join(".git/worktrees/feat"))?;
    fs::write(wt_main.join(".git/worktrees/feat/commondir"), "../..\n")?;
    fs::write(
        wt_main.join(".git/worktrees/feat/gitdir"),
        format!("{}\n", wt_feat.join(".git").display()),
    )?;

    let scope_main = resolve_scope(&wt_main)?;
    let scope_feat = resolve_scope(&wt_feat)?;
    assert_eq!(scope_main.repo_id, scope_feat.repo_id);

    let mk_msg = |id: &str, seq: u32, text: &str| -> Result<StagedMessage, RsvuError> {
        Ok(StagedMessage {
            session_id: SessionId::parse("sess-main")?,
            message_id: MessageId::parse(id)?,
            repo_id: scope_main.repo_id.clone(),
            worktree_id: scope_main.worktree_id.clone(),
            subpath: None,
            turn_seq: TurnSeq::new(seq),
            role: "user".to_owned(),
            created_at: 1_700_000_000,
            byte_offset: ByteOffset::new(u64::from(seq) * 100),
            byte_len: 100,
            content_hash: format!("h-{id}"),
            redacted_content: text.to_owned(),
            summary: text.to_owned(),
        })
    };

    let msgs = vec![
        mk_msg(
            "m-unconfirmed-neg1",
            1,
            "尚未确认是否采用本地缓存兜底，暂没有拍板权限校验规则",
        )?,
        mk_msg("m-unconfirmed-neg2", 2, "关于权限校验未确认规则，还在讨论")?,
        mk_msg(
            "m-confirmed-ok",
            3,
            "拍板确认：权限校验规则统一以后端返回为准",
        )?,
        mk_msg("m-pending-ask", 4, "请确认：权限校验规则是否改为本地缓存")?,
        mk_msg("m-pending-todo", 5, "待确认：权限校验规则临时兜底方案")?,
    ];
    let sess = StagedSession {
        session_id: SessionId::parse("sess-main")?,
        repo_id: scope_main.repo_id.clone(),
        worktree_id: scope_main.worktree_id.clone(),
        subpath: None,
        timestamp: 1_700_000_000,
    };
    let cursor = SourceCursor {
        file_identity: "synth".to_owned(),
        byte_offset: ByteOffset::new(500),
        fingerprint: "fp".to_owned(),
        parser_version: 9,
        db_cursor: None,
    };
    pool.with_writer(|w| {
        commit_source_batch(
            w,
            "codex",
            &SourceId::parse("synth.jsonl")?,
            &SourceBatch {
                sessions: &[sess],
                messages: &msgs,
                actions: &[],
                action_exit_updates: &[],
                new_cursor: &cursor,
                now_unix: 1_700_000_000,
                reconcile_full_source: false,
            },
        )?;
        Ok(())
    })?;

    let top5 = pool.with_reader(|r| {
        search_frozen_scope_top5(
            r,
            &scope_feat,
            scope_main.worktree_id.as_str(),
            true,
            "权限校验规则",
        )
    })?;
    assert_eq!(
        top5,
        vec![("sess-main".to_owned(), "m-confirmed-ok".to_owned())]
    );
    Ok(())
}
