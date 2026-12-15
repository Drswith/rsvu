//! Concurrency isolation test verifying per-request `AuditSnapshot` accuracy.

use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::thread;

use rsvu_core::{
    ByteOffset, MessageId, ResolvedScope, RsvuError, SessionId, SourceId, TurnSeq, resolve_scope,
};
use rsvu_experience::{
    AuditSnapshot, IngestExtractMode, ProjectExperienceEngine, ProjectQueryRequest, QueryMode,
    WindowBudget, commit_ingest_and_experience_atomic,
};
use rsvu_ingest::fts5_code_zh_callback;
use rsvu_storage::{
    CustomTokenizer, MemoryBudget, SourceBatch, SourceCursor, StagedMessage, StagedSession,
    StoragePool, TokenizerKind,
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

fn seed_confirmed_rules(
    pool: &StoragePool,
    scope: &ResolvedScope,
    sess_name: &str,
    rules: &[&str],
) -> Result<(), RsvuError> {
    let mut messages = Vec::with_capacity(rules.len());
    for (idx, rule) in rules.iter().enumerate() {
        let seq = u32::try_from(idx + 1).unwrap_or(u32::MAX);
        messages.push(StagedMessage {
            session_id: SessionId::parse(sess_name)?,
            message_id: MessageId::parse(&format!("{sess_name}-m{seq}"))?,
            repo_id: scope.repo_id.clone(),
            worktree_id: scope.worktree_id.clone(),
            subpath: scope.subpath.clone(),
            turn_seq: TurnSeq::new(seq),
            role: "user".to_owned(),
            created_at: 1_700_000_000 + i64::from(seq),
            byte_offset: ByteOffset::new(u64::from(seq) * 200),
            byte_len: 120,
            content_hash: format!("hash-{sess_name}-{seq}"),
            redacted_content: (*rule).to_owned(),
            summary: (*rule).to_owned(),
        });
    }
    let last_seq = u32::try_from(rules.len()).unwrap_or(1);
    let sess = StagedSession {
        session_id: SessionId::parse(sess_name)?,
        repo_id: scope.repo_id.clone(),
        worktree_id: scope.worktree_id.clone(),
        subpath: scope.subpath.clone(),
        timestamp: 1_700_000_010,
    };
    let cur = SourceCursor {
        file_identity: format!("file:{sess_name}"),
        byte_offset: ByteOffset::new(u64::from(last_seq) * 200),
        fingerprint: format!("fp-{sess_name}"),
        parser_version: 9,
        db_cursor: None,
    };
    let src = SourceId::parse(&format!("{sess_name}.jsonl"))?;
    let batch = SourceBatch {
        sessions: std::slice::from_ref(&sess),
        messages: &messages,
        actions: &[],
        action_exit_updates: &[],
        new_cursor: &cur,
        now_unix: 1_700_000_010,
        reconcile_full_source: false,
    };
    let _ = commit_ingest_and_experience_atomic(
        pool,
        "codex",
        &src,
        &batch,
        IngestExtractMode::OnlineAppend,
        WindowBudget::default(),
    )?;
    Ok(())
}

#[test]
fn concurrent_audited_queries_isolate_per_request_audit_snapshots()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let repo_a = tmp.path().join("repo-a");
    let repo_b = tmp.path().join("repo-b");
    fs::create_dir_all(repo_a.join(".git"))?;
    fs::create_dir_all(repo_b.join(".git"))?;

    let scope_a = resolve_scope(&repo_a)?;
    let scope_b = resolve_scope(&repo_b)?;
    let key_a = format!(
        "{}:{}",
        scope_a.repo_id.as_str(),
        scope_a.worktree_id.as_str()
    );
    let key_b = format!(
        "{}:{}",
        scope_b.repo_id.as_str(),
        scope_b.worktree_id.as_str()
    );

    let db_path = tmp.path().join("audit-iso.db");
    let pool = Arc::new(open_pool(&db_path)?);
    let engine = Arc::new(ProjectExperienceEngine::new());

    seed_confirmed_rules(
        &pool,
        &scope_a,
        "sess-a",
        &[
            "拍板确认：支付接口使用 TLS crates/pay/tls.rs",
            "拍板确认：鉴权签名禁止跳过 crates/auth/sign.rs",
        ],
    )?;
    seed_confirmed_rules(
        &pool,
        &scope_b,
        "sess-b",
        &[
            "拍板确认：订单号唯一索引 crates/order/idx.rs",
            "拍板确认：库存扣减幂等 crates/stock/deduct.rs",
            "拍板确认：审计日志持久化 crates/audit/log.rs",
        ],
    )?;

    let p1 = Arc::clone(&pool);
    let e1 = Arc::clone(&engine);
    let ra = repo_a.clone();
    let t1 = thread::spawn(
        move || -> Result<(AuditSnapshot, AuditSnapshot), RsvuError> {
            let req = ProjectQueryRequest {
                cwd: ra,
                host: "codex".to_owned(),
                session_id: SessionId::parse("q-a")?,
                prompt: "TLS".to_owned(),
                mode: QueryMode::HookPrompt,
                max_items: 5,
                max_context_chars: 1200,
                include_global_rules: false,
            };
            let (_r1, a_miss) = p1.with_reader(|c| e1.query_project_with_conn_audited(c, &req))?;
            let (_r2, a_hit) = p1.with_reader(|c| e1.query_project_with_conn_audited(c, &req))?;
            Ok((a_miss, a_hit))
        },
    );

    let p2 = Arc::clone(&pool);
    let e2 = Arc::clone(&engine);
    let rb = repo_b.clone();
    let t2 = thread::spawn(
        move || -> Result<(AuditSnapshot, AuditSnapshot), RsvuError> {
            let req = ProjectQueryRequest {
                cwd: rb,
                host: "codex".to_owned(),
                session_id: SessionId::parse("q-b")?,
                prompt: "订单号".to_owned(),
                mode: QueryMode::HookPrompt,
                max_items: 5,
                max_context_chars: 1200,
                include_global_rules: false,
            };
            let (_r1, b_miss) = p2.with_reader(|c| e2.query_project_with_conn_audited(c, &req))?;
            let (_r2, b_hit) = p2.with_reader(|c| e2.query_project_with_conn_audited(c, &req))?;
            Ok((b_miss, b_hit))
        },
    );

    let (a_miss, a_hit) = t1.join().map_err(|_| "t1 join")??;
    let (b_miss, b_hit) = t2.join().map_err(|_| "t2 join")??;

    assert_eq!(a_miss.cache_reloads_by_project.get(&key_a), Some(&1));
    assert_eq!(a_miss.experience_rows_scanned.get(&key_a), Some(&2));
    assert!(!a_miss.experience_rows_scanned.contains_key(&key_b));
    assert_eq!(a_hit, AuditSnapshot::default());

    assert_eq!(b_miss.cache_reloads_by_project.get(&key_b), Some(&1));
    assert_eq!(b_miss.experience_rows_scanned.get(&key_b), Some(&3));
    assert!(!b_miss.experience_rows_scanned.contains_key(&key_a));
    assert_eq!(b_hit, AuditSnapshot::default());

    Ok(())
}
