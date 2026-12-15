//! FTS5 tokenizer selection evaluation across synthetic cases and `fixtures/frozen/v1`.

use std::fs;
use std::path::PathBuf;

use rsvu_core::{ByteOffset, MessageId, RepoId, SessionId, TurnSeq, WorktreeId, resolve_scope};
use rsvu_ingest::fts_bench::EvalQueryCase;
use rsvu_ingest::{
    evaluate_frozen_v1_corpus, evaluate_fts_tokenizers, fts5_code_zh_callback,
    search_frozen_scope_top5,
};
use rsvu_storage::{CustomTokenizer, MemoryBudget, StagedMessage, StoragePool, TokenizerKind};

fn open_code_zh_pool(path: &std::path::Path) -> Result<StoragePool, rsvu_core::RsvuError> {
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
fn fts5_tokenizer_selection_demonstrates_code_zh_advantage_on_synth_and_frozen_v1()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let mk_msg = |id: &str, seq: u32, text: &str| -> Result<StagedMessage, rsvu_core::RsvuError> {
        Ok(StagedMessage {
            session_id: SessionId::parse("s-eval")?,
            message_id: MessageId::parse(id)?,
            repo_id: RepoId::parse("repo-eval")?,
            worktree_id: WorktreeId::parse("wt-eval")?,
            subpath: None,
            turn_seq: TurnSeq::new(seq),
            role: "user".to_owned(),
            created_at: 1_700_000_000,
            byte_offset: ByteOffset::new(u64::from(seq) * 128),
            byte_len: 128,
            content_hash: format!("h-{id}"),
            redacted_content: text.to_owned(),
            summary: text.to_owned(),
        })
    };

    let corpus = vec![
        mk_msg(
            "m-zh2",
            1,
            "以后订单资格校验接口统一以后端返回为准，禁止前端本地缓存兜底",
        )?,
        mk_msg(
            "m-mix",
            2,
            "修复 SQLite内存护栏在并发写入下触发回滚的边界条件",
        )?,
        mk_msg(
            "m-snake",
            3,
            "重构 parse_gitdir_file 以消除外部 git 子进程调用",
        )?,
        mk_msg(
            "m-camel",
            4,
            "调整 configureAndVerifyHeapLimits 启动回读校验",
        )?,
        mk_msg(
            "m-path",
            5,
            "所有作用域逻辑收敛至 crates/rsvu-core/src/scope.rs 模块",
        )?,
    ];

    let cases = vec![
        EvalQueryCase {
            query_id: "Q1".to_owned(),
            query_slice: "zh_bigram".to_owned(),
            query_text: "订单".to_owned(),
            expected_message_id: "m-zh2".to_owned(),
        },
        EvalQueryCase {
            query_id: "Q2".to_owned(),
            query_slice: "zh_en_mixed".to_owned(),
            query_text: "SQLite 护栏".to_owned(),
            expected_message_id: "m-mix".to_owned(),
        },
        EvalQueryCase {
            query_id: "Q3".to_owned(),
            query_slice: "snake_case".to_owned(),
            query_text: "gitdir".to_owned(),
            expected_message_id: "m-snake".to_owned(),
        },
        EvalQueryCase {
            query_id: "Q4".to_owned(),
            query_slice: "camelCase".to_owned(),
            query_text: "HeapLimits".to_owned(),
            expected_message_id: "m-camel".to_owned(),
        },
        EvalQueryCase {
            query_id: "Q5".to_owned(),
            query_slice: "rel_path".to_owned(),
            query_text: "rsvu-core/src/scope.rs".to_owned(),
            expected_message_id: "m-path".to_owned(),
        },
    ];

    let metrics = evaluate_fts_tokenizers(&tmp.path().join("synth"), &corpus, &cases)?;
    let uni = metrics
        .iter()
        .find(|m| m.tokenizer_name == "unicode61")
        .ok_or("missing unicode61")?;
    let tri = metrics
        .iter()
        .find(|m| m.tokenizer_name == "trigram")
        .ok_or("missing trigram")?;
    let code_zh = metrics
        .iter()
        .find(|m| m.tokenizer_name == "rsvu_code_zh")
        .ok_or("missing rsvu_code_zh")?;

    assert_eq!(code_zh.hits_at_5, 5);
    assert_eq!(code_zh.tokenizer_version, 3);
    assert!(code_zh.hits_at_5 > uni.hits_at_5);
    assert!(code_zh.hits_at_5 > tri.hits_at_5);

    // Evaluate against full read-only `fixtures/frozen/v1` (43 queries)
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let fixtures_root = manifest_dir
        .parent()
        .and_then(|p| p.parent())
        .ok_or("cannot locate workspace root")?
        .join("fixtures/frozen/v1");
    let frozen_scratch = tmp.path().join("frozen");
    fs::create_dir_all(&frozen_scratch)?;
    let frozen = evaluate_frozen_v1_corpus(&fixtures_root, &frozen_scratch, 2)?;
    let f_uni = frozen
        .iter()
        .find(|m| m.tokenizer_name == "unicode61")
        .ok_or("missing frozen unicode61")?;
    let f_tri = frozen
        .iter()
        .find(|m| m.tokenizer_name == "trigram")
        .ok_or("missing frozen trigram")?;
    let f_cz = frozen
        .iter()
        .find(|m| m.tokenizer_name == "rsvu_code_zh")
        .ok_or("missing frozen rsvu_code_zh")?;

    assert_eq!(f_cz.total_queries, 43);
    assert!(f_cz.raw_corpus_bytes > 50_000_000);
    assert!(f_cz.fts_index_bytes > 0);
    assert!(f_uni.fts_index_bytes > 0);
    assert!(f_tri.fts_index_bytes > 0);
    assert!(f_cz.hits_at_5 > f_uni.hits_at_5);
    assert!(f_cz.hits_at_5 > f_tri.hits_at_5);
    assert_eq!(f_cz.slice_breakdown["zh_bigram"].hits, 6);
    assert!(f_cz.write_amplification < f_tri.write_amplification);

    let pool_cz = open_code_zh_pool(&frozen_scratch.join("frozen-fts-rsvu_code_zh.db"))?;
    let ws_feat_scope = resolve_scope(
        &frozen_scratch.join("ws/org_alpha/core_platform_wt_feat/packages/order-core"),
    )?;
    let ws_main_scope =
        resolve_scope(&frozen_scratch.join("ws/org_alpha/core_platform/packages/order-core"))?;
    // Call production search path directly (no duplicated SQL!) and verify non-confirmed traps do not leak.
    let top5 = pool_cz.with_reader(|r| {
        search_frozen_scope_top5(
            r,
            &ws_feat_scope,
            ws_main_scope.worktree_id.as_str(),
            true,
            "不要用 poll(2) 而是直接启 Tokio",
        )
    })?;
    assert!(
        top5.iter().all(|(sid, _)| sid != "sess-a-003"),
        "non-confirmed trap session leaked across worktrees: {top5:?}"
    );
    Ok(())
}
