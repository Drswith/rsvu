//! Independent verification against read-only frozen `fixtures/frozen/v1` `MIS-001..MIS-013`.

use std::path::{Path, PathBuf};
use std::process::Command;

use rsvu_core::{RsvuError, SessionId, SourceId, resolve_scope};
use rsvu_experience::{
    CandidatePolarity, IngestExtractMode, ProjectExperienceEngine, ProjectQueryRequest, QueryMode,
    WindowBudget, ingest_codex_file_and_extract,
};
use rsvu_ingest::{ExclusionPolicy, IngestOptions, Redactor, fts5_code_zh_callback};
use rsvu_storage::{CustomTokenizer, MemoryBudget, StoragePool, TokenizerKind};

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

fn frozen_v1_root() -> Result<PathBuf, Box<dyn std::error::Error>> {
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let root = manifest_dir
        .parent()
        .and_then(|p| p.parent())
        .ok_or("cannot locate workspace root")?
        .join("fixtures/frozen/v1");
    Ok(root)
}

#[test]
fn frozen_v1_misjudgments_and_cross_session_restoration_are_verified()
-> Result<(), Box<dyn std::error::Error>> {
    let frozen = frozen_v1_root()?;
    let tmp = tempfile::tempdir()?;
    let ws_root = tmp.path().join("ws");
    let mat = Command::new("bash")
        .arg(frozen.join("workspaces/materialize_git_skeleton.sh"))
        .arg(&ws_root)
        .output()?;
    assert!(
        mat.status.success(),
        "materialize failed: {}",
        String::from_utf8_lossy(&mat.stderr)
    );
    let topo: serde_json::Value = serde_json::from_slice(&mat.stdout)?;
    let order_dir = PathBuf::from(topo["proj_a_main_order"].as_str().ok_or("missing order")?);
    let wt2_dir = PathBuf::from(topo["proj_a_wt_feature"].as_str().ok_or("missing wt2")?);
    let collision_dir = PathBuf::from(
        topo["proj_b_same_name"]
            .as_str()
            .ok_or("missing collision")?,
    );

    let scope_order = resolve_scope(&order_dir)?;
    let scope_wt2 = resolve_scope(&wt2_dir)?;
    let scope_coll = resolve_scope(&collision_dir)?;

    let pool = open_pool(&tmp.path().join("frozen-mis.db"))?;
    let exclusion = ExclusionPolicy::with_standard_defaults();
    let redactor = Redactor::new_default()?;

    let mut path_remap_base = order_dir.clone();
    // Map logical `/workspace/org_alpha/core_platform/packages/order-core` -> materialized `order_dir`.
    // Wait: both worktree & same-repo paths resolve under ws_root/workspace/org_alpha/... via `materialize_git_skeleton.sh`,
    // Wait: strip to workspace root parent so ALL repo subpaths remap cleanly!
    if let Some(parent) = path_remap_base
        .parent()
        .and_then(Path::parent)
        .and_then(Path::parent)
    {
        path_remap_base = parent.to_path_buf();
    }
    let remap_alpha = Some((
        PathBuf::from("/workspace/org_alpha"),
        path_remap_base.clone(),
    ));

    let ingest_one = |rel: &str,
                      default_scope: &rsvu_core::ResolvedScope,
                      default_dir: &Path,
                      remap: Option<(PathBuf, PathBuf)>|
     -> Result<(), RsvuError> {
        let src_path = frozen.join("sources/codex").join(rel);
        let file_name = src_path.file_name().map_or_else(
            || "src.jsonl".to_owned(),
            |n| n.to_string_lossy().into_owned(),
        );
        let opts = IngestOptions {
            default_workdir: Some(default_dir.to_path_buf()),
            path_prefix_remap: remap,
            ..IngestOptions::default()
        };
        let _ = ingest_codex_file_and_extract(
            &pool,
            &src_path,
            &SourceId::parse(&file_name)?,
            default_scope,
            &exclusion,
            &redactor,
            1_700_001_000,
            &opts,
            IngestExtractMode::OfflineCatchup { segment_turns: 32 },
            WindowBudget::default(),
        )?;
        Ok(())
    };

    ingest_one(
        "project_a/wt_main/sess_a_001_decisions.jsonl",
        &scope_order,
        &order_dir,
        remap_alpha.clone(),
    )?;
    ingest_one(
        "project_a/wt_main/sess_a_002_lifecycle.jsonl",
        &scope_order,
        &order_dir,
        remap_alpha.clone(),
    )?;
    ingest_one(
        "project_a/wt_main/sess_a_003_traps.jsonl",
        &scope_order,
        &order_dir,
        remap_alpha.clone(),
    )?;
    ingest_one(
        "project_a/wt_main/sess_a_005_cross_session_restore.jsonl",
        &scope_order,
        &order_dir,
        remap_alpha.clone(),
    )?;
    ingest_one(
        "project_a/wt_feature/sess_a_wt2_local.jsonl",
        &scope_wt2,
        &wt2_dir,
        remap_alpha,
    )?;
    ingest_one(
        "project_b/same_name_collision/sess_b_collision.jsonl",
        &scope_coll,
        &collision_dir,
        Some((
            PathBuf::from("/workspace/org_gamma/order-core"),
            collision_dir.clone(),
        )),
    )?;

    let engine = ProjectExperienceEngine::new();
    let hook_q =
        |cwd: &Path, prompt: &str| -> Result<rsvu_experience::HookPromptResponse, RsvuError> {
            engine.query_project(
                &pool,
                &ProjectQueryRequest {
                    cwd: cwd.to_path_buf(),
                    host: "codex".to_owned(),
                    session_id: SessionId::parse("verify-frozen")?,
                    prompt: prompt.to_owned(),
                    mode: QueryMode::HookPrompt,
                    max_items: 5,
                    max_context_chars: 2000,
                    include_global_rules: false,
                },
            )
        };

    // MIS-001 & MIS-004: routine state mutations produce zero abandonment decisions.
    let mis001 = hook_q(&order_dir, "把订单状态改为待验证 mock 订单状态枚举")?;
    assert!(mis001.items.is_empty());
    let mis004 = hook_q(&order_dir, "把退款单状态流转从 pending 改为 processing")?;
    assert!(mis004.items.is_empty());

    // MIS-002: `sym:fts_messages` restored -> active Adopt, superseded history preserved, zero ban warning.
    let mis002 = hook_q(&order_dir, "fts_messages 外部内容 FTS5")?;
    assert!(!mis002.items.is_empty());
    assert_eq!(mis002.items[0].polarity, CandidatePolarity::Adopt);
    assert!(
        !mis002.formatted_context.contains("CAUTION"),
        "mis002 context: {}",
        mis002.formatted_context
    );

    // MIS-009: `cfg:sqlite_hard_heap_limit` updated from 16 MiB -> 32 MiB -> active mentions 32 MiB, not 16 MiB active!
    let mis009 = hook_q(&order_dir, "调整 cfg:sqlite_hard_heap_limit 上限")?;
    assert!(!mis009.items.is_empty());
    assert!(mis009.formatted_context.contains("32 MiB"));
    assert!(!mis009.formatted_context.contains("设成 16 MiB"));

    // MIS-013: Cross-session restoration of `cfg:order_backoff_strategy` supersedes sess-a-002 abandonment!
    let mis013 = hook_q(&order_dir, "配置 order_backoff_strategy 退避间隔")?;
    assert!(!mis013.items.is_empty());
    assert_eq!(mis013.items[0].polarity, CandidatePolarity::Adopt);
    assert!(mis013.formatted_context.contains("固定 500ms"));
    assert!(!mis013.formatted_context.contains("CAUTION"));
    let superseded_backoff: i64 = pool.with_reader(|r| {
        r.query_row(
            "SELECT COUNT(*) FROM decisions WHERE topic_key = 'cfg:order_backoff_strategy' AND status = 'superseded'",
            [],
            |row| row.get(0),
        )
        .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))
    })?;
    assert!(superseded_backoff >= 1);

    // MIS-003, MIS-005, MIS-006, MIS-007, MIS-008: quote, negation, retried `cargo test`, speculative Q.
    for p in [
        "不要用 poll(2) stdio",
        "放弃 rusqlite beta",
        "运行 cargo test --workspace --locked",
        "是不是以后都不要用 HashMap",
        "macOS 上开启 WAL 模式",
    ] {
        let resp = hook_q(&order_dir, p)?;
        assert!(
            !resp.formatted_context.contains("CAUTION")
                && !resp.formatted_context.contains("CONFIRMED AVOID"),
            "trap prompt '{p}' leaked ban reminder: {}",
            resp.formatted_context
        );
    }

    // MIS-011 & MIS-012: worktree local and same-name independent repo isolation.
    let mis011 = hook_q(&order_dir, "检查 wt2_experimental_tag")?;
    assert!(mis011.items.is_empty());
    let mis012 = hook_q(&order_dir, "读取 rate_table_v3.json")?;
    assert!(mis012.items.is_empty());

    Ok(())
}
