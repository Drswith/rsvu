//! Atomic Codex JSONL incremental append, segmented catch-up, and cross-project scope switch tests.

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::Path;

use rsvu_core::{RsvuError, SessionId, SourceId, resolve_scope};
use rsvu_experience::{
    IngestExtractMode, ProjectExperienceEngine, ProjectQueryRequest, QueryMode, WindowBudget,
    ingest_codex_file_and_extract,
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

#[test]
fn codex_jsonl_atomic_hook_large_append_and_segmented_catchup_match_full_recompute()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let repo = tmp.path().join("real-codex");
    fs::create_dir_all(repo.join(".git"))?;
    let scope = resolve_scope(&repo)?;
    let exclusion = ExclusionPolicy::with_standard_defaults();
    let redactor = Redactor::new_default()?;
    let jsonl = tmp.path().join("real.jsonl");

    let mut all_lines = vec![serde_json::json!({
        "timestamp": "2026-12-10T12:00:00Z",
        "type": "session_meta",
        "payload": { "session_id": "s-real", "cwd": repo.to_string_lossy() }
    })];
    for seq in 1..=22_u32 {
        let text = match seq {
            2 => "暂时放弃方案 `plan_real` 的旧实现".to_owned(),
            21 => "明确恢复使用 `plan_real`，以后统一以 `plan_real` 为准".to_owned(),
            _ => format!("第 {seq} 轮正常实现补充"),
        };
        all_lines.push(serde_json::json!({
            "timestamp": format!("2026-12-10T12:00:{:02}Z", seq + 1),
            "role": "user",
            "id": format!("m-{seq}"),
            "content": text,
        }));
    }

    fs::write(
        &jsonl,
        all_lines[..4]
            .iter()
            .map(std::string::ToString::to_string)
            .collect::<Vec<_>>()
            .join("\n")
            + "\n",
    )?;
    let pool_incr = open_pool(&tmp.path().join("real-incr.db"))?;
    let src = SourceId::parse("real.jsonl")?;
    let opts = IngestOptions {
        default_workdir: Some(repo.clone()),
        ..IngestOptions::default()
    };
    let budget = WindowBudget {
        recent_turns: 6,
        max_tool_output_bytes: 4096,
        max_candidate_span_turns: 2,
        max_online_window_bytes: 512 * 1024,
    };
    let _ = ingest_codex_file_and_extract(
        &pool_incr,
        &jsonl,
        &src,
        &scope,
        &exclusion,
        &redactor,
        100,
        &opts,
        IngestExtractMode::OnlineAppend,
        budget,
    )?;
    OpenOptions::new().append(true).open(&jsonl)?.write_all(
        (all_lines[4..]
            .iter()
            .map(std::string::ToString::to_string)
            .collect::<Vec<_>>()
            .join("\n")
            + "\n")
            .as_bytes(),
    )?;
    let _ = ingest_codex_file_and_extract(
        &pool_incr,
        &jsonl,
        &src,
        &scope,
        &exclusion,
        &redactor,
        200,
        &opts,
        IngestExtractMode::OnlineAppend,
        budget,
    )?;

    let pool_seg = open_pool(&tmp.path().join("real-seg.db"))?;
    let seg_rep = ingest_codex_file_and_extract(
        &pool_seg,
        &jsonl,
        &src,
        &scope,
        &exclusion,
        &redactor,
        200,
        &opts,
        IngestExtractMode::OfflineCatchup { segment_turns: 4 },
        budget,
    )?;
    assert!(
        seg_rep.windows.len() >= 5,
        "expected bounded 4-turn segmented commits"
    );

    let active_count = |p: &StoragePool| -> Result<i64, RsvuError> {
        p.with_reader(|r| {
            r.query_row(
                "SELECT COUNT(*) FROM decisions WHERE topic_key = 'sym:plan_real' AND status = 'active'",
                [],
                |row| row.get(0),
            )
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))
        })
    };
    assert_eq!(active_count(&pool_incr)?, 1);
    assert_eq!(active_count(&pool_seg)?, 1);
    Ok(())
}

#[test]
fn cross_project_session_switch_isolates_experience_candidates()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let dir_a = tmp.path().join("repo-alpha");
    let dir_b = tmp.path().join("repo-beta");
    fs::create_dir_all(dir_a.join(".git"))?;
    fs::create_dir_all(dir_b.join(".git"))?;
    let scope_a = resolve_scope(&dir_a)?;

    let jsonl = tmp.path().join("switch.jsonl");
    let lines = [
        serde_json::json!({
            "timestamp": "2026-12-10T13:00:00Z",
            "type": "session_meta",
            "payload": { "session_id": "s-switch", "cwd": dir_a.to_string_lossy() }
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T13:00:01Z",
            "role": "user",
            "id": "m-a",
            "content": "以后统一使用 `alpha_secret_rule` 进行 Alpha 校验"
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T13:00:02Z",
            "type": "turn_context",
            "payload": { "cwd": dir_b.to_string_lossy() }
        }),
        serde_json::json!({
            "timestamp": "2026-12-10T13:00:03Z",
            "role": "user",
            "id": "m-b",
            "content": "以后统一使用 `beta_rule_only` 进行 Beta 处理"
        }),
    ];
    fs::write(
        &jsonl,
        lines
            .iter()
            .map(std::string::ToString::to_string)
            .collect::<Vec<_>>()
            .join("\n")
            + "\n",
    )?;

    let pool = open_pool(&tmp.path().join("switch.db"))?;
    let exclusion = ExclusionPolicy::with_standard_defaults();
    let redactor = Redactor::new_default()?;
    let _ = ingest_codex_file_and_extract(
        &pool,
        &jsonl,
        &SourceId::parse("switch.jsonl")?,
        &scope_a,
        &exclusion,
        &redactor,
        300,
        &IngestOptions::default(),
        IngestExtractMode::OnlineAppend,
        WindowBudget::default(),
    )?;

    let engine = ProjectExperienceEngine::new();
    let resp_b = engine.query_project(
        &pool,
        &ProjectQueryRequest {
            cwd: dir_b,
            host: "codex".to_owned(),
            session_id: SessionId::parse("q-b")?,
            prompt: "检查 alpha_secret_rule 与 beta_rule_only".to_owned(),
            mode: QueryMode::HookPrompt,
            max_items: 5,
            max_context_chars: 1200,
            include_global_rules: false,
        },
    )?;
    assert!(!resp_b.formatted_context.contains("alpha_secret_rule"));
    assert!(resp_b.formatted_context.contains("beta_rule_only"));
    Ok(())
}
