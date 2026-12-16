//! End-to-end `rsvu-experience` extraction & search test over `custom_tool_call` records (`DRS-222`).

use std::fs;

use rsvu_core::{SessionId, SourceId, resolve_scope};
use rsvu_experience::{
    IngestExtractMode, ScopedSearchRequest, WindowBudget, ingest_codex_file_and_extract,
    search_project_with_conn,
};
use rsvu_ingest::{ExclusionPolicy, IngestOptions, Redactor, fts5_code_zh_callback};
use rsvu_storage::{CustomTokenizer, MemoryBudget, StoragePool, TokenizerKind};

#[test]
fn custom_tool_call_extraction_and_scoped_search_end_to_end()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let db = tmp.path().join("exp_custom.db");
    let repo = tmp.path().join("repo");
    fs::create_dir_all(repo.join(".git"))?;
    let scope = resolve_scope(&repo)?;
    let pool = StoragePool::open_with_tokenizer(
        &db,
        MemoryBudget::default(),
        TokenizerKind::RsvuCodeZhV1,
        Some(CustomTokenizer {
            name: "rsvu_code_zh",
            callback: fts5_code_zh_callback,
        }),
    )?;
    let redactor = Redactor::new_default()?;
    let exclusion = ExclusionPolicy::with_standard_defaults();
    let jsonl = tmp.path().join("rollout-custom.jsonl");

    let lines = [
        serde_json::json!({
            "timestamp": "2026-12-16T11:00:00Z",
            "type": "session_meta",
            "payload": { "session_id": "s-exp-cu", "cwd": repo.to_string_lossy() }
        }),
        serde_json::json!({
            "timestamp": "2026-12-16T11:00:01Z",
            "type": "response_item",
            "payload": {
                "type": "message",
                "id": "m-u1",
                "role": "user",
                "content": [{ "type": "input_text", "text": "不要跳过校验，确认使用 custom_exec_canary 路径。" }]
            }
        }),
        serde_json::json!({
            "timestamp": "2026-12-16T11:00:02Z",
            "type": "response_item",
            "payload": {
                "type": "custom_tool_call",
                "call_id": "call_exp_1",
                "name": "exec",
                "input": "text(await tools.exec_command({\"cmd\":\"cargo test custom_exec_canary\"}))"
            }
        }),
        serde_json::json!({
            "timestamp": "2026-12-16T11:00:03Z",
            "type": "response_item",
            "payload": {
                "type": "custom_tool_call_output",
                "call_id": "call_exp_1",
                "output": [{ "type": "input_text", "text": "test custom_exec_canary_list_hit ... ok" }]
            }
        }),
    ];
    fs::write(
        &jsonl,
        lines
            .iter()
            .map(serde_json::Value::to_string)
            .collect::<Vec<_>>()
            .join("\n")
            + "\n",
    )?;

    ingest_codex_file_and_extract(
        &pool,
        &jsonl,
        &SourceId::parse("custom-exp.jsonl")?,
        &scope,
        &exclusion,
        &redactor,
        300,
        &IngestOptions::default(),
        IngestExtractMode::OfflineCatchup { segment_turns: 32 },
        WindowBudget::default(),
    )?;

    pool.with_reader(|conn| {
        let res = search_project_with_conn(
            conn,
            &ScopedSearchRequest {
                cwd: repo.clone(),
                host: "codex".to_owned(),
                session_id: SessionId::parse("q-exp-cu")?,
                query: "custom_exec_canary_list_hit".to_owned(),
                limit: 5,
                include_global_rules: false,
            },
        )?;
        assert!(
            res.hits
                .iter()
                .any(|h| h.summary_text.contains("custom_exec_canary_list_hit")),
            "expected search hit from custom_tool_call_output list text"
        );
        Ok(())
    })?;
    Ok(())
}
