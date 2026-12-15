//! Mandatory `AGENTS.md` §4.3 property tests for JSONL random chunking, independent oracles,
//! FTS5 UTF-8 boundaries, and redaction parity.

use proptest::prelude::*;
use proptest::test_runner::{Config, TestCaseError, TestRunner};
use std::fs::OpenOptions;
use std::io::Write;

use rsvu_core::{SourceId, resolve_scope};
use rsvu_ingest::{
    ExclusionPolicy, Redactor, fts5_code_zh_callback, ingest_codex_jsonl_file, tokenize_code_zh,
};
use rsvu_sqlite_ffi::Fts5TokenizeMode;
use rsvu_storage::{MemoryBudget, StoragePool, TokenizerKind, verify_fts_integrity};

type DumpedMessage = (String, String, i64, String, i64, String);
type DumpedAction = (String, String, i64, String, Option<String>, Option<i32>);

fn open_code_zh_pool(path: &std::path::Path) -> Result<StoragePool, TestCaseError> {
    StoragePool::open_with_tokenizer(
        path,
        MemoryBudget::default(),
        TokenizerKind::RsvuCodeZhV1,
        Some(rsvu_storage::CustomTokenizer {
            name: "rsvu_code_zh",
            callback: fts5_code_zh_callback,
        }),
    )
    .map_err(|e| TestCaseError::fail(e.to_string()))
}

#[test]
fn proptest_jsonl_random_chunk_resume_matches_single_pass_and_independent_oracles()
-> Result<(), Box<dyn std::error::Error>> {
    // Each step: (session_slot 0..2, role, ascii text, emit tool call/output without id, force excluded session)
    let record_strategy = prop::collection::vec(
        (
            0_usize..3,
            prop::sample::select(vec!["user", "assistant"]),
            "[a-zA-Z0-9 ]{0,80}",
            any::<bool>(),
            any::<bool>(),
        ),
        1..14,
    );
    let chunk_sizes_strategy = prop::collection::vec(1_usize..=4096_usize, 1..24);
    let tail_cut_strategy = any::<Option<usize>>();

    let mut runner = TestRunner::new(Config::with_cases(64));
    runner.run(
        &(record_strategy, chunk_sizes_strategy, tail_cut_strategy),
        |(rows, chunk_sizes, tail_cut)| {
            let tmp = tempfile::tempdir().map_err(|e| TestCaseError::fail(e.to_string()))?;
            let repo_dir = tmp.path().join("repo");
            let excluded_dir = tmp.path().join("secret_work/.ssh");
            std::fs::create_dir_all(repo_dir.join(".git"))
                .map_err(|e| TestCaseError::fail(e.to_string()))?;
            std::fs::create_dir_all(&excluded_dir)
                .map_err(|e| TestCaseError::fail(e.to_string()))?;
            let scope = resolve_scope(&repo_dir).map_err(|e| TestCaseError::fail(e.to_string()))?;

            let mut full_stream = Vec::new();
            let mut expected_msg_count = 0_usize;
            let mut expected_act_count = 0_usize;

            // Independent oracle generator including A -> B -> A session switching,
            // excluded sessions, and missing-ID tool calls/outputs.
            for (idx, (slot, role, text, with_call, is_excluded)) in rows.iter().enumerate() {
                let sess_id = if *is_excluded {
                    format!("prop-excl-{slot}")
                } else {
                    format!("prop-sess-{slot}")
                };
                let cwd = if *is_excluded {
                    excluded_dir.to_string_lossy().into_owned()
                } else {
                    repo_dir.to_string_lossy().into_owned()
                };
                let meta_line = serde_json::json!({
                    "timestamp": "2026-12-10T09:00:00Z",
                    "type": "session_meta",
                    "payload": {
                        "session_id": sess_id,
                        "cwd": cwd,
                        "timestamp": "2026-12-10T09:00:00Z"
                    }
                });
                full_stream.extend_from_slice(
                    &serde_json::to_vec(&meta_line)
                        .map_err(|e| TestCaseError::fail(e.to_string()))?,
                );
                full_stream.push(b'\n');

                let msg_line = serde_json::json!({
                    "timestamp": "2026-12-10T09:00:05Z",
                    "type": "response_item",
                    "payload": {
                        "type": "message",
                        "id": format!("m-{idx}"),
                        "role": role,
                        "content": [{
                            "type": if *role == "user" { "input_text" } else { "output_text" },
                            "text": format!("{text} sk-secret1234567890abcdefghijklmnop 订单校验")
                        }]
                    }
                });
                full_stream.extend_from_slice(
                    &serde_json::to_vec(&msg_line)
                        .map_err(|e| TestCaseError::fail(e.to_string()))?,
                );
                full_stream.push(b'\n');
                if !*is_excluded {
                    expected_msg_count += 1;
                }

                if *with_call {
                    // Alternate between omitted `call_id` + `id` and explicit `call_id` with omitted `id`.
                    let omit_call_id = idx % 2 == 1;
                    let mut call_payload = serde_json::json!({
                        "type": "function_call",
                        "name": "exec_command",
                        "arguments": "{\"cmd\":\"cargo test --locked\"}"
                    });
                    let mut out_payload = serde_json::json!({
                        "type": "function_call_output",
                        "output": "Process exited with code 0\nok"
                    });
                    if !omit_call_id {
                        let cid = format!("call-{idx}");
                        call_payload["call_id"] = serde_json::Value::String(cid.clone());
                        out_payload["call_id"] = serde_json::Value::String(cid);
                    }
                    let call_line = serde_json::json!({
                        "timestamp": "2026-12-10T09:00:06Z",
                        "type": "response_item",
                        "payload": call_payload
                    });
                    full_stream.extend_from_slice(
                        &serde_json::to_vec(&call_line)
                            .map_err(|e| TestCaseError::fail(e.to_string()))?,
                    );
                    full_stream.push(b'\n');

                    let out_line = serde_json::json!({
                        "timestamp": "2026-12-10T09:00:07Z",
                        "type": "response_item",
                        "payload": out_payload
                    });
                    full_stream.extend_from_slice(
                        &serde_json::to_vec(&out_line)
                            .map_err(|e| TestCaseError::fail(e.to_string()))?,
                    );
                    full_stream.push(b'\n');

                    if !*is_excluded {
                        expected_act_count += 1;
                        expected_msg_count += 1;
                    }
                }
            }

            let expected_committed_offset = full_stream.len() as u64;

            // Append an incomplete trailing half-line (including mid-UTF-8 byte cuts!).
            if let Some(cut_seed) = tail_cut {
                let incomplete =
                    r#"{"timestamp":"2026-12-10T09:01:00Z","type":"response_item","payload":{"type":"message","id":"m-tail","role":"user","content":[{"type":"input_text","text":"半行截断🦀测试"#
                        .as_bytes();
                let cut_len = (cut_seed % incomplete.len()).max(1);
                full_stream.extend_from_slice(&incomplete[..cut_len]);
            }

            let exclusion = ExclusionPolicy::with_standard_defaults();
            let redactor =
                Redactor::new_default().map_err(|e| TestCaseError::fail(e.to_string()))?;
            let source_id =
                SourceId::parse("codex-prop").map_err(|e| TestCaseError::fail(e.to_string()))?;

            // Path A: Stream incrementally by random `1..=4096` byte chunks, ingesting after EACH chunk.
            let pool_chunked = open_code_zh_pool(&tmp.path().join("chunked.db"))?;
            let file_chunked = tmp.path().join("stream_chunked.jsonl");
            let _ = std::fs::File::create(&file_chunked)
                .map_err(|e| TestCaseError::fail(e.to_string()))?;

            let mut pos = 0_usize;
            let mut step = 0_usize;
            let mut last_chunked_offset = 0_u64;
            while pos < full_stream.len() {
                let sz = chunk_sizes[step % chunk_sizes.len()];
                let end = (pos + sz).min(full_stream.len());
                let mut f = OpenOptions::new()
                    .append(true)
                    .open(&file_chunked)
                    .map_err(|e| TestCaseError::fail(e.to_string()))?;
                f.write_all(&full_stream[pos..end])
                    .map_err(|e| TestCaseError::fail(e.to_string()))?;
                drop(f);

                let out = ingest_codex_jsonl_file(
                    &pool_chunked,
                    &file_chunked,
                    &source_id,
                    &scope,
                    &exclusion,
                    &redactor,
                    1_700_000_100,
                )
                .map_err(|e| TestCaseError::fail(e.to_string()))?;
                last_chunked_offset = out.committed_offset.as_u64();
                pos = end;
                step += 1;
            }

            // Path B: Single-shot full-file write and ingestion.
            let pool_single = open_code_zh_pool(&tmp.path().join("single.db"))?;
            let file_single = tmp.path().join("stream_single.jsonl");
            std::fs::write(&file_single, &full_stream)
                .map_err(|e| TestCaseError::fail(e.to_string()))?;
            let single_out = ingest_codex_jsonl_file(
                &pool_single,
                &file_single,
                &source_id,
                &scope,
                &exclusion,
                &redactor,
                1_700_000_100,
            )
            .map_err(|e| TestCaseError::fail(e.to_string()))?;

            if last_chunked_offset != expected_committed_offset
                || single_out.committed_offset.as_u64() != expected_committed_offset
            {
                return Err(TestCaseError::fail(format!(
                    "cursor mismatch: expected={expected_committed_offset}, chunked={last_chunked_offset}, single={}",
                    single_out.committed_offset.as_u64()
                )));
            }

            let dump_msgs = |pool: &StoragePool| -> Result<Vec<DumpedMessage>, TestCaseError> {
                pool.with_writer(verify_fts_integrity)
                    .map_err(|e| TestCaseError::fail(e.to_string()))?;
                pool.with_reader(|r| {
                    let mut st = r
                        .prepare(
                            "SELECT session_id, message_id, turn_seq, role, byte_offset, redacted_content
                             FROM messages ORDER BY byte_offset ASC",
                        )
                        .map_err(|e| rsvu_core::RsvuError::SelfCheckFailed(e.to_string()))?;
                    let collected: Result<Vec<_>, _> = st
                        .query_map([], |row| {
                            Ok((
                                row.get(0)?,
                                row.get(1)?,
                                row.get(2)?,
                                row.get(3)?,
                                row.get(4)?,
                                row.get(5)?,
                            ))
                        })
                        .map_err(|e| rsvu_core::RsvuError::SelfCheckFailed(e.to_string()))?
                        .collect();
                    collected.map_err(|e| rsvu_core::RsvuError::SelfCheckFailed(e.to_string()))
                })
                .map_err(|e| TestCaseError::fail(e.to_string()))
            };

            let dump_acts = |pool: &StoragePool| -> Result<Vec<DumpedAction>, TestCaseError> {
                pool.with_reader(|r| {
                    let mut st = r
                        .prepare(
                            "SELECT session_id, action_id, turn_seq, action_kind, command_name, exit_code
                             FROM actions ORDER BY evidence_offset ASC",
                        )
                        .map_err(|e| rsvu_core::RsvuError::SelfCheckFailed(e.to_string()))?;
                    let collected: Result<Vec<_>, _> = st
                        .query_map([], |row| {
                            Ok((
                                row.get(0)?,
                                row.get(1)?,
                                row.get(2)?,
                                row.get(3)?,
                                row.get(4)?,
                                row.get(5)?,
                            ))
                        })
                        .map_err(|e| rsvu_core::RsvuError::SelfCheckFailed(e.to_string()))?
                        .collect();
                    collected.map_err(|e| rsvu_core::RsvuError::SelfCheckFailed(e.to_string()))
                })
                .map_err(|e| TestCaseError::fail(e.to_string()))
            };

            let msgs_a = dump_msgs(&pool_chunked)?;
            let msgs_b = dump_msgs(&pool_single)?;
            let acts_a = dump_acts(&pool_chunked)?;
            let acts_b = dump_acts(&pool_single)?;

            if msgs_a.len() != expected_msg_count || acts_a.len() != expected_act_count {
                return Err(TestCaseError::fail(format!(
                    "oracle count mismatch: got msgs={}, acts={}, expected msgs={expected_msg_count}, acts={expected_act_count}",
                    msgs_a.len(),
                    acts_a.len()
                )));
            }
            if msgs_a != msgs_b || acts_a != acts_b {
                return Err(TestCaseError::fail("chunked and single-pass persisted sets diverged"));
            }
            Ok(())
        },
    )?;
    Ok(())
}

#[test]
fn proptest_custom_fts5_tokenizer_utf8_boundaries_and_c_ffi_roundtrip()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let pool = open_code_zh_pool(&tmp.path().join("tok-prop.db"))
        .map_err(|e| format!("pool open failed: {e}"))?;

    let mixed_strategy = prop::collection::vec(
        prop_oneof![
            ".*",
            "[\\u{4e00}-\\u{9fa5}]{1,10}",
            "[a-z]+(_[a-z0-9]+){1,4}",
            "[a-z]+([A-Z][a-z0-9]+){1,4}",
            "([a-z0-9_-]+/){1,4}[a-z0-9_]+\\.[a-z]{1,4}",
            "[\\x00-\\x1f🦀🔥👨\u{200d}👩\u{200d}👧\u{200d}👦]{1,6}",
        ],
        0..10,
    )
    .prop_map(|parts| parts.join(" "));

    let mut runner = TestRunner::new(Config::with_cases(200));
    runner.run(&mixed_strategy, |input| {
        for mode in [
            Fts5TokenizeMode::Document,
            Fts5TokenizeMode::Query { is_prefix: false },
            Fts5TokenizeMode::Query { is_prefix: true },
        ] {
            let tokens = tokenize_code_zh(&input, mode);
            for tok in &tokens {
                if tok.term.is_empty()
                    || tok.start_byte >= tok.end_byte
                    || tok.end_byte > input.len()
                {
                    return Err(TestCaseError::fail(format!("invalid span on token {tok:?}")));
                }
                if !input.is_char_boundary(tok.start_byte)
                    || !input.is_char_boundary(tok.end_byte)
                {
                    return Err(TestCaseError::fail(
                        "byte offset crossed UTF-8 char boundary",
                    ));
                }
                if matches!(mode, Fts5TokenizeMode::Query { .. }) && tok.colocated {
                    return Err(TestCaseError::fail(
                        "FTS5_TOKEN_COLOCATED must never be emitted in QUERY mode",
                    ));
                }
            }
        }

        // Exercise real SQLite C FFI `xTokenize` indexing + integrity-check on arbitrary UTF-8.
        pool.with_writer(|w| {
            w.execute(
                "INSERT INTO messages (
                    host, source_id, session_id, message_id, repo_id, worktree_id,
                    turn_seq, role, created_at, byte_offset, byte_len,
                    content_hash, redacted_content, summary
                 ) VALUES ('codex', 'p', 's', hex(randomblob(8)), 'r', 'w', 0, 'user', 1, 0, 1, 'h', ?1, 's')",
                rusqlite::params![input],
            )
            .map_err(|e| rsvu_core::RsvuError::SelfCheckFailed(e.to_string()))?;
            let rowid = w.last_insert_rowid();
            w.execute(
                "INSERT INTO fts_messages(rowid, redacted_content) VALUES (?1, ?2)",
                rusqlite::params![rowid, input],
            )
            .map_err(|e| rsvu_core::RsvuError::SelfCheckFailed(e.to_string()))?;
            verify_fts_integrity(w)
        })
        .map_err(|e| TestCaseError::fail(e.to_string()))?;

        Ok(())
    })?;
    Ok(())
}

#[test]
fn proptest_redactor_prefilter_matches_unfiltered_reference()
-> Result<(), Box<dyn std::error::Error>> {
    let redactor = Redactor::new_default()?;
    let strat = prop::collection::vec(
        prop_oneof![
            "普通中文日志与错误上下文",
            "sk-RSVU_CANARY_SECRET_OPENAI_002",
            "ghp_abcdefghijklmnopqrstuvwxyz1234",
            "AKIA1234567890ABCDEF",
            "Bearer token_abc123456789_xyz",
            "Bearer\tTabToken_abc123456789_xyz",
            "bearer\n\tNewlineToken_9876543210==",
            "api_key=my_secret_value_123456",
            "https://user:pass1234@example.com/hook",
            "[\\PC]{0,40}",
        ],
        1..6,
    )
    .prop_map(|parts| parts.join(" "));

    let mut runner = TestRunner::new(Config::with_cases(160));
    runner.run(&strat, |input| {
        let (fast, _) = redactor.redact(&input);
        let reference = redactor.redact_unfiltered_reference(&input);
        if fast.as_ref() != reference.as_str() {
            return Err(TestCaseError::fail(format!(
                "prefilter redaction diverged from reference on len={}",
                input.len()
            )));
        }
        Ok(())
    })?;
    Ok(())
}
