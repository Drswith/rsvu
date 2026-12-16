//! Property-based tests (`proptest`) verifying streaming chunk equivalence and batch idempotency
//! for Claude Code JSONL, OpenCode JSONL, and OpenCode SQLite adapters (`DRS-206`).
#![forbid(unsafe_code)]

use std::collections::BTreeSet;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::process::Command;

use proptest::prelude::*;
use rusqlite::{Connection, params};
use serde_json::json;

use rsvu_core::{RsvuError, SourceId, resolve_scope};
use rsvu_experience::{
    IngestExtractMode, WindowBudget, ingest_claude_code_file_and_extract,
    ingest_opencode_jsonl_file_and_extract, ingest_opencode_sqlite_and_extract,
};
use rsvu_ingest::{
    CLAUDE_CODE_HOST, ExclusionPolicy, IngestOptions, OPENCODE_HOST, OpencodeIngestOptions,
    Redactor, fts5_code_zh_callback,
};
use rsvu_storage::{CustomTokenizer, MemoryBudget, StoragePool, TokenizerKind};

fn setup_git(dir: &Path) -> Result<(), Box<dyn std::error::Error>> {
    fs::create_dir_all(dir)?;
    for args in [
        &["init"][..],
        &["config", "user.email", "t@rsvu.local"][..],
        &["config", "user.name", "T"][..],
    ] {
        Command::new("git").current_dir(dir).args(args).output()?;
    }
    fs::write(dir.join("README.md"), "seed\n")?;
    Command::new("git")
        .current_dir(dir)
        .args(["add", "README.md"])
        .output()?;
    Command::new("git")
        .current_dir(dir)
        .args(["commit", "-m", "init"])
        .output()?;
    Ok(())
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

type DbStateSnapshot = (
    BTreeSet<(String, String, String, u32)>,
    BTreeSet<(String, String, String)>,
    u64,
);

fn snapshot_db(pool: &StoragePool, host: &str) -> Result<DbStateSnapshot, RsvuError> {
    pool.with_reader(|conn| {
        let mut msgs = BTreeSet::new();
        {
            let mut st = conn.prepare(
                "SELECT session_id, message_id, redacted_content, turn_seq FROM messages WHERE host = ?1",
            ).map_err(|e| RsvuError::Storage { category: "snap_m", detail: e.to_string() })?;
            let rows = st.query_map(params![host], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?, u32::try_from(r.get::<_, i64>(3)?).unwrap_or(0)))
            }).map_err(|e| RsvuError::Storage { category: "snap_m", detail: e.to_string() })?;
            for r in rows {
                msgs.insert(r.map_err(|e| RsvuError::Storage { category: "snap_m", detail: e.to_string() })?);
            }
        }
        let mut acts = BTreeSet::new();
        {
            let mut st = conn.prepare(
                "SELECT session_id, action_id, action_kind FROM actions WHERE host = ?1",
            ).map_err(|e| RsvuError::Storage { category: "snap_a", detail: e.to_string() })?;
            let rows = st.query_map(params![host], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?))
            }).map_err(|e| RsvuError::Storage { category: "snap_a", detail: e.to_string() })?;
            for r in rows {
                acts.insert(r.map_err(|e| RsvuError::Storage { category: "snap_a", detail: e.to_string() })?);
            }
        }
        let offset: i64 = conn.query_row(
            "SELECT COALESCE(MAX(byte_offset), 0) FROM source_progress WHERE host = ?1",
            params![host],
            |r| r.get(0),
        ).map_err(|e| RsvuError::Storage { category: "snap_off", detail: e.to_string() })?;
        Ok((msgs, acts, u64::try_from(offset.max(0)).unwrap_or(0)))
    })
}

fn build_claude_stream(repo: &Path, count: usize) -> String {
    let mut out = String::new();
    for i in 0..count {
        out.push_str(&format!(
            "{{\"type\":\"user\",\"uuid\":\"cu-{i}\",\"sessionId\":\"cc-prop\",\"cwd\":\"{}\",\"message\":{{\"role\":\"user\",\"content\":\"拍板确认：claude_chunk_rule_{i} token=sk-live-Secret{i:06}AABBCC\"}}}}\n",
            repo.display()
        ));
        out.push_str(&format!(
            "{{\"type\":\"assistant\",\"uuid\":\"ca-{i}\",\"sessionId\":\"cc-prop\",\"cwd\":\"{}\",\"message\":{{\"role\":\"assistant\",\"content\":[{{\"type\":\"text\",\"text\":\"执行修改 src/m_{i}.rs\"}},{{\"type\":\"tool_use\",\"id\":\"call-{i}\",\"name\":\"Bash\",\"input\":{{\"command\":\"cargo test -p mod_{i} --locked\"}}}}]}}}}\n",
            repo.display()
        ));
    }
    out
}

fn build_opencode_stream(repo: &Path, count: usize) -> String {
    let mut out = String::new();
    for i in 0..count {
        out.push_str(&format!(
            "{{\"id\":\"om-{i}\",\"sessionID\":\"oc-prop\",\"directory\":\"{}\",\"role\":\"user\",\"timestamp\":{},\"parts\":[{{\"type\":\"text\",\"text\":\"拍板确认：opencode_chunk_rule_{i} ghp_SecretToken{i:010}123456\"}},{{\"type\":\"tool\",\"callID\":\"oc-c-{i}\",\"tool\":\"bash\",\"state\":{{\"status\":\"completed\",\"input\":{{\"command\":\"cargo test -p oc_{i}\"}},\"output\":\"ok\"}}}}]}}\n",
            repo.display(),
            1_765_800_000_000_i64 + i64::try_from(i).unwrap_or(0) * 1000
        ));
    }
    out
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(12))]

    #[test]
    fn proptest_claude_jsonl_arbitrary_chunking_matches_single_shot_and_idempotent(
        turns in 2_usize..7_usize,
        chunks in proptest::collection::vec(1_usize..=1024_usize, 1..24),
        tail_half_cut in 1_usize..40_usize,
    ) {
        let tmp = tempfile::tempdir().map_err(|e| TestCaseError::fail(e.to_string()))?;
        let repo = tmp.path().join("repo");
        setup_git(&repo).map_err(|e| TestCaseError::fail(e.to_string()))?;
        let scope = resolve_scope(&repo).map_err(|e| TestCaseError::fail(e.to_string()))?;
        let payload = build_claude_stream(&repo, turns);
        let bytes = payload.as_bytes();
        prop_assert!(bytes.len() > tail_half_cut + 1);

        let excl = ExclusionPolicy::with_standard_defaults();
        let red = Redactor::new_default().map_err(|e| TestCaseError::fail(e.to_string()))?;
        let opts = IngestOptions { default_workdir: Some(repo), ..IngestOptions::default() };
        let sid = SourceId::parse("cc-prop-src").map_err(|e| TestCaseError::fail(e.to_string()))?;

        // Reference single-shot full pass
        let full_path = tmp.path().join("full.jsonl");
        fs::write(&full_path, bytes).map_err(|e| TestCaseError::fail(e.to_string()))?;
        let full_pool = open_pool(&tmp.path().join("full.db")).map_err(|e| TestCaseError::fail(e.to_string()))?;
        ingest_claude_code_file_and_extract(
            &full_pool, &full_path, &sid, &scope, &excl, &red, 1_765_800_500,
            &opts, IngestExtractMode::OnlineAppend, WindowBudget::default(),
        ).map_err(|e| TestCaseError::fail(e.to_string()))?;
        let expected = snapshot_db(&full_pool, CLAUDE_CODE_HOST).map_err(|e| TestCaseError::fail(e.to_string()))?;

        // Incremental random chunk passes + trailing half-line cut
        let split_len = bytes.len() - tail_half_cut;
        let inc_path = tmp.path().join("inc.jsonl");
        fs::write(&inc_path, b"").map_err(|e| TestCaseError::fail(e.to_string()))?;
        let inc_pool = open_pool(&tmp.path().join("inc.db")).map_err(|e| TestCaseError::fail(e.to_string()))?;

        let mut pos = 0_usize;
        let mut idx = 0_usize;
        while pos < split_len {
            let step = chunks[idx % chunks.len()].min(split_len - pos);
            let mut f = OpenOptions::new().append(true).open(&inc_path).map_err(|e| TestCaseError::fail(e.to_string()))?;
            f.write_all(&bytes[pos..pos + step]).map_err(|e| TestCaseError::fail(e.to_string()))?;
            drop(f);
            ingest_claude_code_file_and_extract(
                &inc_pool, &inc_path, &sid, &scope, &excl, &red, 1_765_800_500,
                &opts, IngestExtractMode::OnlineAppend, WindowBudget::default(),
            ).map_err(|e| TestCaseError::fail(e.to_string()))?;
            pos += step;
            idx += 1;
        }
        // Finish remainder + idempotent replay
        let mut f = OpenOptions::new().append(true).open(&inc_path).map_err(|e| TestCaseError::fail(e.to_string()))?;
        f.write_all(&bytes[split_len..]).map_err(|e| TestCaseError::fail(e.to_string()))?;
        drop(f);
        ingest_claude_code_file_and_extract(
            &inc_pool, &inc_path, &sid, &scope, &excl, &red, 1_765_800_500,
            &opts, IngestExtractMode::OnlineAppend, WindowBudget::default(),
        ).map_err(|e| TestCaseError::fail(e.to_string()))?;
        let replay = ingest_claude_code_file_and_extract(
            &inc_pool, &inc_path, &sid, &scope, &excl, &red, 1_765_800_501,
            &opts, IngestExtractMode::OnlineAppend, WindowBudget::default(),
        ).map_err(|e| TestCaseError::fail(e.to_string()))?;
        prop_assert_eq!(replay.messages_upserted, 0);

        let actual = snapshot_db(&inc_pool, CLAUDE_CODE_HOST).map_err(|e| TestCaseError::fail(e.to_string()))?;
        prop_assert_eq!(actual, expected);
    }

    #[test]
    fn proptest_opencode_jsonl_arbitrary_chunking_matches_single_shot_and_idempotent(
        turns in 2_usize..6_usize,
        chunks in proptest::collection::vec(1_usize..=1024_usize, 1..20),
    ) {
        let tmp = tempfile::tempdir().map_err(|e| TestCaseError::fail(e.to_string()))?;
        let repo = tmp.path().join("repo_oc");
        setup_git(&repo).map_err(|e| TestCaseError::fail(e.to_string()))?;
        let scope = resolve_scope(&repo).map_err(|e| TestCaseError::fail(e.to_string()))?;
        let payload = build_opencode_stream(&repo, turns);
        let bytes = payload.as_bytes();

        let excl = ExclusionPolicy::with_standard_defaults();
        let red = Redactor::new_default().map_err(|e| TestCaseError::fail(e.to_string()))?;
        let opts = IngestOptions { default_workdir: Some(repo), ..IngestOptions::default() };
        let sid = SourceId::parse("oc-jl-prop-src").map_err(|e| TestCaseError::fail(e.to_string()))?;

        let full_path = tmp.path().join("oc_full.jsonl");
        fs::write(&full_path, bytes).map_err(|e| TestCaseError::fail(e.to_string()))?;
        let full_pool = open_pool(&tmp.path().join("oc_full.db")).map_err(|e| TestCaseError::fail(e.to_string()))?;
        ingest_opencode_jsonl_file_and_extract(
            &full_pool, &full_path, &sid, &scope, &excl, &red, 1_765_800_600,
            &opts, IngestExtractMode::OnlineAppend, WindowBudget::default(),
        ).map_err(|e| TestCaseError::fail(e.to_string()))?;
        let expected = snapshot_db(&full_pool, OPENCODE_HOST).map_err(|e| TestCaseError::fail(e.to_string()))?;

        let inc_path = tmp.path().join("oc_inc.jsonl");
        fs::write(&inc_path, b"").map_err(|e| TestCaseError::fail(e.to_string()))?;
        let inc_pool = open_pool(&tmp.path().join("oc_inc.db")).map_err(|e| TestCaseError::fail(e.to_string()))?;
        let mut pos = 0_usize;
        let mut idx = 0_usize;
        while pos < bytes.len() {
            let step = chunks[idx % chunks.len()].min(bytes.len() - pos);
            let mut f = OpenOptions::new().append(true).open(&inc_path).map_err(|e| TestCaseError::fail(e.to_string()))?;
            f.write_all(&bytes[pos..pos + step]).map_err(|e| TestCaseError::fail(e.to_string()))?;
            drop(f);
            ingest_opencode_jsonl_file_and_extract(
                &inc_pool, &inc_path, &sid, &scope, &excl, &red, 1_765_800_600,
                &opts, IngestExtractMode::OnlineAppend, WindowBudget::default(),
            ).map_err(|e| TestCaseError::fail(e.to_string()))?;
            pos += step;
            idx += 1;
        }
        let actual = snapshot_db(&inc_pool, OPENCODE_HOST).map_err(|e| TestCaseError::fail(e.to_string()))?;
        prop_assert_eq!(actual, expected);
    }

    #[test]
    fn proptest_opencode_sqlite_random_batch_sizes_match_single_shot(
        row_count in 4_usize..16_usize,
        max_rows in 1_usize..=8_usize,
        max_bytes in 1024_usize..=4096_usize,
    ) {
        let tmp = tempfile::tempdir().map_err(|e| TestCaseError::fail(e.to_string()))?;
        let repo = tmp.path().join("repo_oc_sql");
        setup_git(&repo).map_err(|e| TestCaseError::fail(e.to_string()))?;

        let ext_db = tmp.path().join("oc_ext.db");
        let ext = Connection::open(&ext_db).map_err(|e| TestCaseError::fail(e.to_string()))?;
        ext.execute_batch(
            "PRAGMA journal_mode = WAL;
             CREATE TABLE project (id TEXT PRIMARY KEY, worktree TEXT NOT NULL);
             CREATE TABLE session (id TEXT PRIMARY KEY, project_id TEXT, directory TEXT NOT NULL, time_created INTEGER NOT NULL);
             CREATE TABLE message (id TEXT PRIMARY KEY, session_id TEXT NOT NULL, time_created INTEGER NOT NULL, data TEXT NOT NULL);
             CREATE TABLE part (id TEXT PRIMARY KEY, message_id TEXT NOT NULL, session_id TEXT NOT NULL, time_created INTEGER NOT NULL, data TEXT NOT NULL);",
        ).map_err(|e| TestCaseError::fail(e.to_string()))?;
        ext.execute("INSERT INTO project (id, worktree) VALUES ('p1', ?1)", params![repo.to_string_lossy()]).map_err(|e| TestCaseError::fail(e.to_string()))?;
        ext.execute("INSERT INTO session (id, project_id, directory, time_created) VALUES ('s1', 'p1', ?1, 1000)", params![repo.to_string_lossy()]).map_err(|e| TestCaseError::fail(e.to_string()))?;
        ext.execute("INSERT INTO message (id, session_id, time_created, data) VALUES ('m1', 's1', 1000, '{\"role\":\"user\"}')", []).map_err(|e| TestCaseError::fail(e.to_string()))?;
        for i in 0..row_count {
            ext.execute(
                "INSERT INTO part (id, message_id, session_id, time_created, data) VALUES (?1, 'm1', 's1', ?2, ?3)",
                params![format!("prt-{i:03}"), 1000 + i64::try_from(i).unwrap_or(0), json!({"type": "text", "text": format!("拍板确认：opencode_sql_prop_{i}")}).to_string()],
            ).map_err(|e| TestCaseError::fail(e.to_string()))?;
        }

        let excl = ExclusionPolicy::with_standard_defaults();
        let red = Redactor::new_default().map_err(|e| TestCaseError::fail(e.to_string()))?;
        let sid = SourceId::parse("oc-sql-prop").map_err(|e| TestCaseError::fail(e.to_string()))?;

        let full_pool = open_pool(&tmp.path().join("sql_full.db")).map_err(|e| TestCaseError::fail(e.to_string()))?;
        let full_opts = OpencodeIngestOptions::default();
        ingest_opencode_sqlite_and_extract(
            &full_pool, &ext_db, &sid, &excl, &red, 1_765_800_700, &full_opts,
            IngestExtractMode::OnlineAppend, WindowBudget::default(),
        ).map_err(|e| TestCaseError::fail(e.to_string()))?;
        let expected = snapshot_db(&full_pool, OPENCODE_HOST).map_err(|e| TestCaseError::fail(e.to_string()))?;

        let bat_pool = open_pool(&tmp.path().join("sql_bat.db")).map_err(|e| TestCaseError::fail(e.to_string()))?;
        let mut bat_opts = OpencodeIngestOptions::default();
        bat_opts.open_config.max_batch_rows = max_rows;
        bat_opts.open_config.max_batch_bytes = max_bytes;
        ingest_opencode_sqlite_and_extract(
            &bat_pool, &ext_db, &sid, &excl, &red, 1_765_800_700, &bat_opts,
            IngestExtractMode::OnlineAppend, WindowBudget::default(),
        ).map_err(|e| TestCaseError::fail(e.to_string()))?;
        let replay = ingest_opencode_sqlite_and_extract(
            &bat_pool, &ext_db, &sid, &excl, &red, 1_765_800_701, &bat_opts,
            IngestExtractMode::OnlineAppend, WindowBudget::default(),
        ).map_err(|e| TestCaseError::fail(e.to_string()))?;
        prop_assert_eq!(replay.messages_upserted, 0);

        let actual = snapshot_db(&bat_pool, OPENCODE_HOST).map_err(|e| TestCaseError::fail(e.to_string()))?;
        prop_assert_eq!(actual, expected);
    }
}
