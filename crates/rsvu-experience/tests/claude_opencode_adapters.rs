//! Integration tests for Claude Code JSONL adapter, truncation reconciliation,
//! secret redaction, SSH exclusion, and worktree isolation (`DRS-206`).
#![forbid(unsafe_code)]

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::process::Command;

use rusqlite::params;

use rsvu_core::{RsvuError, SessionId, SourceId, resolve_scope};
use rsvu_experience::{
    IngestExtractMode, ScopedSearchRequest, WindowBudget, ingest_claude_code_file_and_extract,
    search_project_with_conn,
};
use rsvu_ingest::{
    CLAUDE_CODE_HOST, ExclusionPolicy, IngestOptions, Redactor, fts5_code_zh_callback,
};
use rsvu_storage::{
    CustomTokenizer, MemoryBudget, StoragePool, TokenizerKind,
    open_readonly_query_connection_with_tokenizer,
};

fn setup_worktrees(
    base: &Path,
) -> Result<(std::path::PathBuf, std::path::PathBuf), Box<dyn std::error::Error>> {
    let repo_a = base.join("repo_a");
    let repo_a_feat = base.join("repo_a_feat");
    fs::create_dir_all(repo_a.join("packages/gateway"))?;
    fs::create_dir_all(repo_a.join(".ssh"))?;
    for args in [
        &["init"][..],
        &["config", "user.email", "t@rsvu.local"][..],
        &["config", "user.name", "T"][..],
    ] {
        Command::new("git")
            .current_dir(&repo_a)
            .args(args)
            .output()?;
    }
    fs::write(repo_a.join("README.md"), "seed\n")?;
    Command::new("git")
        .current_dir(&repo_a)
        .args(["add", "README.md"])
        .output()?;
    Command::new("git")
        .current_dir(&repo_a)
        .args(["commit", "-m", "init"])
        .output()?;
    Command::new("git")
        .current_dir(&repo_a)
        .args([
            "worktree",
            "add",
            "-b",
            "feat",
            &repo_a_feat.to_string_lossy(),
        ])
        .output()?;
    Ok((repo_a, repo_a_feat))
}

fn search_hit_len(
    ro: &rusqlite::Connection,
    cwd: &Path,
    host: &str,
    query: &str,
) -> Result<usize, Box<dyn std::error::Error>> {
    let res = search_project_with_conn(
        ro,
        &ScopedSearchRequest {
            cwd: cwd.to_path_buf(),
            host: host.to_owned(),
            session_id: SessionId::parse("q-check")?,
            query: query.to_owned(),
            limit: 5,
            include_global_rules: false,
        },
    )?;
    Ok(res.hits.len())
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
fn claude_code_frozen_v1_ingest_truncation_redaction_and_exclusion()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let (repo_a, repo_a_feat) = setup_worktrees(tmp.path())?;
    let fixture_root =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/frozen/claude_v1");
    let raw_main = fs::read_to_string(fixture_root.join("sources/claude_wt_main.jsonl"))?
        .replace("__REPO_A_MAIN__", &repo_a.to_string_lossy())
        .replace("__REPO_A_SSH__", &repo_a.join(".ssh").to_string_lossy());
    let main_jsonl = tmp.path().join("claude_main.jsonl");
    fs::write(&main_jsonl, &raw_main)?;

    let raw_feat = fs::read_to_string(fixture_root.join("sources/claude_wt_feature.jsonl"))?
        .replace("__REPO_A_FEAT__", &repo_a_feat.to_string_lossy());
    let feat_jsonl = tmp.path().join("claude_feat.jsonl");
    fs::write(&feat_jsonl, &raw_feat)?;

    let db_path = tmp.path().join("claude_test.db");
    let pool = open_pool(&db_path)?;
    let excl = ExclusionPolicy::with_standard_defaults();
    let red = Redactor::new_default()?;
    let scope_a = resolve_scope(&repo_a.join("packages/gateway"))?;
    let opts = IngestOptions {
        default_workdir: Some(repo_a.join("packages/gateway")),
        ..IngestOptions::default()
    };
    let sid_main = SourceId::parse("cc-main-src")?;

    let rep = ingest_claude_code_file_and_extract(
        &pool,
        &main_jsonl,
        &sid_main,
        &scope_a,
        &excl,
        &red,
        1_765_500_050,
        &opts,
        IngestExtractMode::OnlineAppend,
        WindowBudget::default(),
    )?;
    assert!(!rep.reconciled);
    assert!(rep.messages_upserted >= 3);

    let ro = open_readonly_query_connection_with_tokenizer(
        &db_path,
        4096,
        500,
        Some(CustomTokenizer {
            name: "rsvu_code_zh",
            callback: fts5_code_zh_callback,
        }),
    )?;
    assert_eq!(
        search_hit_len(&ro, &repo_a, CLAUDE_CODE_HOST, "1122334455")?,
        0
    );
    let raw_secret_cnt: i64 = ro.query_row(
        "SELECT COUNT(*) FROM messages WHERE redacted_content LIKE '%ClaudeSecret1122334455%'",
        [],
        |r| r.get(0),
    )?;
    assert_eq!(raw_secret_cnt, 0);
    let redacted_cnt: i64 = ro.query_row(
        "SELECT COUNT(*) FROM messages WHERE host = ?1 AND redacted_content LIKE '%[REDACTED:%'",
        params![CLAUDE_CODE_HOST],
        |r| r.get(0),
    )?;
    assert!(redacted_cnt >= 1);
    assert_eq!(
        search_hit_len(&ro, &repo_a, CLAUDE_CODE_HOST, "claudesshexcludedcanary99")?,
        0
    );
    assert!(search_hit_len(&ro, &repo_a, CLAUDE_CODE_HOST, "rate_limiter_v3")? >= 1);

    let scope_f = resolve_scope(&repo_a_feat)?;
    ingest_claude_code_file_and_extract(
        &pool,
        &feat_jsonl,
        &SourceId::parse("cc-feat-src")?,
        &scope_f,
        &excl,
        &red,
        1_765_500_060,
        &IngestOptions {
            default_workdir: Some(repo_a_feat.clone()),
            ..IngestOptions::default()
        },
        IngestExtractMode::OnlineAppend,
        WindowBudget::default(),
    )?;
    assert_eq!(
        search_hit_len(&ro, &repo_a, CLAUDE_CODE_HOST, "claudewtfeaturecanary77")?,
        0
    );

    let truncated_first_line = format!("{}\n", raw_main.lines().next().ok_or("first line")?);
    fs::write(&main_jsonl, &truncated_first_line)?;
    let rep_trunc = ingest_claude_code_file_and_extract(
        &pool,
        &main_jsonl,
        &sid_main,
        &scope_a,
        &excl,
        &red,
        1_765_500_070,
        &opts,
        IngestExtractMode::OnlineAppend,
        WindowBudget::default(),
    )?;
    assert!(rep_trunc.reconciled);
    let mut f = OpenOptions::new().append(true).open(&main_jsonl)?;
    writeln!(
        f,
        r#"{{"type":"user","uuid":"cc-app","sessionId":"cc-sess-main","cwd":"{}","message":{{"role":"user","content":"拍板确认：claudeposttruncatecanary42 恢复追加"}}}}"#,
        repo_a.display()
    )?;
    drop(f);
    let rep_app = ingest_claude_code_file_and_extract(
        &pool,
        &main_jsonl,
        &sid_main,
        &scope_a,
        &excl,
        &red,
        1_765_500_080,
        &opts,
        IngestExtractMode::OnlineAppend,
        WindowBudget::default(),
    )?;
    assert!(!rep_app.reconciled);
    assert_eq!(
        search_hit_len(&ro, &repo_a, CLAUDE_CODE_HOST, "claudeposttruncatecanary42")?,
        1
    );
    Ok(())
}
