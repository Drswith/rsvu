//! Cross-host collaborative recall & worktree isolation tests across Codex, Claude Code,
//! OpenCode, and Cursor (`DRS-206`).
#![forbid(unsafe_code)]

use std::fs;
use std::path::Path;
use std::process::Command;

use rsvu_core::{RsvuError, SessionId, SourceId, resolve_scope};
use rsvu_experience::{
    EvidenceReadRequest, IngestExtractMode, ProjectExperienceEngine, ProjectQueryRequest,
    QueryMode, WindowBudget, ingest_claude_code_file_and_extract, ingest_codex_file_and_extract,
    read_evidence_with_conn,
};
use rsvu_ingest::{
    CLAUDE_CODE_HOST, CURSOR_HOST, ExclusionPolicy, IngestOptions, OPENCODE_HOST, Redactor,
    fts5_code_zh_callback,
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
    fs::create_dir_all(&repo_a)?;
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
fn cross_host_confirmed_repo_decision_shares_evidence_while_local_inferred_stays_isolated()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let (repo_a, repo_a_feat) = setup_worktrees(tmp.path())?;
    let db_path = tmp.path().join("cross_host.db");
    let pool = open_pool(&db_path)?;
    let excl = ExclusionPolicy::with_standard_defaults();
    let red = Redactor::new_default()?;

    // 1. Codex records a CONFIRMED repo decision AND an unconfirmed wt_main local candidate.
    let codex_jsonl = tmp.path().join("codex.jsonl");
    fs::write(
        &codex_jsonl,
        format!(
            concat!(
                r#"{{"type":"session_meta","payload":{{"id":"codex-s1","cwd":"{}","timestamp":1765700000}}}}"#,
                "\n",
                r#"{{"id":"cx-m1","session_id":"codex-s1","role":"user","cwd":"{}","timestamp":1765700001,"content":"拍板确认：跨宿主统一契约 codex_confirmed_repo_rule_alpha 使用强类型 Newtype"}}"#,
                "\n",
                r#"{{"id":"cx-m2","session_id":"codex-s1","role":"assistant","cwd":"{}","timestamp":1765700002,"content":"建议先试一下 codex_wt_main_unconfirmed_local_only 开关，暂未拍板"}}"#,
                "\n"
            ),
            repo_a.display(),
            repo_a.display(),
            repo_a.display()
        ),
    )?;
    let scope_a = resolve_scope(&repo_a)?;
    let codex_src = SourceId::parse("codex-cross-src")?;
    ingest_codex_file_and_extract(
        &pool,
        &codex_jsonl,
        &codex_src,
        &scope_a,
        &excl,
        &red,
        1_765_700_010,
        &IngestOptions {
            default_workdir: Some(repo_a.clone()),
            ..IngestOptions::default()
        },
        IngestExtractMode::OnlineAppend,
        WindowBudget::default(),
    )?;

    // 2. Claude Code in `wt_feature` recalls Codex's confirmed repo rule, NOT unconfirmed wt_main local.
    let engine = ProjectExperienceEngine::new();
    let cc_resp = engine.query_project(
        &pool,
        &ProjectQueryRequest {
            cwd: repo_a_feat.clone(),
            host: CLAUDE_CODE_HOST.to_owned(),
            session_id: SessionId::parse("cc-feat-q")?,
            prompt: "codex_confirmed_repo_rule_alpha codex_wt_main_unconfirmed_local_only"
                .to_owned(),
            mode: QueryMode::ActiveQuery,
            max_items: 10,
            max_context_chars: 4000,
            include_global_rules: false,
        },
    )?;
    let codex_item = cc_resp
        .items
        .iter()
        .find(|it| it.summary_text.contains("codex_confirmed_repo_rule_alpha"))
        .ok_or("Claude Code failed to recall Codex confirmed repo rule")?;
    let ev_ptr = codex_item
        .evidence
        .first()
        .ok_or("codex evidence pointer")?;
    assert_eq!(ev_ptr.host, "codex");
    assert!(!cc_resp.items.iter().any(|it| {
        it.summary_text
            .contains("codex_wt_main_unconfirmed_local_only")
    }));

    // 3. OpenCode & Cursor in `wt_feature` also recall it AND deep-read original Codex evidence.
    for caller_host in [OPENCODE_HOST, CURSOR_HOST] {
        let r = engine.query_project(
            &pool,
            &ProjectQueryRequest {
                cwd: repo_a_feat.clone(),
                host: caller_host.to_owned(),
                session_id: SessionId::parse("host-feat-q")?,
                prompt: "codex_confirmed_repo_rule_alpha".to_owned(),
                mode: QueryMode::ActiveQuery,
                max_items: 5,
                max_context_chars: 2000,
                include_global_rules: false,
            },
        )?;
        assert!(
            r.items
                .iter()
                .any(|it| it.summary_text.contains("codex_confirmed_repo_rule_alpha"))
        );
    }

    let ro = open_readonly_query_connection_with_tokenizer(
        &db_path,
        4096,
        500,
        Some(CustomTokenizer {
            name: "rsvu_code_zh",
            callback: fts5_code_zh_callback,
        }),
    )?;
    let ev = read_evidence_with_conn(
        &ro,
        &EvidenceReadRequest {
            cwd: repo_a_feat.clone(),
            host: ev_ptr.host.clone(),
            source_id: ev_ptr.source_id.clone(),
            session_id: ev_ptr.session_id.clone(),
            evidence_offset: ev_ptr.evidence_offset,
            context_before: 1,
            context_after: 1,
            max_chars: 2000,
            allow_cross_project: false,
        },
    )?;
    assert_eq!(ev.host, "codex");
    assert_eq!(ev.target_message_id, "cx-m1");
    assert!(ev.messages.iter().any(|m| m.is_target));

    // 4. Reverse sharing: Claude Code confirmed repo rule visible to Codex in `wt_feature`.
    let cc_jsonl = tmp.path().join("cc_rev.jsonl");
    fs::write(
        &cc_jsonl,
        format!(
            concat!(
                r#"{{"type":"user","uuid":"cc-r1","sessionId":"cc-rev-s1","cwd":"{}","message":{{"role":"user","content":"拍板确认：claude_reverse_repo_rule_beta 允许复用"}}}}"#,
                "\n"
            ),
            repo_a.display()
        ),
    )?;
    ingest_claude_code_file_and_extract(
        &pool,
        &cc_jsonl,
        &SourceId::parse("cc-rev-src")?,
        &scope_a,
        &excl,
        &red,
        1_765_700_100,
        &IngestOptions {
            default_workdir: Some(repo_a),
            ..IngestOptions::default()
        },
        IngestExtractMode::OnlineAppend,
        WindowBudget::default(),
    )?;
    let cx_resp = engine.query_project(
        &pool,
        &ProjectQueryRequest {
            cwd: repo_a_feat,
            host: "codex".to_owned(),
            session_id: SessionId::parse("cx-q-rev")?,
            prompt: "claude_reverse_repo_rule_beta".to_owned(),
            mode: QueryMode::ActiveQuery,
            max_items: 5,
            max_context_chars: 2000,
            include_global_rules: false,
        },
    )?;
    assert!(
        cx_resp
            .items
            .iter()
            .any(|it| it.summary_text.contains("claude_reverse_repo_rule_beta"))
    );
    Ok(())
}
