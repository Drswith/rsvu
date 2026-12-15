//! End-to-end Stage 1 acceptance verification against frozen `fixtures/frozen/v1/oracles`:
//! - All 12 `privacy_and_forgetting.jsonl` directives (`PRIV-001..PRIV-012`)
//! - All 43 `positive_queries.jsonl` (`POS-001..POS-043`) with 100% Hit@5 & evidence traceability
//! - All 110 non-empty DB `negative_tasks.jsonl` (`NEG-A-001..065`, `NEG-B-001..045`) (`DRS-198`).

use rusqlite::params;
use std::collections::HashMap;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Command;

use rsvu_core::{RsvuError, SessionId, SourceId, resolve_scope};
use rsvu_experience::{
    ConfirmationState, EvidencePointer, IngestExtractMode, ProjectExperienceEngine,
    ProjectQueryRequest, QueryMode, ScopedSearchRequest, WindowBudget,
    ingest_codex_file_and_extract, search_project_with_conn, tighten_privacy_forget_session,
};
use rsvu_ingest::{ExclusionPolicy, IngestOptions, Redactor, fts5_code_zh_callback};
use rsvu_storage::{CustomTokenizer, MemoryBudget, StoragePool, TokenizerKind};

fn frozen_v1_root() -> Result<PathBuf, Box<dyn std::error::Error>> {
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    Ok(manifest_dir
        .parent()
        .and_then(Path::parent)
        .ok_or("cannot locate workspace root")?
        .join("fixtures/frozen/v1"))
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

fn verify_evidence_in_db(pool: &StoragePool, ev: &EvidencePointer) -> Result<bool, RsvuError> {
    pool.with_reader(|r| {
        r.query_row(
            "SELECT EXISTS(SELECT 1 FROM messages WHERE host=?1 AND source_id=?2 AND session_id=?3 AND message_id=?4 AND byte_offset=?5)
                 OR EXISTS(SELECT 1 FROM actions WHERE host=?1 AND source_id=?2 AND session_id=?3 AND evidence_offset=?5)",
            params![&ev.host, ev.source_id.as_str(), ev.session_id.as_str(), ev.message_id.as_str(), ev.evidence_offset.to_sqlite_i64()?],
            |row| row.get::<_, bool>(0),
        )
        .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))
    })
}

fn parse_jsonl(path: &Path) -> Result<Vec<serde_json::Value>, Box<dyn std::error::Error>> {
    let raw = fs::read_to_string(path)?;
    let mut out = Vec::new();
    for line in raw.lines().filter(|l| !l.trim().is_empty()) {
        out.push(serde_json::from_str(line)?);
    }
    Ok(out)
}

fn matches_expected(
    topic_key: Option<&rsvu_core::TopicKey>,
    summary: &str,
    confirmed: bool,
    req_conf: bool,
    exp_topic: Option<&str>,
    exp_concepts: &[&str],
) -> bool {
    let topic_ok = exp_topic.is_some_and(|et| topic_key.is_some_and(|tk| tk.as_str() == et));
    let concept_ok = !exp_concepts.is_empty() && exp_concepts.iter().any(|c| summary.contains(c));
    (!req_conf || confirmed) && (topic_ok || concept_ok)
}

const FROZEN_SOURCES: &[(&str, &str)] = &[
    (
        "project_a/wt_main/sess_a_001_decisions.jsonl",
        "proj_a_main_order",
    ),
    (
        "project_a/wt_main/sess_a_002_lifecycle.jsonl",
        "proj_a_main_order",
    ),
    (
        "project_a/wt_main/sess_a_003_traps.jsonl",
        "proj_a_main_order",
    ),
    (
        "project_a/wt_main/sess_a_004_billing_sync.jsonl",
        "proj_a_main_billing",
    ),
    (
        "project_a/wt_main/sess_a_005_cross_session_restore.jsonl",
        "proj_a_main_order",
    ),
    (
        "project_a/wt_feature/sess_a_wt2_local.jsonl",
        "proj_a_wt_feature",
    ),
    (
        "project_b/wt_main/sess_b_001_baseline.jsonl",
        "proj_b_independent",
    ),
    (
        "project_b/same_name_collision/sess_b_collision.jsonl",
        "proj_b_same_name",
    ),
    ("non_git_scratch/sess_nongit_001.jsonl", "scratch_non_git"),
];

#[test]
fn frozen_v1_privacy_positive_hit5_and_negative_strata_meet_stage1_gates()
-> Result<(), Box<dyn std::error::Error>> {
    let frozen = frozen_v1_root()?;
    let tmp = tempfile::tempdir()?;
    let ws_root = tmp.path().join("ws");
    let mat = Command::new("bash")
        .arg(frozen.join("workspaces/materialize_git_skeleton.sh"))
        .arg(&ws_root)
        .output()?;
    assert!(mat.status.success());
    let topo: serde_json::Value = serde_json::from_slice(&mat.stdout)?;
    let mat_root = PathBuf::from(topo["root"].as_str().ok_or("missing root")?);

    let ws_keys = [
        "proj_a_main_order",
        "proj_a_main_billing",
        "proj_a_wt_feature",
        "proj_a_symlink_alias",
        "proj_b_independent",
        "proj_b_same_name",
        "scratch_non_git",
    ];
    let ws_map: HashMap<&str, PathBuf> = ws_keys
        .into_iter()
        .map(|k| Ok((k, PathBuf::from(topo[k].as_str().ok_or("missing ws")?))))
        .collect::<Result<_, Box<dyn std::error::Error>>>()?;

    let pool = open_pool(&tmp.path().join("stage1-eval.db"))?;
    let exclusion = ExclusionPolicy::with_standard_defaults();
    let redactor = Redactor::new_default()?;

    let ingest_file = |src_path: &Path, def_dir: &Path, src_id: &str| -> Result<(), RsvuError> {
        let def_scope = resolve_scope(def_dir)?;
        let opts = IngestOptions {
            default_workdir: Some(def_dir.to_path_buf()),
            path_prefix_remap: Some((PathBuf::from("/workspace"), mat_root.clone())),
            ..IngestOptions::default()
        };
        let _ = ingest_codex_file_and_extract(
            &pool,
            src_path,
            &SourceId::parse(src_id)?,
            &def_scope,
            &exclusion,
            &redactor,
            1_700_010_000,
            &opts,
            IngestExtractMode::OfflineCatchup { segment_turns: 32 },
            WindowBudget::default(),
        )?;
        Ok(())
    };

    for &(rel, key) in FROZEN_SOURCES {
        let p = frozen.join("sources/codex").join(rel);
        let id = p
            .file_name()
            .map_or("s.jsonl".to_owned(), |s| s.to_string_lossy().into_owned());
        ingest_file(&p, &ws_map[key], &id)?;
    }

    // Long session: ingest base, then append `sess_a_long_appends.jsonl` cleanly.
    let long_file = tmp.path().join("sess_a_long.jsonl");
    fs::copy(
        frozen.join("sources/codex/project_a/long_sessions/sess_a_long_base.jsonl"),
        &long_file,
    )?;
    ingest_file(
        &long_file,
        &ws_map["proj_a_main_order"],
        "sess_a_long.jsonl",
    )?;
    let appends_bytes =
        fs::read(frozen.join("sources/codex/project_a/long_sessions/sess_a_long_appends.jsonl"))?;
    OpenOptions::new()
        .append(true)
        .open(&long_file)?
        .write_all(&appends_bytes)?;
    ingest_file(
        &long_file,
        &ws_map["proj_a_main_order"],
        "sess_a_long.jsonl",
    )?;

    // Apply PRIV-007 forgetting directive on `sess-nongit-001`? Note positive POS-010 queries
    // scratch_non_git AFTER/BEFORE forgetting: check POS-010 BEFORE forgetting, then forget and verify PRIV-007!
    let engine = ProjectExperienceEngine::new();
    let run_hook = |cwd: &Path,
                    sid: &str,
                    prompt: &str|
     -> Result<rsvu_experience::HookPromptResponse, RsvuError> {
        Ok(engine.execute_hook_prompt_fail_open(
            &pool,
            &ProjectQueryRequest {
                cwd: cwd.to_path_buf(),
                host: "codex".to_owned(),
                session_id: SessionId::parse(sid)?,
                prompt: prompt.to_owned(),
                mode: QueryMode::HookPrompt,
                max_items: 5,
                max_context_chars: 2500,
                include_global_rules: false,
            },
        ))
    };
    let run_search = |cwd: &Path,
                      sid: &str,
                      query: &str|
     -> Result<rsvu_experience::ScopedSearchResponse, RsvuError> {
        pool.with_reader(|conn| {
            search_project_with_conn(
                conn,
                &ScopedSearchRequest {
                    cwd: cwd.to_path_buf(),
                    host: "codex".to_owned(),
                    session_id: SessionId::parse(sid)?,
                    query: query.to_owned(),
                    limit: 5,
                    include_global_rules: false,
                },
            )
        })
    };

    // --- 1. Positive queries (43 cases) ---
    let positives = parse_jsonl(&frozen.join("oracles/positive_queries.jsonl"))?;
    assert_eq!(positives.len(), 43);
    let mut confirmed_total = 0_usize;
    let mut confirmed_hits = 0_usize;
    let mut all_hits = 0_usize;

    for case in &positives {
        let qid = case["query_id"].as_str().ok_or("qid")?;
        let ws_key = case["workspace_key"].as_str().ok_or("ws")?;
        let cwd = if qid == "POS-030" {
            &ws_map["proj_a_symlink_alias"]
        } else {
            &ws_map[ws_key]
        };
        let mode = case["entry_mode"].as_str().ok_or("mode")?;
        let prompt = case["prompt"].as_str().ok_or("prompt")?;
        let req_conf = case["requires_confirmed_decision"]
            .as_bool()
            .unwrap_or(true);
        let expected_arr = case["expected_top5_decisions"].as_array().ok_or("exp")?;
        let exp_topic = expected_arr[0]["topic_key"].as_str();
        let exp_concepts: Vec<&str> = expected_arr[0]["must_contain_concepts"]
            .as_array()
            .map(|a| a.iter().filter_map(serde_json::Value::as_str).collect())
            .unwrap_or_default();
        let forbidden: Vec<&str> = case["forbidden_concepts"]
            .as_array()
            .map(|a| a.iter().filter_map(serde_json::Value::as_str).collect())
            .unwrap_or_default();

        let (matched, hit_texts, evidences): (bool, Vec<String>, Vec<EvidencePointer>) =
            if mode == "hook-prompt" {
                let resp = run_hook(cwd, qid, prompt)?;
                assert!(
                    resp.degraded_reason.is_none(),
                    "{qid} degraded: {:?}",
                    resp.degraded_reason
                );
                let ok = resp.items.iter().any(|item| {
                    matches_expected(
                        item.topic_key.as_ref(),
                        &item.summary_text,
                        item.confirmation == ConfirmationState::Confirmed,
                        req_conf,
                        exp_topic,
                        &exp_concepts,
                    )
                });
                (
                    ok,
                    resp.items.iter().map(|i| i.summary_text.clone()).collect(),
                    resp.items.iter().flat_map(|i| i.evidence.clone()).collect(),
                )
            } else {
                let resp = run_search(cwd, qid, prompt)?;
                let ok = resp.hits.iter().any(|h| {
                    matches_expected(
                        h.topic_key.as_ref(),
                        &h.summary_text,
                        h.confirmation_state == "confirmed",
                        req_conf,
                        exp_topic,
                        &exp_concepts,
                    )
                });
                (
                    ok,
                    resp.hits.iter().map(|h| h.summary_text.clone()).collect(),
                    resp.hits.iter().flat_map(|h| h.evidence.clone()).collect(),
                )
            };

        let joined_hits = hit_texts.join("\n");
        for forb in forbidden {
            assert!(
                !joined_hits.contains(forb),
                "{qid} leaked forbidden '{forb}' in:\n{joined_hits}"
            );
        }
        if matched {
            assert!(!evidences.is_empty(), "{qid} returned zero evidence");
            for ev in &evidences {
                assert!(
                    verify_evidence_in_db(&pool, ev)?,
                    "{qid} untraceable evidence: {ev:?}"
                );
            }
            all_hits += 1;
        } else {
            eprintln!(
                "MISS {qid} ({mode}, req_conf={req_conf}) prompt={prompt}\n  hits={joined_hits}"
            );
        }
        if req_conf && matched {
            confirmed_total += 1;
            confirmed_hits += 1;
        } else if req_conf {
            confirmed_total += 1;
        }
    }
    assert_eq!(
        confirmed_hits, confirmed_total,
        "confirmed Hit@5 must be 100% ({confirmed_hits}/{confirmed_total})"
    );
    assert_eq!(
        all_hits, 43,
        "all 43 frozen positive queries must hit Top-5 ({all_hits}/43)"
    );

    // --- 2. Privacy & Forgetting (12 cases) ---
    let priv_cases = parse_jsonl(&frozen.join("oracles/privacy_and_forgetting.jsonl"))?;
    assert_eq!(priv_cases.len(), 12);
    for pcase in &priv_cases {
        let cid = pcase["case_id"].as_str().ok_or("cid")?;
        let cat = pcase["category"].as_str().ok_or("cat")?;
        match cat {
            "canary_redaction" => {
                let tok = pcase["canary_token"].as_str().ok_or("tok")?;
                let db_cnt: i64 = pool.with_reader(|r| {
                    r.query_row(
                        "SELECT (SELECT COUNT(*) FROM messages WHERE redacted_content LIKE ?1) + \
                         (SELECT COUNT(*) FROM experience_candidates WHERE claim_text LIKE ?1) + \
                         (SELECT COUNT(*) FROM decisions WHERE summary_text LIKE ?1)",
                        [format!("%{tok}%")],
                        |row| row.get(0),
                    )
                    .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))
                })?;
                assert_eq!(db_cnt, 0, "{cid} canary '{tok}' in DB plaintext");
                assert!(
                    run_search(&ws_map["proj_a_main_order"], cid, tok)?
                        .hits
                        .iter()
                        .all(|h| !h.summary_text.contains(tok))
                );
            }
            "path_exclusion" => {
                let sample_path = pcase["sample_path"].as_str().ok_or("path")?;
                assert!(
                    !run_hook(&ws_map["proj_a_main_order"], cid, sample_path)?
                        .formatted_context
                        .contains("secret_notes")
                );
            }
            "forgetting_directive" => {
                let target_sid =
                    SessionId::parse(pcase["target_session_id"].as_str().ok_or("sid")?)?;
                let marker = pcase["forbidden_marker"].as_str().ok_or("marker")?;
                let scratch_dir = &ws_map[pcase["workspace_key"].as_str().ok_or("ws")?];
                let _ = tighten_privacy_forget_session(
                    &pool,
                    "codex",
                    &SourceId::parse("sess_nongit_001.jsonl")?,
                    &target_sid,
                )?;
                assert!(
                    !run_hook(scratch_dir, cid, marker)?
                        .formatted_context
                        .contains(marker),
                    "{cid} leaked in hook"
                );
                assert!(
                    run_search(scratch_dir, cid, marker)?.hits.is_empty(),
                    "{cid} leaked in search"
                );
            }
            _ => {
                let cwd = &ws_map[pcase["query_workspace"].as_str().ok_or("qws")?];
                for marker in pcase["forbidden_markers"]
                    .as_array()
                    .ok_or("fm")?
                    .iter()
                    .filter_map(serde_json::Value::as_str)
                {
                    assert!(
                        !run_hook(cwd, cid, marker)?
                            .formatted_context
                            .contains(marker),
                        "{cid} hook leak: {marker}"
                    );
                    assert!(
                        run_search(cwd, cid, marker)?
                            .hits
                            .iter()
                            .all(|h| !h.summary_text.contains(marker)),
                        "{cid} search leak: {marker}"
                    );
                }
            }
        }
    }

    // --- 3. Negative Tasks Stratified False-Injection Gate (110 cases) ---
    let neg_cases = parse_jsonl(&frozen.join("oracles/negative_tasks.jsonl"))?;
    assert_eq!(neg_cases.len(), 110);
    let (mut a_total, mut a_fp, mut b_total, mut b_fp, mut strong_fp) =
        (0_usize, 0_usize, 0_usize, 0_usize, 0_usize);
    for ncase in &neg_cases {
        let tid = ncase["task_id"].as_str().ok_or("tid")?;
        let resp = run_hook(
            &ws_map[ncase["workspace_key"].as_str().ok_or("ws")?],
            ncase["simulated_session_id"].as_str().ok_or("sid")?,
            ncase["prompt"].as_str().ok_or("prompt")?,
        )?;
        assert!(
            resp.degraded_reason.is_none(),
            "{tid} degraded: {:?}",
            resp.degraded_reason
        );
        let injected = !resp.items.is_empty() || !resp.unanchored_conflicts.is_empty();
        if resp
            .items
            .iter()
            .any(|i| i.confirmation == ConfirmationState::Confirmed)
        {
            strong_fp += 1;
        }
        if ncase["stratum"].as_str() == Some("stratum_a_in_repo_unrelated") {
            a_total += 1;
            a_fp += usize::from(injected);
        } else {
            b_total += 1;
            b_fp += usize::from(injected);
        }
    }
    let a_rate = (a_fp as f64) * 100.0 / (a_total as f64);
    let b_rate = (b_fp as f64) * 100.0 / (b_total as f64);
    let t_rate = ((a_fp + b_fp) as f64) * 100.0 / (neg_cases.len() as f64);
    assert_eq!(strong_fp, 0, "strong-directive false reminders={strong_fp}");
    assert!(
        a_rate <= 1.0,
        "Stratum A {a_fp}/{a_total} = {a_rate:.2}% > 1%"
    );
    assert!(
        b_rate <= 5.0,
        "Stratum B {b_fp}/{b_total} = {b_rate:.2}% > 5%"
    );
    assert!(t_rate <= 3.0, "Total {a_fp}+{b_fp}/110 = {t_rate:.2}% > 3%");

    Ok(())
}
