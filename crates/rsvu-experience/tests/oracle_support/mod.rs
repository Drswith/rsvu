use rusqlite::params;
use std::fs;
use std::path::{Path, PathBuf};

use rsvu_core::RsvuError;
use rsvu_experience::EvidencePointer;
use rsvu_ingest::fts5_code_zh_callback;
use rsvu_storage::{CustomTokenizer, MemoryBudget, StoragePool, TokenizerKind};

pub const FROZEN_SOURCES: &[(&str, &str)] = &[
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

pub fn frozen_v1_root() -> Result<PathBuf, Box<dyn std::error::Error>> {
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    Ok(manifest_dir
        .parent()
        .and_then(Path::parent)
        .ok_or("cannot locate workspace root")?
        .join("fixtures/frozen/v1"))
}

pub fn open_pool(db_path: &Path) -> Result<StoragePool, RsvuError> {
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

pub fn verify_evidence_in_db(pool: &StoragePool, ev: &EvidencePointer) -> Result<bool, RsvuError> {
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

pub fn parse_jsonl(path: &Path) -> Result<Vec<serde_json::Value>, Box<dyn std::error::Error>> {
    let raw = fs::read_to_string(path)?;
    let mut out = Vec::new();
    for line in raw.lines().filter(|l| !l.trim().is_empty()) {
        out.push(serde_json::from_str(line)?);
    }
    Ok(out)
}

fn source_id_equiv(actual: &str, expected: &str) -> bool {
    actual == expected
        || (actual == "sess_a_long.jsonl"
            && matches!(
                expected,
                "sess_a_long_base.jsonl" | "sess_a_long_appends.jsonl"
            ))
}

pub fn evidence_matches_oracle(evidences: &[EvidencePointer], exp_ev: &serde_json::Value) -> bool {
    let Some(exp_arr) = exp_ev.as_array() else {
        return true;
    };
    if exp_arr.is_empty() {
        return true;
    }
    exp_arr.iter().any(|ee| {
        let host = ee["host"].as_str().unwrap_or("");
        let sess = ee["session_id"].as_str().unwrap_or("");
        let mid = ee["message_id"].as_str().unwrap_or("");
        let off = ee["concatenated_byte_offset"]
            .as_u64()
            .or_else(|| ee["byte_offset"].as_u64());
        let src_id = ee["source_id"].as_str();
        evidences.iter().any(|ev| {
            ev.host == host
                && ev.session_id.as_str() == sess
                && ev.message_id.as_str() == mid
                && off.is_some_and(|o| ev.evidence_offset.as_u64() == o)
                && src_id.is_none_or(|sid| source_id_equiv(ev.source_id.as_str(), sid))
        })
    })
}

fn evidence_same_session_source(evidences: &[EvidencePointer], exp_ev: &serde_json::Value) -> bool {
    let Some(exp_arr) = exp_ev.as_array() else {
        return false;
    };
    exp_arr.iter().any(|ee| {
        let host = ee["host"].as_str().unwrap_or("");
        let sess = ee["session_id"].as_str().unwrap_or("");
        let src_id = ee["source_id"].as_str();
        evidences.iter().any(|ev| {
            ev.host == host
                && ev.session_id.as_str() == sess
                && src_id.is_none_or(|sid| source_id_equiv(ev.source_id.as_str(), sid))
        })
    })
}

pub fn matches_expected(
    topic_key: Option<&rsvu_core::TopicKey>,
    summary: &str,
    confirmed: bool,
    req_conf: bool,
    evidences: &[EvidencePointer],
    expected_arr: &[serde_json::Value],
) -> bool {
    (!req_conf || confirmed)
        && expected_arr.iter().any(|exp| {
            let concepts_ok = exp["must_contain_concepts"].as_array().is_some_and(|arr| {
                !arr.is_empty()
                    && arr
                        .iter()
                        .filter_map(serde_json::Value::as_str)
                        .all(|c| summary.contains(c))
            });
            let ev_exact = evidence_matches_oracle(evidences, &exp["expected_evidence"]);
            let topic_same_sess = exp["topic_key"]
                .as_str()
                .is_some_and(|et| topic_key.is_some_and(|tk| tk.as_str() == et))
                && evidence_same_session_source(evidences, &exp["expected_evidence"]);
            concepts_ok && (ev_exact || topic_same_sess)
        })
}
