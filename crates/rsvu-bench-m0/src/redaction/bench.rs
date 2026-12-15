//! Benchmark runner for frozen sparse/dense redaction throughput and equivalence (`DRS-195` §4.2).

use serde::Serialize;
use std::path::Path;
use std::time::Instant;

use super::{LegacySequentialRedactor, PrefilteredAcRegexRedactor, RedactCounts};
use crate::error::BenchError;

/// Summary report produced by `run_redaction_benchmark`.
#[derive(Debug, Serialize)]
pub struct RedactionBenchmarkReport {
    /// Total distinct frozen corpus + canary + dense messages verified.
    pub total_messages_checked: usize,
    /// Number of messages where `Legacy` and `Prefiltered` produced different outputs.
    pub output_mismatch_count: usize,
    /// Number of canary credentials leaked in plain text after redaction.
    pub canary_leak_count: usize,
    /// Throughput on real sparse frozen sessions (MiB/s) — legacy.
    pub legacy_sparse_mib_per_sec: f64,
    /// Throughput on real sparse frozen sessions (MiB/s) — prefiltered.
    pub prefilter_sparse_mib_per_sec: f64,
    /// Throughput on dense multi-credential messages (MiB/s) — legacy.
    pub legacy_dense_mib_per_sec: f64,
    /// Throughput on dense multi-credential messages (MiB/s) — prefiltered.
    pub prefilter_dense_mib_per_sec: f64,
    /// Sparse speedup factor (`prefilter / legacy`).
    pub speedup_factor_sparse: f64,
    /// Dense speedup factor (`prefilter / legacy`).
    pub speedup_factor_dense: f64,
    /// Sparse P95 per-run duration (ms) — legacy.
    pub legacy_sparse_run_ms_p95: f64,
    /// Sparse P95 per-run duration (ms) — prefiltered.
    pub prefilter_sparse_run_ms_p95: f64,
    /// Automaton resident heap memory (KiB).
    pub automaton_heap_kib: usize,
}

fn load_frozen_texts(frozen_root: &Path) -> Result<(Vec<String>, Vec<String>), BenchError> {
    let mut texts = Vec::new();
    let mut canaries = Vec::new();

    let priv_oracles = frozen_root.join("oracles/privacy_and_forgetting.jsonl");
    let priv_raw = std::fs::read_to_string(&priv_oracles).map_err(|e| BenchError::Io {
        path: priv_oracles.display().to_string(),
        source: e,
    })?;
    for (idx, line) in priv_raw.lines().enumerate() {
        if line.trim().is_empty() {
            continue;
        }
        let val: serde_json::Value =
            serde_json::from_str(line).map_err(|e| BenchError::JsonParse {
                path: priv_oracles.display().to_string(),
                line: idx + 1,
                source: e,
            })?;
        if let Some(tok) = val.get("canary_token").and_then(|v| v.as_str()) {
            canaries.push(tok.to_owned());
        }
    }

    let sources_root = frozen_root.join("sources");
    let mut jsonl_files = Vec::new();
    collect_jsonl(&sources_root, &mut jsonl_files)?;
    jsonl_files.sort();

    for path in jsonl_files {
        let raw = std::fs::read_to_string(&path).map_err(|e| BenchError::Io {
            path: path.display().to_string(),
            source: e,
        })?;
        for (idx, line) in raw.lines().enumerate() {
            if line.trim().is_empty() {
                continue;
            }
            let val: serde_json::Value =
                serde_json::from_str(line).map_err(|e| BenchError::JsonParse {
                    path: path.display().to_string(),
                    line: idx + 1,
                    source: e,
                })?;
            if val.get("type").and_then(|v| v.as_str()) != Some("response_item") {
                continue;
            }
            let Some(pl) = val.get("payload") else {
                continue;
            };
            match pl.get("type").and_then(|v| v.as_str()) {
                Some("message") => {
                    if let Some(arr) = pl.get("content").and_then(|v| v.as_array()) {
                        let mut joined = String::new();
                        for c in arr {
                            if let Some(t) = c.get("text").and_then(|v| v.as_str()) {
                                joined.push_str(t);
                            }
                        }
                        if !joined.is_empty() {
                            texts.push(joined);
                        }
                    }
                }
                Some("function_call") => {
                    if let Some(args) = pl.get("arguments").and_then(|v| v.as_str()) {
                        texts.push(args.to_owned());
                    }
                }
                Some("function_call_output") => {
                    if let Some(out) = pl.get("output").and_then(|v| v.as_str()) {
                        texts.push(out.to_owned());
                    }
                }
                _ => {}
            }
        }
    }

    Ok((texts, canaries))
}

fn collect_jsonl(dir: &Path, out: &mut Vec<std::path::PathBuf>) -> Result<(), BenchError> {
    let rd = std::fs::read_dir(dir).map_err(|e| BenchError::Io {
        path: dir.display().to_string(),
        source: e,
    })?;
    for ent in rd {
        let ent = ent.map_err(|e| BenchError::Io {
            path: dir.display().to_string(),
            source: e,
        })?;
        let p = ent.path();
        if p.is_dir() {
            collect_jsonl(&p, out)?;
        } else if p.extension().and_then(|e| e.to_str()) == Some("jsonl") {
            out.push(p);
        }
    }
    Ok(())
}

fn build_dense_samples() -> Vec<String> {
    let base = [
        "中文边界🔐Bearer abcdefghijklmnopqrstuvwx 与 token=ghp_1234567890abcdefghijklmnopqr 紧接",
        "AKIAIOSFODNN7EXAMPLE postgres://admin:Sup3rS3cret!@db.local:5432/app 🔑密码: 我的密码2026年!",
        "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NTYifQ.SflKxwRJSMeKKF2QT4fwpMeJf36POk6yJV_adQssw5c --password=K8sPass2026x",
        "api_key=\"AbCdEfGh1234567890\" 123456789:AAHdqTcvCH1vGWJxfSeofSAs0K5PALDsaw 结尾",
    ];
    let mut out = Vec::with_capacity(512);
    for i in 0..128 {
        for s in base {
            out.push(format!("[#{i}] {s}"));
        }
    }
    out
}

fn measure_runs<F: FnMut(&str) -> (String, RedactCounts)>(
    samples: &[String],
    runs: usize,
    mut f: F,
) -> (f64, f64) {
    let total_bytes: usize = samples.iter().map(String::len).sum();
    for s in samples {
        let _ = std::hint::black_box(f(s));
    }
    let mut run_ms = Vec::with_capacity(runs);
    for _ in 0..runs {
        let start = Instant::now();
        for s in samples {
            let _ = std::hint::black_box(f(s));
        }
        run_ms.push(start.elapsed().as_secs_f64() * 1000.0);
    }
    run_ms.sort_by(|a, b| a.total_cmp(b));
    let median_ms = run_ms[run_ms.len() / 2];
    let p95_idx = ((run_ms.len() as f64) * 0.95).ceil() as usize;
    let p95_ms = run_ms[p95_idx.min(run_ms.len()).saturating_sub(1)];
    let mib = (total_bytes as f64) / (1024.0 * 1024.0);
    let mib_per_sec = mib / (median_ms / 1000.0);
    (mib_per_sec, p95_ms)
}

/// Verify strict equivalence across `frozen_root` messages & run `N`-run sparse/dense benchmarks.
pub fn run_redaction_benchmark(
    frozen_root: &Path,
    runs: usize,
) -> Result<RedactionBenchmarkReport, BenchError> {
    let legacy = LegacySequentialRedactor::new()?;
    let fast = PrefilteredAcRegexRedactor::new()?;
    let (sparse_texts, canaries) = load_frozen_texts(frozen_root)?;
    let dense_texts = build_dense_samples();

    let mut mismatch = 0usize;
    let mut canary_leaks = 0usize;
    for msg in sparse_texts.iter().chain(dense_texts.iter()) {
        let (a, _) = legacy.redact(msg);
        let (b, _) = fast.redact(msg);
        if a != b {
            mismatch += 1;
        }
        for c in &canaries {
            if msg.contains(c) && (b.contains(c) || a.contains(c)) {
                canary_leaks += 1;
            }
        }
    }

    let (leg_sparse, leg_p95) = measure_runs(&sparse_texts, runs, |s| legacy.redact(s));
    let (fast_sparse, fast_p95) = measure_runs(&sparse_texts, runs, |s| fast.redact(s));
    let (leg_dense, _) = measure_runs(&dense_texts, runs, |s| legacy.redact(s));
    let (fast_dense, _) = measure_runs(&dense_texts, runs, |s| fast.redact(s));

    Ok(RedactionBenchmarkReport {
        total_messages_checked: sparse_texts.len() + dense_texts.len(),
        output_mismatch_count: mismatch,
        canary_leak_count: canary_leaks,
        legacy_sparse_mib_per_sec: (leg_sparse * 100.0).round() / 100.0,
        prefilter_sparse_mib_per_sec: (fast_sparse * 100.0).round() / 100.0,
        legacy_dense_mib_per_sec: (leg_dense * 100.0).round() / 100.0,
        prefilter_dense_mib_per_sec: (fast_dense * 100.0).round() / 100.0,
        speedup_factor_sparse: ((fast_sparse / leg_sparse) * 100.0).round() / 100.0,
        speedup_factor_dense: ((fast_dense / leg_dense) * 100.0).round() / 100.0,
        legacy_sparse_run_ms_p95: (leg_p95 * 1000.0).round() / 1000.0,
        prefilter_sparse_run_ms_p95: (fast_p95 * 1000.0).round() / 1000.0,
        automaton_heap_kib: fast.automaton_heap_kib(),
    })
}
