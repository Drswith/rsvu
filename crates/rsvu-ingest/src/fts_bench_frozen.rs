//! Read-only `fixtures/frozen/v1` 43-query benchmark comparing `unicode61`, `trigram`, and `rsvu_code_zh`.

use rusqlite::params;
use serde::Deserialize;
use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Instant;

use rsvu_core::{ResolvedScope, RsvuError, SourceId, resolve_scope};
use rsvu_storage::{CustomTokenizer, MemoryBudget, StoragePool, TokenizerKind};

use crate::codex_jsonl::{IngestFaultHook, IngestOptions, ingest_codex_jsonl_file_with_options};
use crate::fts_bench::{
    SliceHitSummary, TokenizerEvalMetrics, compute_write_amp, measure_fts_shadow_bytes, percentile,
};
use crate::{ExclusionPolicy, Redactor, fts5_code_zh_callback};

#[derive(Debug, Deserialize)]
struct Topology {
    logical_root: PathBuf,
    repos: Vec<TopologyRepo>,
    workspaces: HashMap<String, TopologyWorkspace>,
    #[serde(default)]
    noise_workspaces: Vec<NoiseWorkspace>,
}

#[derive(Debug, Deserialize)]
struct TopologyRepo {
    repo_key: String,
    rel_git_root: PathBuf,
    worktrees: Vec<TopologyWorktree>,
}

#[derive(Debug, Deserialize)]
struct TopologyWorktree {
    rel_worktree_root: PathBuf,
    is_main: bool,
}

#[derive(Debug, Deserialize)]
struct TopologyWorkspace {
    repo_key: Option<String>,
    rel_path: PathBuf,
}

#[derive(Debug, Deserialize)]
struct NoiseWorkspace {
    rel_path: PathBuf,
}

#[derive(Debug, Deserialize)]
struct FrozenPositiveQuery {
    query_id: String,
    workspace_key: String,
    query_slice: String,
    prompt: String,
    requires_confirmed_decision: bool,
    expected_top5_decisions: Vec<ExpectedDecision>,
}

#[derive(Debug, Deserialize)]
struct ExpectedDecision {
    expected_evidence: Vec<ExpectedEvidence>,
}

#[derive(Debug, Deserialize)]
struct ExpectedEvidence {
    session_id: String,
    message_id: String,
}

const FROZEN_SCOPED_SEARCH_SQL: &str = "
    SELECT m.session_id, m.message_id
    FROM fts_messages f
    JOIN messages m ON m.id = f.rowid
    WHERE fts_messages MATCH ?1
      AND m.repo_id = ?2
      AND (
          m.worktree_id = ?3
          OR (
              ?4 = 1
              AND m.worktree_id = ?5
              AND (
                  m.redacted_content LIKE '%确认%'
                  OR m.redacted_content LIKE '%拍板%'
              )
          )
      )
    ORDER BY bm25(fts_messages)
    LIMIT 5";

/// Executes the scoped BM25 Top-5 search used by the frozen benchmark (`P2-1`).
pub fn search_frozen_scope_top5(
    conn: &rusqlite::Connection,
    scope: &ResolvedScope,
    main_wt_id: &str,
    requires_confirmed: bool,
    prompt: &str,
) -> Result<Vec<(String, String)>, RsvuError> {
    let mut stmt = conn
        .prepare(FROZEN_SCOPED_SEARCH_SQL)
        .map_err(|e| RsvuError::Storage {
            category: "frozen_query_prep",
            detail: e.to_string(),
        })?;
    let allow_shared_main = i64::from(u8::from(requires_confirmed));
    let fts_expr = build_fair_or_query(prompt);
    execute_scoped_stmt(&mut stmt, &fts_expr, scope, allow_shared_main, main_wt_id)
}

fn execute_scoped_stmt(
    stmt: &mut rusqlite::Statement<'_>,
    fts_expr: &str,
    scope: &ResolvedScope,
    allow_shared_main: i64,
    main_wt_id: &str,
) -> Result<Vec<(String, String)>, RsvuError> {
    let mut top5 = Vec::new();
    let rows = stmt
        .query_map(
            params![
                fts_expr,
                scope.repo_id.as_str(),
                scope.worktree_id.as_str(),
                allow_shared_main,
                main_wt_id,
            ],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
        )
        .map_err(|e| RsvuError::Storage {
            category: "frozen_query_exec",
            detail: e.to_string(),
        })?;
    for r in rows {
        top5.push(r.map_err(|e| RsvuError::Storage {
            category: "frozen_query_row",
            detail: e.to_string(),
        })?);
    }
    Ok(top5)
}

/// Evaluates all 3 FTS5 tokenizers across the full read-only `fixtures/frozen/v1` corpus and 43 positive queries.
pub fn evaluate_frozen_v1_corpus(
    fixtures_root: &Path,
    scratch_dir: &Path,
    repeat_rounds: usize,
) -> Result<Vec<TokenizerEvalMetrics>, RsvuError> {
    let topology_raw =
        fs::read_to_string(fixtures_root.join("workspaces/topology.json")).map_err(|e| {
            RsvuError::Storage {
                category: "frozen_topology",
                detail: e.kind().to_string(),
            }
        })?;
    let topo: Topology = serde_json::from_str(&topology_raw).map_err(|e| RsvuError::Storage {
        category: "frozen_topology_parse",
        detail: e.to_string(),
    })?;

    let ws_root = scratch_dir.join("ws");
    materialize_topology_dirs(&topo, &ws_root)?;

    let mut main_wt_by_repo_key: HashMap<String, String> = HashMap::new();
    for repo in &topo.repos {
        if let Some(main_wt) = repo.worktrees.iter().find(|w| w.is_main) {
            let main_dir = ws_root.join(&main_wt.rel_worktree_root);
            let main_scope = resolve_scope(&main_dir)?;
            main_wt_by_repo_key.insert(
                repo.repo_key.clone(),
                main_scope.worktree_id.as_str().to_owned(),
            );
        }
    }

    let mut ws_scopes: HashMap<String, (ResolvedScope, String)> = HashMap::new();
    for (key, ws) in &topo.workspaces {
        let dir = ws_root.join(&ws.rel_path);
        fs::create_dir_all(&dir).map_err(|e| RsvuError::Storage {
            category: "frozen_ws_mkdir",
            detail: e.kind().to_string(),
        })?;
        let scope = resolve_scope(&dir)?;
        let shared_main_wt = ws
            .repo_key
            .as_ref()
            .and_then(|rk| main_wt_by_repo_key.get(rk).cloned())
            .unwrap_or_else(|| scope.worktree_id.as_str().to_owned());
        ws_scopes.insert(key.clone(), (scope, shared_main_wt));
    }

    let queries = load_frozen_queries(&fixtures_root.join("oracles/positive_queries.jsonl"))?;
    let mut source_files = Vec::new();
    collect_jsonl_files(&fixtures_root.join("sources/codex"), &mut source_files)?;
    source_files.sort();

    let default_scope = resolve_scope(&ws_root)?;
    let exclusion = ExclusionPolicy::with_standard_defaults();
    let redactor = Redactor::new_default()?;
    let opts = IngestOptions {
        batch_size: 256,
        path_prefix_remap: Some((topo.logical_root, ws_root)),
        fault_hook: IngestFaultHook::None,
    };

    let candidates = [
        TokenizerKind::Unicode61,
        TokenizerKind::Trigram,
        TokenizerKind::RsvuCodeZhV1,
    ];
    let mut results = Vec::with_capacity(candidates.len());
    let rounds = repeat_rounds.max(1);

    for kind in candidates {
        let db_path = scratch_dir.join(format!("frozen-fts-{}.db", kind.sql_clause()));
        let custom = (kind == TokenizerKind::RsvuCodeZhV1).then_some(CustomTokenizer {
            name: "rsvu_code_zh",
            callback: fts5_code_zh_callback,
        });
        let pool =
            StoragePool::open_with_tokenizer(&db_path, MemoryBudget::default(), kind, custom)?;

        for path in &source_files {
            let rel = path
                .strip_prefix(fixtures_root)
                .unwrap_or(path.as_path())
                .to_string_lossy()
                .replace('/', "__");
            let sid = SourceId::parse(&rel)?;
            let _ = ingest_codex_jsonl_file_with_options(
                &pool,
                path,
                &sid,
                &default_scope,
                &exclusion,
                &redactor,
                1_700_000_000,
                &opts,
            )?;
        }

        pool.with_writer(|w| {
            w.execute(
                "INSERT INTO fts_messages(fts_messages) VALUES('optimize')",
                [],
            )
            .map_err(|e| RsvuError::Storage {
                category: "fts_optimize",
                detail: e.to_string(),
            })?;
            Ok(())
        })?;

        let raw_bytes: i64 = pool.with_reader(|r| {
            r.query_row(
                "SELECT COALESCE(SUM(LENGTH(CAST(redacted_content AS BLOB))), 0) FROM messages",
                [],
                |row| row.get(0),
            )
            .map_err(|e| RsvuError::Storage {
                category: "raw_bytes",
                detail: e.to_string(),
            })
        })?;
        let raw_corpus_bytes = u64::try_from(raw_bytes).unwrap_or(0);
        let fts_bytes = pool.with_reader(measure_fts_shadow_bytes)?;

        let mut hits = 0_usize;
        let mut slice_breakdown: BTreeMap<String, SliceHitSummary> = BTreeMap::new();
        let mut latencies_us = Vec::with_capacity(queries.len() * rounds);

        pool.with_reader(|r| {
            let mut stmt = r
                .prepare(FROZEN_SCOPED_SEARCH_SQL)
                .map_err(|e| RsvuError::Storage {
                    category: "frozen_query_prep",
                    detail: e.to_string(),
                })?;

            for q in &queries {
                let Some((scope, main_wt_id)) = ws_scopes.get(&q.workspace_key) else {
                    return Err(RsvuError::SelfCheckFailed(format!(
                        "missing workspace_key {} for {}",
                        q.workspace_key, q.query_id
                    )));
                };
                let allow_shared_main = i64::from(u8::from(q.requires_confirmed_decision));
                let fts_expr = build_fair_or_query(&q.prompt);
                let mut hit_this_query = false;

                for round in 0..rounds {
                    let t0 = Instant::now();
                    let top5 = execute_scoped_stmt(
                        &mut stmt,
                        &fts_expr,
                        scope,
                        allow_shared_main,
                        main_wt_id,
                    )?;
                    let us = u64::try_from(t0.elapsed().as_micros()).unwrap_or(u64::MAX);
                    latencies_us.push(us);
                    if round == 0 {
                        hit_this_query = q.expected_top5_decisions.iter().any(|dec| {
                            dec.expected_evidence.iter().any(|ev| {
                                top5.iter().any(|(sid, mid)| {
                                    sid == &ev.session_id && mid == &ev.message_id
                                })
                            })
                        });
                    }
                }

                if hit_this_query {
                    hits += 1;
                }
                let entry = slice_breakdown.entry(q.query_slice.clone()).or_default();
                entry.total += 1;
                if hit_this_query {
                    entry.hits += 1;
                }
            }
            Ok(())
        })?;

        latencies_us.sort_unstable();
        results.push(TokenizerEvalMetrics {
            tokenizer_name: kind.sql_clause().to_owned(),
            tokenizer_version: kind.version_id(),
            hits_at_5: hits,
            total_queries: queries.len(),
            slice_breakdown,
            raw_corpus_bytes,
            fts_index_bytes: fts_bytes,
            write_amplification: compute_write_amp(fts_bytes, raw_corpus_bytes),
            latency_p50_us: percentile(&latencies_us, 50),
            latency_p95_us: percentile(&latencies_us, 95),
        });
    }

    Ok(results)
}

fn materialize_topology_dirs(topo: &Topology, ws_root: &Path) -> Result<(), RsvuError> {
    for repo in &topo.repos {
        let main_git = ws_root.join(&repo.rel_git_root).join(".git");
        fs::create_dir_all(main_git.join("worktrees")).map_err(|e| RsvuError::Storage {
            category: "topo_mkdir",
            detail: e.kind().to_string(),
        })?;
        for wt in &repo.worktrees {
            if wt.is_main {
                continue;
            }
            let wt_dir = ws_root.join(&wt.rel_worktree_root);
            fs::create_dir_all(&wt_dir).map_err(|e| RsvuError::Storage {
                category: "topo_wt_mkdir",
                detail: e.kind().to_string(),
            })?;
            let meta_dir = main_git.join("worktrees").join("feat");
            fs::create_dir_all(&meta_dir).map_err(|e| RsvuError::Storage {
                category: "topo_wt_meta",
                detail: e.kind().to_string(),
            })?;
            let commondir_target = fs::canonicalize(&main_git).unwrap_or_else(|_| main_git.clone());
            fs::write(
                meta_dir.join("commondir"),
                format!("{}\n", commondir_target.display()),
            )
            .map_err(|e| RsvuError::Storage {
                category: "topo_commondir",
                detail: e.kind().to_string(),
            })?;
            let meta_canonical = fs::canonicalize(&meta_dir).unwrap_or(meta_dir);
            fs::write(
                wt_dir.join(".git"),
                format!("gitdir: {}\n", meta_canonical.display()),
            )
            .map_err(|e| RsvuError::Storage {
                category: "topo_gitfile",
                detail: e.kind().to_string(),
            })?;
        }
    }
    for noise in &topo.noise_workspaces {
        fs::create_dir_all(ws_root.join(&noise.rel_path)).map_err(|e| RsvuError::Storage {
            category: "topo_noise_mkdir",
            detail: e.kind().to_string(),
        })?;
    }
    Ok(())
}

fn load_frozen_queries(path: &Path) -> Result<Vec<FrozenPositiveQuery>, RsvuError> {
    let raw = fs::read_to_string(path).map_err(|e| RsvuError::Storage {
        category: "frozen_queries_read",
        detail: e.kind().to_string(),
    })?;
    let mut out = Vec::new();
    for line in raw.lines().filter(|l| !l.trim().is_empty()) {
        let q: FrozenPositiveQuery =
            serde_json::from_str(line).map_err(|e| RsvuError::Storage {
                category: "frozen_query_parse",
                detail: e.to_string(),
            })?;
        out.push(q);
    }
    Ok(out)
}

fn collect_jsonl_files(dir: &Path, out: &mut Vec<PathBuf>) -> Result<(), RsvuError> {
    for entry in fs::read_dir(dir).map_err(|e| RsvuError::Storage {
        category: "frozen_readdir",
        detail: e.kind().to_string(),
    })? {
        let entry = entry.map_err(|e| RsvuError::Storage {
            category: "frozen_direntry",
            detail: e.kind().to_string(),
        })?;
        let p = entry.path();
        if p.is_dir() {
            collect_jsonl_files(&p, out)?;
        } else if p.extension().is_some_and(|e| e == "jsonl") {
            out.push(p);
        }
    }
    Ok(())
}

/// Builds a tokenizer-agnostic FTS5 `OR` expression from ASCII symbols/paths and CJK bigrams.
fn build_fair_or_query(prompt: &str) -> String {
    let mut terms: Vec<String> = Vec::new();
    let mut ascii_buf = String::new();
    let mut han_buf: Vec<char> = Vec::new();

    let flush_ascii = |buf: &mut String, out: &mut Vec<String>| {
        if buf.len() >= 2 {
            out.push(format!("\"{}\"", buf.replace('"', "\"\"")));
        }
        buf.clear();
    };
    let flush_han = |buf: &mut Vec<char>, out: &mut Vec<String>| {
        for win in buf.windows(2) {
            let mut s = String::with_capacity(8);
            s.push(win[0]);
            s.push(win[1]);
            if !is_zh_stop_bigram(&s) {
                out.push(format!("\"{s}\""));
            }
        }
        buf.clear();
    };

    for ch in prompt.chars() {
        if ('\u{4e00}'..='\u{9fff}').contains(&ch) {
            flush_ascii(&mut ascii_buf, &mut terms);
            han_buf.push(ch);
        } else if ch.is_ascii_alphanumeric() || matches!(ch, '_' | '-' | '/' | '.' | '=') {
            flush_han(&mut han_buf, &mut terms);
            ascii_buf.push(ch);
        } else {
            flush_ascii(&mut ascii_buf, &mut terms);
            flush_han(&mut han_buf, &mut terms);
        }
    }
    flush_ascii(&mut ascii_buf, &mut terms);
    flush_han(&mut han_buf, &mut terms);

    if terms.is_empty() {
        "\"\"".to_owned()
    } else {
        terms.join(" OR ")
    }
}

fn is_zh_stop_bigram(s: &str) -> bool {
    matches!(
        s,
        "什么"
            | "怎么"
            | "如何"
            | "是否"
            | "能否"
            | "可以"
            | "不能"
            | "时候"
            | "里面"
            | "现在"
            | "已经"
            | "还是"
            | "因为"
            | "所以"
            | "为什么"
            | "哪些"
            | "哪个"
    )
}
