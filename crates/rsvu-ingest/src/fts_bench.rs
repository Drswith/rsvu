//! Empirical FTS5 tokenizer benchmark comparing `unicode61`, `trigram`, and `rsvu_code_zh`.

use rusqlite::params;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::Path;
use std::time::Instant;

use rsvu_core::{ByteOffset, ResolvedScope, RsvuError, SourceId};
use rsvu_storage::{
    CustomTokenizer, MemoryBudget, SourceBatch, SourceCursor, StagedMessage, StoragePool,
    TokenizerKind, commit_source_batch,
};

use crate::fts5_code_zh_callback;

/// Labeled query case evaluated across candidate FTS5 tokenizers.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EvalQueryCase {
    /// Stable query identifier (e.g., `POS-001`).
    pub query_id: String,
    /// Linguistic/code feature slice (`zh_bigram`, `zh_en_mixed`, `snake_case`, `camelCase`, `rel_path`).
    pub query_slice: String,
    /// Raw search terms passed to FTS5.
    pub query_text: String,
    /// Expected `message_id` that must appear in Top-5 results.
    pub expected_message_id: String,
}

/// Hit/total breakdown for a single linguistic or code feature slice.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct SliceHitSummary {
    /// Queries hitting in Top-5.
    pub hits: usize,
    /// Total queries in this slice.
    pub total: usize,
}

/// Measured selection metrics for a single FTS5 tokenizer candidate.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TokenizerEvalMetrics {
    /// SQLite tokenizer name (`unicode61`, `trigram`, `rsvu_code_zh`).
    pub tokenizer_name: String,
    /// Persisted `fts_tokenizer_version` (`1`, `2`, or `3`).
    pub tokenizer_version: u32,
    /// Hit@5 numerator across all evaluated queries.
    pub hits_at_5: usize,
    /// Total evaluated queries.
    pub total_queries: usize,
    /// Per-slice Hit@5 breakdown (`query_slice` -> `{hits, total}`).
    pub slice_breakdown: BTreeMap<String, SliceHitSummary>,
    /// Raw redacted UTF-8 payload bytes stored in `messages`.
    pub raw_corpus_bytes: u64,
    /// Total FTS5 shadow-table payload bytes (`fts_messages_data` + `idx` + `docsize`).
    pub fts_index_bytes: u64,
    /// Ratio `fts_index_bytes / raw_corpus_bytes` (`0.0` if empty).
    pub write_amplification: f64,
    /// Median query latency in microseconds.
    pub latency_p50_us: u64,
    /// P95 query latency in microseconds.
    pub latency_p95_us: u64,
}

/// Evaluates all three candidate tokenizers on identical `corpus` and `cases` in isolated DBs.
pub fn evaluate_fts_tokenizers(
    scratch_dir: &Path,
    corpus: &[StagedMessage],
    cases: &[EvalQueryCase],
) -> Result<Vec<TokenizerEvalMetrics>, RsvuError> {
    let candidates = [
        TokenizerKind::Unicode61,
        TokenizerKind::Trigram,
        TokenizerKind::RsvuCodeZhV1,
    ];
    let mut results = Vec::with_capacity(candidates.len());

    for kind in candidates {
        let db_path = scratch_dir.join(format!("fts-eval-{}.db", kind.sql_clause()));
        let custom = (kind == TokenizerKind::RsvuCodeZhV1).then_some(CustomTokenizer {
            name: "rsvu_code_zh",
            callback: fts5_code_zh_callback,
        });
        let pool =
            StoragePool::open_with_tokenizer(&db_path, MemoryBudget::default(), kind, custom)?;

        let src = SourceId::parse("eval-corpus")?;
        let cursor = SourceCursor {
            file_identity: "eval:0".to_owned(),
            byte_offset: ByteOffset::new(0),
            fingerprint: "eval".to_owned(),
            parser_version: 1,
            db_cursor: None,
        };
        pool.with_writer(|w| {
            let _ = commit_source_batch(
                w,
                "codex",
                &src,
                &SourceBatch {
                    sessions: &[],
                    messages: corpus,
                    actions: &[],
                    action_exit_updates: &[],
                    new_cursor: &cursor,
                    now_unix: 1,
                    reconcile_full_source: false,
                },
            )?;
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

        let raw_bytes: u64 = corpus.iter().map(|m| m.redacted_content.len() as u64).sum();
        let fts_bytes = pool.with_reader(measure_fts_shadow_bytes)?;

        let mut hits = 0_usize;
        let mut slice_breakdown: BTreeMap<String, SliceHitSummary> = BTreeMap::new();
        let mut latencies_us = Vec::with_capacity(cases.len());

        pool.with_reader(|r| {
            let mut stmt = r
                .prepare(
                    "SELECT m.message_id
                     FROM fts_messages f
                     JOIN messages m ON m.id = f.rowid
                     WHERE fts_messages MATCH ?1
                     ORDER BY bm25(fts_messages)
                     LIMIT 5",
                )
                .map_err(|e| RsvuError::Storage {
                    category: "fts_query_prep",
                    detail: e.to_string(),
                })?;

            for case in cases {
                let fts_expr = format_fts_and_query(&case.query_text);
                let t0 = Instant::now();
                let mut top5 = Vec::new();
                let rows = stmt
                    .query_map(params![fts_expr], |row| row.get::<_, String>(0))
                    .map_err(|e| RsvuError::Storage {
                        category: "fts_query_exec",
                        detail: e.to_string(),
                    })?;
                for r in rows {
                    top5.push(r.map_err(|e| RsvuError::Storage {
                        category: "fts_query_row",
                        detail: e.to_string(),
                    })?);
                }
                let elapsed_us = u64::try_from(t0.elapsed().as_micros()).unwrap_or(u64::MAX);
                latencies_us.push(elapsed_us);
                let hit = top5.iter().any(|id| id == &case.expected_message_id);
                if hit {
                    hits += 1;
                }
                let entry = slice_breakdown.entry(case.query_slice.clone()).or_default();
                entry.total += 1;
                if hit {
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
            total_queries: cases.len(),
            slice_breakdown,
            raw_corpus_bytes: raw_bytes,
            fts_index_bytes: fts_bytes,
            write_amplification: compute_write_amp(fts_bytes, raw_bytes),
            latency_p50_us: percentile(&latencies_us, 50),
            latency_p95_us: percentile(&latencies_us, 95),
        });
    }

    Ok(results)
}

pub(crate) fn measure_fts_shadow_bytes(conn: &rusqlite::Connection) -> Result<u64, RsvuError> {
    let bytes: i64 = conn
        .query_row(
            "SELECT
                COALESCE((SELECT SUM(LENGTH(block)) FROM fts_messages_data), 0) +
                COALESCE((SELECT SUM(LENGTH(term) + 8) FROM fts_messages_idx), 0) +
                COALESCE((SELECT SUM(LENGTH(sz)) FROM fts_messages_docsize), 0)",
            [],
            |r| r.get(0),
        )
        .map_err(|e| RsvuError::Storage {
            category: "fts_size",
            detail: e.to_string(),
        })?;
    Ok(u64::try_from(bytes).unwrap_or(0))
}

pub(crate) fn compute_write_amp(fts_bytes: u64, raw_bytes: u64) -> f64 {
    if raw_bytes == 0 {
        0.0
    } else {
        (fts_bytes as f64) / (raw_bytes as f64)
    }
}

pub(crate) fn format_fts_and_query(raw: &str) -> String {
    let terms: Vec<String> = raw
        .split_whitespace()
        .filter(|t| !t.is_empty())
        .map(|t| format!("\"{}\"", t.replace('"', "\"\"")))
        .collect();
    if terms.is_empty() {
        "\"\"".to_owned()
    } else {
        terms.join(" AND ")
    }
}

pub(crate) fn percentile(sorted: &[u64], pct: usize) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let idx = ((sorted.len() - 1) * pct) / 100;
    sorted[idx]
}

pub(crate) const FROZEN_SCOPED_SEARCH_SQL: &str = "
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
                  m.redacted_content LIKE '%确认规则%'
                  OR m.redacted_content LIKE '%确认符号规则%'
                  OR m.redacted_content LIKE '%确认配置%'
                  OR m.redacted_content LIKE '%确认提交门禁%'
                  OR m.redacted_content LIKE '%确认自定义%'
                  OR m.redacted_content LIKE '%拍板确认%'
                  OR m.redacted_content LIKE '%补充确认%'
                  OR m.redacted_content LIKE '%复测后确认%'
                  OR m.redacted_content LIKE '确认：%'
                  OR m.redacted_content LIKE '确认:%'
                  OR m.redacted_content LIKE '%跨会话复核确认：%'
                  OR m.redacted_content LIKE '%跨会话复核确认:%'
              )
              AND m.redacted_content NOT LIKE '%未确认%'
              AND m.redacted_content NOT LIKE '%尚未确认%'
              AND m.redacted_content NOT LIKE '%没有确认%'
              AND m.redacted_content NOT LIKE '%未拍板%'
              AND m.redacted_content NOT LIKE '%尚未拍板%'
              AND m.redacted_content NOT LIKE '%没有拍板%'
              AND m.redacted_content NOT LIKE '%请确认%'
              AND m.redacted_content NOT LIKE '%待确认%'
              AND m.redacted_content NOT LIKE '%求确认%'
              AND m.redacted_content NOT LIKE '%需确认%'
              AND m.redacted_content NOT LIKE '%是否确认%'
              AND m.redacted_content NOT LIKE '%能否确认%'
              AND m.redacted_content NOT LIKE '%确认一下%'
              AND m.redacted_content NOT LIKE '%确认吗%'
          )
      )
    ORDER BY bm25(fts_messages)
    LIMIT 5";

/// Executes the scoped BM25 Top-5 search requiring explicit repository-level confirmations for cross-worktree sharing.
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

pub(crate) fn execute_scoped_stmt(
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

/// Builds a tokenizer-agnostic FTS5 `OR` expression from ASCII symbols/paths and CJK bigrams.
pub(crate) fn build_fair_or_query(prompt: &str) -> String {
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
