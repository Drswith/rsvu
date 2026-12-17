//! Adaptive bounded FTS5 candidate retrieval preventing full-corpus BM25 temp B-tree sorts
//! on high-frequency generic terms (`DRS-219`).

use rusqlite::{Connection, ErrorCode, OptionalExtension, params};
use std::collections::HashSet;

use rsvu_core::{ByteOffset, MessageId, ResolvedScope, RsvuError, SessionId, SourceId};
use rsvu_ingest::tokenize_code_zh;
use rsvu_sqlite_ffi::Fts5TokenizeMode;

/// Global FTS5 posting-list threshold above which exact global BM25 sorting is bypassed
/// in favor of bounded recency-windowed BM25 retrieval (`DRS-219`).
pub(crate) const FTS_EXACT_BM25_BUDGET: i64 = 2_048;

/// Maximum FTS5 matches materialized in a single bounded reverse-rowid window (`ORDER BY rowid DESC`).
pub(crate) const FTS_BOUNDED_WINDOW: i64 = 2_048;

/// Maximum candidate rows returned to the Rust multi-signal reranker.
pub(crate) const FTS_RESULT_LIMIT: usize = 64;

/// Maximum scoped recent messages inspected in memory if an interleaved sparse repo has
/// fewer than `target_limit` hits in the bounded FTS5 windows.
pub(crate) const SCOPE_FALLBACK_WINDOW: i64 = 512;

/// Maximum individual query terms probed for document frequency in multi-term queries.
const MAX_PER_TERM_DF_PROBES: usize = 8;

/// Maximum terms combined in a high-frequency multi-term `AND` narrowing probe.
const MAX_HIGH_DF_AND_TERMS: usize = 6;

macro_rules! fts_active_filter_sql {
    () => {
        "  AND m.repo_id = ?2
   AND m.worktree_id = ?3
   AND NOT EXISTS (
       SELECT 1
       FROM decision_evidence de2
       JOIN decisions d2 ON d2.decision_id = de2.decision_id
       WHERE de2.host = m.host
         AND de2.source_id = m.source_id
         AND de2.session_id = m.session_id
         AND de2.message_id = m.message_id
         AND d2.status != 'active'
   )"
    };
}

/// Exact global-BM25 scoped FTS5 query used when total FTS hits are within [`FTS_EXACT_BM25_BUDGET`].
pub(crate) const SCOPED_FTS_SEARCH_SQL: &str = concat!(
    "SELECT m.host, m.source_id, m.session_id, m.message_id, m.byte_offset,
        m.created_at, m.redacted_content, m.role, s.subpath, bm25(fts_messages) AS bm
 FROM fts_messages f
 JOIN messages m ON m.id = f.rowid
 LEFT JOIN sessions s
   ON s.host = m.host AND s.source_id = m.source_id AND s.session_id = m.session_id
 WHERE fts_messages MATCH ?1
",
    fts_active_filter_sql!(),
    "\n ORDER BY bm ASC\n LIMIT 64"
);

/// Bounded reverse-rowid FTS5 window query with `MATERIALIZED` CTE + `CROSS JOIN`
/// to prevent SQLite from flipping to a full-scope `messages` scan (`DRS-219`).
pub(crate) const SCOPED_FTS_BOUNDED_SQL: &str = concat!(
    "WITH fts_window AS MATERIALIZED (
         SELECT f.rowid AS id, bm25(fts_messages) AS bm
         FROM fts_messages f
         WHERE fts_messages MATCH ?1
         ORDER BY f.rowid DESC
         LIMIT ?4
     )
     SELECT m.host, m.source_id, m.session_id, m.message_id, m.byte_offset,
            m.created_at, m.redacted_content, m.role, s.subpath, fw.bm
     FROM fts_window fw
     CROSS JOIN messages m ON m.id = fw.id
     LEFT JOIN sessions s
       ON s.host = m.host AND s.source_id = m.source_id AND s.session_id = m.session_id
     WHERE 1=1
",
    fts_active_filter_sql!(),
    "\n     ORDER BY fw.bm ASC\n     LIMIT 64"
);

/// Upper-bounded variant of [`SCOPED_FTS_BOUNDED_SQL`] that uses FTS5 `rowid <= ?4` (`INDEX 192:M1<`)
/// to jump past newer noise from other repositories into an older target repository.
pub(crate) const SCOPED_FTS_BOUNDED_ANCHORED_SQL: &str = concat!(
    "WITH fts_window AS MATERIALIZED (
         SELECT f.rowid AS id, bm25(fts_messages) AS bm
         FROM fts_messages f
         WHERE fts_messages MATCH ?1
           AND f.rowid <= ?4
         ORDER BY f.rowid DESC
         LIMIT ?5
     )
     SELECT m.host, m.source_id, m.session_id, m.message_id, m.byte_offset,
            m.created_at, m.redacted_content, m.role, s.subpath, fw.bm
     FROM fts_window fw
     CROSS JOIN messages m ON m.id = fw.id
     LEFT JOIN sessions s
       ON s.host = m.host AND s.source_id = m.source_id AND s.session_id = m.session_id
     WHERE 1=1
",
    fts_active_filter_sql!(),
    "\n     ORDER BY fw.bm ASC\n     LIMIT 64"
);

const SCOPE_RECENT_FALLBACK_SQL: &str =
    "SELECT m.host, m.source_id, m.session_id, m.message_id, m.byte_offset,
            m.created_at, m.redacted_content, m.role, s.subpath
     FROM messages m
     LEFT JOIN sessions s
       ON s.host = m.host AND s.source_id = m.source_id AND s.session_id = m.session_id
     WHERE m.repo_id = ?1
       AND m.worktree_id = ?2
       AND NOT EXISTS (
           SELECT 1
           FROM decision_evidence de2
           JOIN decisions d2 ON d2.decision_id = de2.decision_id
           WHERE de2.host = m.host
             AND de2.source_id = m.source_id
             AND de2.session_id = m.session_id
             AND de2.message_id = m.message_id
             AND d2.status != 'active'
       )
     ORDER BY m.created_at DESC
     LIMIT ?3";

pub(crate) const SCOPE_ANCHOR_ROWID_SQL: &str =
    "SELECT id FROM messages WHERE repo_id = ?1 AND worktree_id = ?2 ORDER BY id DESC LIMIT 1";

pub(crate) type MsgDedupKey = (String, SourceId, SessionId, MessageId);

#[derive(Debug, Clone)]
pub(crate) struct ScopedFtsRow {
    pub(crate) host: String,
    pub(crate) source_id: SourceId,
    pub(crate) session_id: SessionId,
    pub(crate) message_id: MessageId,
    pub(crate) byte_offset: ByteOffset,
    pub(crate) created_at: i64,
    pub(crate) redacted_content: String,
    pub(crate) role: String,
    pub(crate) subpath: Option<String>,
}

impl ScopedFtsRow {
    pub(crate) fn key(&self) -> MsgDedupKey {
        (
            self.host.clone(),
            self.source_id.clone(),
            self.session_id.clone(),
            self.message_id.clone(),
        )
    }
}

pub(crate) fn is_search_stop_term(t: &str) -> bool {
    matches!(
        t,
        "怎么"
            | "什么"
            | "关于"
            | "如何"
            | "可以"
            | "需要"
            | "之前"
            | "现在"
            | "还是"
            | "一个"
            | "一下"
            | "这个"
            | "那个"
            | "怎么处理"
            | "for"
            | "the"
            | "and"
            | "with"
    )
}

pub(crate) fn query_scoped_fts_candidates(
    conn: &Connection,
    scope: &ResolvedScope,
    raw_query: &str,
    query_terms: &HashSet<String>,
    target_limit: usize,
) -> Result<Vec<ScopedFtsRow>, RsvuError> {
    let raw_terms = extract_fts_query_terms(raw_query);
    if raw_terms.is_empty() {
        return Ok(Vec::new());
    }
    let quoted_terms: Vec<String> = raw_terms.iter().map(|t| quote_fts_term(t)).collect();
    let or_expr = quoted_terms.join(" OR ");

    if !is_high_df_fts_query(conn, &or_expr)? {
        return run_exact_bm25_query(conn, &or_expr, scope);
    }

    // Step 2a: for multi-term queries, try selective low-df terms or an `AND` conjunction first.
    if quoted_terms.len() >= 2 {
        let mut selective = Vec::new();
        for q in quoted_terms.iter().take(MAX_PER_TERM_DF_PROBES) {
            if !is_high_df_fts_query(conn, q)? {
                selective.push(q.clone());
            }
        }
        if !selective.is_empty() {
            let sel_expr = selective.join(" OR ");
            if !is_high_df_fts_query(conn, &sel_expr)? {
                let rows = run_exact_bm25_query(conn, &sel_expr, scope)?;
                if !rows.is_empty() {
                    return Ok(rows);
                }
            }
        } else {
            let and_expr = quoted_terms
                .iter()
                .take(MAX_HIGH_DF_AND_TERMS)
                .cloned()
                .collect::<Vec<_>>()
                .join(" AND ");
            if !is_high_df_fts_query(conn, &and_expr)? {
                let rows = run_exact_bm25_query(conn, &and_expr, scope)?;
                if !rows.is_empty() {
                    return Ok(rows);
                }
            }
        }
    }

    // Step 2b: bounded reverse-rowid FTS5 window with local BM25 ranking.
    let min_needed = target_limit.clamp(1, FTS_RESULT_LIMIT);
    let mut rows = run_bounded_fts_query(conn, &or_expr, scope, None)?;
    if rows.len() >= min_needed {
        return Ok(rows);
    }

    let mut seen: HashSet<MsgDedupKey> = rows.iter().map(ScopedFtsRow::key).collect();

    // Step 2c: jump past newer noise from other repos using the target scope's newest rowid anchor.
    let Some(anchor_id) = load_scope_newest_rowid(conn, scope)? else {
        return Ok(rows);
    };
    let anchored = run_bounded_fts_query(conn, &or_expr, scope, Some(anchor_id))?;
    merge_unique_rows(&mut rows, &mut seen, anchored);
    if rows.len() >= min_needed {
        return Ok(rows);
    }

    // Step 2d: interleaved sparse repo fallback scanning only the target scope's recent messages.
    let fallback = run_scope_recent_fallback(conn, scope, &raw_terms, query_terms)?;
    merge_unique_rows(&mut rows, &mut seen, fallback);
    Ok(rows)
}

pub(crate) fn extract_fts_query_terms(raw: &str) -> Vec<String> {
    let all_tokens = tokenize_code_zh(raw, Fts5TokenizeMode::Query { is_prefix: false });
    let mut seen: HashSet<String> = HashSet::new();
    let mut long_terms: Vec<String> = Vec::new();
    let mut fallback_terms: Vec<String> = Vec::new();

    for tok in all_tokens {
        let t = tok.term;
        if t.is_empty() || is_search_stop_term(&t) || !seen.insert(t.clone()) {
            continue;
        }
        if t.chars().count() >= 2 {
            long_terms.push(t);
            if long_terms.len() >= 24 {
                break;
            }
        } else if fallback_terms.len() < 12 {
            fallback_terms.push(t);
        }
    }
    if long_terms.is_empty() {
        fallback_terms
    } else {
        long_terms
    }
}

pub(crate) fn quote_fts_term(term: &str) -> String {
    format!("\"{}\"", term.replace('"', "\"\""))
}

pub(crate) fn is_high_df_fts_query(conn: &Connection, fts_expr: &str) -> Result<bool, RsvuError> {
    let probe: Option<i64> = conn
        .query_row(
            "SELECT f.rowid FROM fts_messages f WHERE fts_messages MATCH ?1 LIMIT 1 OFFSET ?2",
            params![fts_expr, FTS_EXACT_BM25_BUDGET],
            |r| r.get(0),
        )
        .optional()
        .map_err(|e| map_fts_sql_err("search_fts_df_probe", e))?;
    Ok(probe.is_some())
}

fn run_exact_bm25_query(
    conn: &Connection,
    fts_expr: &str,
    scope: &ResolvedScope,
) -> Result<Vec<ScopedFtsRow>, RsvuError> {
    let mut st = conn
        .prepare(SCOPED_FTS_SEARCH_SQL)
        .map_err(|e| map_fts_sql_err("search_fts_prep", e))?;
    let mapped = st
        .query_map(
            params![fts_expr, scope.repo_id.as_str(), scope.worktree_id.as_str()],
            decode_fts_row,
        )
        .map_err(|e| map_fts_sql_err("search_fts_query", e))?;
    collect_rows(mapped)
}

fn run_bounded_fts_query(
    conn: &Connection,
    fts_expr: &str,
    scope: &ResolvedScope,
    max_rowid: Option<i64>,
) -> Result<Vec<ScopedFtsRow>, RsvuError> {
    if let Some(anchor) = max_rowid {
        let mut st = conn
            .prepare(SCOPED_FTS_BOUNDED_ANCHORED_SQL)
            .map_err(|e| map_fts_sql_err("search_fts_anchored_prep", e))?;
        let mapped = st
            .query_map(
                params![
                    fts_expr,
                    scope.repo_id.as_str(),
                    scope.worktree_id.as_str(),
                    anchor,
                    FTS_BOUNDED_WINDOW
                ],
                decode_fts_row,
            )
            .map_err(|e| map_fts_sql_err("search_fts_anchored_query", e))?;
        collect_rows(mapped)
    } else {
        let mut st = conn
            .prepare(SCOPED_FTS_BOUNDED_SQL)
            .map_err(|e| map_fts_sql_err("search_fts_bounded_prep", e))?;
        let mapped = st
            .query_map(
                params![
                    fts_expr,
                    scope.repo_id.as_str(),
                    scope.worktree_id.as_str(),
                    FTS_BOUNDED_WINDOW
                ],
                decode_fts_row,
            )
            .map_err(|e| map_fts_sql_err("search_fts_bounded_query", e))?;
        collect_rows(mapped)
    }
}

fn load_scope_newest_rowid(
    conn: &Connection,
    scope: &ResolvedScope,
) -> Result<Option<i64>, RsvuError> {
    conn.query_row(
        SCOPE_ANCHOR_ROWID_SQL,
        params![scope.repo_id.as_str(), scope.worktree_id.as_str()],
        |r| r.get(0),
    )
    .optional()
    .map_err(|e| map_fts_sql_err("search_scope_anchor", e))
}

fn run_scope_recent_fallback(
    conn: &Connection,
    scope: &ResolvedScope,
    raw_terms: &[String],
    query_terms: &HashSet<String>,
) -> Result<Vec<ScopedFtsRow>, RsvuError> {
    let mut st = conn
        .prepare(SCOPE_RECENT_FALLBACK_SQL)
        .map_err(|e| map_fts_sql_err("search_scope_fallback_prep", e))?;
    let mapped = st
        .query_map(
            params![
                scope.repo_id.as_str(),
                scope.worktree_id.as_str(),
                SCOPE_FALLBACK_WINDOW
            ],
            decode_fts_row,
        )
        .map_err(|e| map_fts_sql_err("search_scope_fallback_query", e))?;
    let term_set: HashSet<&str> = raw_terms
        .iter()
        .map(String::as_str)
        .chain(query_terms.iter().map(String::as_str))
        .collect();
    let mut out = Vec::new();
    for item in mapped {
        let Some(row) = item.map_err(|e| map_fts_sql_err("search_scope_fallback_row", e))? else {
            continue;
        };
        let msg_tokens = tokenize_code_zh(&row.redacted_content, Fts5TokenizeMode::Document);
        if msg_tokens
            .iter()
            .any(|t| term_set.contains(t.term.as_str()))
        {
            out.push(row);
            if out.len() >= FTS_RESULT_LIMIT {
                break;
            }
        }
    }
    Ok(out)
}

pub(crate) fn decode_fts_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<Option<ScopedFtsRow>> {
    let host: String = r.get(0)?;
    let sid_raw: String = r.get(1)?;
    let sess_raw: String = r.get(2)?;
    let mid_raw: String = r.get(3)?;
    let off_raw: i64 = r.get(4)?;
    let created_at: i64 = r.get(5)?;
    let redacted_content: String = r.get(6)?;
    let role: String = r.get(7)?;
    let subpath: Option<String> = r.get(8)?;

    let (Ok(source_id), Ok(session_id), Ok(message_id), Ok(byte_offset)) = (
        SourceId::parse(&sid_raw),
        SessionId::parse(&sess_raw),
        MessageId::parse(&mid_raw),
        ByteOffset::from_sqlite_i64(off_raw),
    ) else {
        return Ok(None);
    };

    Ok(Some(ScopedFtsRow {
        host,
        source_id,
        session_id,
        message_id,
        byte_offset,
        created_at,
        redacted_content,
        role,
        subpath,
    }))
}

pub(crate) fn collect_rows<I>(iter: I) -> Result<Vec<ScopedFtsRow>, RsvuError>
where
    I: Iterator<Item = rusqlite::Result<Option<ScopedFtsRow>>>,
{
    let mut out = Vec::new();
    for item in iter {
        if let Some(row) = item.map_err(|e| map_fts_sql_err("search_fts_row", e))? {
            out.push(row);
        }
    }
    Ok(out)
}

pub(crate) fn merge_unique_rows(
    dst: &mut Vec<ScopedFtsRow>,
    seen: &mut HashSet<MsgDedupKey>,
    src: Vec<ScopedFtsRow>,
) {
    for row in src {
        if dst.len() >= FTS_RESULT_LIMIT {
            break;
        }
        if seen.insert(row.key()) {
            dst.push(row);
        }
    }
}

pub(crate) fn map_fts_sql_err(category: &'static str, err: rusqlite::Error) -> RsvuError {
    if let rusqlite::Error::SqliteFailure(ffi_err, _) = &err {
        match ffi_err.code {
            ErrorCode::OperationInterrupted => return RsvuError::Cancelled,
            ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked => return RsvuError::SqliteBusy,
            ErrorCode::OutOfMemory => {
                return RsvuError::SqliteNoMem {
                    committed_items: 0,
                    remaining_items: 0,
                    retries: 0,
                };
            }
            _ => {}
        }
    }
    RsvuError::Storage {
        category,
        detail: err.to_string(),
    }
}
