//! Harness/time-filtered bounded FTS5 candidate retrieval for `rsvu recall` (`DRS-213`).
//!
//! Pushes `--harness` and `--since` SQL predicates BEFORE `LIMIT` in every FTS5 and
//! recent-scope fallback branch so higher-ranked results from excluded harnesses or old
//! timestamps cannot crowd out matching hits.

use rusqlite::{Connection, OptionalExtension, params};
use std::collections::HashSet;

use rsvu_core::{ResolvedScope, RsvuError};
use rsvu_ingest::tokenize_code_zh;
use rsvu_sqlite_ffi::Fts5TokenizeMode;

use crate::recall_sql::{MsgRowTuple, decode_msg_tuple};
use crate::search_fts::{
    FTS_BOUNDED_WINDOW, FTS_RESULT_LIMIT, MsgDedupKey, SCOPE_FALLBACK_WINDOW, ScopedFtsRow,
    collect_rows, decode_fts_row, extract_fts_query_terms, is_high_df_fts_query,
    is_search_stop_term, map_fts_sql_err, merge_unique_rows, query_scoped_fts_candidates,
    quote_fts_term,
};

macro_rules! filtered_active_sql {
    ($host_p:literal, $since_p:literal) => {
        concat!(
            "  AND m.repo_id = ?2
   AND m.worktree_id = ?3
   AND (",
            $host_p,
            " IS NULL OR LOWER(m.host) = ",
            $host_p,
            ")
   AND (",
            $since_p,
            " IS NULL OR m.created_at >= ",
            $since_p,
            ")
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
        )
    };
}

const FILTERED_EXACT_SQL: &str = concat!(
    "SELECT m.host, m.source_id, m.session_id, m.message_id, m.byte_offset,
        m.created_at, m.redacted_content, m.role, s.subpath, bm25(fts_messages) AS bm
 FROM fts_messages f
 JOIN messages m ON m.id = f.rowid
 LEFT JOIN sessions s
   ON s.host = m.host AND s.source_id = m.source_id AND s.session_id = m.session_id
 WHERE fts_messages MATCH ?1
",
    filtered_active_sql!("?4", "?5"),
    "\n ORDER BY bm ASC\n LIMIT 64"
);

const FILTERED_BOUNDED_SQL: &str = concat!(
    "WITH fts_window AS MATERIALIZED (
         SELECT f.rowid AS id, bm25(fts_messages) AS bm
         FROM fts_messages f
         WHERE fts_messages MATCH ?1
         ORDER BY f.rowid DESC
         LIMIT ?6
     )
     SELECT m.host, m.source_id, m.session_id, m.message_id, m.byte_offset,
            m.created_at, m.redacted_content, m.role, s.subpath, fw.bm
     FROM fts_window fw
     CROSS JOIN messages m ON m.id = fw.id
     LEFT JOIN sessions s
       ON s.host = m.host AND s.source_id = m.source_id AND s.session_id = m.session_id
     WHERE 1=1
",
    filtered_active_sql!("?4", "?5"),
    "\n     ORDER BY fw.bm ASC\n     LIMIT 64"
);

const FILTERED_BOUNDED_ANCHORED_SQL: &str = concat!(
    "WITH fts_window AS MATERIALIZED (
         SELECT f.rowid AS id, bm25(fts_messages) AS bm
         FROM fts_messages f
         WHERE fts_messages MATCH ?1
           AND f.rowid <= ?6
         ORDER BY f.rowid DESC
         LIMIT ?7
     )
     SELECT m.host, m.source_id, m.session_id, m.message_id, m.byte_offset,
            m.created_at, m.redacted_content, m.role, s.subpath, fw.bm
     FROM fts_window fw
     CROSS JOIN messages m ON m.id = fw.id
     LEFT JOIN sessions s
       ON s.host = m.host AND s.source_id = m.source_id AND s.session_id = m.session_id
     WHERE 1=1
",
    filtered_active_sql!("?4", "?5"),
    "\n     ORDER BY fw.bm ASC\n     LIMIT 64"
);

const FILTERED_RECENT_FALLBACK_SQL: &str =
    "SELECT m.host, m.source_id, m.session_id, m.message_id, m.byte_offset,
            m.created_at, m.redacted_content, m.role, s.subpath
     FROM messages m
     LEFT JOIN sessions s
       ON s.host = m.host AND s.source_id = m.source_id AND s.session_id = m.session_id
     WHERE m.repo_id = ?1
       AND m.worktree_id = ?2
       AND (?3 IS NULL OR LOWER(m.host) = ?3)
       AND (?4 IS NULL OR m.created_at >= ?4)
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
     LIMIT ?5";

pub(crate) fn query_scoped_fts_candidates_filtered(
    conn: &Connection,
    scope: &ResolvedScope,
    raw_query: &str,
    query_terms: &HashSet<String>,
    target_limit: usize,
    harness_norm: Option<&str>,
    since_unix: Option<i64>,
) -> Result<Vec<ScopedFtsRow>, RsvuError> {
    if harness_norm.is_none() && since_unix.is_none() {
        return query_scoped_fts_candidates(conn, scope, raw_query, query_terms, target_limit);
    }

    let raw_terms = extract_fts_query_terms(raw_query);
    if raw_terms.is_empty() {
        return Ok(Vec::new());
    }
    let quoted: Vec<String> = raw_terms.iter().map(|t| quote_fts_term(t)).collect();
    let or_expr = quoted.join(" OR ");

    if !is_high_df_fts_query(conn, &or_expr)? {
        return run_exact(conn, &or_expr, scope, harness_norm, since_unix);
    }

    if quoted.len() >= 2 {
        let mut selective = Vec::new();
        for q in quoted.iter().take(8) {
            if !is_high_df_fts_query(conn, q)? {
                selective.push(q.clone());
            }
        }
        if !selective.is_empty() {
            let sel = selective.join(" OR ");
            if !is_high_df_fts_query(conn, &sel)? {
                let rows = run_exact(conn, &sel, scope, harness_norm, since_unix)?;
                if !rows.is_empty() {
                    return Ok(rows);
                }
            }
        } else {
            let and_expr = quoted
                .iter()
                .take(6)
                .cloned()
                .collect::<Vec<_>>()
                .join(" AND ");
            if !is_high_df_fts_query(conn, &and_expr)? {
                let rows = run_exact(conn, &and_expr, scope, harness_norm, since_unix)?;
                if !rows.is_empty() {
                    return Ok(rows);
                }
            }
        }
    }

    let min_needed = target_limit.clamp(1, FTS_RESULT_LIMIT);
    let mut rows = run_bounded(conn, &or_expr, scope, harness_norm, since_unix, None)?;
    if rows.len() >= min_needed {
        return Ok(rows);
    }

    let mut seen: HashSet<MsgDedupKey> = rows.iter().map(ScopedFtsRow::key).collect();
    if let Some(anchor_id) = load_filtered_newest_rowid(conn, scope, harness_norm, since_unix)? {
        let anchored = run_bounded(
            conn,
            &or_expr,
            scope,
            harness_norm,
            since_unix,
            Some(anchor_id),
        )?;
        merge_unique_rows(&mut rows, &mut seen, anchored);
        if rows.len() >= min_needed {
            return Ok(rows);
        }
    }

    let fallback = run_recent_fallback(
        conn,
        scope,
        &raw_terms,
        query_terms,
        harness_norm,
        since_unix,
    )?;
    merge_unique_rows(&mut rows, &mut seen, fallback);
    Ok(rows)
}

fn run_exact(
    conn: &Connection,
    fts_expr: &str,
    scope: &ResolvedScope,
    harness_norm: Option<&str>,
    since_unix: Option<i64>,
) -> Result<Vec<ScopedFtsRow>, RsvuError> {
    let mut st = conn
        .prepare(FILTERED_EXACT_SQL)
        .map_err(|e| map_fts_sql_err("recall_fts_exact_prep", e))?;
    let mapped = st
        .query_map(
            params![
                fts_expr,
                scope.repo_id.as_str(),
                scope.worktree_id.as_str(),
                harness_norm,
                since_unix
            ],
            decode_fts_row,
        )
        .map_err(|e| map_fts_sql_err("recall_fts_exact_query", e))?;
    collect_rows(mapped)
}

fn run_bounded(
    conn: &Connection,
    fts_expr: &str,
    scope: &ResolvedScope,
    harness_norm: Option<&str>,
    since_unix: Option<i64>,
    max_rowid: Option<i64>,
) -> Result<Vec<ScopedFtsRow>, RsvuError> {
    if let Some(anchor) = max_rowid {
        let mut st = conn
            .prepare(FILTERED_BOUNDED_ANCHORED_SQL)
            .map_err(|e| map_fts_sql_err("recall_fts_anchored_prep", e))?;
        let mapped = st
            .query_map(
                params![
                    fts_expr,
                    scope.repo_id.as_str(),
                    scope.worktree_id.as_str(),
                    harness_norm,
                    since_unix,
                    anchor,
                    FTS_BOUNDED_WINDOW
                ],
                decode_fts_row,
            )
            .map_err(|e| map_fts_sql_err("recall_fts_anchored_query", e))?;
        collect_rows(mapped)
    } else {
        let mut st = conn
            .prepare(FILTERED_BOUNDED_SQL)
            .map_err(|e| map_fts_sql_err("recall_fts_bounded_prep", e))?;
        let mapped = st
            .query_map(
                params![
                    fts_expr,
                    scope.repo_id.as_str(),
                    scope.worktree_id.as_str(),
                    harness_norm,
                    since_unix,
                    FTS_BOUNDED_WINDOW
                ],
                decode_fts_row,
            )
            .map_err(|e| map_fts_sql_err("recall_fts_bounded_query", e))?;
        collect_rows(mapped)
    }
}

fn load_filtered_newest_rowid(
    conn: &Connection,
    scope: &ResolvedScope,
    harness_norm: Option<&str>,
    since_unix: Option<i64>,
) -> Result<Option<i64>, RsvuError> {
    conn.query_row(
        "SELECT id FROM messages
         WHERE repo_id = ?1 AND worktree_id = ?2
           AND (?3 IS NULL OR LOWER(host) = ?3)
           AND (?4 IS NULL OR created_at >= ?4)
         ORDER BY id DESC LIMIT 1",
        params![
            scope.repo_id.as_str(),
            scope.worktree_id.as_str(),
            harness_norm,
            since_unix
        ],
        |r| r.get(0),
    )
    .optional()
    .map_err(|e| map_fts_sql_err("recall_fts_anchor", e))
}

fn run_recent_fallback(
    conn: &Connection,
    scope: &ResolvedScope,
    raw_terms: &[String],
    query_terms: &HashSet<String>,
    harness_norm: Option<&str>,
    since_unix: Option<i64>,
) -> Result<Vec<ScopedFtsRow>, RsvuError> {
    let mut st = conn
        .prepare(FILTERED_RECENT_FALLBACK_SQL)
        .map_err(|e| map_fts_sql_err("recall_fts_fallback_prep", e))?;
    let mapped = st
        .query_map(
            params![
                scope.repo_id.as_str(),
                scope.worktree_id.as_str(),
                harness_norm,
                since_unix,
                SCOPE_FALLBACK_WINDOW
            ],
            decode_fts_row,
        )
        .map_err(|e| map_fts_sql_err("recall_fts_fallback_query", e))?;
    let term_set: HashSet<&str> = raw_terms
        .iter()
        .map(String::as_str)
        .chain(query_terms.iter().map(String::as_str))
        .collect();
    let mut out = Vec::new();
    for item in mapped {
        let Some(row) = item.map_err(|e| map_fts_sql_err("recall_fts_fallback_row", e))? else {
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

pub(crate) fn query_cross_project_fts_bounded(
    conn: &Connection,
    raw_query: &str,
    harness_norm: Option<&str>,
    since_unix: Option<i64>,
) -> Result<Vec<MsgRowTuple>, RsvuError> {
    let all_toks: Vec<String> =
        tokenize_code_zh(raw_query, Fts5TokenizeMode::Query { is_prefix: false })
            .into_iter()
            .map(|t| t.term)
            .filter(|t| !t.is_empty() && !is_search_stop_term(t))
            .collect();
    let long_terms: Vec<String> = all_toks
        .iter()
        .filter(|t| t.chars().count() >= 2)
        .take(12)
        .map(|t| quote_fts_term(t))
        .collect();
    let terms = if long_terms.is_empty() {
        all_toks.iter().take(8).map(|t| quote_fts_term(t)).collect()
    } else {
        long_terms
    };
    if terms.is_empty() {
        return Ok(Vec::new());
    }
    let fts_expr = terms.join(" OR ");
    let is_high_df = is_high_df_fts_query(conn, &fts_expr)?;
    let sql = if !is_high_df {
        "SELECT m.host, m.source_id, m.session_id, m.message_id, m.byte_offset,
                m.created_at, m.redacted_content, m.role, s.subpath, m.repo_id, m.worktree_id
         FROM fts_messages f
         JOIN messages m ON m.id = f.rowid
         LEFT JOIN sessions s
           ON s.host = m.host AND s.source_id = m.source_id AND s.session_id = m.session_id
         WHERE fts_messages MATCH ?1
           AND (?2 IS NULL OR LOWER(m.host) = ?2)
           AND (?3 IS NULL OR m.created_at >= ?3)
           AND NOT EXISTS (
               SELECT 1 FROM decision_evidence de2
               JOIN decisions d2 ON d2.decision_id = de2.decision_id
               WHERE de2.host = m.host AND de2.source_id = m.source_id
                 AND de2.session_id = m.session_id AND de2.message_id = m.message_id
                 AND d2.status != 'active'
           )
         ORDER BY bm25(fts_messages) ASC
         LIMIT 64"
    } else {
        "WITH fts_window AS MATERIALIZED (
             SELECT f.rowid AS id, bm25(fts_messages) AS bm
             FROM fts_messages f
             WHERE fts_messages MATCH ?1
             ORDER BY f.rowid DESC
             LIMIT ?2
         )
         SELECT m.host, m.source_id, m.session_id, m.message_id, m.byte_offset,
                m.created_at, m.redacted_content, m.role, s.subpath, m.repo_id, m.worktree_id
         FROM fts_window fw
         CROSS JOIN messages m ON m.id = fw.id
         LEFT JOIN sessions s
           ON s.host = m.host AND s.source_id = m.source_id AND s.session_id = m.session_id
         WHERE (?3 IS NULL OR LOWER(m.host) = ?3)
           AND (?4 IS NULL OR m.created_at >= ?4)
           AND NOT EXISTS (
               SELECT 1 FROM decision_evidence de2
               JOIN decisions d2 ON d2.decision_id = de2.decision_id
               WHERE de2.host = m.host AND de2.source_id = m.source_id
                 AND de2.session_id = m.session_id AND de2.message_id = m.message_id
                 AND d2.status != 'active'
           )
         ORDER BY fw.bm ASC
         LIMIT 64"
    };
    let mut st = conn
        .prepare(sql)
        .map_err(|e| map_fts_sql_err("recall_xproj_fts_prep", e))?;
    let rows = if !is_high_df {
        st.query_map(
            params![fts_expr, harness_norm, since_unix],
            decode_msg_tuple,
        )
    } else {
        st.query_map(
            params![fts_expr, FTS_BOUNDED_WINDOW, harness_norm, since_unix],
            decode_msg_tuple,
        )
    }
    .map_err(|e| map_fts_sql_err("recall_xproj_fts_query", e))?;
    let mut out = rows
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| map_fts_sql_err("recall_xproj_fts_row", e))?;

    if out.is_empty() && (harness_norm.is_some() || since_unix.is_some()) {
        let mut fb = conn
            .prepare(
                "SELECT m.host, m.source_id, m.session_id, m.message_id, m.byte_offset,
                        m.created_at, m.redacted_content, m.role, s.subpath, m.repo_id, m.worktree_id
                 FROM messages m
                 LEFT JOIN sessions s
                   ON s.host = m.host AND s.source_id = m.source_id AND s.session_id = m.session_id
                 WHERE (?1 IS NULL OR LOWER(m.host) = ?1)
                   AND (?2 IS NULL OR m.created_at >= ?2)
                   AND NOT EXISTS (
                       SELECT 1 FROM decision_evidence de2
                       JOIN decisions d2 ON d2.decision_id = de2.decision_id
                       WHERE de2.host = m.host AND de2.source_id = m.source_id
                         AND de2.session_id = m.session_id AND de2.message_id = m.message_id
                         AND d2.status != 'active'
                   )
                 ORDER BY m.id DESC
                 LIMIT ?3",
            )
            .map_err(|e| map_fts_sql_err("recall_xproj_fb_prep", e))?;
        let fb_rows = fb
            .query_map(
                params![harness_norm, since_unix, SCOPE_FALLBACK_WINDOW],
                decode_msg_tuple,
            )
            .map_err(|e| map_fts_sql_err("recall_xproj_fb_query", e))?;
        let tok_set: HashSet<String> = all_toks.into_iter().collect();
        for item in fb_rows {
            let row = item.map_err(|e| map_fts_sql_err("recall_xproj_fb_row", e))?;
            let msg_toks = tokenize_code_zh(&row.6, Fts5TokenizeMode::Document);
            if msg_toks.iter().any(|t| tok_set.contains(&t.term)) {
                out.push(row);
                if out.len() >= FTS_RESULT_LIMIT {
                    break;
                }
            }
        }
    }
    Ok(out)
}
