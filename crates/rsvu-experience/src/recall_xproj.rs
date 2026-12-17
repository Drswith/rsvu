//! Bounded cross-project FTS5 candidate retrieval with `--harness`, `--since`,
//! `--no-global`, and non-active decision exclusions (`DRS-213`).

use rusqlite::{Connection, params};
use std::collections::HashSet;

use rsvu_core::RsvuError;
use rsvu_ingest::tokenize_code_zh;
use rsvu_sqlite_ffi::Fts5TokenizeMode;

use crate::recall_sql::{MsgRowTuple, decode_msg_tuple};
use crate::search_fts::{
    FTS_BOUNDED_WINDOW, FTS_RESULT_LIMIT, SCOPE_FALLBACK_WINDOW, is_high_df_fts_query,
    is_search_stop_term, map_fts_sql_err, quote_fts_term,
};
use crate::search_summary::ExactQueryLiterals;

macro_rules! xproj_msg_filter_sql {
    ($host_p:literal, $since_p:literal, $glob_p:literal) => {
        concat!(
            "  AND (",
            $host_p,
            " IS NULL OR LOWER(m.host) = ",
            $host_p,
            ")
   AND (",
            $since_p,
            " IS NULL OR m.created_at >= ",
            $since_p,
            ")
   AND (",
            $glob_p,
            " = 1 OR (
       m.repo_id NOT IN ('rsvu-global', 'legacy-global')
       AND NOT EXISTS (
           SELECT 1
           FROM decision_evidence de_g
           JOIN decisions d_g ON d_g.decision_id = de_g.decision_id
           WHERE de_g.host = m.host
             AND de_g.source_id = m.source_id
             AND de_g.session_id = m.session_id
             AND de_g.message_id = m.message_id
             AND d_g.scope_kind = 'global'
       )
   ))
   AND NOT EXISTS (
       SELECT 1 FROM decision_evidence de2
       JOIN decisions d2 ON d2.decision_id = de2.decision_id
       WHERE de2.host = m.host AND de2.source_id = m.source_id
         AND de2.session_id = m.session_id AND de2.message_id = m.message_id
         AND d2.status != 'active'
   )"
        )
    };
}

const XPROJ_EXACT_SQL: &str = concat!(
    "SELECT m.host, m.source_id, m.session_id, m.message_id, m.byte_offset,
            m.created_at, m.redacted_content, m.role, s.subpath, m.repo_id, m.worktree_id
     FROM fts_messages f
     JOIN messages m ON m.id = f.rowid
     LEFT JOIN sessions s
       ON s.host = m.host AND s.source_id = m.source_id AND s.session_id = m.session_id
     WHERE fts_messages MATCH ?1\n",
    xproj_msg_filter_sql!("?2", "?3", "?4"),
    "\n     ORDER BY bm25(fts_messages) ASC\n     LIMIT 64"
);

const XPROJ_BOUNDED_SQL: &str = concat!(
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
     WHERE 1=1\n",
    xproj_msg_filter_sql!("?3", "?4", "?5"),
    "\n     ORDER BY fw.bm ASC\n     LIMIT 64"
);

const XPROJ_RECENT_FALLBACK_SQL: &str = concat!(
    "SELECT m.host, m.source_id, m.session_id, m.message_id, m.byte_offset,
            m.created_at, m.redacted_content, m.role, s.subpath, m.repo_id, m.worktree_id
     FROM messages m
     LEFT JOIN sessions s
       ON s.host = m.host AND s.source_id = m.source_id AND s.session_id = m.session_id
     WHERE 1=1\n",
    xproj_msg_filter_sql!("?1", "?2", "?3"),
    "\n     ORDER BY m.id DESC\n     LIMIT ?4"
);

pub(crate) fn query_cross_project_fts_bounded(
    conn: &Connection,
    raw_query: &str,
    include_global_rules: bool,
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
    let glob_i64 = i64::from(include_global_rules);
    let sql = if !is_high_df {
        XPROJ_EXACT_SQL
    } else {
        XPROJ_BOUNDED_SQL
    };
    let mut st = conn
        .prepare(sql)
        .map_err(|e| map_fts_sql_err("recall_xproj_fts_prep", e))?;
    let rows = if !is_high_df {
        st.query_map(
            params![fts_expr, harness_norm, since_unix, glob_i64],
            decode_msg_tuple,
        )
    } else {
        st.query_map(
            params![
                fts_expr,
                FTS_BOUNDED_WINDOW,
                harness_norm,
                since_unix,
                glob_i64
            ],
            decode_msg_tuple,
        )
    }
    .map_err(|e| map_fts_sql_err("recall_xproj_fts_query", e))?;
    let mut out = rows
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| map_fts_sql_err("recall_xproj_fts_row", e))?;

    if out.is_empty() && (harness_norm.is_some() || since_unix.is_some()) {
        let mut fb = conn
            .prepare(XPROJ_RECENT_FALLBACK_SQL)
            .map_err(|e| map_fts_sql_err("recall_xproj_fb_prep", e))?;
        let fb_rows = fb
            .query_map(
                params![harness_norm, since_unix, glob_i64, SCOPE_FALLBACK_WINDOW],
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

const XPROJ_ACTION_LOOKUP_SQL: &str = concat!(
    "SELECT m.host, m.source_id, m.session_id, m.message_id, m.byte_offset,
            m.created_at, m.redacted_content, m.role, s.subpath, m.repo_id, m.worktree_id
     FROM actions a
     CROSS JOIN messages m
       ON m.host = a.host AND m.source_id = a.source_id
      AND m.session_id = a.session_id AND m.turn_seq = a.turn_seq
      AND m.repo_id = a.repo_id AND m.worktree_id = a.worktree_id
     LEFT JOIN sessions s
       ON s.host = m.host AND s.source_id = m.source_id AND s.session_id = m.session_id
     WHERE ((?1 != '' AND (a.rel_path = ?1 OR a.rel_path LIKE '%' || ?1))
         OR (?2 != '' AND a.command_name LIKE ?2))\n",
    xproj_msg_filter_sql!("?3", "?4", "?5"),
    "\n     ORDER BY a.created_at DESC, m.id DESC
     LIMIT 16"
);

pub(crate) fn query_cross_project_action_messages(
    conn: &Connection,
    lits: &ExactQueryLiterals,
    include_global_rules: bool,
    harness_norm: Option<&str>,
    since_unix: Option<i64>,
) -> Result<Vec<MsgRowTuple>, RsvuError> {
    if lits.paths.is_empty() && lits.commands.is_empty() {
        return Ok(Vec::new());
    }
    let path_pat = lits.paths.first().cloned().unwrap_or_default();
    let cmd_like = lits
        .commands
        .first()
        .map(|c| format!("%{}%", c.replace('%', "")))
        .unwrap_or_default();
    let glob_i64 = i64::from(include_global_rules);
    let mut st = conn
        .prepare(XPROJ_ACTION_LOOKUP_SQL)
        .map_err(|e| map_fts_sql_err("recall_xproj_action_prep", e))?;
    let rows = st
        .query_map(
            params![path_pat, cmd_like, harness_norm, since_unix, glob_i64],
            decode_msg_tuple,
        )
        .map_err(|e| map_fts_sql_err("recall_xproj_action_query", e))?;
    rows.collect::<Result<Vec<_>, _>>()
        .map_err(|e| map_fts_sql_err("recall_xproj_action_row", e))
}
