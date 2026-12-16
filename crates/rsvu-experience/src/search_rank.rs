//! Multi-signal relevance scoring and bounded action lookup helpers for project-scoped search (`DRS-205`).

use std::collections::HashSet;

use rusqlite::{Connection, params};

use rsvu_core::{ByteOffset, MessageId, ResolvedScope, RsvuError, SessionId, SourceId, WorktreeId};

use crate::model::EvidencePointer;
use crate::search::{SearchHit, SearchHitKind};

/// Maximum UTF-8 byte length kept inline in [`SearchHit::summary_text`] (`DRS-221`).
pub(crate) const MAX_SEARCH_SUMMARY_BYTES: usize = 2_048;

const TRUNC_MARKER: &str = "[...truncated...]";

fn floor_char_boundary(s: &str, mut idx: usize) -> usize {
    idx = idx.min(s.len());
    while idx > 0 && !s.is_char_boundary(idx) {
        idx -= 1;
    }
    idx
}

fn ceil_char_boundary(s: &str, mut idx: usize) -> usize {
    idx = idx.min(s.len());
    while idx < s.len() && !s.is_char_boundary(idx) {
        idx += 1;
    }
    idx
}

fn find_earliest_query_offset(
    body: &str,
    query: &str,
    query_terms: &HashSet<String>,
) -> Option<usize> {
    let mut best: Option<usize> = None;
    let mut consider = |pos: usize| {
        if body.is_char_boundary(pos) {
            best = Some(best.map_or(pos, |cur| cur.min(pos)));
        }
    };
    let trimmed = query.trim();
    if !trimmed.is_empty()
        && let Some(pos) = body.find(trimmed)
    {
        consider(pos);
    }
    let has_ascii = (trimmed.is_ascii() && !trimmed.is_empty())
        || query_terms.iter().any(|t| t.is_ascii() && !t.is_empty());
    let ascii_low = if has_ascii {
        Some(body.to_ascii_lowercase())
    } else {
        None
    };
    if trimmed.is_ascii()
        && !trimmed.is_empty()
        && let Some(ref hay) = ascii_low
        && let Some(pos) = hay.find(&trimmed.to_ascii_lowercase())
    {
        consider(pos);
    }
    for term in query_terms {
        if term.is_empty() {
            continue;
        }
        if term.is_ascii() {
            if let Some(ref hay) = ascii_low
                && let Some(pos) = hay.find(&term.to_ascii_lowercase())
            {
                consider(pos);
            }
        } else if let Some(pos) = body.find(term.as_str()) {
            consider(pos);
        }
    }
    best
}

/// Bounds [`SearchHit::summary_text`] to `<= max_bytes` on UTF-8 boundaries,
/// centering around the earliest query match when deep in a long message (`DRS-221`).
pub(crate) fn bound_search_summary(
    body: &str,
    query: &str,
    query_terms: &HashSet<String>,
    max_bytes: usize,
) -> String {
    if body.len() <= max_bytes || max_bytes < TRUNC_MARKER.len() * 2 + 8 {
        return body.to_owned();
    }
    let match_pos = find_earliest_query_offset(body, query, query_terms);
    let prefix_space = TRUNC_MARKER.len() + 1;
    let suffix_space = TRUNC_MARKER.len() + 1;
    let lead_limit = (max_bytes * 3) / 4;

    if match_pos.is_none_or(|p| p < lead_limit) {
        let end = floor_char_boundary(body, max_bytes.saturating_sub(suffix_space));
        return format!("{} {TRUNC_MARKER}", body[..end].trim_end());
    }

    let pos = match_pos.unwrap_or(0);
    let inner_budget = max_bytes.saturating_sub(prefix_space + suffix_space);
    let raw_start = pos.saturating_sub(inner_budget / 4);
    let (mut start, mut end) = if raw_start.saturating_add(inner_budget) >= body.len() {
        let tail_budget = max_bytes.saturating_sub(prefix_space);
        (
            ceil_char_boundary(body, body.len().saturating_sub(tail_budget)),
            body.len(),
        )
    } else {
        let s = ceil_char_boundary(body, raw_start);
        let e = floor_char_boundary(body, s.saturating_add(inner_budget));
        (s, e)
    };
    if start >= end {
        start = floor_char_boundary(body, pos);
        end = floor_char_boundary(body, start.saturating_add(inner_budget).min(body.len()));
    }
    let slice = body[start..end].trim();
    match (start > 0, end < body.len()) {
        (true, true) => format!("{TRUNC_MARKER} {slice} {TRUNC_MARKER}"),
        (true, false) => format!("{TRUNC_MARKER} {slice}"),
        (false, true) => format!("{slice} {TRUNC_MARKER}"),
        (false, false) => slice.to_owned(),
    }
}

#[derive(Debug, Default)]
pub(crate) struct ExactQueryLiterals {
    pub paths: Vec<String>,
    pub symbols: Vec<String>,
    pub commands: Vec<String>,
}

#[derive(Debug, Clone)]
pub(crate) struct CandidateSignalMeta {
    pub role: String,
    pub created_at: i64,
    pub subpath: Option<String>,
    pub worktree_id: Option<String>,
    pub has_action_match: bool,
}

pub(crate) fn extract_exact_literals(raw_query: &str) -> ExactQueryLiterals {
    let mut out = ExactQueryLiterals::default();
    let mut seen = HashSet::new();

    // Capture backticked literal command/path spans first (e.g. `cargo test --locked`).
    let mut rest = raw_query;
    while let Some(start) = rest.find('`') {
        let after = &rest[start + 1..];
        let Some(end) = after.find('`') else {
            break;
        };
        let span = after[..end].trim();
        if span.len() >= 3 && seen.insert(span.to_owned()) {
            classify_literal_token(span, &mut out);
        }
        rest = &after[end + 1..];
    }

    for raw in raw_query.split(|c: char| {
        c.is_whitespace() || matches!(c, '`' | '"' | '\'' | '，' | '。' | '（' | '）' | ',' | ';')
    }) {
        let tok = raw.trim_matches(|c: char| matches!(c, '(' | ')' | '[' | ']' | ':' | '.'));
        if tok.len() < 3 || !seen.insert(tok.to_owned()) {
            continue;
        }
        classify_literal_token(tok, &mut out);
    }

    out
}

fn classify_literal_token(tok: &str, out: &mut ExactQueryLiterals) {
    let is_path = tok.contains('/') || has_source_extension(tok);
    if is_path {
        out.paths.push(tok.to_owned());
        return;
    }
    let has_camel = tok.len() >= 4
        && tok.chars().any(|c| c.is_ascii_lowercase())
        && tok.chars().filter(|c| c.is_ascii_uppercase()).count() >= 2;
    let has_snake = tok.len() >= 4
        && tok.contains('_')
        && tok.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
    if has_camel || has_snake {
        out.symbols.push(tok.to_owned());
        return;
    }
    if tok.contains(' ')
        || matches!(
            tok.to_ascii_lowercase().as_str(),
            "cargo"
                | "npm"
                | "pnpm"
                | "yarn"
                | "pytest"
                | "rustc"
                | "git"
                | "uv"
                | "make"
                | "docker"
        )
    {
        out.commands.push(tok.to_owned());
    }
}

fn has_source_extension(tok: &str) -> bool {
    let Some((_, ext)) = tok.rsplit_once('.') else {
        return false;
    };
    matches!(
        ext.to_ascii_lowercase().as_str(),
        "rs" | "ts"
            | "tsx"
            | "js"
            | "jsx"
            | "py"
            | "go"
            | "sql"
            | "json"
            | "toml"
            | "md"
            | "yaml"
            | "yml"
    )
}

pub(crate) fn role_weight(role: &str) -> i32 {
    match role {
        "user" => 14,
        "assistant" => 4,
        _ => 0,
    }
}

pub(crate) fn recency_decay_bonus(created_at: i64, newest_ts: i64) -> i32 {
    if newest_ts <= 0 || created_at <= 0 {
        return 0;
    }
    let age_secs = newest_ts.saturating_sub(created_at);
    if age_secs <= 7 * 86_400 {
        12
    } else if age_secs <= 30 * 86_400 {
        6
    } else if age_secs <= 90 * 86_400 {
        2
    } else {
        0
    }
}

pub(crate) fn subpackage_bonus(caller_sub: Option<&str>, target_sub: Option<&str>) -> i32 {
    match (caller_sub, target_sub) {
        (Some(c), Some(t)) => {
            if c == t || t.starts_with(c) || c.starts_with(t) {
                12
            } else {
                -10
            }
        }
        _ => 0,
    }
}

pub(crate) fn exact_literal_bonus(text: &str, lits: &ExactQueryLiterals) -> i32 {
    let mut bonus = 0_i32;
    let text_lower = text.to_lowercase();
    for p in &lits.paths {
        if text_lower.contains(&p.to_lowercase()) {
            bonus = bonus.saturating_add(32);
            break;
        }
    }
    for sym in &lits.symbols {
        if text.contains(sym) {
            bonus = bonus.saturating_add(32);
            break;
        }
    }
    for cmd in &lits.commands {
        if text_lower.contains(&cmd.to_lowercase()) {
            bonus = bonus.saturating_add(24);
            break;
        }
    }
    bonus
}

const ACTION_LOOKUP_SQL: &str =
    "SELECT m.host, m.source_id, m.session_id, m.message_id, m.byte_offset,
                    m.created_at, m.redacted_content, m.role, s.subpath, m.worktree_id
             FROM actions a
             CROSS JOIN messages m
               ON m.host = a.host AND m.source_id = a.source_id
              AND m.session_id = a.session_id AND m.turn_seq = a.turn_seq
              AND m.repo_id = a.repo_id AND m.worktree_id = a.worktree_id
             LEFT JOIN sessions s
               ON s.host = m.host AND s.source_id = m.source_id AND s.session_id = m.session_id
             WHERE a.repo_id = ?1 AND a.worktree_id = ?2
               AND ((?3 != '' AND (a.rel_path = ?3 OR a.rel_path LIKE '%' || ?3))
                 OR (?4 != '' AND a.command_name LIKE ?4))
               AND NOT EXISTS (
                   SELECT 1 FROM decision_evidence de2
                   JOIN decisions d2 ON d2.decision_id = de2.decision_id
                   WHERE de2.host = m.host AND de2.source_id = m.source_id
                     AND de2.session_id = m.session_id AND de2.message_id = m.message_id
                     AND d2.status != 'active'
               )
             ORDER BY m.created_at DESC
             LIMIT 16";

/// Performs a bounded indexed lookup on `actions` (`LIMIT 16`) for exact file paths or commands,
/// returning supporting message hits not already surfaced by top-64 FTS5 matches.
pub(crate) fn lookup_action_matched_messages(
    conn: &Connection,
    scope: &ResolvedScope,
    lits: &ExactQueryLiterals,
    covered_msgs: &HashSet<(String, String, String, String)>,
) -> Result<Vec<(SearchHit, CandidateSignalMeta)>, RsvuError> {
    if lits.paths.is_empty() && lits.commands.is_empty() {
        return Ok(Vec::new());
    }
    let path_pat = lits.paths.first().cloned().unwrap_or_default();
    let cmd_like = lits
        .commands
        .first()
        .map(|c| format!("%{}%", c.replace('%', "")))
        .unwrap_or_default();

    let mut st = conn
        .prepare(ACTION_LOOKUP_SQL)
        .map_err(|e| RsvuError::Storage {
            category: "search_action_prep",
            detail: e.to_string(),
        })?;

    let rows = st
        .query_map(
            params![
                scope.repo_id.as_str(),
                scope.worktree_id.as_str(),
                path_pat,
                cmd_like
            ],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, i64>(4)?,
                    r.get::<_, i64>(5)?,
                    r.get::<_, String>(6)?,
                    r.get::<_, String>(7)?,
                    r.get::<_, Option<String>>(8)?,
                    r.get::<_, String>(9)?,
                ))
            },
        )
        .map_err(|e| RsvuError::Storage {
            category: "search_action_query",
            detail: e.to_string(),
        })?;

    let mut seen_msgs = HashSet::new();
    let mut out = Vec::new();
    for item in rows {
        let (h, sid_raw, sess_raw, mid_raw, off_raw, ts, body, role, subpath, wt_raw) = item
            .map_err(|e| RsvuError::Storage {
                category: "search_action_row",
                detail: e.to_string(),
            })?;
        let key = (
            h.clone(),
            sid_raw.clone(),
            sess_raw.clone(),
            mid_raw.clone(),
        );
        if covered_msgs.contains(&key) || !seen_msgs.insert(key) {
            continue;
        }
        let (Ok(source_id), Ok(session_id), Ok(message_id), Ok(evidence_offset), Ok(_wt)) = (
            SourceId::parse(&sid_raw),
            SessionId::parse(&sess_raw),
            MessageId::parse(&mid_raw),
            ByteOffset::from_sqlite_i64(off_raw),
            WorktreeId::parse(&wt_raw),
        ) else {
            continue;
        };
        out.push((
            SearchHit {
                kind: SearchHitKind::Message,
                topic_key: None,
                confirmation_state: "history".to_owned(),
                summary_text: body,
                relevance_score: 28,
                evidence: vec![EvidencePointer {
                    host: h,
                    source_id,
                    session_id,
                    message_id,
                    evidence_offset,
                    created_at: ts,
                }],
            },
            CandidateSignalMeta {
                role,
                created_at: ts,
                subpath,
                worktree_id: Some(wt_raw),
                has_action_match: true,
            },
        ));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rsvu_storage::{MemoryBudget, StoragePool};

    #[test]
    fn action_lookup_uses_actions_index_before_messages() -> Result<(), Box<dyn std::error::Error>>
    {
        let tmp = tempfile::tempdir()?;
        let pool = StoragePool::open(&tmp.path().join("eqp.db"), MemoryBudget::default())?;
        pool.with_reader(|conn| {
            let eqp_sql = format!("EXPLAIN QUERY PLAN {ACTION_LOOKUP_SQL}");
            let mut stmt = conn.prepare(&eqp_sql).map_err(|e| RsvuError::Storage {
                category: "eqp_prep",
                detail: e.to_string(),
            })?;
            let details: Vec<String> = stmt
                .query_map(params!["r1", "w1", "qualification.rs", ""], |r| {
                    r.get::<_, String>(3)
                })
                .map_err(|e| RsvuError::Storage {
                    category: "eqp_query",
                    detail: e.to_string(),
                })?
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| RsvuError::Storage {
                    category: "eqp_row",
                    detail: e.to_string(),
                })?;
            let outer_idx = details
                .iter()
                .position(|d| d.contains("SEARCH a USING INDEX idx_actions_scope_file"))
                .ok_or_else(|| RsvuError::Storage {
                    category: "eqp_assert",
                    detail: format!("missing outer actions index search: {details:?}"),
                })?;
            let inner_idx = details
                .iter()
                .position(|d| d.contains("SEARCH m USING INDEX idx_messages_session_turn"))
                .ok_or_else(|| RsvuError::Storage {
                    category: "eqp_assert",
                    detail: format!("missing inner messages index lookup: {details:?}"),
                })?;
            assert!(
                outer_idx < inner_idx,
                "expected outer actions index before inner messages lookup: {details:?}"
            );
            Ok(())
        })?;
        Ok(())
    }

    #[test]
    fn bound_search_summary_preserves_short_and_slices_utf8_around_deep_match() {
        let short = "short rule summary";
        let mut terms = HashSet::new();
        terms.insert("deep_target_token".to_owned());
        assert_eq!(bound_search_summary(short, "rule", &terms, 256), short);

        let prefix = "测试中文prefix边界".repeat(250);
        let suffix = "后续日志内容".repeat(250);
        let body = format!("{prefix} deep_target_token {suffix}");
        let bounded = bound_search_summary(&body, "deep_target_token", &terms, 256);
        assert!(bounded.len() <= 256, "len={} > 256", bounded.len());
        assert!(bounded.contains("deep_target_token"));
        assert!(bounded.starts_with(TRUNC_MARKER));
        assert!(bounded.ends_with(TRUNC_MARKER));

        let zh_only = "中文日志信息".repeat(400);
        let zh_bounded = bound_search_summary(&zh_only, "不存在的词", &HashSet::new(), 120);
        assert!(zh_bounded.len() <= 120);
        assert!(zh_bounded.ends_with(TRUNC_MARKER));
    }
}
