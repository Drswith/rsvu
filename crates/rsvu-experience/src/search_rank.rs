//! Multi-signal relevance scoring and bounded action lookup helpers for project-scoped search (`DRS-205`).

use std::collections::HashSet;

use rusqlite::{Connection, params};

use rsvu_core::{ByteOffset, MessageId, ResolvedScope, RsvuError, SessionId, SourceId, WorktreeId};

use crate::model::EvidencePointer;
use crate::search::{SearchHit, SearchHitKind};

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
             FROM actions a INDEXED BY idx_actions_scope_file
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

const ACTION_CMD_LOOKUP_SQL: &str = "WITH cand_actions AS (
         SELECT a.host, a.source_id, a.session_id, a.turn_seq, a.repo_id, a.worktree_id
         FROM actions a
         WHERE a.repo_id = ?1 AND a.worktree_id = ?2
           AND a.command_name LIKE ?3
         ORDER BY a.created_at DESC
         LIMIT 64
     )
     SELECT m.host, m.source_id, m.session_id, m.message_id, m.byte_offset,
            m.created_at, m.redacted_content, m.role, s.subpath, m.worktree_id
     FROM cand_actions a
     CROSS JOIN messages m
       ON m.host = a.host AND m.source_id = a.source_id
      AND m.session_id = a.session_id AND m.turn_seq = a.turn_seq
      AND m.repo_id = a.repo_id AND m.worktree_id = a.worktree_id
     LEFT JOIN sessions s
       ON s.host = m.host AND s.source_id = m.source_id AND s.session_id = m.session_id
     WHERE NOT EXISTS (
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

    let (sql, use_cmd_only) = if path_pat.is_empty() && !cmd_like.is_empty() {
        (ACTION_CMD_LOOKUP_SQL, true)
    } else {
        (ACTION_LOOKUP_SQL, false)
    };
    let mut st = conn.prepare(sql).map_err(|e| RsvuError::Storage {
        category: "search_action_prep",
        detail: e.to_string(),
    })?;

    let row_mapper = |r: &rusqlite::Row<'_>| {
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
    };
    let rows = if use_cmd_only {
        st.query_map(
            params![scope.repo_id.as_str(), scope.worktree_id.as_str(), cmd_like],
            row_mapper,
        )
    } else {
        st.query_map(
            params![
                scope.repo_id.as_str(),
                scope.worktree_id.as_str(),
                path_pat,
                cmd_like
            ],
            row_mapper,
        )
    }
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
    fn action_cmd_lookup_uses_scope_created_index_without_temp_btree_on_actions()
    -> Result<(), Box<dyn std::error::Error>> {
        let tmp = tempfile::tempdir()?;
        let pool = StoragePool::open(&tmp.path().join("eqp_cmd.db"), MemoryBudget::default())?;
        pool.with_reader(|conn| {
            let eqp_sql = format!("EXPLAIN QUERY PLAN {ACTION_CMD_LOOKUP_SQL}");
            let mut stmt = conn.prepare(&eqp_sql).map_err(|e| RsvuError::Storage {
                category: "eqp_cmd_prep",
                detail: e.to_string(),
            })?;
            let details: Vec<String> = stmt
                .query_map(params!["r1", "w1", "%cargo%"], |r| r.get::<_, String>(3))
                .map_err(|e| RsvuError::Storage {
                    category: "eqp_cmd_query",
                    detail: e.to_string(),
                })?
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| RsvuError::Storage {
                    category: "eqp_cmd_row",
                    detail: e.to_string(),
                })?;
            assert!(
                details
                    .iter()
                    .any(|d| d.contains("idx_actions_scope_created")),
                "expected idx_actions_scope_created in EQP: {details:?}"
            );
            Ok(())
        })?;
        Ok(())
    }
}
