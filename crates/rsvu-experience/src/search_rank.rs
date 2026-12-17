//! Multi-signal relevance scoring and bounded action lookup helpers for project-scoped search (`DRS-205`).

use std::collections::HashSet;

use rusqlite::{Connection, OptionalExtension, params};

use rsvu_core::{ByteOffset, MessageId, ResolvedScope, RsvuError, SessionId, SourceId, WorktreeId};

use crate::model::EvidencePointer;
use crate::search::{SearchHit, SearchHitKind};
use crate::search_fts::{MsgDedupKey, map_fts_sql_err};
use crate::search_summary::ExactQueryLiterals;

#[cfg(test)]
use crate::search_summary::extract_exact_literals;

#[derive(Debug, Clone)]
pub(crate) struct CandidateSignalMeta {
    pub role: String,
    pub created_at: i64,
    pub subpath: Option<String>,
    pub worktree_id: Option<String>,
    pub has_action_match: bool,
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

const ACTION_CMD_LOOKUP_SQL: &str =
    "SELECT m.host, m.source_id, m.session_id, m.message_id, m.byte_offset,
            m.created_at, m.redacted_content, m.role, s.subpath, m.worktree_id
     FROM actions a INDEXED BY idx_actions_scope_created
     CROSS JOIN messages m
       ON m.host = a.host AND m.source_id = a.source_id
      AND m.session_id = a.session_id AND m.turn_seq = a.turn_seq
      AND m.repo_id = a.repo_id AND m.worktree_id = a.worktree_id
     LEFT JOIN sessions s
       ON s.host = m.host AND s.source_id = m.source_id AND s.session_id = m.session_id
     WHERE a.repo_id = ?1 AND a.worktree_id = ?2
       AND a.command_name LIKE ?3
       AND NOT EXISTS (
           SELECT 1 FROM decision_evidence de2
           JOIN decisions d2 ON d2.decision_id = de2.decision_id
           WHERE de2.host = m.host AND de2.source_id = m.source_id
             AND de2.session_id = m.session_id AND de2.message_id = m.message_id
             AND d2.status != 'active'
       )
     ORDER BY a.created_at DESC
     LIMIT 16";

/// Performs a bounded indexed lookup on `actions` (`LIMIT 16`) for exact file paths or commands,
/// returning supporting message hits not already surfaced by top-64 FTS5 matches.
pub(crate) fn lookup_action_matched_messages(
    conn: &Connection,
    scope: &ResolvedScope,
    lits: &ExactQueryLiterals,
    covered_msgs: &HashSet<MsgDedupKey>,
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

    let (sql, use_cmd_only) = if path_pat.is_empty()
        && !cmd_like.is_empty()
        && has_index(conn, "idx_actions_scope_created")?
    {
        (ACTION_CMD_LOOKUP_SQL, true)
    } else {
        (ACTION_LOOKUP_SQL, false)
    };
    let mut st = conn
        .prepare(sql)
        .map_err(|e| map_fts_sql_err("search_action_prep", e))?;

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
        let (Ok(source_id), Ok(session_id), Ok(message_id), Ok(evidence_offset), Ok(_wt)) = (
            SourceId::parse(&sid_raw),
            SessionId::parse(&sess_raw),
            MessageId::parse(&mid_raw),
            ByteOffset::from_sqlite_i64(off_raw),
            WorktreeId::parse(&wt_raw),
        ) else {
            continue;
        };
        let key: MsgDedupKey = (
            h.clone(),
            source_id.clone(),
            session_id.clone(),
            message_id.clone(),
        );
        if covered_msgs.contains(&key) || !seen_msgs.insert(key) {
            continue;
        }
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

fn has_index(conn: &Connection, index_name: &str) -> Result<bool, RsvuError> {
    let found: Option<i64> = conn
        .query_row(
            "SELECT 1 FROM sqlite_master WHERE type = 'index' AND name = ?1 LIMIT 1",
            params![index_name],
            |r| r.get(0),
        )
        .optional()
        .map_err(|e| map_fts_sql_err("search_action_index_probe", e))?;
    Ok(found.is_some())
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
            assert!(
                !details.iter().any(|d| d.contains("USE TEMP B-TREE")),
                "unexpected TEMP B-TREE in streamed action cmd EQP: {details:?}"
            );
            Ok(())
        })?;
        Ok(())
    }

    #[test]
    fn action_cmd_lookup_keeps_streaming_past_64_newer_superseded_actions()
    -> Result<(), Box<dyn std::error::Error>> {
        let tmp = tempfile::tempdir()?;
        let scope_dir = std::fs::canonicalize(tmp.path())?.join("repo");
        std::fs::create_dir_all(&scope_dir)?;
        let scope = rsvu_core::resolve_scope(&scope_dir)?;
        let pool = StoragePool::open(&tmp.path().join("cmd_sup.db"), MemoryBudget::default())?;
        pool.with_writer(|conn| {
            let tx = conn
                .transaction()
                .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
            tx.execute(
                "INSERT INTO sessions (
                    host, source_id, session_id, repo_id, worktree_id, subpath, started_at, updated_at, pending_recompute
                 ) VALUES ('codex', 's1', 'sess-cmd', ?1, ?2, NULL, 1700000000, 1700000000, 0)",
                params![scope.repo_id.as_str(), scope.worktree_id.as_str()],
            )
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
            tx.execute(
                "INSERT INTO decisions (
                    decision_id, scope_kind, repo_id, worktree_id, topic_key,
                    confirmation_state, status, superseded_by, valid_from, valid_until, rule_version, summary_text
                 ) VALUES ('dec-sup-cmd', 'repo', ?1, ?2, NULL, 'inferred', 'superseded', NULL, 1700000000, NULL, 1, 'old')",
                params![scope.repo_id.as_str(), scope.worktree_id.as_str()],
            )
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;

            // Older eligible message + command action at turn 1 (command NOT mentioned in body).
            tx.execute(
                "INSERT INTO messages (
                    host, source_id, session_id, message_id, repo_id, worktree_id,
                    turn_seq, role, created_at, byte_offset, byte_len, content_hash, redacted_content, summary
                 ) VALUES ('codex', 's1', 'sess-cmd', 'm-eligible', ?1, ?2, 1, 'user', 1700000001, 100, 16, 'h', 'eligible_cmd_hit', 'eligible_cmd_hit')",
                params![scope.repo_id.as_str(), scope.worktree_id.as_str()],
            )
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
            tx.execute(
                "INSERT INTO actions (
                    host, source_id, session_id, action_id, repo_id, worktree_id,
                    turn_seq, action_kind, rel_path, command_name, exit_code, reverted, evidence_offset, created_at
                 ) VALUES ('codex', 's1', 'sess-cmd', 'a-eligible', ?1, ?2, 1, 'exec', NULL, 'cargo test --locked', 0, 0, 100, 1700000001)",
                params![scope.repo_id.as_str(), scope.worktree_id.as_str()],
            )
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;

            // 70 newer superseded command actions (turns 2..=71).
            for t in 2..=71_i64 {
                let mid = format!("m-sup-{t}");
                let aid = format!("a-sup-{t}");
                let ts = 1_700_000_000 + t;
                tx.execute(
                    "INSERT INTO messages (
                        host, source_id, session_id, message_id, repo_id, worktree_id,
                        turn_seq, role, created_at, byte_offset, byte_len, content_hash, redacted_content, summary
                     ) VALUES ('codex', 's1', 'sess-cmd', ?1, ?2, ?3, ?4, 'assistant', ?5, ?6, 10, 'h', 'superseded', 'superseded')",
                    params![mid, scope.repo_id.as_str(), scope.worktree_id.as_str(), t, ts, t * 100],
                )
                .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
                tx.execute(
                    "INSERT INTO actions (
                        host, source_id, session_id, action_id, repo_id, worktree_id,
                        turn_seq, action_kind, rel_path, command_name, exit_code, reverted, evidence_offset, created_at
                     ) VALUES ('codex', 's1', 'sess-cmd', ?1, ?2, ?3, ?4, 'exec', NULL, 'cargo test --locked', 0, 0, ?5, ?6)",
                    params![aid, scope.repo_id.as_str(), scope.worktree_id.as_str(), t, t * 100, ts],
                )
                .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
                tx.execute(
                    "INSERT INTO decision_evidence (
                        decision_id, host, source_id, session_id, message_id, evidence_offset, created_at
                     ) VALUES ('dec-sup-cmd', 'codex', 's1', 'sess-cmd', ?1, ?2, ?3)",
                    params![mid, t * 100, ts],
                )
                .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
            }
            tx.commit()
                .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
            Ok(())
        })?;

        let hits = pool.with_reader(|conn| {
            let lits = extract_exact_literals("`cargo`");
            lookup_action_matched_messages(conn, &scope, &lits, &HashSet::new())
        })?;
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].0.summary_text, "eligible_cmd_hit");

        // Simulate a v1 read-only database opened before writer/daemon creates `idx_actions_scope_created`.
        pool.with_writer(|conn| {
            conn.execute("DROP INDEX IF EXISTS idx_actions_scope_created", [])
                .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
            Ok(())
        })?;
        drop(pool);
        let ro_v1 = rsvu_storage::open_readonly_query_connection(
            &tmp.path().join("cmd_sup.db"),
            2048,
            1000,
        )?;
        let ro_hits = lookup_action_matched_messages(
            &ro_v1,
            &scope,
            &extract_exact_literals("`cargo`"),
            &HashSet::new(),
        )?;
        assert_eq!(ro_hits.len(), 1);
        assert_eq!(ro_hits[0].0.summary_text, "eligible_cmd_hit");
        Ok(())
    }
}
