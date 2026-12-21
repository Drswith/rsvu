//! Escaped SQLite target lookup and evidence collection helpers for `rsvu promote` (`DRS-289`).

use rusqlite::params;

use rsvu_core::{RepoId, RsvuError, WorktreeId};

use crate::note_store::parse_note_topic_key;
use crate::topic_merge::map_tx_err;

pub(crate) struct MatchedDecisionRow {
    pub decision_id: String,
    pub topic_key: Option<String>,
    pub summary_text: String,
    pub scope_kind: String,
    pub worktree_id: Option<String>,
}

pub(crate) type RawEvidenceRow = (String, String, String, String, i64, i64);

pub(crate) fn is_valid_decision_id_prefix(target: &str) -> bool {
    target.len() >= 8
        && target
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-')
}

pub(crate) fn escape_sql_like(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len() + 4);
    for ch in raw.chars() {
        if matches!(ch, '\\' | '%' | '_') {
            out.push('\\');
        }
        out.push(ch);
    }
    out
}

pub(crate) fn find_target_decisions_in_tx(
    tx: &rusqlite::Transaction<'_>,
    repo_id: &RepoId,
    worktree_id: &WorktreeId,
    target: &str,
) -> Result<Vec<MatchedDecisionRow>, RsvuError> {
    let allow_prefix = is_valid_decision_id_prefix(target);
    let prefix_pat = format!("{}%", escape_sql_like(target));
    let mut by_id = tx
        .prepare(
            "SELECT decision_id, topic_key, summary_text, scope_kind, worktree_id
             FROM decisions
             WHERE repo_id = ?1 AND status = 'active'
               AND (scope_kind = 'repo' OR (scope_kind = 'worktree' AND worktree_id = ?2))
               AND (decision_id = ?3 OR (?4 != 0 AND decision_id LIKE ?5 ESCAPE '\\'))
             ORDER BY valid_from DESC, decision_id ASC",
        )
        .map_err(map_tx_err)?;
    let id_rows = by_id
        .query_map(
            params![
                repo_id.as_str(),
                worktree_id.as_str(),
                target,
                i32::from(allow_prefix),
                prefix_pat
            ],
            |r| {
                Ok(MatchedDecisionRow {
                    decision_id: r.get(0)?,
                    topic_key: r.get(1)?,
                    summary_text: r.get(2)?,
                    scope_kind: r.get(3)?,
                    worktree_id: r.get(4)?,
                })
            },
        )
        .map_err(map_tx_err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(map_tx_err)?;
    if !id_rows.is_empty() {
        return Ok(id_rows);
    }

    if !target.contains(':') {
        return Ok(Vec::new());
    }
    let Ok(parsed_tk) = parse_note_topic_key(target) else {
        return Ok(Vec::new());
    };
    let mut by_tk = tx
        .prepare(
            "SELECT decision_id, topic_key, summary_text, scope_kind, worktree_id
             FROM decisions
             WHERE repo_id = ?1 AND status = 'active'
               AND (scope_kind = 'repo' OR (scope_kind = 'worktree' AND worktree_id = ?2))
               AND topic_key = ?3
             ORDER BY valid_from DESC, decision_id ASC",
        )
        .map_err(map_tx_err)?;
    by_tk
        .query_map(
            params![repo_id.as_str(), worktree_id.as_str(), parsed_tk.as_str()],
            |r| {
                Ok(MatchedDecisionRow {
                    decision_id: r.get(0)?,
                    topic_key: r.get(1)?,
                    summary_text: r.get(2)?,
                    scope_kind: r.get(3)?,
                    worktree_id: r.get(4)?,
                })
            },
        )
        .map_err(map_tx_err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(map_tx_err)
}

pub(crate) fn collect_evidence_for_decisions_in_tx(
    tx: &rusqlite::Transaction<'_>,
    decision_ids: &[String],
) -> Result<Vec<RawEvidenceRow>, RsvuError> {
    let mut out = Vec::new();
    let mut st = tx
        .prepare(
            "SELECT host, source_id, session_id, message_id, evidence_offset, created_at
             FROM decision_evidence
             WHERE decision_id = ?1",
        )
        .map_err(map_tx_err)?;
    for did in decision_ids {
        let rows = st
            .query_map(params![did], |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get(2)?,
                    r.get(3)?,
                    r.get(4)?,
                    r.get(5)?,
                ))
            })
            .map_err(map_tx_err)?;
        for item in rows {
            out.push(item.map_err(map_tx_err)?);
        }
    }
    Ok(out)
}
