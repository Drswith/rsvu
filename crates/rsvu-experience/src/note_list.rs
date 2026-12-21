//! Read-only SQLite query helper for `rsvu note list` (`DRS-213` / `DRS-289`).

use rusqlite::{Connection, params};

use rsvu_core::{RepoId, RsvuError, TopicKey, WorktreeId, resolve_scope};

use crate::note_store::{NoteListRequest, NoteRecord};
use crate::query_cache::decode_stored_summary_polarity;

/// Lists active user-confirmed notes visible to the caller's `(RepoId, WorktreeId)` (plus optional global notes).
pub fn list_confirmed_notes_with_conn(
    conn: &Connection,
    req: &NoteListRequest,
) -> Result<Vec<NoteRecord>, RsvuError> {
    let scope = resolve_scope(&req.cwd)?;
    let limit = i64::try_from(req.limit.clamp(1, 200)).unwrap_or(200);
    let user_host_pred = "EXISTS (
        SELECT 1 FROM decision_evidence ne
        WHERE ne.decision_id = decisions.decision_id
          AND ne.host IN ('rsvu-note', 'legacy-note', 'legacy-deja-note', 'legacy-repo-memory', 'legacy-deja-repo-memory')
    )";

    let sql = if req.global_only {
        format!(
            "SELECT decision_id, scope_kind, repo_id, worktree_id, topic_key, summary_text, valid_from
             FROM decisions
             WHERE scope_kind = 'global' AND status = 'active' AND confirmation_state = 'confirmed'
               AND {user_host_pred}
             ORDER BY valid_from DESC, decision_id ASC
             LIMIT ?1"
        )
    } else if req.include_global {
        format!(
            "SELECT decision_id, scope_kind, repo_id, worktree_id, topic_key, summary_text, valid_from
             FROM decisions
             WHERE status = 'active' AND confirmation_state = 'confirmed'
               AND {user_host_pred}
               AND (scope_kind = 'global'
                 OR (scope_kind = 'repo' AND repo_id = ?1)
                 OR (scope_kind = 'worktree' AND repo_id = ?1 AND worktree_id = ?2))
             ORDER BY valid_from DESC, decision_id ASC
             LIMIT ?3"
        )
    } else {
        format!(
            "SELECT decision_id, scope_kind, repo_id, worktree_id, topic_key, summary_text, valid_from
             FROM decisions
             WHERE status = 'active' AND confirmation_state = 'confirmed'
               AND {user_host_pred}
               AND ((scope_kind = 'repo' AND repo_id = ?1)
                 OR (scope_kind = 'worktree' AND repo_id = ?1 AND worktree_id = ?2))
             ORDER BY valid_from DESC, decision_id ASC
             LIMIT ?3"
        )
    };

    let mut st = conn.prepare(&sql).map_err(|e| RsvuError::Storage {
        category: "note_list_prep",
        detail: e.to_string(),
    })?;
    let mapper = |r: &rusqlite::Row<'_>| {
        Ok((
            r.get::<_, String>(0)?,
            r.get::<_, String>(1)?,
            r.get::<_, String>(2)?,
            r.get::<_, Option<String>>(3)?,
            r.get::<_, Option<String>>(4)?,
            r.get::<_, String>(5)?,
            r.get::<_, i64>(6)?,
        ))
    };
    let rows = if req.global_only {
        st.query_map(params![limit], mapper)
    } else {
        st.query_map(
            params![scope.repo_id.as_str(), scope.worktree_id.as_str(), limit],
            mapper,
        )
    }
    .map_err(|e| RsvuError::Storage {
        category: "note_list_query",
        detail: e.to_string(),
    })?;

    let mut out = Vec::new();
    for item in rows {
        let (did, sk, rp, wt_opt, tk_opt, raw_summary, created_at) =
            item.map_err(|e| RsvuError::Storage {
                category: "note_list_row",
                detail: e.to_string(),
            })?;
        let Ok(repo_id) = RepoId::parse(&rp) else {
            continue;
        };
        let worktree_id = wt_opt.as_deref().and_then(|w| WorktreeId::parse(w).ok());
        let topic_key = tk_opt
            .as_deref()
            .and_then(|t| TopicKey::from_persisted(t).ok());
        let (_, clean_summary) = decode_stored_summary_polarity(raw_summary);
        out.push(NoteRecord {
            decision_id: did,
            scope_kind: sk,
            repo_id,
            worktree_id,
            topic_key,
            summary_text: clean_summary,
            created_at,
            redacted: false,
        });
    }
    Ok(out)
}
