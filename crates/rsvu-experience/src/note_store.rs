//! Explicit-confirmation project & global notes (`rsvu note`) with redaction, exclusion checks,
//! optional topic superseding, and atomic version invalidation (`DRS-213`).

use std::path::PathBuf;

use rusqlite::{Connection, TransactionBehavior, params};
use serde::{Deserialize, Serialize};

use rsvu_core::{
    AnchorKind, RepoId, RsvuError, SessionId, SourceId, TopicKey, WorktreeId, resolve_scope,
    sha256_parts,
};
use rsvu_ingest::{ExclusionDecision, ExclusionPolicy, Redactor};
use rsvu_storage::StoragePool;

use crate::legacy_import_sql::{ImportedEntry, upsert_imported_entry_in_tx};
use crate::note_sql::{bump_note_scope_version, supersede_matching_topic_in_tx};
use crate::topic_merge::map_tx_err;

/// Host identifier recorded for notes authored via `rsvu note`.
pub const USER_NOTE_HOST: &str = "rsvu-note";

const GLOBAL_NOTE_SCOPE_ID: &str = "rsvu-global";

/// Target visibility tier for a persisted confirmation note.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NoteScopeKind {
    /// Shared across all worktrees of the caller's repository.
    Repo,
    /// Isolated to the caller's current worktree.
    Worktree,
    /// Global confirmed rule applied across repositories when `include_global_rules` is true.
    Global,
}

impl NoteScopeKind {
    /// Returns the canonical SQLite `scope_kind` string.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Repo => "repo",
            Self::Worktree => "worktree",
            Self::Global => "global",
        }
    }
}

/// Request payload to persist a user-confirmed note (`rsvu note`).
#[derive(Debug, Clone)]
pub struct NoteWriteRequest {
    /// Explicit caller working directory (`AGENTS.md` §1.2: never infer in daemon).
    pub cwd: PathBuf,
    /// Scope tier (`Repo`, `Worktree`, or `Global`).
    pub scope_kind: NoteScopeKind,
    /// Optional concise title prepended to the note body.
    pub title: Option<String>,
    /// Note / decision text to redact and store.
    pub text: String,
    /// Optional structural topic anchor key (`rule:...`, `path:...`, or raw tag normalized as `rule:`).
    pub topic_key: Option<TopicKey>,
}

/// Request payload to list active confirmed notes (`rsvu note list`).
#[derive(Debug, Clone)]
pub struct NoteListRequest {
    /// Explicit caller working directory.
    pub cwd: PathBuf,
    /// Include `scope_kind = 'global'` notes alongside project notes.
    pub include_global: bool,
    /// Return only `global` notes when true.
    pub global_only: bool,
    /// Maximum notes to return (`>= 1`).
    pub limit: usize,
}

/// Persisted user-confirmed note record returned by write & list operations.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NoteRecord {
    /// Stable decision identifier.
    pub decision_id: String,
    /// Visibility tier (`"repo"`, `"worktree"`, `"global"`).
    pub scope_kind: String,
    /// Repository ID (`"rsvu-global"` for global rules).
    pub repo_id: RepoId,
    /// Optional worktree ID (`None` for global notes).
    pub worktree_id: Option<WorktreeId>,
    /// Optional topic anchor key.
    pub topic_key: Option<TopicKey>,
    /// Redacted note summary text.
    pub summary_text: String,
    /// Unix timestamp (seconds) when stored.
    pub created_at: i64,
    /// True if [`Redactor`] masked secrets before persistence.
    pub redacted: bool,
}

/// Normalizes a user `--topic <KEY>` string into a validated [`TopicKey`].
pub fn parse_note_topic_key(raw: &str) -> Result<TopicKey, RsvuError> {
    let trimmed = raw.trim();
    if let Ok(existing) = TopicKey::from_persisted(trimmed) {
        return Ok(existing);
    }
    TopicKey::new(AnchorKind::RuleId, trimmed)
}

/// Redacts, exclusion-checks, persists, and version-bumps a user-confirmed note (`DRS-213`).
///
/// # Examples
/// ```
/// use rsvu_experience::{NoteScopeKind, NoteWriteRequest, write_confirmed_note};
/// use rsvu_ingest::{ExclusionPolicy, Redactor, fts5_code_zh_callback};
/// use rsvu_storage::{CustomTokenizer, MemoryBudget, StoragePool, TokenizerKind};
///
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let tmp = tempfile::tempdir()?;
/// let repo = tmp.path().join("repo");
/// std::fs::create_dir_all(&repo)?;
/// let db_path = tmp.path().join("notes.db");
/// let pool = StoragePool::open_with_tokenizer(
///     &db_path, MemoryBudget::default(), TokenizerKind::RsvuCodeZhV1,
///     Some(CustomTokenizer { name: "rsvu_code_zh", callback: fts5_code_zh_callback }),
/// )?;
/// let rec = write_confirmed_note(
///     &pool,
///     &ExclusionPolicy::with_standard_defaults(),
///     &Redactor::new_default()?,
///     &NoteWriteRequest {
///         cwd: repo,
///         scope_kind: NoteScopeKind::Repo,
///         title: None,
///         text: "Always run cargo test --workspace --locked before merge".to_owned(),
///         topic_key: None,
///     },
///     1_767_225_600,
/// )?;
/// assert_eq!(rec.scope_kind, "repo");
/// # Ok(())
/// # }
/// ```
pub fn write_confirmed_note(
    pool: &StoragePool,
    exclusion: &ExclusionPolicy,
    redactor: &Redactor,
    req: &NoteWriteRequest,
    now_unix: i64,
) -> Result<NoteRecord, RsvuError> {
    let body = req.text.trim();
    if body.is_empty() {
        return Err(RsvuError::InvalidDomainValue {
            field: "text",
            reason: "note text cannot be empty".to_owned(),
        });
    }
    if exclusion
        .evaluate_source_identity(USER_NOTE_HOST, None)
        .is_some()
    {
        return Err(RsvuError::Storage {
            category: "privacy_excluded",
            detail: "note host is excluded by active privacy policy".to_owned(),
        });
    }
    if matches!(
        exclusion.evaluate(&req.cwd, Some(&req.cwd)),
        ExclusionDecision::Excluded { .. }
    ) {
        return Err(RsvuError::Storage {
            category: "privacy_excluded",
            detail: "project path is excluded by active privacy policy".to_owned(),
        });
    }

    let trimmed_title = req
        .title
        .as_deref()
        .map(str::trim)
        .filter(|t| !t.is_empty());
    if trimmed_title.is_some_and(|t| {
        exclusion
            .contains_excluded_path_reference_with_base(t, Some(&req.cwd))
            .is_some()
    }) || exclusion
        .contains_excluded_path_reference_with_base(body, Some(&req.cwd))
        .is_some()
    {
        return Err(RsvuError::Storage {
            category: "privacy_excluded",
            detail: "note content references a path excluded by active privacy policy".to_owned(),
        });
    }

    let (repo_id, worktree_id, subpath, scope_path) = match req.scope_kind {
        NoteScopeKind::Global => (
            RepoId::parse(GLOBAL_NOTE_SCOPE_ID)?,
            WorktreeId::parse(GLOBAL_NOTE_SCOPE_ID)?,
            None,
            None,
        ),
        NoteScopeKind::Repo | NoteScopeKind::Worktree => {
            let scope = resolve_scope(&req.cwd)?;
            (
                scope.repo_id,
                scope.worktree_id,
                scope.subpath,
                Some(req.cwd.as_path()),
            )
        }
    };

    let combined = match trimmed_title {
        Some(title) => format!("{title}: {body}"),
        None => body.to_owned(),
    };
    let (redacted_cow, stats) = redactor.redact(&combined);
    let clean_text = redacted_cow.into_owned();
    let summary_text = clean_text.clone();

    let scope_key = req.scope_kind.as_str();
    let (topic_str, topic_redacted) = match req.topic_key.as_ref() {
        Some(k) => {
            let raw = k.as_str();
            let target = raw.split_once(':').map_or(raw, |(_, rest)| rest);
            if exclusion
                .contains_excluded_path_reference_with_base(raw, Some(&req.cwd))
                .is_some()
                || exclusion
                    .contains_excluded_path_reference_with_base(target, Some(&req.cwd))
                    .is_some()
            {
                return Err(RsvuError::Storage {
                    category: "privacy_excluded",
                    detail: "note topic references a path excluded by active privacy policy"
                        .to_owned(),
                });
            }
            let (clean_target, t_stats) = redactor.redact(target);
            let clean_trimmed = clean_target.trim();
            if clean_trimmed.is_empty() {
                return Err(RsvuError::InvalidDomainValue {
                    field: "TopicKey",
                    reason: "topic key is empty after redaction".to_owned(),
                });
            }
            let clean_topic = match raw.split_once(':') {
                Some((prefix, _)) => format!("{prefix}:{clean_trimmed}"),
                None => clean_trimmed.to_owned(),
            };
            (clean_topic, t_stats.rules_applied > 0)
        }
        None => {
            let h = sha256_parts(&[
                scope_key.as_bytes(),
                repo_id.as_str().as_bytes(),
                worktree_id.as_str().as_bytes(),
                clean_text.as_bytes(),
            ]);
            (format!("rule:note-{}", &h[..12]), false)
        }
    };
    let was_redacted = stats.rules_applied > 0 || topic_redacted;
    let parsed_topic = TopicKey::from_persisted(&topic_str)?;

    let now_str = now_unix.to_string();
    let unique_seed = sha256_parts(&[
        scope_key.as_bytes(),
        repo_id.as_str().as_bytes(),
        worktree_id.as_str().as_bytes(),
        topic_str.as_bytes(),
        clean_text.as_bytes(),
        now_str.as_bytes(),
    ]);
    let short_id = &unique_seed[..16];
    let source_id = SourceId::parse(&format!("rsvu-notes-{}", repo_id.as_str()))?;
    let session_id = SessionId::parse(&format!("note-{short_id}"))?;
    let message_id = format!("note-msg-{short_id}");
    let decision_id = format!("note-dec-{short_id}");

    pool.with_writer(|conn| {
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(map_tx_err)?;

        upsert_imported_entry_in_tx(
            &tx,
            &ImportedEntry {
                host: USER_NOTE_HOST,
                source_id: &source_id,
                session_id: session_id.as_str(),
                message_id: &message_id,
                decision_id: &decision_id,
                topic_key: &topic_str,
                scope_kind: scope_key,
                repo_id: &repo_id,
                worktree_id: &worktree_id,
                subpath: subpath.as_deref(),
                scope_path,
                byte_offset: 0,
                byte_len: i64::try_from(clean_text.len()).unwrap_or(i64::MAX),
                timestamp: now_unix,
                redacted_content: &clean_text,
                summary_text: &summary_text,
            },
        )?;

        if req.topic_key.is_some() {
            supersede_matching_topic_in_tx(
                &tx,
                req.scope_kind,
                &repo_id,
                &worktree_id,
                &topic_str,
                &decision_id,
                &summary_text,
                now_unix,
            )?;
        }

        bump_note_scope_version(&tx, req.scope_kind, &repo_id, &worktree_id)?;
        tx.commit().map_err(map_tx_err)?;
        Ok(())
    })?;

    Ok(NoteRecord {
        decision_id,
        scope_kind: scope_key.to_owned(),
        repo_id,
        worktree_id: (req.scope_kind != NoteScopeKind::Global).then_some(worktree_id),
        topic_key: Some(parsed_topic),
        summary_text,
        created_at: now_unix,
        redacted: was_redacted,
    })
}

/// Lists active confirmed notes visible to the caller's `(RepoId, WorktreeId)` (plus optional global notes).
pub fn list_confirmed_notes_with_conn(
    conn: &Connection,
    req: &NoteListRequest,
) -> Result<Vec<NoteRecord>, RsvuError> {
    let scope = resolve_scope(&req.cwd)?;
    let limit = i64::try_from(req.limit.clamp(1, 200)).unwrap_or(200);

    let sql = if req.global_only {
        "SELECT decision_id, scope_kind, repo_id, worktree_id, topic_key, summary_text, valid_from
         FROM decisions
         WHERE scope_kind = 'global' AND status = 'active' AND confirmation_state = 'confirmed'
         ORDER BY valid_from DESC, decision_id ASC
         LIMIT ?1"
    } else if req.include_global {
        "SELECT decision_id, scope_kind, repo_id, worktree_id, topic_key, summary_text, valid_from
         FROM decisions
         WHERE status = 'active' AND confirmation_state = 'confirmed'
           AND (scope_kind = 'global'
             OR (scope_kind = 'repo' AND repo_id = ?1)
             OR (scope_kind = 'worktree' AND repo_id = ?1 AND worktree_id = ?2))
         ORDER BY valid_from DESC, decision_id ASC
         LIMIT ?3"
    } else {
        "SELECT decision_id, scope_kind, repo_id, worktree_id, topic_key, summary_text, valid_from
         FROM decisions
         WHERE status = 'active' AND confirmation_state = 'confirmed'
           AND ((scope_kind = 'repo' AND repo_id = ?1)
             OR (scope_kind = 'worktree' AND repo_id = ?1 AND worktree_id = ?2))
         ORDER BY valid_from DESC, decision_id ASC
         LIMIT ?3"
    };

    let mut st = conn.prepare(sql).map_err(|e| RsvuError::Storage {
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
        let (did, sk, rp, wt_opt, tk_opt, summary_text, created_at) =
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
        out.push(NoteRecord {
            decision_id: did,
            scope_kind: sk,
            repo_id,
            worktree_id,
            topic_key,
            summary_text,
            created_at,
            redacted: false,
        });
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rsvu_ingest::fts5_code_zh_callback;
    use rsvu_storage::{CustomTokenizer, MemoryBudget, TokenizerKind};

    #[test]
    fn global_note_is_blocked_when_caller_path_is_excluded()
    -> Result<(), Box<dyn std::error::Error>> {
        let tmp = tempfile::tempdir()?;
        let excluded_dir = tmp.path().join("private-secret-repo");
        std::fs::create_dir_all(&excluded_dir)?;
        let db_path = tmp.path().join("notes-excl.db");
        let pool = StoragePool::open_with_tokenizer(
            &db_path,
            MemoryBudget::default(),
            TokenizerKind::RsvuCodeZhV1,
            Some(CustomTokenizer {
                name: "rsvu_code_zh",
                callback: fts5_code_zh_callback,
            }),
        )?;
        let mut exclusion = ExclusionPolicy::with_standard_defaults();
        exclusion.add_excluded_project("rule-excl", excluded_dir.to_string_lossy().as_ref());
        let redactor = Redactor::new_default()?;

        let res = write_confirmed_note(
            &pool,
            &exclusion,
            &redactor,
            &NoteWriteRequest {
                cwd: excluded_dir,
                scope_kind: NoteScopeKind::Global,
                title: None,
                text: "Should never bypass caller path exclusion".to_owned(),
                topic_key: None,
            },
            1_767_225_600,
        );
        assert!(matches!(
            res,
            Err(RsvuError::Storage {
                category: "privacy_excluded",
                ..
            })
        ));
        Ok(())
    }
}
