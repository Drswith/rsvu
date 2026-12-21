//! Explicit user confirmation/rejection promotion (`rsvu promote`) and user-confirmed host guards (`DRS-289`).

use std::path::PathBuf;

use rusqlite::{TransactionBehavior, params};
use serde::{Deserialize, Serialize};

use rsvu_core::{
    RepoId, RsvuError, SessionId, SourceId, TopicKey, WorktreeId, resolve_scope, sha256_parts,
};
use rsvu_ingest::{ExclusionDecision, ExclusionPolicy, Redactor};
use rsvu_storage::StoragePool;

use crate::legacy_import_sql::{ImportedEntry, upsert_imported_entry_in_tx};
use crate::model::{CandidatePolarity, DEFAULT_RULE_VERSION_NUM, RecalledDecision};
use crate::note_sql::bump_note_scope_version;
use crate::note_store::{NoteScopeKind, USER_NOTE_HOST};
use crate::promote_query::{collect_evidence_for_decisions_in_tx, find_target_decisions_in_tx};
use crate::query_cache::decode_stored_summary_polarity;
use crate::recall_format::format_unix_utc_timestamp;
use crate::topic_merge::map_tx_err;

/// Canonical `decision_evidence.host` values representing explicit human-authored or imported notes.
pub const USER_CONFIRMED_HOSTS: &[&str] = &[
    "rsvu-note",
    "legacy-note",
    "legacy-deja-note",
    "legacy-repo-memory",
    "legacy-deja-repo-memory",
];

/// Returns true strictly when `host` originates from an explicit user note/promotion or imported user memory.
#[must_use]
pub fn is_user_confirmed_host(host: &str) -> bool {
    USER_CONFIRMED_HOSTS
        .iter()
        .any(|h| h.eq_ignore_ascii_case(host.trim()))
}

/// Returns true when a recalled decision carries at least one explicit user-confirmed evidence pointer.
#[must_use]
pub fn is_user_confirmed_decision(dec: &RecalledDecision) -> bool {
    dec.user_confirmed
        || dec
            .evidence
            .iter()
            .any(|ev| is_user_confirmed_host(&ev.host))
}

/// Target lifecycle disposition requested by `rsvu promote --state <confirmed|rejected>`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PromoteTargetState {
    /// Promotes an auto-extracted observation into an explicit user-confirmed rule/avoidance.
    Confirmed,
    /// Revokes/rejects an observation so it stops firing and never resurrects on window recompute.
    Rejected,
}

impl PromoteTargetState {
    /// Parses `"confirmed"` or `"rejected"` (case-insensitive).
    pub fn parse_str(raw: &str) -> Result<Self, RsvuError> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "confirmed" | "confirm" => Ok(Self::Confirmed),
            "rejected" | "reject" | "revoked" | "revoke" => Ok(Self::Rejected),
            other => Err(RsvuError::InvalidDomainValue {
                field: "state",
                reason: format!("invalid state '{other}', expected 'confirmed' or 'rejected'"),
            }),
        }
    }

    /// Canonical lowercase representation.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Confirmed => "confirmed",
            Self::Rejected => "rejected",
        }
    }
}

/// Request payload for `rsvu promote` (or `rsvu_note` MCP promotion/rejection).
#[derive(Debug, Clone)]
pub struct PromoteDecisionRequest {
    /// Explicit caller working directory.
    pub cwd: PathBuf,
    /// Target `decision_id` (exact or unambiguous `>= 8`-char ID prefix) or unique `TopicKey`.
    pub target: String,
    /// Target user disposition (`Confirmed` vs `Rejected`).
    pub target_state: PromoteTargetState,
    /// Optional explicit polarity override (`Adopt` vs `Abandon`).
    pub polarity_override: Option<CandidatePolarity>,
}

/// Persisted outcome of [`promote_decision`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PromoteDecisionReport {
    /// Resulting override decision identifier (`note-ov-prom-...` or `note-ov-rej-...`).
    pub decision_id: String,
    /// Original decision IDs superseded or revoked by this user action.
    pub affected_decision_ids: Vec<String>,
    /// Applied user state (`"confirmed"` or `"rejected"`).
    pub state: String,
    /// Applied polarity (`"adopt"` or `"abandon"`).
    pub polarity: String,
    /// Preserved visibility scope (`"repo"` or `"worktree"`).
    #[serde(default)]
    pub scope_kind: String,
    /// Repository ID.
    pub repo_id: RepoId,
    /// Effective Worktree ID.
    pub worktree_id: WorktreeId,
    /// Optional preserved topic anchor.
    pub topic_key: Option<TopicKey>,
    /// Summary text of the promoted/rejected decision.
    pub summary_text: String,
    /// Unix timestamp (seconds) of the operation.
    pub updated_at: i64,
}

/// Formats [`PromoteDecisionReport`] for human CLI output.
#[must_use]
pub fn format_promote_human(rep: &PromoteDecisionReport) -> String {
    let topic = rep
        .topic_key
        .as_ref()
        .map_or_else(String::new, |t| format!(" topic={}", t.as_str()));
    format!(
        "Updated decision {} -> state={} polarity={} scope={} [affected={}, ts=\"{}\"{topic}]: {}\n",
        rep.decision_id,
        rep.state,
        rep.polarity,
        rep.scope_kind,
        rep.affected_decision_ids.join(","),
        format_unix_utc_timestamp(rep.updated_at),
        rep.summary_text,
    )
}

/// Promotes a single unambiguous observation to user-confirmed authority or revokes it permanently,
/// strictly preserving its original `repo` vs `worktree` isolation scope (`AGENTS.md` §1.2).
pub fn promote_decision(
    pool: &StoragePool,
    exclusion: &ExclusionPolicy,
    redactor: &Redactor,
    req: &PromoteDecisionRequest,
    now_unix: i64,
) -> Result<PromoteDecisionReport, RsvuError> {
    let target = req.target.trim();
    if target.is_empty() {
        return Err(RsvuError::InvalidDomainValue {
            field: "target",
            reason: "promote target cannot be empty".to_owned(),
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

    let scope = resolve_scope(&req.cwd)?;
    let source_id = SourceId::parse(&format!("rsvu-notes-{}", scope.repo_id.as_str()))?;

    pool.with_writer(|conn| {
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(map_tx_err)?;

        let matched = find_target_decisions_in_tx(&tx, &scope.repo_id, &scope.worktree_id, target)?;
        if matched.is_empty() {
            return Err(RsvuError::InvalidDomainValue {
                field: "target",
                reason: format!("no active decision matching '{target}' in current project scope"),
            });
        }
        if matched.len() > 1 {
            let preview = matched
                .iter()
                .take(5)
                .map(|m| m.decision_id.as_str())
                .collect::<Vec<_>>()
                .join(", ");
            return Err(RsvuError::InvalidDomainValue {
                field: "target",
                reason: format!(
                    "ambiguous target '{target}' matches {} active decisions ({preview}); specify a unique decision_id",
                    matched.len()
                ),
            });
        }

        let primary = &matched[0];
        let preserved_scope = if primary.scope_kind == "worktree" {
            NoteScopeKind::Worktree
        } else {
            NoteScopeKind::Repo
        };
        let eff_worktree_id = match (preserved_scope, primary.worktree_id.as_deref()) {
            (NoteScopeKind::Worktree, Some(wt_raw)) => {
                WorktreeId::parse(wt_raw).unwrap_or_else(|_| scope.worktree_id.clone())
            }
            _ => scope.worktree_id.clone(),
        };

        let affected_ids = vec![primary.decision_id.clone()];
        let (inferred_pol, clean_body) =
            decode_stored_summary_polarity(primary.summary_text.clone());
        let final_pol = req.polarity_override.unwrap_or(inferred_pol);
        let (redacted_cow, _) = redactor.redact(&clean_body);
        let clean_redacted = redacted_cow.into_owned();
        let stored_summary = match final_pol {
            CandidatePolarity::Adopt => clean_redacted.clone(),
            CandidatePolarity::Abandon => format!("[ABANDON] {clean_redacted}"),
        };

        let topic_str = match primary.topic_key.as_deref() {
            Some(tk) => tk.to_owned(),
            None => {
                let h =
                    sha256_parts(&[scope.repo_id.as_str().as_bytes(), clean_redacted.as_bytes()]);
                format!("rule:promoted-{}", &h[..12])
            }
        };
        let parsed_topic = TopicKey::from_persisted(&topic_str).ok();

        let seed = sha256_parts(&[
            scope.repo_id.as_str().as_bytes(),
            eff_worktree_id.as_str().as_bytes(),
            preserved_scope.as_str().as_bytes(),
            req.target_state.as_str().as_bytes(),
            primary.decision_id.as_bytes(),
            now_unix.to_string().as_bytes(),
        ]);
        let short_id = &seed[..16];
        let ov_decision_id = match req.target_state {
            PromoteTargetState::Confirmed => format!("note-ov-prom-{short_id}"),
            PromoteTargetState::Rejected => format!("note-ov-rej-{short_id}"),
        };
        let session_id = SessionId::parse(&format!("note-{short_id}"))?;
        let message_id = format!("note-msg-{short_id}");

        let prior_ev = collect_evidence_for_decisions_in_tx(&tx, &affected_ids)?;

        upsert_imported_entry_in_tx(
            &tx,
            &ImportedEntry {
                host: USER_NOTE_HOST,
                source_id: &source_id,
                session_id: session_id.as_str(),
                message_id: &message_id,
                decision_id: &ov_decision_id,
                topic_key: &topic_str,
                scope_kind: preserved_scope.as_str(),
                repo_id: &scope.repo_id,
                worktree_id: &eff_worktree_id,
                subpath: scope.subpath.as_deref(),
                scope_path: Some(req.cwd.as_path()),
                byte_offset: 0,
                byte_len: i64::try_from(clean_redacted.len()).unwrap_or(0),
                timestamp: now_unix,
                redacted_content: &clean_redacted,
                summary_text: &stored_summary,
            },
        )?;

        for (eh, esrc, esess, emid, eoff, ets) in &prior_ev {
            tx.execute(
                "INSERT OR IGNORE INTO decision_evidence
                 (decision_id, host, source_id, session_id, message_id, evidence_offset, created_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                params![&ov_decision_id, eh, esrc, esess, emid, eoff, ets],
            )
            .map_err(map_tx_err)?;
        }

        match req.target_state {
            PromoteTargetState::Confirmed => {
                if primary.decision_id != ov_decision_id {
                    tx.execute(
                        "UPDATE decisions
                         SET status = 'superseded', superseded_by = ?1, valid_until = ?2
                         WHERE decision_id = ?3",
                        params![&ov_decision_id, now_unix, &primary.decision_id],
                    )
                    .map_err(map_tx_err)?;
                }
            }
            PromoteTargetState::Rejected => {
                tx.execute(
                    "UPDATE decisions
                     SET status = 'revoked', valid_until = ?1, rule_version = ?2
                     WHERE decision_id = ?3",
                    params![
                        now_unix,
                        i64::from(DEFAULT_RULE_VERSION_NUM),
                        &ov_decision_id
                    ],
                )
                .map_err(map_tx_err)?;
                tx.execute(
                    "UPDATE decisions
                     SET status = 'revoked', superseded_by = ?1, valid_until = ?2
                     WHERE decision_id = ?3",
                    params![&ov_decision_id, now_unix, &primary.decision_id],
                )
                .map_err(map_tx_err)?;
            }
        }

        bump_note_scope_version(&tx, preserved_scope, &scope.repo_id, &eff_worktree_id)?;
        tx.commit().map_err(map_tx_err)?;

        Ok(PromoteDecisionReport {
            decision_id: ov_decision_id,
            affected_decision_ids: affected_ids,
            state: req.target_state.as_str().to_owned(),
            polarity: match final_pol {
                CandidatePolarity::Adopt => "adopt".to_owned(),
                CandidatePolarity::Abandon => "abandon".to_owned(),
            },
            scope_kind: preserved_scope.as_str().to_owned(),
            repo_id: scope.repo_id,
            worktree_id: eff_worktree_id,
            topic_key: parsed_topic,
            summary_text: clean_redacted,
            updated_at: now_unix,
        })
    })
}
