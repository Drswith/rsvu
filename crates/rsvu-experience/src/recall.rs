//! Rich CLI `rsvu recall` query engine supporting `--harness`, `--since`, `--offset`,
//! optional explicit cross-project search, rename-migration remapping, and temporal decay (`DRS-213` / `DRS-289`).

use rusqlite::Connection;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::path::PathBuf;
use std::time::Instant;

use rsvu_core::{ByteOffset, RepoId, RsvuError, SessionId, TopicKey, WorktreeId, resolve_scope};
use rsvu_ingest::tokenize_code_zh;
use rsvu_sqlite_ffi::Fts5TokenizeMode;

use crate::model::{
    CandidatePolarity, ConfirmationState, DecisionScope, EvidencePointer, RecalledDecision,
};
use crate::promote_store::is_user_confirmed_decision;
use crate::rank_format::{extract_dir_scaffolding, score_decision_with_migration};
use crate::rank_rename::detect_path_rename_migration;
use crate::rank_subject::has_conflicting_entity_modifier;
use crate::recall_candidates::append_message_candidates;
use crate::recall_format::normalize_harness_alias;
use crate::recall_sql::{
    load_bounded_cross_project_decisions, load_forgotten_session_set, load_scoped_recall_decisions,
};
use crate::search::SearchHitKind;
use crate::search_fts::{MsgDedupKey, is_search_stop_term};
use crate::search_rank::{CandidateSignalMeta, recency_decay_bonus, role_weight, subpackage_bonus};
use crate::search_summary::{
    MAX_SEARCH_SUMMARY_BYTES, bound_search_summary, exact_literal_bonus, extract_exact_literals,
};
use crate::stance_modality::is_time_or_condition_bounded;

/// Explicit request parameters for `rsvu recall`.
#[derive(Debug, Clone)]
pub struct RecallQueryRequest {
    /// Explicit caller working directory (`AGENTS.md` §1.2: never infer in daemon).
    pub cwd: PathBuf,
    /// Calling client/host identifier (`"cli"`, `"codex"`, ...).
    pub host: String,
    /// Calling session identifier.
    pub session_id: SessionId,
    /// Query text (empty returns recent/confirmed project highlights).
    pub query: String,
    /// Maximum hits returned per page (`>= 1`).
    pub limit: usize,
    /// Result offset for pagination (`0`-based).
    pub offset: usize,
    /// Include `scope_kind = 'global'` confirmed rules.
    pub include_global_rules: bool,
    /// Explicit opt-in for cross-project recall (`false` by default).
    pub allow_cross_project: bool,
    /// Optional harness/host filter (`"codex"`, `"cursor"`, `"claude-code"`, `"opencode"`, ...).
    pub harness_filter: Option<String>,
    /// Optional inclusive lower-bound Unix timestamp (seconds).
    pub since_unix: Option<i64>,
}

/// Ranked memory item returned by [`recall_with_conn`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecallHit {
    /// Hit category (`Decision` vs `Message`).
    pub kind: SearchHitKind,
    /// Owning repository ID if scoped/applicable.
    pub repo_id: Option<RepoId>,
    /// Owning worktree ID if scoped/applicable.
    pub worktree_id: Option<WorktreeId>,
    /// Decision tier (`"repo"`, `"worktree"`, `"global"`) when `kind == Decision`.
    pub scope_kind: Option<String>,
    /// Optional structural anchor topic key.
    pub topic_key: Option<TopicKey>,
    /// `"confirmed"`, `"inferred"`, or `"history"`.
    pub confirmation_state: String,
    /// Structured decision stance (`Some(Adopt | Abandon)` for `Decision` hits, `None` for `Message`).
    #[serde(default)]
    pub polarity: Option<CandidatePolarity>,
    /// Host producing the primary evidence (`"codex"`, `"cursor"`, `"rsvu-note"`, ...).
    pub host: String,
    /// Session identifier of the primary evidence.
    pub session_id: SessionId,
    /// Evidence Unix timestamp (seconds).
    pub created_at: i64,
    /// Byte offset or deterministic SQLite evidence offset.
    pub evidence_offset: ByteOffset,
    /// Concise redacted summary snippet.
    pub summary_text: String,
    /// Composite relevance score.
    pub relevance_score: i32,
    /// Traceable provenance pointers.
    pub evidence: Vec<EvidencePointer>,
}

/// Structured response returned by [`recall_with_conn`] and `rsvu recall --json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecallResponse {
    /// Caller's resolved repository ID.
    pub repo_id: RepoId,
    /// Caller's resolved worktree ID.
    pub worktree_id: WorktreeId,
    /// Whether explicit cross-project recall was enabled.
    pub cross_project: bool,
    /// Total matched hits before pagination slicing (`limit`/`offset`).
    pub total_matched: usize,
    /// Applied pagination offset.
    pub offset: usize,
    /// Applied page limit.
    pub limit: usize,
    /// Paged and ranked recall hits.
    pub hits: Vec<RecallHit>,
    /// Elapsed query time in microseconds.
    pub elapsed_us: u64,
    /// Whether this response came from the warm project cache.
    pub cache_hit: bool,
    /// Number of active decision rows scanned (`0` on warm cache hit).
    pub experience_rows_scanned: u64,
}

/// Executes `rsvu recall` against a read-only SQLite connection (`DRS-213`).
///
/// # Examples
/// ```
/// use rsvu_core::SessionId;
/// use rsvu_experience::{RecallQueryRequest, recall_with_conn};
/// use rsvu_ingest::fts5_code_zh_callback;
/// use rsvu_storage::{CustomTokenizer, MemoryBudget, StoragePool, TokenizerKind};
///
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let tmp = tempfile::tempdir()?;
/// let repo = tmp.path().join("repo");
/// std::fs::create_dir_all(&repo)?;
/// let db_path = tmp.path().join("recall.db");
/// let _pool = StoragePool::open_with_tokenizer(
///     &db_path, MemoryBudget::default(), TokenizerKind::RsvuCodeZhV1,
///     Some(CustomTokenizer { name: "rsvu_code_zh", callback: fts5_code_zh_callback }),
/// )?;
/// let ro = rsvu_storage::open_readonly_query_connection_with_tokenizer(
///     &db_path, 4096, 1000,
///     Some(CustomTokenizer { name: "rsvu_code_zh", callback: fts5_code_zh_callback }),
/// )?;
/// let resp = recall_with_conn(&ro, &RecallQueryRequest {
///     cwd: repo,
///     host: "cli".to_owned(),
///     session_id: SessionId::parse("cli-doc")?,
///     query: "sqlite".to_owned(),
///     limit: 5,
///     offset: 0,
///     include_global_rules: true,
///     allow_cross_project: false,
///     harness_filter: None,
///     since_unix: None,
/// })?;
/// assert!(resp.hits.is_empty());
/// # Ok(())
/// # }
/// ```
pub fn recall_with_conn(
    conn: &Connection,
    req: &RecallQueryRequest,
) -> Result<RecallResponse, RsvuError> {
    let (resp, _) = recall_with_conn_internal(conn, req)?;
    Ok(resp)
}

pub(crate) fn recall_with_conn_internal(
    conn: &Connection,
    req: &RecallQueryRequest,
) -> Result<(RecallResponse, u64), RsvuError> {
    let started = Instant::now();
    let scope = resolve_scope(&req.cwd)?;
    let forgotten = load_forgotten_session_set(conn)?;
    let harness_norm = req
        .harness_filter
        .as_deref()
        .map(normalize_harness_alias)
        .filter(|s| !s.is_empty());

    let query_trimmed = req.query.trim();
    let query_lower = query_trimmed.to_lowercase();
    let query_terms = extract_recall_tokens(query_trimmed);
    let exact_lits = extract_exact_literals(query_trimmed);
    let dir_scaffolding = extract_dir_scaffolding(&req.cwd, &scope);

    let (decisions, rows_scanned) = if req.allow_cross_project {
        load_bounded_cross_project_decisions(conn, req.include_global_rules)?
    } else {
        load_scoped_recall_decisions(conn, &scope, req.include_global_rules)?
    };

    let mut ranked: Vec<(RecallHit, CandidateSignalMeta)> = Vec::new();
    let mut covered_msgs: HashSet<MsgDedupKey> = HashSet::new();

    for (dec, dec_repo, dec_wt) in decisions {
        let filtered_ev: Vec<EvidencePointer> = dec
            .evidence
            .into_iter()
            .filter(|ev| !forgotten.contains(&(ev.host.clone(), ev.session_id.as_str().to_owned())))
            .filter(|ev| {
                harness_norm
                    .as_deref()
                    .is_none_or(|h| normalize_harness_alias(&ev.host) == h)
            })
            .filter(|ev| req.since_unix.is_none_or(|s| ev.created_at >= s))
            .collect();
        let Some(primary_ev) = filtered_ev.first().cloned() else {
            continue;
        };

        let dec_view = RecalledDecision {
            decision_id: dec.decision_id.clone(),
            scope: dec.scope,
            confirmation: dec.confirmation,
            polarity: dec.polarity,
            topic_key: dec.topic_key.clone(),
            summary_text: dec.summary_text.clone(),
            relevance_score: 0,
            evidence: filtered_ev.clone(),
        };
        let migration = (!req.allow_cross_project)
            .then(|| detect_path_rename_migration(&req.cwd, &scope, &dec_view))
            .flatten();

        let mut score = if query_trimmed.is_empty() {
            if dec.confirmation == ConfirmationState::Confirmed {
                80
            } else {
                40
            }
        } else {
            if dec.topic_key.is_none()
                && has_conflicting_entity_modifier(query_trimmed, &dec.summary_text)
            {
                continue;
            }
            let mut s = score_decision_with_migration(
                &query_lower,
                query_trimmed,
                &dir_scaffolding,
                &scope,
                &dec_view,
                migration.as_ref(),
            );
            s = s.saturating_add(exact_literal_bonus(&dec.summary_text, &exact_lits));
            if s <= 0 {
                let dec_tokens = extract_recall_tokens(&dec.summary_text);
                let ov = query_terms.intersection(&dec_tokens).count();
                if ov >= 2 {
                    s = i32::try_from(ov).unwrap_or(10) * 14;
                } else {
                    continue;
                }
            }
            s
        };
        if is_user_confirmed_decision(&dec_view) {
            score += 25;
        } else if dec.confirmation == ConfirmationState::Confirmed {
            score += 18;
        }

        let mut display_summary = dec.summary_text;
        if let Some(mig) = migration
            && !display_summary.contains("[migrated:")
        {
            display_summary = format!(
                "[migrated: {} -> {}] {display_summary}",
                mig.old_path, mig.new_path
            );
        }

        for ev in &filtered_ev {
            covered_msgs.insert((
                ev.host.clone(),
                ev.source_id.clone(),
                ev.session_id.clone(),
                ev.message_id.clone(),
            ));
        }
        let conf_str = match dec.confirmation {
            ConfirmationState::Confirmed => "confirmed",
            ConfirmationState::Inferred => "inferred",
        };
        let tier_str = match dec.scope {
            DecisionScope::Repo => "repo",
            DecisionScope::Worktree => "worktree",
            DecisionScope::Global => "global",
        };
        let ts = primary_ev.created_at;
        ranked.push((
            RecallHit {
                kind: SearchHitKind::Decision,
                repo_id: dec_repo,
                worktree_id: dec_wt,
                scope_kind: Some(tier_str.to_owned()),
                topic_key: dec.topic_key,
                confirmation_state: conf_str.to_owned(),
                polarity: Some(dec.polarity),
                host: primary_ev.host.clone(),
                session_id: primary_ev.session_id.clone(),
                created_at: ts,
                evidence_offset: primary_ev.evidence_offset,
                summary_text: display_summary,
                relevance_score: score,
                evidence: filtered_ev,
            },
            CandidateSignalMeta {
                role: "user".to_owned(),
                created_at: ts,
                subpath: None,
                worktree_id: None,
                has_action_match: false,
            },
        ));
    }

    let window_target = req.limit.saturating_add(req.offset).clamp(1, 64);
    append_message_candidates(
        conn,
        &scope,
        req,
        query_trimmed,
        &query_terms,
        &exact_lits,
        window_target,
        &forgotten,
        harness_norm.as_deref(),
        &mut covered_msgs,
        &mut ranked,
    )?;

    let newest_ts = ranked.iter().map(|(_, m)| m.created_at).max().unwrap_or(0);
    let mut hits: Vec<RecallHit> = ranked
        .into_iter()
        .map(|(mut hit, meta)| {
            if hit.kind == SearchHitKind::Message {
                let mut adj = role_weight(&meta.role)
                    + recency_decay_bonus(meta.created_at, newest_ts)
                    + subpackage_bonus(scope.subpath.as_deref(), meta.subpath.as_deref());
                if meta.has_action_match {
                    adj = adj.saturating_add(16);
                }
                hit.relevance_score = hit.relevance_score.saturating_add(adj);
            } else {
                let mut adj = recency_decay_bonus(meta.created_at, newest_ts) / 2;
                if meta.created_at < newest_ts && is_time_or_condition_bounded(&hit.summary_text) {
                    adj -= 24;
                }
                hit.relevance_score = hit.relevance_score.saturating_add(adj);
            }
            hit
        })
        .collect();

    hits.sort_by(|a, b| {
        b.relevance_score
            .cmp(&a.relevance_score)
            .then_with(|| {
                let ka = i32::from(a.kind == SearchHitKind::Decision);
                let kb = i32::from(b.kind == SearchHitKind::Decision);
                kb.cmp(&ka)
            })
            .then_with(|| b.created_at.cmp(&a.created_at))
    });

    let mut seen_session_bodies: HashSet<(String, String)> = HashSet::new();
    hits.retain(|h| {
        if h.kind != SearchHitKind::Message {
            return true;
        }
        seen_session_bodies.insert((
            h.session_id.as_str().to_owned(),
            h.summary_text.trim().to_owned(),
        ))
    });
    let total_matched = hits.len();
    let limit = req.limit.max(1);
    let page: Vec<RecallHit> = hits
        .into_iter()
        .skip(req.offset)
        .take(limit)
        .map(|mut hit| {
            hit.summary_text = bound_search_summary(
                &hit.summary_text,
                query_trimmed,
                &query_terms,
                MAX_SEARCH_SUMMARY_BYTES,
            );
            hit
        })
        .collect();

    let resp = RecallResponse {
        repo_id: scope.repo_id,
        worktree_id: scope.worktree_id,
        cross_project: req.allow_cross_project,
        total_matched,
        offset: req.offset,
        limit,
        hits: page,
        elapsed_us: u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX),
        cache_hit: false,
        experience_rows_scanned: rows_scanned,
    };
    Ok((resp, rows_scanned))
}

pub(crate) fn extract_recall_tokens(raw: &str) -> HashSet<String> {
    tokenize_code_zh(raw, Fts5TokenizeMode::Query { is_prefix: false })
        .into_iter()
        .map(|t| t.term)
        .filter(|t| t.chars().count() >= 2 && !is_search_stop_term(t))
        .collect()
}
