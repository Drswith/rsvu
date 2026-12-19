//! Scoped unified search combining indexed active decisions and isolated FTS5 history (`DRS-198`).

use rusqlite::Connection;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::path::PathBuf;
use std::time::Instant;

use rsvu_core::{RepoId, RsvuError, SessionId, TopicKey, WorktreeId, resolve_scope};
use rsvu_ingest::tokenize_code_zh;
use rsvu_sqlite_ffi::Fts5TokenizeMode;

use crate::model::{ConfirmationState, EvidencePointer};
use crate::query_cache::load_scoped_active_decisions;
use crate::rank_format::{extract_dir_scaffolding, score_decision};
use crate::recall_evolution::collect_same_session_tail_supplements;
use crate::recall_sql::load_forgotten_session_set;
use crate::search_fts::{
    MsgDedupKey, SCOPE_ANCHOR_ROWID_SQL, SCOPED_FTS_BOUNDED_ANCHORED_SQL, SCOPED_FTS_BOUNDED_SQL,
    SCOPED_FTS_SEARCH_SQL, is_search_stop_term, query_scoped_fts_candidates,
};
use crate::search_rank::{
    CandidateSignalMeta, lookup_action_matched_messages, recency_decay_bonus, role_weight,
    subpackage_bonus,
};
use crate::search_summary::{
    MAX_SEARCH_SUMMARY_BYTES, bound_search_summary, exact_literal_bonus, extract_exact_literals,
};

/// Explicit request context for project-scoped `search` (`AGENTS.md` §1.2: never infer `cwd`).
#[derive(Debug, Clone)]
pub struct ScopedSearchRequest {
    /// Explicit caller working directory.
    pub cwd: PathBuf,
    /// Calling host identifier.
    pub host: String,
    /// Calling session identifier.
    pub session_id: SessionId,
    /// User search query text.
    pub query: String,
    /// Maximum number of hits to return (`>= 1`).
    pub limit: usize,
    /// Whether to include `scope_kind = 'global'` user-confirmed rules.
    pub include_global_rules: bool,
}

/// Discriminator between synthesized active decisions and raw historical FTS5 messages.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SearchHitKind {
    /// Synthesized active decision from `decisions` with full evidence provenance.
    Decision,
    /// Scoped raw message hit from `fts_messages`.
    Message,
}

/// Single ranked search result with full provenance pointers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SearchHit {
    /// Hit category (`Decision` vs `Message`).
    pub kind: SearchHitKind,
    /// Optional deterministic anchor key when hit comes from a topic-anchored decision.
    pub topic_key: Option<TopicKey>,
    /// `"confirmed"`, `"inferred"`, or `"history"`.
    pub confirmation_state: String,
    /// Concise summary or redacted message content.
    pub summary_text: String,
    /// Composite relevance score used for ranking.
    pub relevance_score: i32,
    /// Traceable evidence pointers (`>= 1`).
    pub evidence: Vec<EvidencePointer>,
}

/// Structured response for `rsvu search`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScopedSearchResponse {
    /// Resolved repository identifier.
    pub repo_id: RepoId,
    /// Resolved worktree identifier.
    pub worktree_id: WorktreeId,
    /// Ranked Top-K hits strictly within caller scope.
    pub hits: Vec<SearchHit>,
    /// Elapsed query execution time in microseconds.
    pub elapsed_us: u64,
}

/// Returns the SQL used by [`search_project_with_conn`] for scoped FTS5 queries within the exact BM25 budget.
#[must_use]
pub const fn scoped_fts_search_sql() -> &'static str {
    SCOPED_FTS_SEARCH_SQL
}

/// Returns the bounded reverse-rowid FTS5 window SQL used on high-frequency queries (`DRS-219`).
#[must_use]
pub const fn scoped_fts_bounded_sql() -> &'static str {
    SCOPED_FTS_BOUNDED_SQL
}

/// Returns the upper-rowid anchored FTS5 window SQL used to jump past newer cross-repo noise (`DRS-219`).
#[must_use]
pub const fn scoped_fts_bounded_anchored_sql() -> &'static str {
    SCOPED_FTS_BOUNDED_ANCHORED_SQL
}

/// Returns the scope max-rowid anchor lookup SQL used before anchored FTS5 scans (`DRS-219`).
#[must_use]
pub const fn scoped_fts_anchor_rowid_sql() -> &'static str {
    SCOPE_ANCHOR_ROWID_SQL
}

/// Executes a read-only project-scoped search over active decisions and `fts_messages`.
///
/// # Examples
///
/// ```
/// use rsvu_core::{SessionId, resolve_scope};
/// use rsvu_experience::{ScopedSearchRequest, search_project_with_conn};
/// use rsvu_ingest::fts5_code_zh_callback;
/// use rsvu_storage::{CustomTokenizer, MemoryBudget, StoragePool, TokenizerKind};
///
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let tmp = tempfile::tempdir()?;
/// let repo = tmp.path().join("repo");
/// std::fs::create_dir_all(&repo)?;
/// let _ = resolve_scope(&repo)?;
///
/// let db_path = tmp.path().join("search.db");
/// let _pool = StoragePool::open_with_tokenizer(
///     &db_path,
///     MemoryBudget::default(),
///     TokenizerKind::RsvuCodeZhV1,
///     Some(CustomTokenizer {
///         name: "rsvu_code_zh",
///         callback: fts5_code_zh_callback,
///     }),
/// )?;
/// let ro = rsvu_storage::open_readonly_query_connection_with_tokenizer(
///     &db_path,
///     4096,
///     1000,
///     Some(CustomTokenizer {
///         name: "rsvu_code_zh",
///         callback: fts5_code_zh_callback,
///     }),
/// )?;
/// let res = search_project_with_conn(
///     &ro,
///     &ScopedSearchRequest {
///         cwd: repo,
///         host: "codex".to_owned(),
///         session_id: SessionId::parse("doc-s1")?,
///         query: "qualification".to_owned(),
///         limit: 5,
///         include_global_rules: false,
///     },
/// )?;
/// assert!(res.hits.is_empty());
/// # Ok(())
/// # }
/// ```
pub fn search_project_with_conn(
    conn: &Connection,
    req: &ScopedSearchRequest,
) -> Result<ScopedSearchResponse, RsvuError> {
    let started = Instant::now();
    let scope = resolve_scope(&req.cwd)?;
    let query_lower = req.query.to_lowercase();
    let query_terms = extract_search_tokens(&req.query);
    let exact_lits = extract_exact_literals(&req.query);
    let dir_scaffolding = extract_dir_scaffolding(&req.cwd, &scope);

    let (decisions, _) = load_scoped_active_decisions(conn, &scope, req.include_global_rules)?;
    let mut ranked: Vec<(SearchHit, CandidateSignalMeta)> = Vec::new();
    let mut covered_msgs: HashSet<MsgDedupKey> = HashSet::new();

    for dec in decisions {
        let mut score = score_decision(&query_lower, &req.query, &dir_scaffolding, &scope, &dec);
        score = score.saturating_add(exact_literal_bonus(&dec.summary_text, &exact_lits));
        if score <= 0 {
            let dec_tokens = extract_search_tokens(&dec.summary_text);
            let fallback_ov = query_terms.intersection(&dec_tokens).count();
            if fallback_ov >= 2 {
                score = i32::try_from(fallback_ov).unwrap_or(10) * 14;
            } else {
                continue;
            }
        }
        if dec.confirmation == ConfirmationState::Confirmed {
            score += 25;
        }
        for ev in &dec.evidence {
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
        let ts = dec.evidence.first().map_or(0, |e| e.created_at);
        ranked.push((
            SearchHit {
                kind: SearchHitKind::Decision,
                topic_key: dec.topic_key,
                confirmation_state: conf_str.to_owned(),
                summary_text: dec.summary_text,
                relevance_score: score,
                evidence: dec.evidence,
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

    let forgotten = load_forgotten_session_set(conn)?;
    let fts_rows =
        query_scoped_fts_candidates(conn, &scope, &req.query, &query_terms, req.limit.max(1))?;
    let mut seed_sessions = Vec::new();
    for row in fts_rows {
        if forgotten.contains(&(row.host.clone(), row.session_id.as_str().to_owned())) {
            continue;
        }
        let msg_key = row.key();
        if covered_msgs.contains(&msg_key) {
            continue;
        }
        covered_msgs.insert(msg_key);
        let msg_terms = extract_search_tokens(&row.redacted_content);
        let overlap = query_terms.intersection(&msg_terms).count();
        let overlap_i32 = i32::try_from(overlap).unwrap_or(10);
        let score = 10 + overlap_i32 * 16 + exact_literal_bonus(&row.redacted_content, &exact_lits);
        seed_sessions.push((
            row.host.clone(),
            row.source_id.clone(),
            row.session_id.clone(),
            row.byte_offset.as_u64(),
            score,
        ));
        ranked.push((
            SearchHit {
                kind: SearchHitKind::Message,
                topic_key: None,
                confirmation_state: "history".to_owned(),
                summary_text: row.redacted_content,
                relevance_score: score,
                evidence: vec![EvidencePointer {
                    host: row.host,
                    source_id: row.source_id,
                    session_id: row.session_id,
                    message_id: row.message_id,
                    evidence_offset: row.byte_offset,
                    created_at: row.created_at,
                }],
            },
            CandidateSignalMeta {
                role: row.role,
                created_at: row.created_at,
                subpath: row.subpath,
                worktree_id: None,
                has_action_match: false,
            },
        ));
    }

    for sup in collect_same_session_tail_supplements(
        conn,
        &scope,
        &seed_sessions,
        &forgotten,
        None,
        None,
        &mut covered_msgs,
    )? {
        ranked.push((
            SearchHit {
                kind: SearchHitKind::Message,
                topic_key: None,
                confirmation_state: "history".to_owned(),
                summary_text: sup.summary_text,
                relevance_score: sup.base_score,
                evidence: vec![sup.evidence],
            },
            sup.meta,
        ));
    }

    ranked.extend(lookup_action_matched_messages(
        conn,
        &scope,
        &exact_lits,
        &covered_msgs,
    )?);

    let newest_ts = ranked.iter().map(|(_, m)| m.created_at).max().unwrap_or(0);
    let mut hits: Vec<SearchHit> = ranked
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
                hit.relevance_score = hit
                    .relevance_score
                    .saturating_add(recency_decay_bonus(meta.created_at, newest_ts) / 2);
            }
            let _ = &meta.worktree_id;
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
            .then_with(|| b.evidence[0].created_at.cmp(&a.evidence[0].created_at))
    });
    hits.truncate(req.limit.max(1));
    for hit in &mut hits {
        hit.summary_text = bound_search_summary(
            &hit.summary_text,
            &req.query,
            &query_terms,
            MAX_SEARCH_SUMMARY_BYTES,
        );
    }

    Ok(ScopedSearchResponse {
        repo_id: scope.repo_id,
        worktree_id: scope.worktree_id,
        hits,
        elapsed_us: u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX),
    })
}

fn extract_search_tokens(raw: &str) -> HashSet<String> {
    tokenize_code_zh(raw, Fts5TokenizeMode::Query { is_prefix: false })
        .into_iter()
        .map(|t| t.term)
        .filter(|t| t.chars().count() >= 2 && !is_search_stop_term(t))
        .collect()
}
