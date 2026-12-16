//! Scoped unified search combining indexed active decisions and isolated FTS5 history (`DRS-198`).

use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::path::PathBuf;
use std::time::Instant;

use rsvu_core::{
    ByteOffset, MessageId, RepoId, RsvuError, SessionId, SourceId, TopicKey, WorktreeId,
    resolve_scope,
};
use rsvu_ingest::tokenize_code_zh;
use rsvu_sqlite_ffi::Fts5TokenizeMode;

use crate::model::{ConfirmationState, EvidencePointer};
use crate::query_cache::load_scoped_active_decisions;
use crate::rank_format::{extract_dir_scaffolding, score_decision};
use crate::search_rank::{
    CandidateSignalMeta, MAX_SEARCH_SUMMARY_BYTES, bound_search_summary, exact_literal_bonus,
    extract_exact_literals, lookup_action_matched_messages, recency_decay_bonus, role_weight,
    subpackage_bonus,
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

/// Returns the SQL used by [`search_project_with_conn`] for scoped FTS5 fallback queries.
#[must_use]
pub const fn scoped_fts_search_sql() -> &'static str {
    SCOPED_FTS_SEARCH_SQL
}

const SCOPED_FTS_SEARCH_SQL: &str =
    "SELECT m.host, m.source_id, m.session_id, m.message_id, m.byte_offset,
        m.created_at, m.redacted_content, m.role, s.subpath, bm25(fts_messages) AS bm
 FROM fts_messages f
 JOIN messages m ON m.id = f.rowid
 LEFT JOIN sessions s
   ON s.host = m.host AND s.source_id = m.source_id AND s.session_id = m.session_id
 WHERE fts_messages MATCH ?1
   AND m.repo_id = ?2
   AND m.worktree_id = ?3
   AND NOT EXISTS (
       SELECT 1
       FROM decision_evidence de2
       JOIN decisions d2 ON d2.decision_id = de2.decision_id
       WHERE de2.host = m.host
         AND de2.source_id = m.source_id
         AND de2.session_id = m.session_id
         AND de2.message_id = m.message_id
         AND d2.status != 'active'
   )
 ORDER BY bm ASC
 LIMIT 64";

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
    let mut covered_msgs: HashSet<(String, String, String, String)> = HashSet::new();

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
                ev.source_id.as_str().to_owned(),
                ev.session_id.as_str().to_owned(),
                ev.message_id.as_str().to_owned(),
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

    if let Some(fts_expr) = build_fts_or_query(&req.query) {
        let mut st = conn
            .prepare(SCOPED_FTS_SEARCH_SQL)
            .map_err(|e| RsvuError::Storage {
                category: "search_fts_prep",
                detail: e.to_string(),
            })?;

        let rows = st
            .query_map(
                params![fts_expr, scope.repo_id.as_str(), scope.worktree_id.as_str()],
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
                    ))
                },
            )
            .map_err(|e| RsvuError::Storage {
                category: "search_fts_query",
                detail: e.to_string(),
            })?;

        for row in rows {
            let (h, sid_raw, sess_raw, mid_raw, off_raw, ts, body, role, subpath) =
                row.map_err(|e| RsvuError::Storage {
                    category: "search_fts_row",
                    detail: e.to_string(),
                })?;
            let msg_key = (
                h.clone(),
                sid_raw.clone(),
                sess_raw.clone(),
                mid_raw.clone(),
            );
            if covered_msgs.contains(&msg_key) {
                continue;
            }
            let (Ok(source_id), Ok(session_id), Ok(message_id), Ok(evidence_offset)) = (
                SourceId::parse(&sid_raw),
                SessionId::parse(&sess_raw),
                MessageId::parse(&mid_raw),
                ByteOffset::from_sqlite_i64(off_raw),
            ) else {
                continue;
            };
            covered_msgs.insert(msg_key);
            let msg_terms = extract_search_tokens(&body);
            let overlap = query_terms.intersection(&msg_terms).count();
            let overlap_i32 = i32::try_from(overlap).unwrap_or(10);
            let score = 10 + overlap_i32 * 16 + exact_literal_bonus(&body, &exact_lits);
            ranked.push((
                SearchHit {
                    kind: SearchHitKind::Message,
                    topic_key: None,
                    confirmation_state: "history".to_owned(),
                    summary_text: body,
                    relevance_score: score,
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
                    worktree_id: None,
                    has_action_match: false,
                },
            ));
        }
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

fn is_search_stop_term(t: &str) -> bool {
    matches!(
        t,
        "怎么"
            | "什么"
            | "关于"
            | "如何"
            | "可以"
            | "需要"
            | "之前"
            | "现在"
            | "还是"
            | "一个"
            | "一下"
            | "这个"
            | "那个"
            | "怎么处理"
            | "for"
            | "the"
            | "and"
            | "with"
    )
}

fn build_fts_or_query(raw: &str) -> Option<String> {
    let all_tokens = tokenize_code_zh(raw, Fts5TokenizeMode::Query { is_prefix: false });
    let mut seen: HashSet<String> = HashSet::new();
    let mut long_terms: Vec<String> = Vec::new();
    let mut fallback_terms: Vec<String> = Vec::new();

    for tok in all_tokens {
        let t = tok.term;
        if t.is_empty() || is_search_stop_term(&t) || !seen.insert(t.clone()) {
            continue;
        }
        let quoted = format!("\"{}\"", t.replace('"', "\"\""));
        if t.chars().count() >= 2 {
            long_terms.push(quoted);
            if long_terms.len() >= 24 {
                break;
            }
        } else if fallback_terms.len() < 12 {
            fallback_terms.push(quoted);
        }
    }

    let chosen = if long_terms.is_empty() {
        fallback_terms
    } else {
        long_terms
    };
    if chosen.is_empty() {
        None
    } else {
        Some(chosen.join(" OR "))
    }
}
