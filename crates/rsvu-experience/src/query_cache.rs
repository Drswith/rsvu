//! Version-validated project experience cache and indexed SQLite active-decision loader (`DRS-199`).

use rusqlite::{Connection, params};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use rsvu_core::{
    ByteOffset, MessageId, ProjectVersion, QueryFingerprint, RepoId, ResolvedScope, RsvuError,
    SessionId, SourceId, TopicKey, WorktreeId, resolve_scope,
};
use rsvu_storage::schema::{read_global_versions, read_project_version};
use rsvu_storage::{GlobalPolicyVersions, StoragePool};

use crate::model::{
    AuditMetrics, AuditSnapshot, CandidatePolarity, ConfirmationState, DecisionScope,
    EvidencePointer, HookFunnelStats, HookPromptResponse, ProjectQueryRequest, RecalledDecision,
};
use crate::rank_format::rank_and_format_decisions;
use crate::recall::{RecallQueryRequest, RecallResponse};
use crate::recall_cache::{CachedRecallEntry, recall_cached_with_conn};

const MAX_SCOPE_CORPUS_ENTRIES: usize = 64;
const MAX_SCOPE_CORPUS_BYTES: usize = 4 * 1024 * 1024;

pub(crate) fn decode_stored_summary_polarity(raw_summary: String) -> (CandidatePolarity, String) {
    if let Some(rest) = raw_summary.strip_prefix("[ABANDON] ") {
        (CandidatePolarity::Abandon, rest.to_owned())
    } else if let Some(rest) = raw_summary.strip_prefix("[ADOPT] ") {
        (CandidatePolarity::Adopt, rest.to_owned())
    } else {
        (CandidatePolarity::Adopt, raw_summary)
    }
}

fn approx_decision_bytes(dec: &RecalledDecision) -> usize {
    let ev_bytes: usize = dec
        .evidence
        .iter()
        .map(|e| {
            96 + e.host.len()
                + e.source_id.as_str().len()
                + e.session_id.as_str().len()
                + e.message_id.as_str().len()
        })
        .sum();
    128 + dec.decision_id.len()
        + dec.topic_key.as_ref().map_or(0, |t| t.as_str().len())
        + dec.summary_text.len()
        + ev_bytes
}

fn approx_corpus_bytes(items: &[RecalledDecision]) -> usize {
    items.iter().map(approx_decision_bytes).sum()
}

const SCOPED_ACTIVE_DECISIONS_LOCAL_SQL: &str = "
    SELECT decision_id, scope_kind, topic_key, confirmation_state, summary_text, valid_from
    FROM decisions
    WHERE repo_id = ?1 AND scope_kind = 'repo' AND status = 'active' AND confirmation_state = 'confirmed'
    UNION ALL
    SELECT decision_id, scope_kind, topic_key, confirmation_state, summary_text, valid_from
    FROM decisions
    WHERE repo_id = ?1 AND scope_kind = 'worktree' AND worktree_id = ?2 AND status = 'active'
    ORDER BY valid_from DESC, decision_id ASC";

const SCOPED_ACTIVE_DECISIONS_WITH_GLOBAL_SQL: &str = "
    SELECT decision_id, scope_kind, topic_key, confirmation_state, summary_text, valid_from
    FROM decisions
    WHERE repo_id = ?1 AND scope_kind = 'repo' AND status = 'active' AND confirmation_state = 'confirmed'
    UNION ALL
    SELECT decision_id, scope_kind, topic_key, confirmation_state, summary_text, valid_from
    FROM decisions
    WHERE repo_id = ?1 AND scope_kind = 'worktree' AND worktree_id = ?2 AND status = 'active'
    UNION ALL
    SELECT decision_id, scope_kind, topic_key, confirmation_state, summary_text, valid_from
    FROM decisions
    WHERE scope_kind = 'global' AND status = 'active' AND confirmation_state = 'confirmed'
    ORDER BY valid_from DESC, decision_id ASC";

/// Returns the indexed `UNION ALL` SQL used for scoped active-decision loading (test/plan audit).
#[must_use]
pub const fn scoped_active_decisions_sql(include_global: bool) -> &'static str {
    if include_global {
        SCOPED_ACTIVE_DECISIONS_WITH_GLOBAL_SQL
    } else {
        SCOPED_ACTIVE_DECISIONS_LOCAL_SQL
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct CacheKey {
    pub(crate) repo_id: RepoId,
    pub(crate) worktree_id: WorktreeId,
    pub(crate) project_version: ProjectVersion,
    pub(crate) query_fingerprint: QueryFingerprint,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct ScopeCorpusKey {
    repo_id: RepoId,
    worktree_id: WorktreeId,
    project_version: ProjectVersion,
    include_global_rules: bool,
}

#[derive(Debug, Clone)]
struct CachedScopeCorpus {
    policy_versions: GlobalPolicyVersions,
    candidates: Arc<[RecalledDecision]>,
    approx_bytes: usize,
    last_used_seq: u64,
}

#[derive(Debug, Default)]
struct ScopeCorpusStore {
    entries: HashMap<ScopeCorpusKey, CachedScopeCorpus>,
    total_bytes: usize,
    clock: u64,
}

/// Stateful project experience engine wrapping `StoragePool` or a read-only `Connection`.
pub struct ProjectExperienceEngine {
    cache: Mutex<ScopeCorpusStore>,
    recall_cache: Mutex<HashMap<CacheKey, CachedRecallEntry>>,
    last_privacy_version: Mutex<u64>,
    last_recall_privacy_version: Mutex<u64>,
    audit: AuditMetrics,
}

impl Default for ProjectExperienceEngine {
    fn default() -> Self {
        Self::new()
    }
}

impl ProjectExperienceEngine {
    /// Creates an empty engine with zeroed audit counters.
    #[must_use]
    pub fn new() -> Self {
        Self {
            cache: Mutex::new(ScopeCorpusStore::default()),
            recall_cache: Mutex::new(HashMap::new()),
            last_privacy_version: Mutex::new(0),
            last_recall_privacy_version: Mutex::new(0),
            audit: AuditMetrics::default(),
        }
    }

    /// Resets `cache_reloads_by_project` and `experience_rows_scanned` counters after warm-up.
    pub fn reset_audit_counters(&self) {
        self.audit.reset();
    }

    /// Returns a point-in-time snapshot of cache reloads and SQLite rows scanned per project.
    #[must_use]
    pub fn audit_snapshot(&self) -> AuditSnapshot {
        self.audit.snapshot()
    }

    /// Executes a `hook-prompt` request over a `StoragePool` with fail-open degradation.
    #[must_use]
    pub fn execute_hook_prompt_fail_open(
        &self,
        pool: &StoragePool,
        req: &ProjectQueryRequest,
    ) -> HookPromptResponse {
        match self.query_project(pool, req) {
            Ok(resp) => resp,
            Err(err) => Self::degraded_response(err),
        }
    }

    /// Executes a `hook-prompt` request over an already-opened read-only `Connection` with fail-open degradation.
    #[must_use]
    pub fn execute_hook_prompt_readonly_fail_open(
        &self,
        conn: &Connection,
        req: &ProjectQueryRequest,
    ) -> HookPromptResponse {
        match self.query_project_with_conn(conn, req) {
            Ok(resp) => resp,
            Err(err) => Self::degraded_response(err),
        }
    }

    fn degraded_response(err: RsvuError) -> HookPromptResponse {
        HookPromptResponse {
            repo_id: None,
            worktree_id: None,
            project_version: ProjectVersion::initial(),
            cache_hit: false,
            items: Vec::new(),
            unanchored_conflicts: Vec::new(),
            formatted_context: String::new(),
            degraded_reason: Some(err.to_string()),
            funnel: HookFunnelStats::default(),
        }
    }

    /// Queries active decisions via `StoragePool` strictly within `(RepoId, WorktreeId)`.
    pub fn query_project(
        &self,
        pool: &StoragePool,
        req: &ProjectQueryRequest,
    ) -> Result<HookPromptResponse, RsvuError> {
        pool.with_reader(|r| self.query_project_with_conn(r, req))
    }

    /// Queries active decisions on a read-only `Connection` with composite version cache validation.
    pub fn query_project_with_conn(
        &self,
        conn: &Connection,
        req: &ProjectQueryRequest,
    ) -> Result<HookPromptResponse, RsvuError> {
        self.query_project_with_conn_audited(conn, req)
            .map(|(resp, _)| resp)
    }

    /// Executes `rsvu recall` on a read-only `Connection` with composite version cache validation.
    pub fn recall_with_conn_audited(
        &self,
        conn: &Connection,
        req: &RecallQueryRequest,
    ) -> Result<(RecallResponse, AuditSnapshot), RsvuError> {
        recall_cached_with_conn(
            &self.recall_cache,
            &self.last_recall_privacy_version,
            &self.audit,
            conn,
            req,
        )
    }

    /// Queries active decisions on a read-only `Connection` and returns the exact per-request
    /// `AuditSnapshot` (`0` on cache hit, `(1, rows_scanned)` on cache miss) without cross-request drift.
    pub fn query_project_with_conn_audited(
        &self,
        conn: &Connection,
        req: &ProjectQueryRequest,
    ) -> Result<(HookPromptResponse, AuditSnapshot), RsvuError> {
        let scope = resolve_scope(&req.cwd)?;
        let global_ver = read_global_versions(conn)?;
        let proj_ver = read_project_version(conn, &scope.repo_id, &scope.worktree_id)?;

        if let Ok(mut last_pv) = self.last_privacy_version.lock() {
            if *last_pv != 0
                && global_ver.privacy_policy_version != *last_pv
                && let Ok(mut store) = self.cache.lock()
            {
                store.entries.clear();
                store.total_bytes = 0;
            }
            *last_pv = global_ver.privacy_policy_version;
        }

        let corpus_key = ScopeCorpusKey {
            repo_id: scope.repo_id.clone(),
            worktree_id: scope.worktree_id.clone(),
            project_version: proj_ver,
            include_global_rules: req.include_global_rules,
        };

        let cached_arc = if let Ok(mut store) = self.cache.lock() {
            store.clock = store.clock.saturating_add(1);
            let tick = store.clock;
            store.entries.get_mut(&corpus_key).and_then(|hit| {
                let global_ok = hit.policy_versions.privacy_policy_version
                    == global_ver.privacy_policy_version
                    && hit.policy_versions.extractor_rule_version
                        == global_ver.extractor_rule_version
                    && (!req.include_global_rules
                        || hit.policy_versions.global_rule_version
                            == global_ver.global_rule_version);
                if global_ok {
                    hit.last_used_seq = tick;
                    Some(Arc::clone(&hit.candidates))
                } else {
                    None
                }
            })
        } else {
            None
        };

        if let Some(shared_candidates) = cached_arc {
            let mut out = rank_and_format_decisions(&scope, proj_ver, req, &shared_candidates);
            out.cache_hit = true;
            return Ok((out, AuditSnapshot::default()));
        }

        let audit_key = format!("{}:{}", scope.repo_id.as_str(), scope.worktree_id.as_str());
        let (candidates_vec, rows_scanned) =
            load_scoped_active_decisions(conn, &scope, req.include_global_rules)?;
        self.audit.record_reload_and_scan(&audit_key, rows_scanned);
        let mut req_audit = AuditSnapshot::default();
        req_audit
            .cache_reloads_by_project
            .insert(audit_key.clone(), 1);
        req_audit
            .experience_rows_scanned
            .insert(audit_key, rows_scanned);

        let shared_candidates: Arc<[RecalledDecision]> = Arc::from(candidates_vec);
        let response = rank_and_format_decisions(&scope, proj_ver, req, &shared_candidates);

        let entry_bytes = approx_corpus_bytes(&shared_candidates);
        if entry_bytes <= MAX_SCOPE_CORPUS_BYTES
            && let Ok(mut store) = self.cache.lock()
        {
            let mut reclaimed = 0_usize;
            store.entries.retain(|k, v| {
                let stale = k.repo_id == scope.repo_id
                    && k.worktree_id == scope.worktree_id
                    && k.project_version != proj_ver;
                if stale {
                    reclaimed = reclaimed.saturating_add(v.approx_bytes);
                }
                !stale
            });
            store.total_bytes = store.total_bytes.saturating_sub(reclaimed);
            if let Some(prev) = store.entries.remove(&corpus_key) {
                store.total_bytes = store.total_bytes.saturating_sub(prev.approx_bytes);
            }
            while !store.entries.is_empty()
                && (store.entries.len() >= MAX_SCOPE_CORPUS_ENTRIES
                    || store.total_bytes.saturating_add(entry_bytes) > MAX_SCOPE_CORPUS_BYTES)
            {
                let Some(evict_key) = store
                    .entries
                    .iter()
                    .min_by_key(|(_, v)| v.last_used_seq)
                    .map(|(k, _)| k.clone())
                else {
                    break;
                };
                if let Some(removed) = store.entries.remove(&evict_key) {
                    store.total_bytes = store.total_bytes.saturating_sub(removed.approx_bytes);
                }
            }
            store.clock = store.clock.saturating_add(1);
            let tick = store.clock;
            store.total_bytes = store.total_bytes.saturating_add(entry_bytes);
            store.entries.insert(
                corpus_key,
                CachedScopeCorpus {
                    policy_versions: global_ver,
                    candidates: shared_candidates,
                    approx_bytes: entry_bytes,
                    last_used_seq: tick,
                },
            );
        }

        Ok((response, req_audit))
    }
}

pub(crate) fn load_scoped_active_decisions(
    conn: &Connection,
    scope: &ResolvedScope,
    include_global: bool,
) -> Result<(Vec<RecalledDecision>, u64), RsvuError> {
    let mut stmt = conn
        .prepare(scoped_active_decisions_sql(include_global))
        .map_err(|e| RsvuError::Storage {
            category: "query_decisions",
            detail: e.to_string(),
        })?;

    let raw_rows = stmt
        .query_map(
            params![scope.repo_id.as_str(), scope.worktree_id.as_str()],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, Option<String>>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, String>(4)?,
                ))
            },
        )
        .map_err(|e| RsvuError::Storage {
            category: "query_decisions_map",
            detail: e.to_string(),
        })?;

    let mut ev_stmt = conn
        .prepare(
            "SELECT host, source_id, session_id, message_id, evidence_offset, created_at
             FROM decision_evidence
             WHERE decision_id = ?1
             ORDER BY created_at DESC, evidence_offset DESC",
        )
        .map_err(|e| RsvuError::Storage {
            category: "query_evidence_prep",
            detail: e.to_string(),
        })?;

    let mut out = Vec::new();
    let mut scanned: u64 = 0;

    for item in raw_rows {
        scanned = scanned.saturating_add(1);
        let (did, sk_str, tk_opt, conf_str, raw_summary) =
            item.map_err(|e| RsvuError::Storage {
                category: "query_decisions_row",
                detail: e.to_string(),
            })?;

        let ev_iter = ev_stmt
            .query_map(params![&did], |er| {
                Ok((
                    er.get::<_, String>(0)?,
                    er.get::<_, String>(1)?,
                    er.get::<_, String>(2)?,
                    er.get::<_, String>(3)?,
                    er.get::<_, i64>(4)?,
                    er.get::<_, i64>(5)?,
                ))
            })
            .map_err(|e| RsvuError::Storage {
                category: "query_evidence_exec",
                detail: e.to_string(),
            })?;

        let mut evidence = Vec::new();
        for ev in ev_iter {
            let (h, sid, sess, mid, off, ts) = ev.map_err(|e| RsvuError::Storage {
                category: "query_evidence_row",
                detail: e.to_string(),
            })?;
            if let (Ok(source_id), Ok(session_id), Ok(message_id), Ok(evidence_offset)) = (
                SourceId::parse(&sid),
                SessionId::parse(&sess),
                MessageId::parse(&mid),
                ByteOffset::from_sqlite_i64(off),
            ) {
                evidence.push(EvidencePointer {
                    host: h,
                    source_id,
                    session_id,
                    message_id,
                    evidence_offset,
                    created_at: ts,
                });
            }
        }

        if evidence.is_empty() {
            continue;
        }

        let d_scope = match sk_str.as_str() {
            "repo" => DecisionScope::Repo,
            "global" => DecisionScope::Global,
            _ => DecisionScope::Worktree,
        };
        let confirmation = if conf_str == "confirmed" {
            ConfirmationState::Confirmed
        } else {
            ConfirmationState::Inferred
        };
        let (polarity, clean_summary) = decode_stored_summary_polarity(raw_summary);
        let topic_key = tk_opt
            .as_deref()
            .and_then(|s| TopicKey::from_persisted(s).ok());

        out.push(RecalledDecision {
            decision_id: did,
            scope: d_scope,
            confirmation,
            polarity,
            topic_key,
            summary_text: clean_summary,
            relevance_score: 0,
            evidence,
        });
    }

    Ok((out, scanned))
}
