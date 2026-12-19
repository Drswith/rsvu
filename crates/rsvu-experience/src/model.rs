//! Domain models for sliding-window budgets, candidates, traceable decisions, and read auditing.

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Mutex;

use rsvu_core::{
    ByteOffset, MessageId, ProjectVersion, RepoId, RuleVersion, SessionId, SourceId, TopicKey,
    TurnSeq, WorktreeId,
};
use rsvu_ingest::FileIngestOutcome;

/// Default Stage 1 extractor rule version (`DRS-193` §3.5 `extractor_rule_version`).
pub const DEFAULT_RULE_VERSION_NUM: u32 = 1;

/// Calibrated sliding-window budget parameters handed off from `DRS-195` (`M0`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct WindowBudget {
    /// Recent turn count `N_turns` inspected on online append (default: `16`).
    pub recent_turns: u32,
    /// Per-tool-output byte cap `B_tool_bytes` passed to the extractor (default: `16 KiB`).
    pub max_tool_output_bytes: usize,
    /// Maximum turn span `S_max_span` a single multi-turn candidate may cover (default: `5`).
    pub max_candidate_span_turns: u32,
    /// Total window byte ceiling `B_window_total_max` for online transactions (default: `512 KiB`).
    pub max_online_window_bytes: usize,
}

impl Default for WindowBudget {
    fn default() -> Self {
        Self {
            recent_turns: 16,
            max_tool_output_bytes: 16 * 1024,
            max_candidate_span_turns: 5,
            max_online_window_bytes: 512 * 1024,
        }
    }
}

impl WindowBudget {
    /// Effective turn horizon used identically across command-retry suppression, window lookback,
    /// and segmented offline catch-up context loading so online, offline, and full rebuild match.
    #[must_use]
    pub const fn effective_action_horizon_turns(self) -> u32 {
        if self.max_candidate_span_turns > 16 {
            self.max_candidate_span_turns
        } else {
            16
        }
    }

    /// Effective minimum turn lookback ensuring multi-turn spans never split across the freeze boundary.
    #[must_use]
    pub fn effective_lookback_turns(self) -> u32 {
        self.recent_turns.max(self.max_candidate_span_turns)
    }
}

/// Execution mode distinguishing online real-time appends from offline catch-up and full prefix rebuilds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IngestExtractMode {
    /// Online single-turn or small-batch append: freeze prefix, replace tail, mark `pending_recompute` if over budget.
    OnlineAppend,
    /// Initial import or large offline backlog catch-up: segmented window progression without online circuit-breaking.
    OfflineCatchup {
        /// Maximum turns processed per transaction segment.
        segment_turns: u32,
    },
    /// Old message edit, privacy purge, or `RuleVersion` upgrade: penetrate prefix from `from_turn`.
    PrefixPenetratingRecompute {
        /// Earliest affected turn (`TurnSeq::new(0)` for full session rebuild).
        from_turn: TurnSeq,
    },
}

/// Directional stance of an experience candidate or decision toward a topic.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum CandidatePolarity {
    /// Adopt, confirm, or restore an approach, rule, or convention.
    Adopt,
    /// Abandon, deprecate, or forbid an approach or pattern.
    Abandon,
}

impl CandidatePolarity {
    /// Encodes polarity with confirmation tier for `experience_candidates.candidate_kind`.
    #[must_use]
    pub const fn encode_kind(self, state: ConfirmationState) -> &'static str {
        match (state, self) {
            (ConfirmationState::Confirmed, Self::Adopt) => "confirmed:adopt",
            (ConfirmationState::Confirmed, Self::Abandon) => "confirmed:abandon",
            (ConfirmationState::Inferred, Self::Adopt) => "inferred:adopt",
            (ConfirmationState::Inferred, Self::Abandon) => "inferred:abandon",
        }
    }

    /// Decodes `(ConfirmationState, CandidatePolarity)` from persisted `candidate_kind`.
    #[must_use]
    pub fn decode_kind(raw: &str) -> Option<(ConfirmationState, Self)> {
        match raw {
            "confirmed:adopt" => Some((ConfirmationState::Confirmed, Self::Adopt)),
            "confirmed:abandon" => Some((ConfirmationState::Confirmed, Self::Abandon)),
            "inferred:adopt" => Some((ConfirmationState::Inferred, Self::Adopt)),
            "inferred:abandon" => Some((ConfirmationState::Inferred, Self::Abandon)),
            _ => None,
        }
    }
}

/// Separation between algorithm-inferred candidates and explicit user-confirmed rules (`DRS-193` §4).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ConfirmationState {
    /// Algorithmically inferred from session dialogue and coding outcomes (`worktree`-local).
    Inferred,
    /// Explicitly confirmed by the user as an enduring rule or decision (`repo`-shared).
    Confirmed,
}

impl ConfirmationState {
    /// SQLite string representation in `decisions.confirmation_state`.
    #[must_use]
    pub const fn as_sql(self) -> &'static str {
        match self {
            Self::Inferred => "inferred",
            Self::Confirmed => "confirmed",
        }
    }
}

/// Visibility scope of a persisted decision (`decisions.scope_kind`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum DecisionScope {
    /// Shared across all worktrees of the same `RepoId` (requires `Confirmed`).
    Repo,
    /// Isolated to a single `(RepoId, WorktreeId)`.
    Worktree,
    /// User-confirmed cross-repository rule (checked only when global rules are enabled).
    Global,
}

impl DecisionScope {
    /// SQLite string representation in `decisions.scope_kind`.
    #[must_use]
    pub const fn as_sql(self) -> &'static str {
        match self {
            Self::Repo => "repo",
            Self::Worktree => "worktree",
            Self::Global => "global",
        }
    }
}

/// Immutable pointer back to the original host message or action byte offset (`DRS-193` §6 item 4).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct EvidencePointer {
    /// Upstream agent host (`"codex"`, `"cursor"`, `"claude-code"`, `"opencode"`).
    pub host: String,
    /// Upstream source file or DB identifier.
    pub source_id: SourceId,
    /// Conversation session identifier.
    pub session_id: SessionId,
    /// Message identifier within the session.
    pub message_id: MessageId,
    /// Byte offset of the supporting record in the source file.
    pub evidence_offset: ByteOffset,
    /// Unix timestamp (seconds) of the evidence record.
    pub created_at: i64,
}

/// Candidate produced by the pure-safe window analyzer prior to SQLite persistence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExtractedCandidate {
    /// Starting turn sequence of supporting evidence.
    pub turn_seq: TurnSeq,
    /// Ending turn sequence (`end_turn_seq - turn_seq <= max_candidate_span_turns`).
    pub end_turn_seq: TurnSeq,
    /// Primary message or action identifier anchoring this candidate.
    pub message_id: MessageId,
    /// Unique record byte offset within the session (`evidence_offset`).
    pub evidence_offset: ByteOffset,
    /// Extractor rule version.
    pub rule_version: RuleVersion,
    /// Explicit user confirmation vs algorithmic inference.
    pub confirmation: ConfirmationState,
    /// Adopt vs Abandon stance.
    pub polarity: CandidatePolarity,
    /// Algorithmic confidence (`0..=100`), kept strictly separate from `ConfirmationState`.
    pub confidence: u8,
    /// Deterministic structural anchor (`None` for unanchored natural-language notes).
    pub topic_key: Option<TopicKey>,
    /// Concise redacted summary of the rule or experience claim.
    pub claim_text: String,
    /// Unix timestamp of the primary turn.
    pub created_at: i64,
}

/// Outcome report of a sliding-window extraction + cross-window `TopicKey` merge transaction.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct WindowExtractReport {
    /// Computed `window_start_seq` after cross-boundary back-shifting.
    pub window_start_seq: u32,
    /// True if online byte budget was exceeded and session was marked `pending_recompute = 1`.
    pub deferred_over_budget: bool,
    /// Tail candidates deleted prior to recomputation.
    pub candidates_deleted: usize,
    /// Tail candidates inserted.
    pub candidates_inserted: usize,
    /// Tail candidates without an explicit structural `TopicKey`.
    #[serde(default)]
    pub unanchored_candidates_inserted: usize,
    /// Distinct `TopicKey`s merged across prefix + tail.
    pub topics_reconciled: usize,
    /// True if repo-wide shared confirmed decisions changed (`repo_versions.shared_version` bumped).
    pub shared_version_bumped: bool,
    /// True if worktree-local visible state changed (`worktree_versions.local_version` bumped).
    pub local_version_bumped: bool,
}

/// Combined outcome of JSONL incremental ingestion and sliding-window experience extraction.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CodexExperienceIngestReport {
    /// True if the source was excluded before persistence.
    pub excluded: bool,
    /// True if truncation, replacement, edit, or cursor/policy upgrade triggered reconciliation.
    pub reconciled: bool,
    /// Final durably committed byte offset.
    pub committed_offset: ByteOffset,
    /// Trailing incomplete line bytes deferred until the next write.
    pub pending_incomplete_bytes: usize,
    /// Number of messages inserted or updated in SQLite.
    pub messages_upserted: usize,
    /// Number of stale messages purged by reconciliation.
    pub messages_deleted: usize,
    /// Number of coding actions inserted or updated.
    pub actions_upserted: usize,
    /// Experience extraction and topic merge reports per affected session.
    pub windows: Vec<WindowExtractReport>,
}

impl CodexExperienceIngestReport {
    /// Constructs a summary report from [`FileIngestOutcome`] and window extraction reports.
    #[must_use]
    pub fn from_outcome(ingest: &FileIngestOutcome, windows: Vec<WindowExtractReport>) -> Self {
        Self {
            excluded: ingest.excluded,
            reconciled: ingest.reconciled,
            committed_offset: ingest.committed_offset,
            pending_incomplete_bytes: ingest.pending_incomplete_bytes,
            messages_upserted: ingest.commit.messages_upserted,
            messages_deleted: ingest.commit.messages_deleted,
            actions_upserted: ingest.commit.actions_upserted,
            windows,
        }
    }
}

/// Caller intent distinguishing unsolicited `hook-prompt` injection from active search.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum QueryMode {
    /// Unsolicited prompt hook: strict relevance gate to guard negative-sample precision (`<= 1%`).
    HookPrompt,
    /// Explicit user/MCP project query: includes lower-confidence candidates and broader matches.
    ActiveQuery,
}

/// Explicit request context for project experience lookup (`AGENTS.md` §1.2: never infer `cwd`).
#[derive(Debug, Clone)]
pub struct ProjectQueryRequest {
    /// Explicit caller working directory.
    pub cwd: PathBuf,
    /// Calling host identifier.
    pub host: String,
    /// Calling session identifier.
    pub session_id: SessionId,
    /// User prompt or query text.
    pub prompt: String,
    /// Hook injection vs explicit active query mode.
    pub mode: QueryMode,
    /// Maximum items to return.
    pub max_items: usize,
    /// Maximum rendered character budget for `hook-prompt`.
    pub max_context_chars: usize,
    /// Whether to include `scope_kind = 'global'` user-confirmed rules.
    pub include_global_rules: bool,
}

/// Single recalled decision with full provenance chain.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecalledDecision {
    /// Stable decision identifier.
    pub decision_id: String,
    /// Visibility tier (`repo`, `worktree`, `global`).
    pub scope: DecisionScope,
    /// `confirmed` vs `inferred`.
    pub confirmation: ConfirmationState,
    /// `Adopt` vs `Abandon` stance.
    pub polarity: CandidatePolarity,
    /// Optional deterministic structural anchor.
    pub topic_key: Option<TopicKey>,
    /// Concise decision summary.
    pub summary_text: String,
    /// Relevance score computed for this query.
    pub relevance_score: i32,
    /// Non-empty traceable evidence pointers.
    pub evidence: Vec<EvidencePointer>,
}

/// Side-by-side conflict presentation for unanchored natural-language claims (`DRS-193` §4).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UnanchoredConflict {
    /// Newer or adopting claim with timestamps and evidence.
    pub side_a: RecalledDecision,
    /// Competing claim with timestamps and evidence (never auto-superseded without an anchor).
    pub side_b: RecalledDecision,
}

/// Per-stage decision delivery funnel counters distinguishing unextracted, below-threshold,
/// stale-guarded, and character-budget-truncated outcomes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct HookFunnelStats {
    /// Active scoped decisions evaluated before scoring.
    pub decisions_evaluated: usize,
    /// Active decisions filtered out because relevance score was below threshold.
    pub below_threshold_filtered: usize,
    /// Qualified decisions suppressed by the live-worktree stale symbol/file guard.
    pub stale_guard_filtered: usize,
    /// Qualified items/conflicts omitted due to `max_items` or `max_context_chars` truncation.
    pub budget_truncated_items: usize,
}

/// Structured response for `hook-prompt` and project queries, including audit diagnostics.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HookPromptResponse {
    /// Resolved repository identity (`None` when degraded before scope resolution).
    pub repo_id: Option<RepoId>,
    /// Resolved worktree identity (`None` when degraded before scope resolution).
    pub worktree_id: Option<WorktreeId>,
    /// Observed composite project version at query time.
    pub project_version: ProjectVersion,
    /// True when served directly from in-memory version-validated cache (`0` rows scanned).
    pub cache_hit: bool,
    /// Non-conflicting recalled decisions ranked by relevance.
    pub items: Vec<RecalledDecision>,
    /// Unanchored natural-language conflicts presented side-by-side without taking sides.
    pub unanchored_conflicts: Vec<UnanchoredConflict>,
    /// Compact formatted context block ready for `hook-prompt` stdout (`""` when nothing qualifies).
    pub formatted_context: String,
    /// Structured fail-open reason if degraded (`None` on normal execution; prevents false TN counting).
    pub degraded_reason: Option<String>,
    /// Per-stage ranking and delivery funnel counters.
    #[serde(default)]
    pub funnel: HookFunnelStats,
}

/// Snapshot of per-project cache reloads and SQLite experience rows scanned (`DRS-193` §3.5).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct AuditSnapshot {
    /// Cache misses / reloads keyed by `"<repo_id>:<worktree_id>"`.
    pub cache_reloads_by_project: BTreeMap<String, u64>,
    /// SQLite `decisions` rows scanned keyed by `"<repo_id>:<worktree_id>"`.
    pub experience_rows_scanned: BTreeMap<String, u64>,
}

/// Thread-safe diagnostic counters auditing zero cross-project invalidation and zero full-DB scans.
#[derive(Debug, Default)]
pub struct AuditMetrics {
    inner: Mutex<AuditSnapshot>,
}

impl AuditMetrics {
    /// Records a cache miss reload and the exact number of SQLite experience rows scanned.
    pub fn record_reload_and_scan(&self, scope_key: &str, rows_scanned: u64) {
        if let Ok(mut guard) = self.inner.lock() {
            let reloads = guard
                .cache_reloads_by_project
                .entry(scope_key.to_owned())
                .or_insert(0);
            *reloads = reloads.saturating_add(1);
            let scanned = guard
                .experience_rows_scanned
                .entry(scope_key.to_owned())
                .or_insert(0);
            *scanned = scanned.saturating_add(rows_scanned);
        }
    }

    /// Resets all counters after warm-up (`DRS-193` §3.5 A/B isolation audit protocol).
    pub fn reset(&self) {
        if let Ok(mut guard) = self.inner.lock() {
            guard.cache_reloads_by_project.clear();
            guard.experience_rows_scanned.clear();
        }
    }

    /// Returns a point-in-time copy of all counters.
    #[must_use]
    pub fn snapshot(&self) -> AuditSnapshot {
        match self.inner.lock() {
            Ok(guard) => guard.clone(),
            Err(poisoned) => poisoned.into_inner().clone(),
        }
    }
}
