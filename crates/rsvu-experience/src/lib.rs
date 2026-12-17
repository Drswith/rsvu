//! Prefix-freeze sliding-window experience extraction, deterministic `TopicKey` merge,
//! and version-audited project / `hook-prompt` recall (`DRS-199`).
#![forbid(unsafe_code)]

pub(crate) mod action_eval;
pub mod analyzer;
pub(crate) mod anchor_extract;
pub(crate) mod codex_extract;
pub(crate) mod codex_extract_drain;
pub mod cursor_extract;
pub(crate) mod cursor_extract_batch;
pub mod evidence;
pub mod legacy_import;
pub(crate) mod legacy_import_sql;
pub mod model;
pub mod opencode_extract;
pub(crate) mod opencode_extract_batch;
pub(crate) mod opencode_extract_meta;
pub(crate) mod opencode_extract_purge;
pub mod privacy;
pub(crate) mod privacy_dedup;
pub mod privacy_purge;
pub(crate) mod privacy_purge_decisions;
pub(crate) mod privacy_purge_scan;
pub mod query_cache;
pub(crate) mod rank_format;
pub mod search;
pub(crate) mod search_fts;
pub(crate) mod search_rank;
pub(crate) mod search_summary;
pub mod topic_merge;
pub(crate) mod topic_store;
pub(crate) mod window_sql;
pub mod window_tx;

pub use analyzer::{TurnActionInput, TurnInput, analyze_turn_slice, truncate_tool_output};
pub use codex_extract::{
    ingest_claude_code_file_and_extract, ingest_codex_file_and_extract,
    ingest_cursor_jsonl_file_and_extract, ingest_opencode_jsonl_file_and_extract,
};
pub use cursor_extract::{CursorExperienceIngestReport, ingest_cursor_sqlite_and_extract};
pub use evidence::{
    EvidenceActionEntry, EvidenceLinkedDecision, EvidenceMessageEntry, EvidenceReadRequest,
    EvidenceReadResponse, read_evidence_with_conn,
};
pub use legacy_import::{
    LEGACY_NOTE_HOST, LEGACY_REPO_MEMORY_HOST, LegacyAssetImportReport, import_legacy_notes_jsonl,
    import_legacy_repo_memory_jsonl,
};
pub use model::{
    AuditMetrics, AuditSnapshot, CandidatePolarity, CodexExperienceIngestReport, ConfirmationState,
    DEFAULT_RULE_VERSION_NUM, DecisionScope, EvidencePointer, ExtractedCandidate,
    HookPromptResponse, IngestExtractMode, ProjectQueryRequest, QueryMode, RecalledDecision,
    UnanchoredConflict, WindowBudget, WindowExtractReport,
};
pub use opencode_extract::{OpencodeExperienceIngestReport, ingest_opencode_sqlite_and_extract};
pub use privacy::{tighten_privacy_forget_session, tighten_privacy_purge_path_prefix};
pub use privacy_dedup::purge_host_source_prefix_sessions;
pub use privacy_purge::{migrate_legacy_privacy_and_purge, purge_excluded_and_forgotten_in_db};
pub use query_cache::{ProjectExperienceEngine, scoped_active_decisions_sql};
pub use search::{
    ScopedSearchRequest, ScopedSearchResponse, SearchHit, SearchHitKind,
    scoped_fts_anchor_rowid_sql, scoped_fts_bounded_anchored_sql, scoped_fts_bounded_sql,
    scoped_fts_search_sql, search_project_with_conn,
};
pub use window_tx::{
    EXTRACTOR_RULE_VERSION, commit_ingest_and_experience_atomic, recompute_session_experience_in_tx,
};
