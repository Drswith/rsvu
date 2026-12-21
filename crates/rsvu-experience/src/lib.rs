//! Prefix-freeze sliding-window experience extraction, deterministic `TopicKey` merge,
//! and version-audited project / `hook-prompt` recall (`DRS-199` / `DRS-289`).
#![forbid(unsafe_code)]

pub(crate) mod action_eval;
pub mod analyzer;
pub(crate) mod anchor_anaphor;
pub(crate) mod anchor_extract;
pub(crate) mod codex_extract;
pub(crate) mod codex_extract_drain;
pub mod cursor_extract;
pub(crate) mod cursor_extract_batch;
pub mod evidence;
pub mod legacy_import;
pub(crate) mod legacy_import_sql;
pub mod model;
pub(crate) mod note_list;
pub(crate) mod note_sql;
pub mod note_store;
pub mod opencode_extract;
pub(crate) mod opencode_extract_batch;
pub(crate) mod opencode_extract_meta;
pub(crate) mod opencode_extract_purge;
pub mod privacy;
pub(crate) mod privacy_dedup;
pub mod privacy_purge;
pub(crate) mod privacy_purge_decisions;
pub(crate) mod privacy_purge_scan;
pub(crate) mod promote_query;
pub mod promote_store;
pub mod query_cache;
pub(crate) mod query_cache_sql;
pub(crate) mod rank_format;
pub(crate) mod rank_guards;
pub(crate) mod rank_rename;
pub(crate) mod rank_rename_index;
pub(crate) mod rank_render;
pub(crate) mod rank_subject;
pub mod recall;
pub(crate) mod recall_cache;
pub(crate) mod recall_candidates;
pub(crate) mod recall_evolution;
pub mod recall_format;
pub(crate) mod recall_fts;
pub(crate) mod recall_sql;
pub(crate) mod recall_xproj;
pub mod search;
pub(crate) mod search_fts;
pub(crate) mod search_rank;
pub(crate) mod search_summary;
pub mod session_show;
pub(crate) mod session_show_format;
pub(crate) mod stance_cjk;
pub(crate) mod stance_colloquial;
pub(crate) mod stance_deadline;
pub(crate) mod stance_modality;
pub(crate) mod stance_options;
pub(crate) mod stance_options_letter;
mod stance_rules;
pub(crate) mod stats_format;
pub mod stats_store;
pub mod topic_merge;
pub(crate) mod topic_orthogonality;
pub(crate) mod topic_orthogonality_notes;
pub(crate) mod topic_relocation;
pub(crate) mod topic_store;
pub(crate) mod topic_store_digest;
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
    DEFAULT_RULE_VERSION_NUM, DecisionScope, EvidencePointer, ExtractedCandidate, HookFunnelStats,
    HookPromptResponse, IngestExtractMode, ProjectQueryRequest, QueryMode, RecalledDecision,
    UnanchoredConflict, WindowBudget, WindowExtractReport,
};
pub use note_sql::{format_note_list_human, format_note_write_human};
pub use note_store::{
    NoteListRequest, NoteRecord, NoteScopeKind, NoteWriteRequest, USER_NOTE_HOST,
    list_confirmed_notes_with_conn, parse_note_topic_key, write_confirmed_note,
    write_confirmed_note_with_polarity,
};
pub use opencode_extract::{OpencodeExperienceIngestReport, ingest_opencode_sqlite_and_extract};
pub use privacy::{tighten_privacy_forget_session, tighten_privacy_purge_path_prefix};
pub use privacy_dedup::purge_host_source_prefix_sessions;
pub use privacy_purge::{migrate_legacy_privacy_and_purge, purge_excluded_and_forgotten_in_db};
pub use promote_store::{
    PromoteDecisionReport, PromoteDecisionRequest, PromoteTargetState, USER_CONFIRMED_HOSTS,
    format_promote_human, is_user_confirmed_decision, is_user_confirmed_host, promote_decision,
};
pub use query_cache::{ProjectExperienceEngine, scoped_active_decisions_sql};
pub use recall::{RecallHit, RecallQueryRequest, RecallResponse, recall_with_conn};
pub use recall_format::{
    format_recall_framed, format_recall_human, format_unix_utc_timestamp, normalize_harness_alias,
    parse_since_spec,
};
pub use search::{
    ScopedSearchRequest, ScopedSearchResponse, SearchHit, SearchHitKind,
    scoped_fts_anchor_rowid_sql, scoped_fts_bounded_anchored_sql, scoped_fts_bounded_sql,
    scoped_fts_search_sql, search_project_with_conn,
};
pub use session_show::{SessionShowRequest, SessionShowResponse, read_session_turns_with_conn};
pub use session_show_format::{format_session_show_framed, format_session_show_human};
pub use stats_format::format_stats_human;
pub use stats_store::{
    DbStorageFootprint, HostIndexStats, IndexStatsReport, MonthlyActivityPoint,
    PrivacyStatusSummary, collect_index_stats_with_conn,
};
pub use window_tx::{
    EXTRACTOR_RULE_VERSION, commit_ingest_and_experience_atomic, recompute_session_experience_in_tx,
};
