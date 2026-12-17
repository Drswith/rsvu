//! Pure safe Codex JSONL incremental ingestion, prefiltered redaction, and FTS5 tokenization.
#![forbid(unsafe_code)]

pub mod claude_parser;
pub(crate) mod codex_batch;
pub mod codex_jsonl;
pub(crate) mod codex_parser;
pub(crate) mod codex_scope;
pub(crate) mod codex_stage;
pub(crate) mod codex_state;
pub(crate) mod codex_tool_parse;
pub mod cursor_adapter;
pub mod cursor_jsonl;
pub mod cursor_parser;
pub mod exclusion;
pub mod exclusion_match;
pub mod fts_bench;
pub mod fts_bench_frozen;
pub mod host_discovery;
pub(crate) mod jsonl_stream;
pub mod legacy_deja;
pub(crate) mod legacy_sessions_bin;
pub(crate) mod legacy_toml;
pub mod opencode_adapter;
pub mod opencode_jsonl;
pub mod opencode_parser;
pub mod opencode_v2;
pub(crate) mod opencode_v2_page;
pub mod project_dir_decode;
pub mod redact;
pub mod tokenizer;

pub use claude_parser::{
    CLAUDE_CODE_HOST, CLAUDE_CODE_PARSER_VERSION, ingest_claude_code_jsonl_file_with_hook,
    ingest_claude_code_jsonl_file_with_options,
};

pub use codex_batch::IngestCommitHook;
pub use codex_jsonl::{
    CODEX_PARSER_VERSION, FileIngestOutcome, IngestFaultHook, IngestOptions, StageSkipReason,
    ingest_codex_jsonl_file, ingest_codex_jsonl_file_with_hook,
    ingest_codex_jsonl_file_with_options,
};
pub use cursor_adapter::{
    CursorIngestOptions, load_composer_bubbles_short_tx, load_cursor_composer_meta_short_tx,
    stage_cursor_bubble, stage_cursor_bubble_classified,
};
pub use cursor_jsonl::{
    CURSOR_JSONL_PARSER_VERSION, ingest_cursor_jsonl_file_with_hook,
    ingest_cursor_jsonl_file_with_options,
};
pub use cursor_parser::{
    CURSOR_HOST, CursorComposerMeta, ParsedCursorAction, ParsedCursorBubble,
    cursor_evidence_offset, parse_cursor_bubble_json, parse_cursor_bubble_pk,
    parse_cursor_composer_json, parse_cursor_composer_pk,
};
pub use exclusion::{ExclusionDecision, ExclusionPolicy};
pub use exclusion_match::{
    load_effective_exclusion_policy, load_effective_exclusion_policy_on_conn,
};
pub use fts_bench::{
    EvalQueryCase, SliceHitSummary, TokenizerEvalMetrics, evaluate_fts_tokenizers,
    search_frozen_scope_top5,
};
pub use fts_bench_frozen::evaluate_frozen_v1_corpus;
pub use host_discovery::{
    DiscoveredSources, HostDiscoveryRoots, HostKind, MAX_DISCOVERY_DIR_DEPTH,
    collect_cursor_transcript_files_safe, collect_jsonl_files_safe, discover_host_sources,
};
pub use legacy_deja::{
    LegacyConfigSummary, LegacyInventoryReport, LegacyPrivacyBundle, LegacySessionMetaSummary,
    collect_legacy_privacy_bundle, inventory_legacy_clone, parse_legacy_config_toml,
    parse_legacy_policy_json, parse_legacy_sessions_bin, parse_legacy_tombstones,
};
pub use opencode_adapter::{
    OpencodeIngestOptions, is_opencode_workdir_excluded, stage_opencode_part,
    stage_opencode_part_classified, stream_opencode_messages_short_tx,
    stream_opencode_projects_short_tx, stream_opencode_session_parts_short_tx,
    stream_opencode_sessions_short_tx,
};
pub use opencode_jsonl::{
    OPENCODE_JSONL_PARSER_VERSION, ingest_opencode_jsonl_file_with_hook,
    ingest_opencode_jsonl_file_with_options,
};
pub use opencode_parser::{
    OPENCODE_HOST, OpencodeMessageMeta, OpencodeProjectMeta, OpencodeSessionMeta,
    ParsedOpencodePart, opencode_evidence_offset, parse_opencode_part_json,
    parse_opencode_part_json_with_hints,
};
pub use opencode_v2::{
    OpencodeDetectedSchema, OpencodeSchemaVersion, detect_opencode_schema_short_tx,
    parse_opencode_v2_message_meta, parse_opencode_v2_user_message_json,
    stream_opencode_messages_for_schema_short_tx,
    stream_opencode_session_parts_for_schema_short_tx,
    stream_opencode_sessions_for_schema_short_tx,
};
pub use opencode_v2_page::{OpencodeV2PageCursor, read_opencode_v2_next_page};
pub use project_dir_decode::decode_encoded_project_dir_existing;
pub use redact::{RedactionStats, Redactor};
pub use tokenizer::{EmittedToken, fts5_code_zh_callback, tokenize_code_zh};
