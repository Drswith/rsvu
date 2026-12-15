//! Pure safe Codex JSONL incremental ingestion, prefiltered redaction, and FTS5 tokenization.
#![forbid(unsafe_code)]

pub(crate) mod codex_batch;
pub mod codex_jsonl;
pub(crate) mod codex_parser;
pub(crate) mod codex_stage;
pub(crate) mod codex_state;
pub mod exclusion;
pub mod fts_bench;
pub mod fts_bench_frozen;
pub mod redact;
pub mod tokenizer;

pub use codex_batch::IngestCommitHook;
pub use codex_jsonl::{
    CODEX_PARSER_VERSION, FileIngestOutcome, IngestFaultHook, IngestOptions,
    ingest_codex_jsonl_file, ingest_codex_jsonl_file_with_hook,
    ingest_codex_jsonl_file_with_options,
};
pub use exclusion::{ExclusionDecision, ExclusionPolicy};
pub use fts_bench::{
    EvalQueryCase, SliceHitSummary, TokenizerEvalMetrics, evaluate_fts_tokenizers,
    search_frozen_scope_top5,
};
pub use fts_bench_frozen::evaluate_frozen_v1_corpus;
pub use redact::{RedactionStats, Redactor};
pub use tokenizer::{EmittedToken, fts5_code_zh_callback, tokenize_code_zh};
