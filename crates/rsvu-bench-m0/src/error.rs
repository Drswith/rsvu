//! Structured error definitions for `rsvu-bench-m0`.

use thiserror::Error;

/// Structured error type for M0 redaction benchmarking and window calibration.
#[derive(Debug, Error)]
pub enum BenchError {
    /// Failed to compile a redaction regex or Aho-Corasick automaton.
    #[error("regex/automaton build failed: {0}")]
    PatternBuild(#[from] regex::Error),

    /// Failed to construct the Aho-Corasick multi-pattern prefilter.
    #[error("aho-corasick build failed: {0}")]
    AhoCorasickBuild(#[from] aho_corasick::BuildError),

    /// Filesystem I/O failure when reading frozen corpora or writing outputs.
    #[error("i/o failure at {path}: {source}")]
    Io {
        /// Path associated with the failing I/O call.
        path: String,
        /// Underlying OS error.
        source: std::io::Error,
    },

    /// JSONL parsing failure with line context.
    #[error("invalid JSONL record at {path}:{line}: {source}")]
    JsonParse {
        /// Path of the offending JSONL file.
        path: String,
        /// 1-based line number.
        line: usize,
        /// Underlying JSON error.
        source: serde_json::Error,
    },

    /// Redaction equivalence gate failure between legacy and prefiltered engines.
    #[error(
        "redaction equivalence mismatch at message {index}: legacy={legacy_sha}, prefiltered={prefiltered_sha}"
    )]
    EquivalenceMismatch {
        /// Zero-based message index.
        index: usize,
        /// Hash or preview tag of legacy output.
        legacy_sha: String,
        /// Hash or preview tag of prefiltered output.
        prefiltered_sha: String,
    },

    /// CLI usage or invalid argument error.
    #[error("invalid CLI usage: {0}")]
    InvalidArgs(String),
}
