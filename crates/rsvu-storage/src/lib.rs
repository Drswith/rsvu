//! Pure safe SQLite WAL storage engine, connection quotas, and `SQLITE_NOMEM` recovery.
#![forbid(unsafe_code)]

pub mod budget;
pub(crate) mod ddl;
pub(crate) mod ingest_actions;
pub(crate) mod ingest_reconcile;
pub mod ingest_store;
pub mod ingest_types;
pub mod nomem;
pub mod pool;
pub(crate) mod pool_conn;
pub mod schema;

pub use budget::{MemoryBudget, SelfCheckReport};
pub use ingest_store::{
    apply_purge_source_rows_in_tx, apply_source_batch_in_tx, commit_source_batch,
    load_source_cursor, load_source_resume_state, purge_source_rows_except, verify_fts_integrity,
};
pub use ingest_types::{
    ActionExitUpdate, IngestCommitReport, PersistedIngestState, PersistedSessionState, SourceBatch,
    SourceCursor, SourceResumeState, StagedAction, StagedMessage, StagedSession,
};
pub use nomem::{BatchCommitStats, commit_chunks_with_nomem_retry, is_sqlite_nomem};
pub use pool::StoragePool;
pub use pool_conn::{
    CustomTokenizer, open_readonly_query_connection, open_readonly_query_connection_with_tokenizer,
};
pub use schema::{
    GlobalMeta, GlobalPolicyVersions, SCHEMA_VERSION, TokenizerKind, bump_repo_shared_version,
    bump_worktree_local_version, ensure_fts_tokenizer, read_global_meta, read_global_versions,
    read_project_version,
};
