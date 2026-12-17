//! Pure safe SQLite WAL storage engine, connection quotas, and `SQLITE_NOMEM` recovery.
#![forbid(unsafe_code)]

pub mod budget;
pub(crate) mod ddl;
pub mod external_records;
pub mod external_wal;
pub mod external_wal_backup;
pub(crate) mod external_wal_pk;
pub mod external_wal_read;
pub mod external_wal_sync;
pub(crate) mod external_wal_tx;
pub(crate) mod ingest_actions;
pub(crate) mod ingest_reconcile;
pub mod ingest_store;
pub mod ingest_types;
pub mod nomem;
pub mod pool;
pub(crate) mod pool_conn;
pub mod privacy_store;
pub mod schema;

pub use budget::{MemoryBudget, MemoryBudgetProfile, SelfCheckReport};
pub use external_records::{
    DeletedExternalMessage, ExternalRecordsDelta, delete_external_message_on_conn,
    upsert_external_records_on_conn,
};
pub use external_wal::{
    EXTERNAL_DB_CURSOR_VERSION, ExternalDbCursor, ExternalOpenConfig, ExternalRow,
    ExternalRowChange, ExternalSqlErr, ExternalSyncDeferReason, ExternalSyncOutcome,
    ExternalSyncReport, ExternalSyncTelemetry, ExternalTableSpec, SqlKeyValue,
    can_use_apfs_clonefile, classify_external_sql_err, open_external_readonly, validate_sql_ident,
};
pub use external_wal_backup::BackupFallbackPolicy;
pub use external_wal_read::{
    ExternalSchemaProbe, ExternalTableReadQuery, probe_external_schema_short_tx,
    stream_external_rows_short_tx, stream_external_table_pages,
};
pub use external_wal_sync::{
    ExternalKvPrefixQuery, read_external_kv_prefix_rows,
    sync_external_sqlite_rows_with_fingerprint, sync_external_sqlite_source,
};
pub use external_wal_tx::hash_external_row_fields;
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
pub use privacy_store::{
    ExclusionRuleKind, ForgottenSessionRecord, PersistedExclusionRule, PrivacyMigrationState,
    apply_legacy_privacy_migration, finalize_privacy_migration_in_tx, load_forgotten_sessions,
    load_persisted_exclusion_rules, read_privacy_migration_state, record_forgotten_session_in_tx,
    record_scope_path_in_tx, stage_legacy_privacy_rules_in_tx,
};
pub use schema::{
    GlobalMeta, GlobalPolicyVersions, SCHEMA_VERSION, TokenizerKind, bump_repo_shared_version,
    bump_worktree_local_version, ensure_fts_tokenizer, read_global_meta, read_global_versions,
    read_project_version,
};
