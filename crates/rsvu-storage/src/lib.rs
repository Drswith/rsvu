//! Pure safe SQLite WAL storage engine, connection quotas, and `SQLITE_NOMEM` recovery.
#![forbid(unsafe_code)]

pub mod budget;
pub(crate) mod ddl;
pub mod nomem;
pub mod pool;
pub mod schema;

pub use budget::{MemoryBudget, SelfCheckReport};
pub use nomem::{BatchCommitStats, commit_chunks_with_nomem_retry, is_sqlite_nomem};
pub use pool::StoragePool;
pub use schema::{
    GlobalMeta, GlobalPolicyVersions, SCHEMA_VERSION, bump_repo_shared_version,
    bump_worktree_local_version, read_global_meta, read_global_versions, read_project_version,
};
