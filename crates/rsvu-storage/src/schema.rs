//! WAL database DDL and dual-layer project/global version management.

use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize};

use rsvu_core::{ProjectVersion, RepoId, RsvuError, WorktreeId};

/// Current storage schema version for `rsvu` Stage 1.
pub const SCHEMA_VERSION: u32 = 1;

/// Candidate FTS5 tokenizers evaluated and version-tracked in `global_meta`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum TokenizerKind {
    /// Built-in SQLite `unicode61` tokenizer (`fts_tokenizer_version = 1`).
    Unicode61,
    /// Built-in SQLite `trigram` tokenizer (`fts_tokenizer_version = 2`).
    Trigram,
    /// Custom `rsvu_code_zh` dual-retention CJK + code/path tokenizer (`fts_tokenizer_version = 3`).
    RsvuCodeZhV1,
}

impl TokenizerKind {
    /// Numeric version persisted in `global_meta.fts_tokenizer_version`.
    #[must_use]
    pub const fn version_id(self) -> u32 {
        match self {
            Self::Unicode61 => 1,
            Self::Trigram => 2,
            Self::RsvuCodeZhV1 => 3,
        }
    }

    /// SQLite FTS5 `tokenize='...'` clause value.
    #[must_use]
    pub const fn sql_clause(self) -> &'static str {
        match self {
            Self::Unicode61 => "unicode61",
            Self::Trigram => "trigram",
            Self::RsvuCodeZhV1 => "rsvu_code_zh",
        }
    }
}

/// Cross-project global policy versions checked on every cache hit (`DRS-193` §3.5).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct GlobalPolicyVersions {
    /// Exclusions, forgetting records, and permission rules version.
    pub privacy_policy_version: u64,
    /// Redaction, candidate extraction, and topic merge rules version.
    pub extractor_rule_version: u64,
    /// User-confirmed global cross-project rules version.
    pub global_rule_version: u64,
    /// Active FTS5 tokenizer version recorded in metadata.
    pub fts_tokenizer_version: u32,
}

/// Persisted schema and global policy version metadata from `global_meta`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct GlobalMeta {
    /// Schema version stored in `global_meta.schema_version`.
    pub schema_version: u32,
    /// Cross-project policy versions stored alongside `schema_version`.
    pub policy_versions: GlobalPolicyVersions,
}

use crate::ddl::{CORE_DDL, SEED_GLOBAL_META_SQL};

/// Validates an existing database before any writes, or initializes fresh Stage 1 schema atomically.
pub fn init_schema(conn: &mut Connection) -> Result<(), RsvuError> {
    let existing_objects: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM sqlite_master WHERE lower(name) NOT GLOB 'sqlite_*'",
            [],
            |r| r.get(0),
        )
        .map_err(map_sql_err)?;

    if existing_objects > 0 {
        let has_global_meta: Option<i64> = conn
            .query_row(
                "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'global_meta'",
                [],
                |r| r.get(0),
            )
            .optional()
            .map_err(map_sql_err)?;
        if has_global_meta.is_none() {
            return Err(RsvuError::SelfCheckFailed(
                "existing database is missing required global_meta table".to_owned(),
            ));
        }
        let meta = read_global_meta(conn)?;
        if meta.schema_version != SCHEMA_VERSION {
            return Err(RsvuError::SelfCheckFailed(format!(
                "unsupported schema_version {} in existing database, expected {SCHEMA_VERSION}",
                meta.schema_version
            )));
        }
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(map_sql_err)?;
        tx.execute_batch(CORE_DDL).map_err(map_sql_err)?;
        tx.commit().map_err(map_sql_err)?;
        return Ok(());
    }

    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(map_sql_err)?;
    tx.execute_batch(CORE_DDL).map_err(map_sql_err)?;
    tx.execute_batch(SEED_GLOBAL_META_SQL)
        .map_err(map_sql_err)?;
    tx.commit().map_err(map_sql_err)?;
    Ok(())
}

/// Ensures `fts_messages` uses `kind`, rebuilding atomically if `fts_tokenizer_version` changed.
pub fn ensure_fts_tokenizer(conn: &mut Connection, kind: TokenizerKind) -> Result<(), RsvuError> {
    let current = read_global_versions(conn)?.fts_tokenizer_version;
    if current == kind.version_id() {
        return Ok(());
    }
    let ddl = format!(
        "DROP TABLE IF EXISTS fts_messages;
         CREATE VIRTUAL TABLE fts_messages USING fts5(
             redacted_content,
             content='messages',
             content_rowid='id',
             tokenize='{}'
         );
         INSERT INTO fts_messages(fts_messages) VALUES('rebuild');",
        kind.sql_clause()
    );
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(map_sql_err)?;
    tx.execute_batch(&ddl).map_err(map_sql_err)?;
    tx.execute(
        "UPDATE global_meta SET fts_tokenizer_version = ?1 WHERE singleton_id = 1",
        params![i64::from(kind.version_id())],
    )
    .map_err(map_sql_err)?;
    tx.commit().map_err(map_sql_err)?;
    Ok(())
}

/// Reads and validates schema and global policy versions from `global_meta`.
pub fn read_global_meta(conn: &Connection) -> Result<GlobalMeta, RsvuError> {
    let row_opt: Option<(i64, i64, i64, i64, i64)> = conn
        .query_row(
            "SELECT schema_version, privacy_policy_version, extractor_rule_version,
                    global_rule_version, fts_tokenizer_version
             FROM global_meta WHERE singleton_id = 1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
        )
        .optional()
        .map_err(map_sql_err)?;

    let Some((raw_schema, raw_privacy, raw_extractor, raw_global, raw_tokenizer)) = row_opt else {
        return Err(RsvuError::SelfCheckFailed(
            "global_meta singleton row (singleton_id=1) is missing".to_owned(),
        ));
    };

    Ok(GlobalMeta {
        schema_version: parse_positive_u32(raw_schema, "schema_version")?,
        policy_versions: GlobalPolicyVersions {
            privacy_policy_version: parse_positive_u64(raw_privacy, "privacy_policy_version")?,
            extractor_rule_version: parse_positive_u64(raw_extractor, "extractor_rule_version")?,
            global_rule_version: parse_positive_u64(raw_global, "global_rule_version")?,
            fts_tokenizer_version: parse_positive_u32(raw_tokenizer, "fts_tokenizer_version")?,
        },
    })
}

/// Reads current global policy versions from `global_meta`.
pub fn read_global_versions(conn: &Connection) -> Result<GlobalPolicyVersions, RsvuError> {
    Ok(read_global_meta(conn)?.policy_versions)
}

/// Reads composite `(shared, local)` version for `(repo_id, worktree_id)` without mutating rows.
pub fn read_project_version(
    conn: &Connection,
    repo_id: &RepoId,
    worktree_id: &WorktreeId,
) -> Result<ProjectVersion, RsvuError> {
    let shared_opt: Option<i64> = conn
        .query_row(
            "SELECT shared_version FROM repo_versions WHERE repo_id = ?1",
            params![repo_id.as_str()],
            |r| r.get(0),
        )
        .optional()
        .map_err(map_sql_err)?;

    let local_opt: Option<i64> = conn
        .query_row(
            "SELECT local_version FROM worktree_versions WHERE repo_id = ?1 AND worktree_id = ?2",
            params![repo_id.as_str(), worktree_id.as_str()],
            |r| r.get(0),
        )
        .optional()
        .map_err(map_sql_err)?;

    let shared = match shared_opt {
        Some(v) => u64::try_from(v).map_err(|_| {
            RsvuError::SelfCheckFailed(format!("negative shared_version for repo '{repo_id}': {v}"))
        })?,
        None => 0,
    };
    let local = match local_opt {
        Some(v) => u64::try_from(v).map_err(|_| {
            RsvuError::SelfCheckFailed(format!(
                "negative local_version for ({repo_id}, {worktree_id}): {v}"
            ))
        })?,
        None => 0,
    };

    Ok(ProjectVersion { shared, local })
}

fn parse_positive_u64(raw: i64, column: &str) -> Result<u64, RsvuError> {
    if raw < 1 {
        return Err(RsvuError::SelfCheckFailed(format!(
            "invalid non-positive {column} in global_meta: {raw}"
        )));
    }
    u64::try_from(raw).map_err(|_| {
        RsvuError::SelfCheckFailed(format!("out-of-range {column} in global_meta: {raw}"))
    })
}

fn parse_positive_u32(raw: i64, column: &str) -> Result<u32, RsvuError> {
    if raw < 1 {
        return Err(RsvuError::SelfCheckFailed(format!(
            "invalid non-positive {column} in global_meta: {raw}"
        )));
    }
    u32::try_from(raw).map_err(|_| {
        RsvuError::SelfCheckFailed(format!("out-of-range {column} in global_meta: {raw}"))
    })
}

/// Increments the repository-wide `shared_version` and returns the new value.
pub fn bump_repo_shared_version(conn: &Connection, repo_id: &RepoId) -> Result<u64, RsvuError> {
    let raw: i64 = conn
        .query_row(
            "INSERT INTO repo_versions (repo_id, shared_version) VALUES (?1, 1)
             ON CONFLICT(repo_id) DO UPDATE SET shared_version = shared_version + 1
             RETURNING shared_version",
            params![repo_id.as_str()],
            |r| r.get(0),
        )
        .map_err(map_sql_err)?;
    u64::try_from(raw).map_err(|_| RsvuError::SelfCheckFailed("negative shared_version".to_owned()))
}

/// Increments the worktree-local `local_version` without affecting sibling worktrees or `shared_version`.
pub fn bump_worktree_local_version(
    conn: &Connection,
    repo_id: &RepoId,
    worktree_id: &WorktreeId,
) -> Result<u64, RsvuError> {
    let raw: i64 = conn
        .query_row(
            "INSERT INTO worktree_versions (repo_id, worktree_id, local_version) VALUES (?1, ?2, 1)
             ON CONFLICT(repo_id, worktree_id) DO UPDATE SET local_version = local_version + 1
             RETURNING local_version",
            params![repo_id.as_str(), worktree_id.as_str()],
            |r| r.get(0),
        )
        .map_err(map_sql_err)?;
    u64::try_from(raw).map_err(|_| RsvuError::SelfCheckFailed("negative local_version".to_owned()))
}

pub(crate) fn map_sql_err(err: rusqlite::Error) -> RsvuError {
    if crate::nomem::is_sqlite_nomem(&err) {
        return RsvuError::SqliteNoMem {
            committed_items: 0,
            remaining_items: 0,
            retries: 0,
        };
    }
    if let rusqlite::Error::SqliteFailure(ffi_err, _) = &err
        && (ffi_err.code == rusqlite::ErrorCode::DatabaseBusy
            || ffi_err.code == rusqlite::ErrorCode::DatabaseLocked)
    {
        return RsvuError::SqliteBusy;
    }
    RsvuError::Storage {
        category: "sqlite",
        detail: err.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{MemoryBudget, StoragePool};

    #[test]
    fn repo_and_worktree_versions_isolate_local_and_share_repo_rules()
    -> Result<(), Box<dyn std::error::Error>> {
        let tmp = tempfile::tempdir()?;
        let pool = StoragePool::open(&tmp.path().join("vers.db"), MemoryBudget::default())?;
        let repo = RepoId::parse("repo-alpha")?;
        let wt_a = WorktreeId::parse("wt-main")?;
        let wt_b = WorktreeId::parse("wt-feat")?;

        pool.with_writer(|w| {
            init_schema(w)?;
            assert_eq!(
                read_project_version(w, &repo, &wt_a)?,
                ProjectVersion::initial()
            );
            assert_eq!(bump_worktree_local_version(w, &repo, &wt_a)?, 1);
            assert_eq!(
                read_project_version(w, &repo, &wt_a)?,
                ProjectVersion {
                    shared: 0,
                    local: 1
                }
            );
            assert_eq!(
                read_project_version(w, &repo, &wt_b)?,
                ProjectVersion::initial()
            );

            assert_eq!(bump_repo_shared_version(w, &repo)?, 1);
            assert_eq!(
                read_project_version(w, &repo, &wt_a)?,
                ProjectVersion {
                    shared: 1,
                    local: 1
                }
            );
            assert_eq!(
                read_project_version(w, &repo, &wt_b)?,
                ProjectVersion {
                    shared: 1,
                    local: 0
                }
            );
            Ok(())
        })?;
        Ok(())
    }

    #[test]
    fn incompatible_schema_or_corrupt_policy_versions_fail_closed()
    -> Result<(), Box<dyn std::error::Error>> {
        let tmp = tempfile::tempdir()?;
        let db_path = tmp.path().join("bad-meta.db");
        let pool = StoragePool::open(&db_path, MemoryBudget::default())?;
        pool.with_writer(|w| {
            w.execute("UPDATE global_meta SET privacy_policy_version = 0 WHERE singleton_id = 1", [])
                .map_err(map_sql_err)?;
            assert!(matches!(
                read_global_meta(w),
                Err(RsvuError::SelfCheckFailed(_))
            ));
            w.execute(
                "UPDATE global_meta SET privacy_policy_version = 1, schema_version = 99 WHERE singleton_id = 1",
                [],
            )
            .map_err(map_sql_err)?;
            Ok(())
        })?;
        drop(pool);

        let reopened = StoragePool::open(&db_path, MemoryBudget::default());
        assert!(matches!(reopened, Err(RsvuError::SelfCheckFailed(_))));

        // Deleting singleton_id=1 from an existing DB must fail closed without reseeding it.
        let raw_conn = Connection::open(&db_path)?;
        raw_conn.execute("DELETE FROM global_meta WHERE singleton_id = 1", [])?;
        drop(raw_conn);
        let missing_row = StoragePool::open(&db_path, MemoryBudget::default());
        assert!(matches!(missing_row, Err(RsvuError::SelfCheckFailed(_))));
        let verify_no_reseed = Connection::open(&db_path)?;
        let meta_count: i64 =
            verify_no_reseed.query_row("SELECT COUNT(*) FROM global_meta", [], |r| r.get(0))?;
        assert_eq!(meta_count, 0);

        // Foreign / incompatible existing SQLite DB must fail closed with zero table/journal mutation.
        let foreign_path = tmp.path().join("foreign.db");
        let foreign = Connection::open(&foreign_path)?;
        foreign.execute_batch(
            "CREATE TABLE SQLiteCache (id INTEGER); INSERT INTO SQLiteCache VALUES (42);",
        )?;
        drop(foreign);

        let foreign_open = StoragePool::open(&foreign_path, MemoryBudget::default());
        assert!(matches!(foreign_open, Err(RsvuError::SelfCheckFailed(_))));
        let verify_foreign = Connection::open(&foreign_path)?;
        let table_count: i64 = verify_foreign.query_row(
            "SELECT COUNT(*) FROM sqlite_master WHERE lower(name) NOT GLOB 'sqlite_*'",
            [],
            |r| r.get(0),
        )?;
        let jm: String = verify_foreign.query_row("PRAGMA journal_mode;", [], |r| r.get(0))?;
        assert_eq!(table_count, 1);
        assert_ne!(jm.to_ascii_lowercase(), "wal");
        Ok(())
    }
}
