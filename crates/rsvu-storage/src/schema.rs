//! WAL database DDL and dual-layer project/global version management.

use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};

use rsvu_core::{ProjectVersion, RepoId, RsvuError, WorktreeId};

/// Current storage schema version for `rsvu` Stage 1.
pub const SCHEMA_VERSION: u32 = 1;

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

const CORE_DDL: &str = "
CREATE TABLE IF NOT EXISTS global_meta (
    singleton_id            INTEGER PRIMARY KEY CHECK (singleton_id = 1),
    schema_version          INTEGER NOT NULL,
    privacy_policy_version  INTEGER NOT NULL DEFAULT 1,
    extractor_rule_version  INTEGER NOT NULL DEFAULT 1,
    global_rule_version     INTEGER NOT NULL DEFAULT 1,
    fts_tokenizer_version   INTEGER NOT NULL DEFAULT 1
);

INSERT OR IGNORE INTO global_meta (
    singleton_id, schema_version, privacy_policy_version,
    extractor_rule_version, global_rule_version, fts_tokenizer_version
) VALUES (1, 1, 1, 1, 1, 1);

CREATE TABLE IF NOT EXISTS source_progress (
    host            TEXT NOT NULL,
    source_id       TEXT NOT NULL,
    file_identity   TEXT NOT NULL,
    byte_offset     INTEGER NOT NULL DEFAULT 0 CHECK (byte_offset >= 0),
    db_cursor       TEXT,
    fingerprint     TEXT NOT NULL,
    parser_version  INTEGER NOT NULL,
    updated_at      INTEGER NOT NULL,
    PRIMARY KEY (host, source_id)
);

CREATE TABLE IF NOT EXISTS repo_versions (
    repo_id         TEXT PRIMARY KEY,
    shared_version  INTEGER NOT NULL DEFAULT 0 CHECK (shared_version >= 0)
);

CREATE TABLE IF NOT EXISTS worktree_versions (
    repo_id         TEXT NOT NULL,
    worktree_id     TEXT NOT NULL,
    local_version   INTEGER NOT NULL DEFAULT 0 CHECK (local_version >= 0),
    PRIMARY KEY (repo_id, worktree_id)
);

CREATE VIEW IF NOT EXISTS project_versions AS
SELECT
    w.repo_id AS repo_id,
    w.worktree_id AS worktree_id,
    COALESCE(r.shared_version, 0) AS shared_version,
    w.local_version AS local_version
FROM worktree_versions AS w
LEFT JOIN repo_versions AS r ON r.repo_id = w.repo_id;

CREATE TABLE IF NOT EXISTS sessions (
    host                TEXT NOT NULL,
    source_id           TEXT NOT NULL,
    session_id          TEXT NOT NULL,
    repo_id             TEXT NOT NULL,
    worktree_id         TEXT NOT NULL,
    subpath             TEXT,
    started_at          INTEGER NOT NULL,
    updated_at          INTEGER NOT NULL,
    pending_recompute   INTEGER NOT NULL DEFAULT 0 CHECK (pending_recompute IN (0, 1)),
    PRIMARY KEY (host, source_id, session_id)
);
CREATE INDEX IF NOT EXISTS idx_sessions_scope ON sessions (repo_id, worktree_id);

CREATE TABLE IF NOT EXISTS messages (
    id                  INTEGER PRIMARY KEY,
    host                TEXT NOT NULL,
    source_id           TEXT NOT NULL,
    session_id          TEXT NOT NULL,
    message_id          TEXT NOT NULL,
    repo_id             TEXT NOT NULL,
    worktree_id         TEXT NOT NULL,
    turn_seq            INTEGER NOT NULL CHECK (turn_seq >= 0),
    role                TEXT NOT NULL,
    created_at          INTEGER NOT NULL,
    byte_offset         INTEGER NOT NULL CHECK (byte_offset >= 0),
    byte_len            INTEGER NOT NULL CHECK (byte_len >= 0),
    content_hash        TEXT NOT NULL,
    redacted_content    TEXT NOT NULL,
    summary             TEXT NOT NULL,
    UNIQUE (host, source_id, session_id, message_id)
);
CREATE INDEX IF NOT EXISTS idx_messages_session_turn
    ON messages (host, source_id, session_id, turn_seq);
CREATE INDEX IF NOT EXISTS idx_messages_scope
    ON messages (repo_id, worktree_id, created_at DESC);

CREATE VIRTUAL TABLE IF NOT EXISTS fts_messages USING fts5(
    redacted_content,
    content='messages',
    content_rowid='id',
    tokenize='unicode61'
);

CREATE TABLE IF NOT EXISTS actions (
    id                  INTEGER PRIMARY KEY,
    host                TEXT NOT NULL,
    source_id           TEXT NOT NULL,
    session_id          TEXT NOT NULL,
    action_id           TEXT NOT NULL,
    repo_id             TEXT NOT NULL,
    worktree_id         TEXT NOT NULL,
    turn_seq            INTEGER NOT NULL CHECK (turn_seq >= 0),
    action_kind         TEXT NOT NULL,
    rel_path            TEXT,
    command_name        TEXT,
    exit_code           INTEGER,
    reverted            INTEGER NOT NULL DEFAULT 0 CHECK (reverted IN (0, 1)),
    evidence_offset     INTEGER NOT NULL CHECK (evidence_offset >= 0),
    created_at          INTEGER NOT NULL,
    UNIQUE (host, source_id, session_id, action_id)
);
CREATE INDEX IF NOT EXISTS idx_actions_scope_file ON actions (repo_id, worktree_id, rel_path);

CREATE TABLE IF NOT EXISTS experience_candidates (
    id                  INTEGER PRIMARY KEY,
    repo_id             TEXT NOT NULL,
    worktree_id         TEXT NOT NULL,
    host                TEXT NOT NULL,
    source_id           TEXT NOT NULL,
    session_id          TEXT NOT NULL,
    turn_seq            INTEGER NOT NULL CHECK (turn_seq >= 0),
    end_turn_seq        INTEGER NOT NULL CHECK (end_turn_seq >= turn_seq),
    evidence_offset     INTEGER NOT NULL CHECK (evidence_offset >= 0),
    rule_version        INTEGER NOT NULL CHECK (rule_version >= 1),
    candidate_kind      TEXT NOT NULL,
    status              TEXT NOT NULL,
    confidence          INTEGER NOT NULL CHECK (confidence BETWEEN 0 AND 100),
    topic_key           TEXT,
    claim_text          TEXT NOT NULL,
    created_at          INTEGER NOT NULL,
    UNIQUE (repo_id, worktree_id, host, source_id, session_id, evidence_offset, rule_version)
);
CREATE INDEX IF NOT EXISTS idx_candidates_scope_topic
    ON experience_candidates (repo_id, worktree_id, status, topic_key);
CREATE INDEX IF NOT EXISTS idx_candidates_session_turn
    ON experience_candidates (host, source_id, session_id, turn_seq);

CREATE TABLE IF NOT EXISTS decisions (
    decision_id         TEXT PRIMARY KEY,
    scope_kind          TEXT NOT NULL CHECK (scope_kind IN ('repo', 'worktree', 'global')),
    repo_id             TEXT NOT NULL,
    worktree_id         TEXT,
    topic_key           TEXT,
    confirmation_state  TEXT NOT NULL CHECK (confirmation_state IN ('inferred', 'confirmed')),
    status              TEXT NOT NULL CHECK (status IN ('active', 'superseded', 'revoked')),
    superseded_by       TEXT,
    valid_from          INTEGER NOT NULL,
    valid_until         INTEGER,
    rule_version        INTEGER NOT NULL CHECK (rule_version >= 1),
    summary_text        TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_decisions_repo_status
    ON decisions (repo_id, scope_kind, status, topic_key);

CREATE TABLE IF NOT EXISTS decision_evidence (
    decision_id         TEXT NOT NULL,
    host                TEXT NOT NULL,
    source_id           TEXT NOT NULL,
    session_id          TEXT NOT NULL,
    message_id          TEXT NOT NULL,
    evidence_offset     INTEGER NOT NULL CHECK (evidence_offset >= 0),
    created_at          INTEGER NOT NULL,
    PRIMARY KEY (decision_id, host, source_id, session_id, message_id, evidence_offset),
    FOREIGN KEY (decision_id) REFERENCES decisions(decision_id) ON DELETE CASCADE
);
";

/// Initializes all Stage 1 tables, views, and indexes idempotently on the writer connection.
pub fn init_schema(conn: &Connection) -> Result<(), RsvuError> {
    conn.execute_batch(CORE_DDL).map_err(map_sql_err)
}

/// Reads and validates schema and global policy versions from `global_meta`.
pub fn read_global_meta(conn: &Connection) -> Result<GlobalMeta, RsvuError> {
    let (raw_schema, raw_privacy, raw_extractor, raw_global, raw_tokenizer): (
        i64,
        i64,
        i64,
        i64,
        i64,
    ) = conn
        .query_row(
            "SELECT schema_version, privacy_policy_version, extractor_rule_version,
                    global_rule_version, fts_tokenizer_version
             FROM global_meta WHERE singleton_id = 1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
        )
        .map_err(map_sql_err)?;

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
        Ok(())
    }
}
