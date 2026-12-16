//! Persistent privacy exclusion rules, forgotten-session tombstones, and migration gate (`DRS-208`).

use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use std::path::Path;

use rsvu_core::{RepoId, RsvuError, WorktreeId};

use crate::schema::map_sql_err;

/// Categorized exclusion rule kind persisted across CLI and daemon restarts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExclusionRuleKind {
    /// Absolute path prefix exclusion rule.
    Prefix,
    /// Directory name component exclusion rule (e.g. `.ssh`, `.private`).
    Component,
    /// Shell glob pattern migrated from `deja` `policy.json` `ignore`.
    Glob,
    /// Host/harness exclusion rule (`exclude_harnesses`).
    Harness,
    /// Project directory/name exclusion rule (`exclude_projects`).
    Project,
}

impl ExclusionRuleKind {
    /// Canonical SQLite string tag.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Prefix => "prefix",
            Self::Component => "component",
            Self::Glob => "glob",
            Self::Harness => "harness",
            Self::Project => "project",
        }
    }

    fn parse(raw: &str) -> Result<Self, RsvuError> {
        match raw {
            "prefix" => Ok(Self::Prefix),
            "component" => Ok(Self::Component),
            "glob" => Ok(Self::Glob),
            "harness" => Ok(Self::Harness),
            "project" => Ok(Self::Project),
            other => Err(RsvuError::SelfCheckFailed(format!(
                "invalid privacy_exclusion_rules.rule_kind '{other}'"
            ))),
        }
    }
}

/// One persisted privacy exclusion rule row in `privacy_exclusion_rules`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PersistedExclusionRule {
    /// Stable deterministic rule identifier.
    pub rule_id: String,
    /// Rule kind (`prefix`, `component`, `glob`, `harness`, or `project`).
    pub rule_kind: ExclusionRuleKind,
    /// Rule match pattern or identifier.
    pub pattern: String,
    /// Origin label (`legacy_migration`, `cli_override`, etc.).
    pub origin: String,
    /// Unix creation timestamp in seconds.
    pub created_at: i64,
}

/// One persisted session forget tombstone in `forgotten_sessions`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForgottenSessionRecord {
    /// Normalized harness/host name or `"*"` for host-agnostic tombstones.
    pub host: String,
    /// Target session identifier to suppress from ingestion and recall.
    pub session_id: String,
    /// Optional non-sensitive provenance marker (`tombstones`, `forget_cli`, etc.).
    pub source_hint: String,
    /// Origin tag.
    pub origin: String,
    /// Unix timestamp when forgotten.
    pub forgotten_at: i64,
}

/// Read-only status of legacy privacy policy migration and pre-import hard gate.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct PrivacyMigrationState {
    /// True once `apply_legacy_privacy_migration` has locked initial exclusions & tombstones.
    pub policy_migrated: bool,
    /// Locked `privacy_policy_version` recorded at migration commit.
    pub locked_policy_version: u64,
    /// SHA-256 hex digest covering legacy policy/config/tombstone inputs at migration.
    pub legacy_config_sha256: String,
    /// Total distinct tombstones imported into `forgotten_sessions`.
    pub tombstones_imported: usize,
    /// Total distinct exclusion rules imported into `privacy_exclusion_rules`.
    pub exclusions_imported: usize,
    /// Migration timestamp in Unix seconds.
    pub migrated_at: i64,
}

/// Atomically imports legacy exclusion rules and forgotten tombstones, bumps `privacy_policy_version`,
/// and activates the `privacy_migration_state` hard gate (`policy_migrated = 1`).
///
/// # Examples
///
/// ```
/// use rsvu_storage::{
///     ExclusionRuleKind, ForgottenSessionRecord, MemoryBudget, PersistedExclusionRule,
///     StoragePool, apply_legacy_privacy_migration, read_privacy_migration_state,
/// };
///
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let tmp = tempfile::tempdir()?;
/// let pool = StoragePool::open(&tmp.path().join("priv.db"), MemoryBudget::default())?;
/// let state = apply_legacy_privacy_migration(
///     &pool,
///     &[PersistedExclusionRule {
///         rule_id: "legacy:glob:0".to_owned(),
///         rule_kind: ExclusionRuleKind::Glob,
///         pattern: "*/.claude/jobs/*".to_owned(),
///         origin: "legacy_migration".to_owned(),
///         created_at: 100,
///     }],
///     &[ForgottenSessionRecord {
///         host: "codex".to_owned(),
///         session_id: "sess-secret-1".to_owned(),
///         source_hint: "legacy_tombstone".to_owned(),
///         origin: "legacy_migration".to_owned(),
///         forgotten_at: 100,
///     }],
///     "abc123",
///     100,
/// )?;
/// assert!(state.policy_migrated);
/// assert!(state.locked_policy_version >= 2);
/// assert_eq!(
///     pool.with_reader(read_privacy_migration_state)?.tombstones_imported,
///     1
/// );
/// # Ok(())
/// # }
/// ```
pub fn apply_legacy_privacy_migration(
    pool: &crate::StoragePool,
    rules: &[PersistedExclusionRule],
    tombstones: &[ForgottenSessionRecord],
    legacy_config_sha256: &str,
    now_unix: i64,
) -> Result<PrivacyMigrationState, RsvuError> {
    pool.with_writer(|conn| {
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(map_sql_err)?;
        let (excl_count, tomb_count) = stage_legacy_privacy_rules_in_tx(&tx, rules, tombstones)?;
        let state = finalize_privacy_migration_in_tx(
            &tx,
            legacy_config_sha256,
            excl_count,
            tomb_count,
            now_unix,
        )?;
        tx.commit().map_err(map_sql_err)?;
        Ok(state)
    })
}

/// Inserts persisted exclusion rules and tombstones inside an open write transaction without yet
/// unlocking `privacy_migration_state.policy_migrated`.
pub fn stage_legacy_privacy_rules_in_tx(
    tx: &rusqlite::Transaction<'_>,
    rules: &[PersistedExclusionRule],
    tombstones: &[ForgottenSessionRecord],
) -> Result<(usize, usize), RsvuError> {
    let mut excl_count = 0_usize;
    {
        let mut st = tx
            .prepare(
                "INSERT INTO privacy_exclusion_rules
                     (rule_id, rule_kind, pattern, origin, created_at)
                 VALUES (?1, ?2, ?3, ?4, ?5)
                 ON CONFLICT(rule_id) DO UPDATE SET
                     rule_kind = excluded.rule_kind,
                     pattern = excluded.pattern,
                     origin = excluded.origin,
                     created_at = excluded.created_at",
            )
            .map_err(map_sql_err)?;
        for rule in rules {
            if rule.rule_id.trim().is_empty() || rule.pattern.trim().is_empty() {
                continue;
            }
            st.execute(params![
                rule.rule_id,
                rule.rule_kind.as_str(),
                rule.pattern,
                rule.origin,
                rule.created_at,
            ])
            .map_err(map_sql_err)?;
            excl_count += 1;
        }
    }

    let mut tomb_count = 0_usize;
    for rec in tombstones {
        if rec.host.trim().is_empty() || rec.session_id.trim().is_empty() {
            continue;
        }
        record_forgotten_session_in_tx(tx, rec)?;
        tomb_count += 1;
    }
    Ok((excl_count, tomb_count))
}

/// Bumps `privacy_policy_version` and commits `privacy_migration_state.policy_migrated = 1`
/// inside an already open transaction (after existing-data purge succeeds).
pub fn finalize_privacy_migration_in_tx(
    tx: &rusqlite::Transaction<'_>,
    legacy_config_sha256: &str,
    excl_count: usize,
    tomb_count: usize,
    now_unix: i64,
) -> Result<PrivacyMigrationState, RsvuError> {
    tx.execute(
        "UPDATE global_meta
         SET privacy_policy_version = privacy_policy_version + 1
         WHERE singleton_id = 1",
        [],
    )
    .map_err(map_sql_err)?;
    let raw_ver: i64 = tx
        .query_row(
            "SELECT privacy_policy_version FROM global_meta WHERE singleton_id = 1",
            [],
            |r| r.get(0),
        )
        .map_err(map_sql_err)?;
    let locked_ver = u64::try_from(raw_ver).map_err(|_| {
        RsvuError::SelfCheckFailed(format!("invalid privacy_policy_version {raw_ver}"))
    })?;

    let excl_i64 = i64::try_from(excl_count).unwrap_or(i64::MAX);
    let tomb_i64 = i64::try_from(tomb_count).unwrap_or(i64::MAX);
    tx.execute(
        "INSERT INTO privacy_migration_state
             (singleton_id, policy_migrated, locked_policy_version,
              legacy_config_sha256, tombstones_imported, exclusions_imported, migrated_at)
         VALUES (1, 1, ?1, ?2, ?3, ?4, ?5)
         ON CONFLICT(singleton_id) DO UPDATE SET
             policy_migrated = 1,
             locked_policy_version = excluded.locked_policy_version,
             legacy_config_sha256 = excluded.legacy_config_sha256,
             tombstones_imported = excluded.tombstones_imported,
             exclusions_imported = excluded.exclusions_imported,
             migrated_at = excluded.migrated_at",
        params![raw_ver, legacy_config_sha256, tomb_i64, excl_i64, now_unix],
    )
    .map_err(map_sql_err)?;

    Ok(PrivacyMigrationState {
        policy_migrated: true,
        locked_policy_version: locked_ver,
        legacy_config_sha256: legacy_config_sha256.to_owned(),
        tombstones_imported: tomb_count,
        exclusions_imported: excl_count,
        migrated_at: now_unix,
    })
}

/// Inserts or updates a forgotten-session tombstone inside an active SQLite write transaction.
pub fn record_forgotten_session_in_tx(
    conn: &Connection,
    rec: &ForgottenSessionRecord,
) -> Result<(), RsvuError> {
    conn.execute(
        "INSERT INTO forgotten_sessions (host, session_id, source_hint, origin, forgotten_at)
         VALUES (?1, ?2, ?3, ?4, ?5)
         ON CONFLICT(host, session_id) DO UPDATE SET
             source_hint = excluded.source_hint,
             origin = excluded.origin,
             forgotten_at = excluded.forgotten_at",
        params![
            rec.host,
            rec.session_id,
            rec.source_hint,
            rec.origin,
            rec.forgotten_at
        ],
    )
    .map_err(map_sql_err)?;
    Ok(())
}

/// Persists a non-sensitive workspace root hint for `(repo_id, worktree_id)` so subsequent privacy
/// migrations can enforce directory/project-name exclusions against already-imported records.
pub fn record_scope_path_in_tx(
    conn: &Connection,
    repo_id: &RepoId,
    worktree_id: &WorktreeId,
    scope_path: &Path,
) -> Result<(), RsvuError> {
    let raw = scope_path.to_string_lossy();
    if raw.trim().is_empty() {
        return Ok(());
    }
    conn.execute(
        "INSERT OR IGNORE INTO scope_path_registry (repo_id, worktree_id, scope_path)
         VALUES (?1, ?2, ?3)",
        params![repo_id.as_str(), worktree_id.as_str(), raw.as_ref()],
    )
    .map_err(map_sql_err)?;
    Ok(())
}

/// Loads all persisted privacy exclusion rules in deterministic `rule_id` order.
pub fn load_persisted_exclusion_rules(
    conn: &Connection,
) -> Result<Vec<PersistedExclusionRule>, RsvuError> {
    let mut st = conn
        .prepare(
            "SELECT rule_id, rule_kind, pattern, origin, created_at
             FROM privacy_exclusion_rules
             ORDER BY rule_id ASC",
        )
        .map_err(map_sql_err)?;
    let rows = st
        .query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, i64>(4)?,
            ))
        })
        .map_err(map_sql_err)?;

    let mut out = Vec::new();
    for item in rows {
        let (rule_id, kind_raw, pattern, origin, created_at) = item.map_err(map_sql_err)?;
        out.push(PersistedExclusionRule {
            rule_id,
            rule_kind: ExclusionRuleKind::parse(&kind_raw)?,
            pattern,
            origin,
            created_at,
        });
    }
    Ok(out)
}

/// Loads all persisted forgotten-session tombstones in deterministic `(host, session_id)` order.
pub fn load_forgotten_sessions(
    conn: &Connection,
) -> Result<Vec<ForgottenSessionRecord>, RsvuError> {
    let mut st = conn
        .prepare(
            "SELECT host, session_id, source_hint, origin, forgotten_at
             FROM forgotten_sessions
             ORDER BY host ASC, session_id ASC",
        )
        .map_err(map_sql_err)?;
    let rows = st
        .query_map([], |r| {
            Ok(ForgottenSessionRecord {
                host: r.get(0)?,
                session_id: r.get(1)?,
                source_hint: r.get(2)?,
                origin: r.get(3)?,
                forgotten_at: r.get(4)?,
            })
        })
        .map_err(map_sql_err)?;
    rows.collect::<Result<Vec<_>, _>>().map_err(map_sql_err)
}

/// Reads the singleton privacy migration status (`policy_migrated == false` before migration).
pub fn read_privacy_migration_state(conn: &Connection) -> Result<PrivacyMigrationState, RsvuError> {
    let row_opt = conn
        .query_row(
            "SELECT policy_migrated, locked_policy_version, legacy_config_sha256,
                    tombstones_imported, exclusions_imported, migrated_at
             FROM privacy_migration_state
             WHERE singleton_id = 1",
            [],
            |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, i64>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, i64>(3)?,
                    r.get::<_, i64>(4)?,
                    r.get::<_, i64>(5)?,
                ))
            },
        )
        .optional()
        .map_err(map_sql_err)?;

    let Some((migrated_raw, ver_raw, sha, tomb_raw, excl_raw, migrated_at)) = row_opt else {
        return Ok(PrivacyMigrationState::default());
    };
    Ok(PrivacyMigrationState {
        policy_migrated: migrated_raw == 1,
        locked_policy_version: u64::try_from(ver_raw.max(1)).unwrap_or(1),
        legacy_config_sha256: sha,
        tombstones_imported: usize::try_from(tomb_raw.max(0)).unwrap_or(0),
        exclusions_imported: usize::try_from(excl_raw.max(0)).unwrap_or(0),
        migrated_at,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{MemoryBudget, StoragePool, read_global_versions};

    #[test]
    fn migration_state_persists_rules_tombstones_and_bumps_policy_version()
    -> Result<(), Box<dyn std::error::Error>> {
        let tmp = tempfile::tempdir()?;
        let pool = StoragePool::open(&tmp.path().join("priv_unit.db"), MemoryBudget::default())?;
        assert!(
            !pool
                .with_reader(read_privacy_migration_state)?
                .policy_migrated
        );
        let initial_ver = pool
            .with_reader(read_global_versions)?
            .privacy_policy_version;

        let state = apply_legacy_privacy_migration(
            &pool,
            &[
                PersistedExclusionRule {
                    rule_id: "r1".to_owned(),
                    rule_kind: ExclusionRuleKind::Harness,
                    pattern: "opencode".to_owned(),
                    origin: "legacy_migration".to_owned(),
                    created_at: 42,
                },
                PersistedExclusionRule {
                    rule_id: "r2".to_owned(),
                    rule_kind: ExclusionRuleKind::Project,
                    pattern: "secret-repo".to_owned(),
                    origin: "legacy_migration".to_owned(),
                    created_at: 42,
                },
            ],
            &[ForgottenSessionRecord {
                host: "*".to_owned(),
                session_id: "sess-99".to_owned(),
                source_hint: "tombstones".to_owned(),
                origin: "legacy_migration".to_owned(),
                forgotten_at: 42,
            }],
            "deadbeef",
            42,
        )?;
        assert!(state.policy_migrated);
        assert_eq!(state.locked_policy_version, initial_ver + 1);
        assert_eq!(pool.with_reader(load_persisted_exclusion_rules)?.len(), 2);
        assert_eq!(pool.with_reader(load_forgotten_sessions)?.len(), 1);
        Ok(())
    }
}
