//! Content-free index statistics and privacy/storage footprint reporting (`rsvu stats`, `DRS-213`).

use std::collections::BTreeMap;
use std::path::Path;

use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};

use rsvu_core::{RepoId, ResolvedScope, RsvuError, WorktreeId};
use rsvu_storage::read_privacy_migration_state;
use rsvu_storage::schema::read_global_versions;

use crate::stats_format::trailing_12_months;

/// Per-host session, message, and coding action counts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HostIndexStats {
    /// Host identifier (`"codex"`, `"cursor"`, `"claude-code"`, `"opencode"`, `"rsvu-note"`, ...).
    pub host: String,
    /// Number of indexed sessions for this host.
    pub sessions: u64,
    /// Number of indexed messages for this host.
    pub messages: u64,
    /// Number of indexed actions for this host.
    pub actions: u64,
}

/// One calendar month (`YYYY-MM`) of session and message activity.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MonthlyActivityPoint {
    /// Year-month key (`YYYY-MM`, UTC).
    pub month: String,
    /// Distinct sessions updated in this month.
    pub sessions: u64,
    /// Messages indexed in this month.
    pub messages: u64,
}

/// Sanitized privacy policy, exclusion, and forgotten-session status summary.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PrivacyStatusSummary {
    /// Current `global_meta.privacy_policy_version`.
    pub privacy_policy_version: u64,
    /// Whether legacy policy migration has completed.
    pub policy_migrated: bool,
    /// Active exclusion rule count (`privacy_exclusion_rules`).
    pub exclusion_rules_count: u64,
    /// Active forgotten session tombstone count (`forgotten_sessions`).
    pub forgotten_sessions_count: u64,
    /// Historical tombstones imported during migration.
    pub tombstones_imported: u64,
    /// Historical exclusion rules imported during migration.
    pub exclusions_imported: u64,
}

/// SQLite database, WAL, and SHM file footprint in bytes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DbStorageFootprint {
    /// Primary database size in bytes.
    pub db_bytes: u64,
    /// Accompanying `-wal` file size in bytes (`0` if absent).
    pub wal_bytes: u64,
    /// Accompanying `-shm` file size in bytes (`0` if absent).
    pub shm_bytes: u64,
}

/// Aggregate index report returned by [`collect_index_stats_with_conn`] (`rsvu stats`).
///
/// Strictly contains aggregate counts, file sizes, and privacy statuses — zero message bodies,
/// session IDs, paths, or credential strings are ever queried or emitted.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexStatsReport {
    /// Optional repository ID when filtered to `--project`.
    pub repo_id: Option<RepoId>,
    /// Optional worktree ID when filtered to `--project`.
    pub worktree_id: Option<WorktreeId>,
    /// Total indexed sessions in scope.
    pub total_sessions: u64,
    /// Total indexed messages in scope.
    pub total_messages: u64,
    /// Total indexed coding actions in scope.
    pub total_actions: u64,
    /// Total active decisions in scope (including global when project-filtered).
    pub total_decisions_active: u64,
    /// Active user-confirmed decisions.
    pub confirmed_decisions_active: u64,
    /// Active algorithm-inferred decisions.
    pub inferred_decisions_active: u64,
    /// Active global-tier rules (`scope_kind = 'global'`).
    pub global_decisions_active: u64,
    /// Per-host breakdown sorted by host name.
    pub by_host: Vec<HostIndexStats>,
    /// Trailing 12 UTC months of activity in chronological ascending order.
    pub last_12_months: Vec<MonthlyActivityPoint>,
    /// SQLite DB + WAL + SHM sizes in bytes.
    pub storage: DbStorageFootprint,
    /// Privacy policy and tombstone summary.
    pub privacy: PrivacyStatusSummary,
}

/// Collects aggregate index statistics without reading any raw transcript bodies or secrets (`DRS-213`).
///
/// # Examples
/// ```
/// use rsvu_experience::collect_index_stats_with_conn;
/// use rsvu_ingest::fts5_code_zh_callback;
/// use rsvu_storage::{CustomTokenizer, MemoryBudget, StoragePool, TokenizerKind};
///
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let tmp = tempfile::tempdir()?;
/// let db_path = tmp.path().join("stats.db");
/// let _pool = StoragePool::open_with_tokenizer(
///     &db_path, MemoryBudget::default(), TokenizerKind::RsvuCodeZhV1,
///     Some(CustomTokenizer { name: "rsvu_code_zh", callback: fts5_code_zh_callback }),
/// )?;
/// let ro = rsvu_storage::open_readonly_query_connection(&db_path, 4096, 500)?;
/// let report = collect_index_stats_with_conn(&ro, &db_path, None, 1_767_225_600)?;
/// assert_eq!(report.total_sessions, 0);
/// assert_eq!(report.last_12_months.len(), 12);
/// # Ok(())
/// # }
/// ```
pub fn collect_index_stats_with_conn(
    conn: &Connection,
    db_path: &Path,
    project_scope: Option<&ResolvedScope>,
    now_unix: i64,
) -> Result<IndexStatsReport, RsvuError> {
    let mut host_map: BTreeMap<String, HostIndexStats> = BTreeMap::new();
    collect_host_counts(conn, project_scope, &mut host_map)?;

    let (mut total_sessions, mut total_messages, mut total_actions) = (0_u64, 0_u64, 0_u64);
    for h in host_map.values() {
        total_sessions = total_sessions.saturating_add(h.sessions);
        total_messages = total_messages.saturating_add(h.messages);
        total_actions = total_actions.saturating_add(h.actions);
    }

    let (confirmed_decisions_active, inferred_decisions_active, global_decisions_active) =
        collect_decision_counts(conn, project_scope)?;
    let total_decisions_active =
        confirmed_decisions_active.saturating_add(inferred_decisions_active);

    let last_12_months = collect_monthly_activity(conn, project_scope, now_unix)?;
    let storage = read_storage_footprint(db_path);
    let privacy = collect_privacy_status(conn)?;

    Ok(IndexStatsReport {
        repo_id: project_scope.map(|s| s.repo_id.clone()),
        worktree_id: project_scope.map(|s| s.worktree_id.clone()),
        total_sessions,
        total_messages,
        total_actions,
        total_decisions_active,
        confirmed_decisions_active,
        inferred_decisions_active,
        global_decisions_active,
        by_host: host_map.into_values().collect(),
        last_12_months,
        storage,
        privacy,
    })
}

fn collect_host_counts(
    conn: &Connection,
    project_scope: Option<&ResolvedScope>,
    host_map: &mut BTreeMap<String, HostIndexStats>,
) -> Result<(), RsvuError> {
    let tables = [("sessions", 0_u8), ("messages", 1_u8), ("actions", 2_u8)];
    for (table, slot) in tables {
        let sql = if project_scope.is_some() {
            format!(
                "SELECT host, COUNT(*) FROM {table} WHERE repo_id = ?1 AND worktree_id = ?2 GROUP BY host"
            )
        } else {
            format!("SELECT host, COUNT(*) FROM {table} GROUP BY host")
        };
        let mut st = conn.prepare(&sql).map_err(map_stats_err)?;
        let mapper = |r: &rusqlite::Row<'_>| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?));
        let rows = if let Some(scope) = project_scope {
            st.query_map(
                params![scope.repo_id.as_str(), scope.worktree_id.as_str()],
                mapper,
            )
        } else {
            st.query_map([], mapper)
        }
        .map_err(map_stats_err)?;
        for item in rows {
            let (host, cnt_raw) = item.map_err(map_stats_err)?;
            let cnt = u64::try_from(cnt_raw.max(0)).unwrap_or(0);
            let entry = host_map
                .entry(host.clone())
                .or_insert_with(|| HostIndexStats {
                    host,
                    sessions: 0,
                    messages: 0,
                    actions: 0,
                });
            match slot {
                0 => entry.sessions = cnt,
                1 => entry.messages = cnt,
                _ => entry.actions = cnt,
            }
        }
    }
    Ok(())
}

fn collect_decision_counts(
    conn: &Connection,
    project_scope: Option<&ResolvedScope>,
) -> Result<(u64, u64, u64), RsvuError> {
    let sql = if project_scope.is_some() {
        "SELECT scope_kind, confirmation_state, COUNT(*)
         FROM decisions
         WHERE status = 'active'
           AND (scope_kind = 'global'
             OR (scope_kind = 'repo' AND repo_id = ?1)
             OR (scope_kind = 'worktree' AND repo_id = ?1 AND worktree_id = ?2))
         GROUP BY scope_kind, confirmation_state"
    } else {
        "SELECT scope_kind, confirmation_state, COUNT(*)
         FROM decisions
         WHERE status = 'active'
         GROUP BY scope_kind, confirmation_state"
    };
    let mut st = conn.prepare(sql).map_err(map_stats_err)?;
    let mapper = |r: &rusqlite::Row<'_>| {
        Ok((
            r.get::<_, String>(0)?,
            r.get::<_, String>(1)?,
            r.get::<_, i64>(2)?,
        ))
    };
    let rows = if let Some(scope) = project_scope {
        st.query_map(
            params![scope.repo_id.as_str(), scope.worktree_id.as_str()],
            mapper,
        )
    } else {
        st.query_map([], mapper)
    }
    .map_err(map_stats_err)?;

    let (mut confirmed, mut inferred, mut global_cnt) = (0_u64, 0_u64, 0_u64);
    for item in rows {
        let (sk, conf, cnt_raw) = item.map_err(map_stats_err)?;
        let cnt = u64::try_from(cnt_raw.max(0)).unwrap_or(0);
        if conf == "confirmed" {
            confirmed = confirmed.saturating_add(cnt);
        } else {
            inferred = inferred.saturating_add(cnt);
        }
        if sk == "global" {
            global_cnt = global_cnt.saturating_add(cnt);
        }
    }
    Ok((confirmed, inferred, global_cnt))
}

fn collect_monthly_activity(
    conn: &Connection,
    project_scope: Option<&ResolvedScope>,
    now_unix: i64,
) -> Result<Vec<MonthlyActivityPoint>, RsvuError> {
    let months = trailing_12_months(now_unix);
    let Some(first_month) = months.first() else {
        return Ok(Vec::new());
    };
    let mut buckets: BTreeMap<String, (u64, u64)> =
        months.iter().map(|m| (m.clone(), (0, 0))).collect();

    let msg_sql = if project_scope.is_some() {
        "SELECT strftime('%Y-%m', created_at, 'unixepoch') AS ym, COUNT(*)
         FROM messages
         WHERE repo_id = ?1 AND worktree_id = ?2 AND created_at > 0
           AND strftime('%Y-%m', created_at, 'unixepoch') >= ?3
         GROUP BY ym"
    } else {
        "SELECT strftime('%Y-%m', created_at, 'unixepoch') AS ym, COUNT(*)
         FROM messages
         WHERE created_at > 0 AND strftime('%Y-%m', created_at, 'unixepoch') >= ?1
         GROUP BY ym"
    };
    {
        let mut st = conn.prepare(msg_sql).map_err(map_stats_err)?;
        let mapper = |r: &rusqlite::Row<'_>| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?));
        let rows = if let Some(scope) = project_scope {
            st.query_map(
                params![
                    scope.repo_id.as_str(),
                    scope.worktree_id.as_str(),
                    first_month
                ],
                mapper,
            )
        } else {
            st.query_map(params![first_month], mapper)
        }
        .map_err(map_stats_err)?;
        for item in rows {
            let (ym, cnt_raw) = item.map_err(map_stats_err)?;
            if let Some(slot) = buckets.get_mut(&ym) {
                slot.1 = u64::try_from(cnt_raw.max(0)).unwrap_or(0);
            }
        }
    }

    let sess_sql = if project_scope.is_some() {
        "SELECT strftime('%Y-%m', updated_at, 'unixepoch') AS ym, COUNT(*)
         FROM sessions
         WHERE repo_id = ?1 AND worktree_id = ?2 AND updated_at > 0
           AND strftime('%Y-%m', updated_at, 'unixepoch') >= ?3
         GROUP BY ym"
    } else {
        "SELECT strftime('%Y-%m', updated_at, 'unixepoch') AS ym, COUNT(*)
         FROM sessions
         WHERE updated_at > 0 AND strftime('%Y-%m', updated_at, 'unixepoch') >= ?1
         GROUP BY ym"
    };
    {
        let mut st = conn.prepare(sess_sql).map_err(map_stats_err)?;
        let mapper = |r: &rusqlite::Row<'_>| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?));
        let rows = if let Some(scope) = project_scope {
            st.query_map(
                params![
                    scope.repo_id.as_str(),
                    scope.worktree_id.as_str(),
                    first_month
                ],
                mapper,
            )
        } else {
            st.query_map(params![first_month], mapper)
        }
        .map_err(map_stats_err)?;
        for item in rows {
            let (ym, cnt_raw) = item.map_err(map_stats_err)?;
            if let Some(slot) = buckets.get_mut(&ym) {
                slot.0 = u64::try_from(cnt_raw.max(0)).unwrap_or(0);
            }
        }
    }

    Ok(months
        .into_iter()
        .map(|month| {
            let (sessions, messages) = buckets.get(&month).copied().unwrap_or((0, 0));
            MonthlyActivityPoint {
                month,
                sessions,
                messages,
            }
        })
        .collect())
}

fn read_storage_footprint(db_path: &Path) -> DbStorageFootprint {
    let file_size = |p: &Path| std::fs::metadata(p).map_or(0, |m| m.len());
    let mut wal_os = db_path.as_os_str().to_os_string();
    wal_os.push("-wal");
    let mut shm_os = db_path.as_os_str().to_os_string();
    shm_os.push("-shm");
    DbStorageFootprint {
        db_bytes: file_size(db_path),
        wal_bytes: file_size(Path::new(&wal_os)),
        shm_bytes: file_size(Path::new(&shm_os)),
    }
}

fn collect_privacy_status(conn: &Connection) -> Result<PrivacyStatusSummary, RsvuError> {
    let global_ver = read_global_versions(conn)?;
    let migration = read_privacy_migration_state(conn)?;
    let exclusion_rules_count: i64 = conn
        .query_row("SELECT COUNT(*) FROM privacy_exclusion_rules", [], |r| {
            r.get(0)
        })
        .optional()
        .map_err(map_stats_err)?
        .unwrap_or(0);
    let forgotten_sessions_count: i64 = conn
        .query_row("SELECT COUNT(*) FROM forgotten_sessions", [], |r| r.get(0))
        .optional()
        .map_err(map_stats_err)?
        .unwrap_or(0);
    Ok(PrivacyStatusSummary {
        privacy_policy_version: global_ver.privacy_policy_version,
        policy_migrated: migration.policy_migrated,
        exclusion_rules_count: u64::try_from(exclusion_rules_count.max(0)).unwrap_or(0),
        forgotten_sessions_count: u64::try_from(forgotten_sessions_count.max(0)).unwrap_or(0),
        tombstones_imported: u64::try_from(migration.tombstones_imported).unwrap_or(0),
        exclusions_imported: u64::try_from(migration.exclusions_imported).unwrap_or(0),
    })
}

fn map_stats_err(err: rusqlite::Error) -> RsvuError {
    RsvuError::Storage {
        category: "stats_collect",
        detail: err.to_string(),
    }
}
