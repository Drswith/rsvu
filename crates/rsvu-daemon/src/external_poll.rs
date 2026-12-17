//! External SQLite WAL stamp tracking, short-tx polling, and coalescer routing (`DRS-215`).

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsString;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Instant, UNIX_EPOCH};

use rsvu_core::SourceId;
use rsvu_experience::IngestExtractMode;
use rsvu_ingest::{
    CURSOR_HOST, HostDiscoveryRoots, HostKind, OPENCODE_HOST, discover_host_sources,
};

use crate::coalescer::{EventCoalescer, normalize_watch_path};
use crate::config::{DaemonMetrics, ExternalSqliteWatchConfig, WatchSourceConfig};
use crate::daemon_scope::derive_sqlite_source_id;
use crate::writer_queue::IngestJob;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SqliteFileStamp {
    pub(crate) db_len: u64,
    pub(crate) db_mtime_ns: u128,
    pub(crate) wal_len: u64,
    pub(crate) wal_mtime_ns: u128,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct JsonlFileStamp {
    pub(crate) len: u64,
    pub(crate) mtime_ns: u128,
}

pub(crate) type CompletedDbStamps = Arc<Mutex<BTreeMap<PathBuf, SqliteFileStamp>>>;
pub(crate) type CompletedJsonlStamps = Arc<Mutex<BTreeMap<PathBuf, JsonlFileStamp>>>;

#[derive(Clone)]
pub(crate) struct ExternalSqliteTracker {
    pub(crate) canonical_db: PathBuf,
    pub(crate) cfg: ExternalSqliteWatchConfig,
    pub(crate) source_id: SourceId,
}

impl ExternalSqliteTracker {
    pub(crate) fn from_config(cfg: ExternalSqliteWatchConfig) -> Option<Self> {
        let meta = fs::symlink_metadata(&cfg.db_path).ok()?;
        if meta.file_type().is_symlink() || !meta.is_file() {
            return None;
        }
        let canonical_db = fs::canonicalize(&cfg.db_path).ok()?;
        let source_id = derive_sqlite_source_id(&cfg.host, &canonical_db).ok()?;
        Some(Self {
            canonical_db,
            cfg,
            source_id,
        })
    }

    pub(crate) fn build_job(&self, extract_mode: IngestExtractMode) -> IngestJob {
        IngestJob {
            path: self.canonical_db.clone(),
            host: self.cfg.host.clone(),
            source_id: self.source_id.as_str().to_owned(),
            default_workdir: self.cfg.default_workdir.clone(),
            path_prefix_remap: self.cfg.path_prefix_remap.clone(),
            watch_root: None,
            sqlite_stamp: stat_sqlite_pair(&self.canonical_db),
            jsonl_stamp: None,
            extract_mode,
            reply: None,
        }
    }
}

pub(crate) fn stat_sqlite_pair(db_path: &Path) -> Option<SqliteFileStamp> {
    let (db_len, db_mtime_ns) = stat_non_symlink_file(db_path)?;
    let (wal_len, wal_mtime_ns) =
        stat_non_symlink_file(&companion_path(db_path, "-wal")).unwrap_or((0, 0));
    Some(SqliteFileStamp {
        db_len,
        db_mtime_ns,
        wal_len,
        wal_mtime_ns,
    })
}

pub(crate) fn stat_jsonl_file(path: &Path) -> Option<JsonlFileStamp> {
    let (len, mtime_ns) = stat_non_symlink_file(path)?;
    Some(JsonlFileStamp { len, mtime_ns })
}

fn stat_non_symlink_file(path: &Path) -> Option<(u64, u128)> {
    let meta = fs::symlink_metadata(path).ok()?;
    if meta.file_type().is_symlink() || !meta.is_file() {
        return None;
    }
    let mtime_ns = meta
        .modified()
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map_or(0, |d| d.as_nanos());
    Some((meta.len(), mtime_ns))
}

fn companion_path(db_path: &Path, suffix: &str) -> PathBuf {
    let mut os = OsString::from(db_path.as_os_str());
    os.push(suffix);
    PathBuf::from(os)
}

pub(crate) fn is_db_stamp_unchanged(
    completed: &CompletedDbStamps,
    canon_db: &Path,
) -> Option<SqliteFileStamp> {
    let cur = stat_sqlite_pair(canon_db)?;
    let guard = completed.lock().ok()?;
    if guard.get(canon_db).is_some_and(|prev| *prev == cur) {
        None
    } else {
        Some(cur)
    }
}

pub(crate) fn poll_changed_external_dbs(
    trackers: &[ExternalSqliteTracker],
    completed: &CompletedDbStamps,
    coalescer: &mut EventCoalescer,
    now: Instant,
) -> usize {
    let mut queued = 0_usize;
    for tr in trackers {
        if is_db_stamp_unchanged(completed, &tr.canonical_db).is_some() {
            coalescer.record(&tr.canonical_db, now);
            queued += 1;
        }
    }
    queued
}

pub(crate) fn record_if_external_sqlite_event(
    path: &Path,
    trackers: &[ExternalSqliteTracker],
    completed: &CompletedDbStamps,
    coalescer: &mut EventCoalescer,
    now: Instant,
    metrics: &DaemonMetrics,
) -> bool {
    let norm = normalize_watch_path(path);
    for tr in trackers {
        let wal = companion_path(&tr.canonical_db, "-wal");
        let shm = companion_path(&tr.canonical_db, "-shm");
        if norm == shm {
            // Read-only WAL inspection updates `-shm` metadata; never self-trigger on `-shm`.
            return true;
        }
        if norm == tr.canonical_db || norm == wal {
            if is_db_stamp_unchanged(completed, &tr.canonical_db).is_some() {
                coalescer.record(&tr.canonical_db, now);
                metrics
                    .events_received
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
            return true;
        }
    }
    false
}

pub(crate) fn discover_additional_sources(
    roots: &HostDiscoveryRoots,
    known_watch_roots: &BTreeSet<PathBuf>,
    known_dbs: &BTreeSet<PathBuf>,
) -> (Vec<WatchSourceConfig>, Vec<ExternalSqliteWatchConfig>) {
    let discovered = discover_host_sources(roots, None);
    let mut new_dirs = Vec::new();
    let mut new_dbs = Vec::new();

    for (host, dirs) in [
        (HostKind::Codex.as_str(), &discovered.codex_dirs),
        (HostKind::ClaudeCode.as_str(), &discovered.claude_dirs),
        (CURSOR_HOST, &discovered.cursor_transcript_dirs),
    ] {
        for dir in dirs {
            if !known_watch_roots.contains(dir) {
                new_dirs.push(WatchSourceConfig {
                    root_dir: dir.clone(),
                    host: host.to_owned(),
                    default_workdir: None,
                    path_prefix_remap: None,
                });
            }
        }
    }
    for (host, dbs) in [
        (CURSOR_HOST, &discovered.cursor_dbs),
        (OPENCODE_HOST, &discovered.opencode_dbs),
    ] {
        for db in dbs {
            if !known_dbs.contains(db) {
                new_dbs.push(ExternalSqliteWatchConfig {
                    db_path: db.clone(),
                    host: host.to_owned(),
                    default_workdir: None,
                    path_prefix_remap: None,
                });
            }
        }
    }
    (new_dirs, new_dbs)
}
