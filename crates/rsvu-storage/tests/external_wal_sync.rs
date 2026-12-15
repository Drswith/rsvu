//! Integration & fault-injection suite for non-invasive external WAL batch sync (`DRS-204`).
#![forbid(unsafe_code)]

use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::Duration;

use rsvu_core::{RsvuError, SourceId};
use rsvu_sqlite_ffi::current_heap_limits;
use rsvu_storage::{
    BackupFallbackPolicy, ExternalOpenConfig, ExternalRowChange, ExternalSyncDeferReason,
    ExternalSyncOutcome, ExternalTableSpec, MemoryBudget, StoragePool, can_use_apfs_clonefile,
    load_source_cursor, open_external_readonly, sync_external_sqlite_source, validate_sql_ident,
};
use rusqlite::{Connection, TransactionBehavior, params};

fn init_local_sink(pool: &StoragePool) -> Result<(), RsvuError> {
    pool.with_writer(|w| {
        w.execute_batch(
            "CREATE TABLE IF NOT EXISTS synced_rows (
                pk TEXT PRIMARY KEY,
                seq INTEGER NOT NULL,
                payload TEXT NOT NULL,
                sha TEXT NOT NULL
            );",
        )
        .map_err(|e| RsvuError::Storage {
            category: "local_sink_ddl",
            detail: e.to_string(),
        })
    })
}

fn apply_changes_strict(conn: &Connection, changes: &[ExternalRowChange]) -> Result<(), RsvuError> {
    for ch in changes {
        match ch {
            ExternalRowChange::Upsert(r) => {
                // Deliberately avoid `INSERT OR IGNORE` so duplicate deliveries fail loudly.
                conn.execute(
                    "INSERT INTO synced_rows (pk, seq, payload, sha) VALUES (?1, ?2, ?3, ?4)",
                    params![
                        r.pk.display_key(),
                        match r.change_seq {
                            rsvu_storage::SqlKeyValue::Integer(v) => v,
                            _ => 0,
                        },
                        r.fields[0].as_deref().unwrap_or_default(),
                        r.content_sha256,
                    ],
                )
                .map_err(|e| RsvuError::Storage {
                    category: "strict_insert_dup",
                    detail: e.to_string(),
                })?;
            }
            ExternalRowChange::Update(r) => {
                conn.execute(
                    "UPDATE synced_rows SET payload = ?2, sha = ?3 WHERE pk = ?1",
                    params![
                        r.pk.display_key(),
                        r.fields[0].as_deref().unwrap_or_default(),
                        r.content_sha256,
                    ],
                )
                .map_err(|e| RsvuError::Storage {
                    category: "strict_update",
                    detail: e.to_string(),
                })?;
            }
            ExternalRowChange::Delete(pk) => {
                conn.execute(
                    "DELETE FROM synced_rows WHERE pk = ?1",
                    params![pk.display_key()],
                )
                .map_err(|e| RsvuError::Storage {
                    category: "strict_delete",
                    detail: e.to_string(),
                })?;
            }
        }
    }
    Ok(())
}

fn setup_external_table(path: &Path, journal_mode: &str) -> Result<Connection, rusqlite::Error> {
    let conn = Connection::open(path)?;
    conn.execute_batch(&format!(
        "PRAGMA journal_mode = {journal_mode};
         PRAGMA synchronous = NORMAL;
         CREATE TABLE IF NOT EXISTS events (
             id INTEGER PRIMARY KEY,
             change_seq INTEGER NOT NULL,
             body TEXT NOT NULL
         );
         CREATE INDEX IF NOT EXISTS idx_events_seq_id ON events(change_seq, id);"
    ))?;
    Ok(conn)
}

#[test]
fn noninvasive_readonly_pragmas_clonefile_guard_and_missing_db_defer()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    assert!(validate_sql_ident("table", "events_v2").is_ok());
    assert!(validate_sql_ident("table", "events; DROP TABLE x").is_err());

    let missing_path = tmp.path().join("absent.db");
    assert!(matches!(
        open_external_readonly(&missing_path, 50, 4096),
        Err(ExternalSyncDeferReason::ReadOnlyAccessUnavailable)
    ));
    assert!(!missing_path.exists(), "must never auto-create host DB");

    let ext_del = tmp.path().join("host_delete.db");
    let host_conn = setup_external_table(&ext_del, "DELETE")?;
    host_conn.execute(
        "INSERT INTO events(id, change_seq, body) VALUES (1, 1, 'hello')",
        [],
    )?;
    drop(host_conn);

    assert!(can_use_apfs_clonefile(&ext_del, "delete", true));
    assert!(!can_use_apfs_clonefile(&ext_del, "delete", false));

    let (ro_conn, jm) = open_external_readonly(&ext_del, 50, 4096)?;
    assert_eq!(jm, "delete");
    let qo: i64 = ro_conn.pragma_query_value(None, "query_only", |r| r.get(0))?;
    let bt: i64 = ro_conn.pragma_query_value(None, "busy_timeout", |r| r.get(0))?;
    let cs: i64 = ro_conn.pragma_query_value(None, "cache_size", |r| r.get(0))?;
    assert_eq!(qo, 1);
    assert_eq!(bt, 50);
    assert_eq!(cs, -4096);
    assert!(ro_conn.execute("DELETE FROM events", []).is_err());
    drop(ro_conn);

    // Host journal_mode must remain DELETE, never mutated to WAL.
    let verify_host = Connection::open(&ext_del)?;
    let host_jm: String = verify_host.query_row("PRAGMA journal_mode;", [], |r| r.get(0))?;
    assert_eq!(host_jm.to_lowercase(), "delete");

    // Live WAL with companion `-wal` must reject clonefile.
    let ext_wal = tmp.path().join("host_wal.db");
    let wal_conn = setup_external_table(&ext_wal, "WAL")?;
    wal_conn.execute(
        "INSERT INTO events(id, change_seq, body) VALUES (1, 1, 'wal-row')",
        [],
    )?;
    assert!(!can_use_apfs_clonefile(&ext_wal, "wal", true));
    drop(wal_conn);
    Ok(())
}

#[test]
fn concurrent_wal_writes_and_checkpoints_yield_zero_drops_and_zero_dups()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let ext_db = tmp.path().join("active_host.db");
    let host_conn = setup_external_table(&ext_db, "WAL")?;
    host_conn.execute(
        "INSERT INTO events(id, change_seq, body) VALUES (1, 10, 'seed-1')",
        [],
    )?;
    drop(host_conn);

    let local_db = tmp.path().join("local_rsvu.db");
    let pool = StoragePool::open(&local_db, MemoryBudget::default())?;
    init_local_sink(&pool)?;

    let stop_flag = Arc::new(AtomicBool::new(false));
    let busy_errs = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let ext_writer_path = ext_db.clone();
    let stop_clone = Arc::clone(&stop_flag);
    let busy_clone = Arc::clone(&busy_errs);

    let total_rows = 1_200_i64;
    let writer_handle = thread::spawn(move || -> Result<(), String> {
        let mut conn = Connection::open(&ext_writer_path).map_err(|e| e.to_string())?;
        conn.busy_timeout(Duration::from_millis(500))
            .map_err(|e| e.to_string())?;
        for id in 2..=total_rows {
            let seq = id * 10;
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(|e| {
                    busy_clone.fetch_add(1, Ordering::Relaxed);
                    e.to_string()
                })?;
            tx.execute(
                "INSERT INTO events(id, change_seq, body) VALUES (?1, ?2, ?3)",
                params![id, seq, format!("payload-{id}")],
            )
            .map_err(|e| e.to_string())?;
            tx.commit().map_err(|e| e.to_string())?;
            if id % 200 == 0 {
                let _ = conn.execute_batch("PRAGMA wal_checkpoint(PASSIVE);");
            }
        }
        let _ = conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);");
        stop_clone.store(true, Ordering::Release);
        Ok(())
    });

    let src = SourceId::parse("ext-active-wal")?;
    let spec = ExternalTableSpec::IndexedWatermark {
        table: "events".to_owned(),
        seq_col: "change_seq".to_owned(),
        pk_col: "id".to_owned(),
        payload_cols: vec!["body".to_owned()],
    };
    let cfg = ExternalOpenConfig {
        max_batch_rows: 64,
        ..ExternalOpenConfig::default()
    };

    let mut max_tx_us = 0_u64;
    while !stop_flag.load(Ordering::Acquire) {
        let rep = sync_external_sqlite_source(
            &pool,
            "cursor",
            &src,
            &ext_db,
            &spec,
            &cfg,
            apply_changes_strict,
        )?;
        max_tx_us = max_tx_us.max(rep.telemetry.external_tx_us_max);
        thread::sleep(Duration::from_millis(2));
    }
    writer_handle.join().map_err(|_| "writer join")??;

    // Final catch-up after writer completion & TRUNCATE checkpoint.
    let final_rep = sync_external_sqlite_source(
        &pool,
        "cursor",
        &src,
        &ext_db,
        &spec,
        &cfg,
        apply_changes_strict,
    )?;
    max_tx_us = max_tx_us.max(final_rep.telemetry.external_tx_us_max);
    assert_eq!(busy_errs.load(Ordering::Relaxed), 0);
    assert!(
        max_tx_us < 200_000,
        "external read tx took too long: {max_tx_us} us"
    );

    let (synced_count, max_id): (i64, i64) = pool.with_reader(|r| {
        r.query_row(
            "SELECT COUNT(*), MAX(CAST(pk AS INTEGER)) FROM synced_rows",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .map_err(|e| RsvuError::Storage {
            category: "check_count",
            detail: e.to_string(),
        })
    })?;
    assert_eq!(synced_count, total_rows);
    assert_eq!(max_id, total_rows);

    let heap = current_heap_limits();
    assert!(
        heap.memory_highwater_bytes <= heap.hard_limit_bytes,
        "SQLite heap highwater {} exceeded hard limit {}",
        heap.memory_highwater_bytes,
        heap.hard_limit_bytes
    );
    Ok(())
}

#[test]
fn fault_injection_busy_uncommitted_crash_replay_fingerprint_and_backup_limits()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let ext_db = tmp.path().join("faults.db");
    let mut host_conn = setup_external_table(&ext_db, "WAL")?;
    for id in 1..=6_i64 {
        host_conn.execute(
            "INSERT INTO events(id, change_seq, body) VALUES (?1, ?2, ?3)",
            params![id, id * 10, format!("v1-{id}")],
        )?;
    }

    let local_db = tmp.path().join("local_faults.db");
    let pool = StoragePool::open(&local_db, MemoryBudget::default())?;
    init_local_sink(&pool)?;
    let src = SourceId::parse("ext-faults")?;
    let spec = ExternalTableSpec::IndexedWatermark {
        table: "events".to_owned(),
        seq_col: "change_seq".to_owned(),
        pk_col: "id".to_owned(),
        payload_cols: vec!["body".to_owned()],
    };
    let cfg = ExternalOpenConfig {
        busy_timeout_ms: 15,
        max_batch_rows: 2,
        ..ExternalOpenConfig::default()
    };

    // 1. Simulated unrecoverable crash / SQLITE_NOMEM at pk=3 preserves batch 1 cursor only.
    let Err(err) =
        sync_external_sqlite_source(&pool, "cursor", &src, &ext_db, &spec, &cfg, |c, ch| {
            if ch.iter().any(|x| {
                matches!(
                    x,
                    ExternalRowChange::Upsert(r) if r.pk == rsvu_storage::SqlKeyValue::Integer(3)
                )
            }) {
                return Err(RsvuError::SqliteNoMem {
                    committed_items: 2,
                    remaining_items: 2,
                    retries: 0,
                });
            }
            apply_changes_strict(c, ch)
        })
    else {
        return Err("expected SqliteNoMem on pk=3".into());
    };
    assert!(matches!(err, RsvuError::SqliteNoMem { .. }));
    let cur_mid = pool.with_reader(|r| load_source_cursor(r, "cursor", &src))?;
    assert_eq!(cur_mid.map(|c| c.byte_offset.as_u64()), Some(2));

    // Replaying cleanly finishes rows 3..=6 idempotently with zero duplicates.
    let rep_ok = sync_external_sqlite_source(
        &pool,
        "cursor",
        &src,
        &ext_db,
        &spec,
        &cfg,
        apply_changes_strict,
    )?;
    assert_eq!(rep_ok.outcome, ExternalSyncOutcome::Completed);

    // 2. Host uncommitted transaction ROLLBACK must never leak dirty rows; BUSY lock defers safely.
    {
        let tx = host_conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            "INSERT INTO events(id, change_seq, body) VALUES (99, 990, 'dirty-uncommitted')",
            [],
        )?;
        // With active host write lock, external short query may either snapshot pre-tx clean state or defer cleanly, never reading dirty row 99.
        let rep_during = sync_external_sqlite_source(
            &pool,
            "cursor",
            &src,
            &ext_db,
            &spec,
            &cfg,
            apply_changes_strict,
        )?;
        assert!(matches!(
            rep_during.outcome,
            ExternalSyncOutcome::Completed
                | ExternalSyncOutcome::Deferred(ExternalSyncDeferReason::Busy)
        ));
        tx.rollback()?;
    }
    let dirty_hits: i64 = pool.with_reader(|r| {
        r.query_row(
            "SELECT COUNT(*) FROM synced_rows WHERE pk = '99'",
            [],
            |row| row.get(0),
        )
        .map_err(|e| RsvuError::Storage {
            category: "check_dirty",
            detail: e.to_string(),
        })
    })?;
    assert_eq!(dirty_hits, 0);

    // 3. MonotonicPkWithFingerprint detects in-place updates + head/tail deletes across pages.
    let fp_src = SourceId::parse("ext-fp")?;
    let fp_spec = ExternalTableSpec::MonotonicPkWithFingerprint {
        table: "events".to_owned(),
        pk_col: "id".to_owned(),
        payload_cols: vec!["body".to_owned()],
    };
    let pool_fp = StoragePool::open(&tmp.path().join("local_fp.db"), MemoryBudget::default())?;
    init_local_sink(&pool_fp)?;
    let _ = sync_external_sqlite_source(
        &pool_fp,
        "cursor",
        &fp_src,
        &ext_db,
        &fp_spec,
        &cfg,
        apply_changes_strict,
    )?;
    host_conn.execute("UPDATE events SET body = 'updated-2' WHERE id = 2", [])?;
    host_conn.execute("DELETE FROM events WHERE id IN (1, 6)", [])?;
    host_conn.execute(
        "INSERT INTO events(id, change_seq, body) VALUES (7, 70, 'new-7')",
        [],
    )?;
    let fp_rep = sync_external_sqlite_source(
        &pool_fp,
        "cursor",
        &fp_src,
        &ext_db,
        &fp_spec,
        &cfg,
        apply_changes_strict,
    )?;
    assert_eq!(fp_rep.telemetry.rows_upserted, 1);
    assert_eq!(fp_rep.telemetry.rows_updated, 1);
    assert_eq!(fp_rep.telemetry.rows_deleted, 2);

    // 4. Bounded Online Backup fallback for non-WAL DB + budget exceedance cleanup (0 leftover files).
    let legacy_dir = tmp.path().join("legacy_work");
    fs::create_dir_all(&legacy_dir)?;
    let legacy_db = legacy_dir.join("legacy.db");
    let leg_conn = setup_external_table(&legacy_db, "DELETE")?;
    for id in 1..=10_i64 {
        leg_conn.execute(
            "INSERT INTO events(id, change_seq, body) VALUES (?1, ?2, 'leg')",
            params![id, id],
        )?;
    }
    drop(leg_conn);

    let local_leg_db = legacy_dir.join("local_leg.db");
    let pool_leg = StoragePool::open(&local_leg_db, MemoryBudget::default())?;
    init_local_sink(&pool_leg)?;
    let leg_src = SourceId::parse("ext-legacy")?;

    let tight_cfg = ExternalOpenConfig {
        backup_policy: BackupFallbackPolicy {
            enabled: true,
            max_total_duration: Duration::from_nanos(1),
            max_busy_retries: 0,
            max_backup_restarts: 0,
            pages_per_step: 1,
        },
        ..cfg.clone()
    };
    let aborted = sync_external_sqlite_source(
        &pool_leg,
        "cursor",
        &leg_src,
        &legacy_db,
        &spec,
        &tight_cfg,
        apply_changes_strict,
    )?;
    assert_eq!(
        aborted.outcome,
        ExternalSyncOutcome::Deferred(ExternalSyncDeferReason::BackupBudgetExceeded)
    );
    let snap_leftovers: Vec<_> = fs::read_dir(&legacy_dir)?
        .filter_map(Result::ok)
        .filter(|e| {
            e.file_name()
                .to_string_lossy()
                .starts_with("rsvu_ext_snap_")
        })
        .collect();
    assert!(
        snap_leftovers.is_empty(),
        "aborted cold snapshot must leave zero leftover files"
    );

    let ok_leg = sync_external_sqlite_source(
        &pool_leg,
        "cursor",
        &leg_src,
        &legacy_db,
        &spec,
        &cfg,
        apply_changes_strict,
    )?;
    assert_eq!(ok_leg.outcome, ExternalSyncOutcome::Completed);
    assert!(ok_leg.telemetry.used_backup_fallback);
    assert_eq!(ok_leg.telemetry.rows_upserted, 10);
    Ok(())
}
