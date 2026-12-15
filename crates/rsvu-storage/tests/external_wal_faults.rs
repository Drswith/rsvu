//! Targeted Round 1 P0/P1 regression tests for external WAL sync (`DRS-204`).
#![forbid(unsafe_code)]

use std::sync::{Arc, mpsc};
use std::thread;
use std::time::Duration;

use rsvu_core::{RsvuError, SourceId};
use rsvu_storage::{
    ExternalOpenConfig, ExternalRowChange, ExternalSyncDeferReason, ExternalSyncOutcome,
    ExternalTableSpec, MemoryBudget, SqlKeyValue, StoragePool, open_external_readonly,
    sync_external_sqlite_source,
};
use rusqlite::{Connection, params};

fn init_typed_sink(pool: &StoragePool) -> Result<(), RsvuError> {
    pool.with_writer(|w| {
        w.execute_batch(
            "CREATE TABLE IF NOT EXISTS typed_rows (
                pk_kind INTEGER NOT NULL,
                pk_int INTEGER NOT NULL,
                pk_text TEXT NOT NULL,
                payload TEXT NOT NULL,
                PRIMARY KEY (pk_kind, pk_int, pk_text)
            );",
        )
        .map_err(|e| RsvuError::Storage {
            category: "typed_sink_ddl",
            detail: e.to_string(),
        })
    })
}

fn apply_typed_strict(conn: &Connection, changes: &[ExternalRowChange]) -> Result<(), RsvuError> {
    for ch in changes {
        match ch {
            ExternalRowChange::Upsert(r) => {
                let (k, i, t) = r.pk.sql_parts();
                conn.execute(
                    "INSERT INTO typed_rows (pk_kind, pk_int, pk_text, payload) VALUES (?1, ?2, ?3, ?4)",
                    params![k, i, t, r.fields[0].as_deref().unwrap_or_default()],
                )
                .map_err(|e| RsvuError::Storage {
                    category: "typed_dup_insert",
                    detail: e.to_string(),
                })?;
            }
            ExternalRowChange::Update(r) => {
                let (k, i, t) = r.pk.sql_parts();
                conn.execute(
                    "UPDATE typed_rows SET payload = ?4 WHERE pk_kind = ?1 AND pk_int = ?2 AND pk_text = ?3",
                    params![k, i, t, r.fields[0].as_deref().unwrap_or_default()],
                )
                .map_err(|e| RsvuError::Storage {
                    category: "typed_update",
                    detail: e.to_string(),
                })?;
            }
            ExternalRowChange::Delete(pk) => {
                let (k, i, t) = pk.sql_parts();
                conn.execute(
                    "DELETE FROM typed_rows WHERE pk_kind = ?1 AND pk_int = ?2 AND pk_text = ?3",
                    params![k, i, t],
                )
                .map_err(|e| RsvuError::Storage {
                    category: "typed_delete",
                    detail: e.to_string(),
                })?;
            }
        }
    }
    Ok(())
}

#[test]
fn clamped_busy_timeout_u32_max_does_not_panic_and_reader_slot_respects_timeout()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let ext_db = tmp.path().join("timeout_check.db");
    let conn = Connection::open(&ext_db)?;
    conn.execute_batch(
        "PRAGMA journal_mode = WAL;
         CREATE TABLE events (id INTEGER PRIMARY KEY, change_seq INTEGER NOT NULL, body TEXT NOT NULL);
         INSERT INTO events VALUES (1, 1, 'ok');",
    )?;
    drop(conn);

    // P0-4: u32::MAX must clamp to i32::MAX instead of panicking in rusqlite::Connection::busy_timeout.
    let (ro, _) = open_external_readonly(&ext_db, u32::MAX, 4096)?;
    let bt: i64 = ro.pragma_query_value(None, "busy_timeout", |r| r.get(0))?;
    assert_eq!(bt, i64::from(i32::MAX));
    drop(ro);

    // P1-1: If all reader slots are occupied, sync defers within slot_acquire_timeout rather than hanging.
    let pool = Arc::new(StoragePool::open(
        &tmp.path().join("local_busy_pool.db"),
        MemoryBudget::default(),
    )?);
    let (hold_tx, hold_rx) = mpsc::channel();
    let mut holders = Vec::new();
    for _ in 0..pool.budget().reader_count {
        let p = Arc::clone(&pool);
        let htx = hold_tx.clone();
        let (my_rel_tx, my_rel_rx) = mpsc::channel::<()>();
        holders.push((
            my_rel_tx,
            thread::spawn(move || {
                let _ = p.with_reader(|_| {
                    let _ = htx.send(());
                    let _ = my_rel_rx.recv();
                    Ok(())
                });
            }),
        ));
    }
    for _ in 0..pool.budget().reader_count {
        hold_rx.recv_timeout(Duration::from_secs(2))?;
    }

    let cfg = ExternalOpenConfig {
        slot_acquire_timeout: Duration::from_millis(30),
        ..ExternalOpenConfig::default()
    };
    let rep = sync_external_sqlite_source(
        &pool,
        "cursor",
        &SourceId::parse("busy-slot")?,
        &ext_db,
        &ExternalTableSpec::IndexedWatermark {
            table: "events".to_owned(),
            seq_col: "change_seq".to_owned(),
            pk_col: "id".to_owned(),
            payload_cols: vec!["body".to_owned()],
        },
        &cfg,
        |_, _| Ok(()),
    )?;
    assert_eq!(
        rep.outcome,
        ExternalSyncOutcome::Deferred(ExternalSyncDeferReason::Busy)
    );

    for (tx, jh) in holders {
        let _ = tx.send(());
        let _ = jh.join();
    }
    Ok(())
}

#[test]
fn monotonic_pk_recovers_reinserted_highest_pk_and_isolates_int_vs_text_keys()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let ext_db = tmp.path().join("reinsert_and_mixed.db");
    let ext = Connection::open(&ext_db)?;
    ext.execute_batch(
        "PRAGMA journal_mode = WAL;
         CREATE TABLE events (id INTEGER PRIMARY KEY, body TEXT NOT NULL);
         CREATE TABLE mixed_keys (k PRIMARY KEY, body TEXT NOT NULL);",
    )?;
    for id in 1..=6_i64 {
        ext.execute(
            "INSERT INTO events(id, body) VALUES (?1, ?2)",
            params![id, format!("orig-{id}")],
        )?;
    }
    ext.execute("INSERT INTO mixed_keys(k, body) VALUES (1, 'int-one')", [])?;
    ext.execute(
        "INSERT INTO mixed_keys(k, body) VALUES ('1', 'text-one')",
        [],
    )?;

    let pool = StoragePool::open(&tmp.path().join("local_typed.db"), MemoryBudget::default())?;
    init_typed_sink(&pool)?;
    let cfg = ExternalOpenConfig {
        max_batch_rows: 2,
        ..ExternalOpenConfig::default()
    };

    // Initial sync of events 1..=6.
    let src_ev = SourceId::parse("ev-reinsert")?;
    let spec_ev = ExternalTableSpec::MonotonicPkWithFingerprint {
        table: "events".to_owned(),
        pk_col: "id".to_owned(),
        payload_cols: vec!["body".to_owned()],
    };
    let r1 = sync_external_sqlite_source(
        &pool,
        "cursor",
        &src_ev,
        &ext_db,
        &spec_ev,
        &cfg,
        apply_typed_strict,
    )?;
    assert_eq!(r1.telemetry.rows_upserted, 6);

    // P0-3: Delete highest PK (id=6), sync deletion, then re-insert id=6 with new body.
    ext.execute("DELETE FROM events WHERE id = 6", [])?;
    let r2 = sync_external_sqlite_source(
        &pool,
        "cursor",
        &src_ev,
        &ext_db,
        &spec_ev,
        &cfg,
        apply_typed_strict,
    )?;
    assert_eq!(r2.telemetry.rows_deleted, 1);

    ext.execute("INSERT INTO events(id, body) VALUES (6, 'reborn-6')", [])?;
    let r3 = sync_external_sqlite_source(
        &pool,
        "cursor",
        &src_ev,
        &ext_db,
        &spec_ev,
        &cfg,
        apply_typed_strict,
    )?;
    assert_eq!(r3.outcome, ExternalSyncOutcome::Completed);
    assert_eq!(r3.telemetry.rows_upserted, 1);
    let body_6: String = pool.with_reader(|r| {
        r.query_row(
            "SELECT payload FROM typed_rows WHERE pk_kind = 1 AND pk_int = 6",
            [],
            |row| row.get(0),
        )
        .map_err(|e| RsvuError::Storage {
            category: "check_reborn",
            detail: e.to_string(),
        })
    })?;
    assert_eq!(body_6, "reborn-6");

    // P1-2: Integer(1) vs Text("1") coexist independently in a separate pool.
    let pool_mix = StoragePool::open(&tmp.path().join("local_mix.db"), MemoryBudget::default())?;
    init_typed_sink(&pool_mix)?;
    let src_mix = SourceId::parse("mix-keys")?;
    let spec_mix = ExternalTableSpec::MonotonicPkWithFingerprint {
        table: "mixed_keys".to_owned(),
        pk_col: "k".to_owned(),
        payload_cols: vec!["body".to_owned()],
    };
    let rm1 = sync_external_sqlite_source(
        &pool_mix,
        "cursor",
        &src_mix,
        &ext_db,
        &spec_mix,
        &cfg,
        apply_typed_strict,
    )?;
    assert_eq!(rm1.telemetry.rows_upserted, 2);

    ext.execute(
        "UPDATE mixed_keys SET body = 'text-updated' WHERE k = '1'",
        [],
    )?;
    let rm2 = sync_external_sqlite_source(
        &pool_mix,
        "cursor",
        &src_mix,
        &ext_db,
        &spec_mix,
        &cfg,
        apply_typed_strict,
    )?;
    assert_eq!(rm2.telemetry.rows_updated, 1);

    let (int_v, txt_v): (String, String) = pool_mix.with_reader(|r| {
        let a = r
            .query_row(
                "SELECT payload FROM typed_rows WHERE pk_kind = 1 AND pk_int = 1",
                [],
                |row| row.get(0),
            )
            .map_err(|e| RsvuError::Storage {
                category: "mix_i",
                detail: e.to_string(),
            })?;
        let b = r
            .query_row(
                "SELECT payload FROM typed_rows WHERE pk_kind = 2 AND pk_text = '1'",
                [],
                |row| row.get(0),
            )
            .map_err(|e| RsvuError::Storage {
                category: "mix_t",
                detail: e.to_string(),
            })?;
        Ok((a, b))
    })?;
    assert_eq!(int_v, "int-one");
    assert_eq!(txt_v, "text-updated");
    Ok(())
}

#[test]
fn nomem_triggers_automatic_batch_halving_retry_and_zero_drops()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let ext_db = tmp.path().join("shrink.db");
    let ext = Connection::open(&ext_db)?;
    ext.execute_batch(
        "PRAGMA journal_mode = WAL;
         CREATE TABLE events (id INTEGER PRIMARY KEY, change_seq INTEGER NOT NULL, body TEXT NOT NULL);",
    )?;
    for id in 1..=6_i64 {
        ext.execute(
            "INSERT INTO events(id, change_seq, body) VALUES (?1, ?2, ?3)",
            params![id, id * 10, format!("shrink-{id}")],
        )?;
    }
    drop(ext);

    let pool = StoragePool::open(&tmp.path().join("local_shrink.db"), MemoryBudget::default())?;
    init_typed_sink(&pool)?;
    let cfg = ExternalOpenConfig {
        max_batch_rows: 4,
        ..ExternalOpenConfig::default()
    };
    let mut shrink_hits = 0_u32;
    let rep = sync_external_sqlite_source(
        &pool,
        "cursor",
        &SourceId::parse("shrink-src")?,
        &ext_db,
        &ExternalTableSpec::IndexedWatermark {
            table: "events".to_owned(),
            seq_col: "change_seq".to_owned(),
            pk_col: "id".to_owned(),
            payload_cols: vec!["body".to_owned()],
        },
        &cfg,
        |c, ch| {
            if ch.len() > 2 {
                shrink_hits += 1;
                return Err(RsvuError::SqliteNoMem {
                    committed_items: 0,
                    remaining_items: ch.len(),
                    retries: 0,
                });
            }
            apply_typed_strict(c, ch)
        },
    )?;

    assert_eq!(rep.outcome, ExternalSyncOutcome::Completed);
    assert!(shrink_hits >= 1, "expected automatic NOMEM halving");
    assert_eq!(rep.telemetry.batches_committed, 3);
    assert_eq!(rep.telemetry.rows_upserted, 6);
    let cnt: i64 = pool.with_reader(|r| {
        r.query_row("SELECT COUNT(*) FROM typed_rows", [], |row| row.get(0))
            .map_err(|e| RsvuError::Storage {
                category: "shrink_cnt",
                detail: e.to_string(),
            })
    })?;
    assert_eq!(cnt, 6);
    let _ = SqlKeyValue::None;
    Ok(())
}
