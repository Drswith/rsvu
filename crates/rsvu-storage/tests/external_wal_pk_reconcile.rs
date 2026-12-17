//! Round 2 P0 regression tests for `sync_gen` PK reconciliation (`DRS-204`).
#![forbid(unsafe_code)]

use rsvu_core::{RsvuError, SourceId};
use rsvu_storage::{
    ExternalOpenConfig, ExternalRowChange, ExternalSyncOutcome, ExternalTableSpec, MemoryBudget,
    StoragePool, sync_external_sqlite_source,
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
fn monotonic_pk_nocase_collation_never_deletes_existing_rows()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let ext_db = tmp.path().join("nocase.db");
    let ext = Connection::open(&ext_db)?;
    ext.execute_batch(
        "PRAGMA journal_mode = WAL;
         CREATE TABLE notes (id TEXT PRIMARY KEY COLLATE NOCASE, body TEXT NOT NULL);
         INSERT INTO notes(id, body) VALUES ('a', 'alpha'), ('B', 'bravo');",
    )?;
    let pool = StoragePool::open(&tmp.path().join("local_nocase.db"), MemoryBudget::default())?;
    init_typed_sink(&pool)?;
    let sid = SourceId::parse("nocase-src")?;
    let spec = ExternalTableSpec::MonotonicPkWithFingerprint {
        table: "notes".to_owned(),
        pk_col: "id".to_owned(),
        payload_cols: vec!["body".to_owned()],
    };
    let cfg = ExternalOpenConfig {
        max_batch_rows: 1,
        ..ExternalOpenConfig::default()
    };

    let r1 = sync_external_sqlite_source(
        &pool,
        "cursor",
        &sid,
        &ext_db,
        &spec,
        &cfg,
        apply_typed_strict,
    )?;
    assert_eq!(
        (
            r1.outcome,
            r1.telemetry.rows_upserted,
            r1.telemetry.rows_deleted
        ),
        (ExternalSyncOutcome::Completed, 2, 0)
    );

    let r2 = sync_external_sqlite_source(
        &pool,
        "cursor",
        &sid,
        &ext_db,
        &spec,
        &cfg,
        apply_typed_strict,
    )?;
    assert_eq!(
        (
            r2.outcome,
            r2.telemetry.rows_upserted,
            r2.telemetry.rows_updated,
            r2.telemetry.rows_deleted
        ),
        (ExternalSyncOutcome::Completed, 0, 0, 0)
    );
    let cnt: i64 = pool.with_reader(|r| {
        r.query_row("SELECT COUNT(*) FROM typed_rows", [], |x| x.get(0))
            .map_err(|e| RsvuError::Storage {
                category: "nocase_cnt",
                detail: e.to_string(),
            })
    })?;
    assert_eq!(cnt, 2);

    ext.execute("DELETE FROM notes WHERE id = 'a'", [])?;
    let r3 = sync_external_sqlite_source(
        &pool,
        "cursor",
        &sid,
        &ext_db,
        &spec,
        &cfg,
        apply_typed_strict,
    )?;
    assert_eq!(
        (r3.outcome, r3.telemetry.rows_deleted),
        (ExternalSyncOutcome::Completed, 1)
    );

    ext.execute(
        "INSERT INTO notes(id, body) VALUES ('a', 'alpha-reborn')",
        [],
    )?;
    let r4 = sync_external_sqlite_source(
        &pool,
        "cursor",
        &sid,
        &ext_db,
        &spec,
        &cfg,
        apply_typed_strict,
    )?;
    assert_eq!(
        (
            r4.outcome,
            r4.telemetry.rows_upserted,
            r4.telemetry.rows_deleted
        ),
        (ExternalSyncOutcome::Completed, 1, 0)
    );
    Ok(())
}

#[test]
fn monotonic_pk_reconciliation_uses_covering_index_and_scales_linearly()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let ext_db = tmp.path().join("scale_pk.db");
    let ext = Connection::open(&ext_db)?;
    ext.execute_batch(
        "PRAGMA journal_mode = WAL; CREATE TABLE docs (k TEXT PRIMARY KEY, v TEXT NOT NULL);",
    )?;
    for i in 0..1000_u32 {
        ext.execute(
            "INSERT INTO docs(k, v) VALUES (?1, ?2)",
            params![format!("k-{i:04}"), format!("val-{i}")],
        )?;
    }

    let pool = StoragePool::open(&tmp.path().join("local_scale.db"), MemoryBudget::default())?;
    init_typed_sink(&pool)?;
    pool.with_reader(|r| {
        let mut st1 = r
            .prepare("EXPLAIN QUERY PLAN SELECT COALESCE(MAX(sync_gen), 0) FROM external_pk_state WHERE host = ?1 AND source_id = ?2")
            .map_err(|e| RsvuError::Storage { category: "eqp", detail: e.to_string() })?;
        let p1: Vec<String> = st1
            .query_map(params!["cursor", "scale-src"], |row| row.get::<_, String>(3))
            .map_err(|e| RsvuError::Storage { category: "eqp_q", detail: e.to_string() })?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| RsvuError::Storage { category: "eqp_c", detail: e.to_string() })?;

        let mut st2 = r
            .prepare("EXPLAIN QUERY PLAN SELECT pk_kind, pk_int, pk_text FROM external_pk_state WHERE host = ?1 AND source_id = ?2 AND sync_gen < ?3 LIMIT ?4")
            .map_err(|e| RsvuError::Storage { category: "eqp2", detail: e.to_string() })?;
        let p2: Vec<String> = st2
            .query_map(params!["cursor", "scale-src", 2_i64, 64_i64], |row| row.get::<_, String>(3))
            .map_err(|e| RsvuError::Storage { category: "eqp_q2", detail: e.to_string() })?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| RsvuError::Storage { category: "eqp_c2", detail: e.to_string() })?;

        for joined in [p1.join(" | "), p2.join(" | ")] {
            assert!(
                joined.contains("COVERING INDEX idx_external_pk_gen"),
                "expected covering index in: {joined}"
            );
            assert!(!joined.contains("SCAN "), "unexpected full scan in: {joined}");
        }
        Ok(())
    })?;

    let sid = SourceId::parse("scale-src")?;
    let spec = ExternalTableSpec::MonotonicPkWithFingerprint {
        table: "docs".to_owned(),
        pk_col: "k".to_owned(),
        payload_cols: vec!["v".to_owned()],
    };
    let cfg = ExternalOpenConfig {
        max_batch_rows: 64,
        ..ExternalOpenConfig::default()
    };
    let rep = sync_external_sqlite_source(
        &pool,
        "cursor",
        &sid,
        &ext_db,
        &spec,
        &cfg,
        apply_typed_strict,
    )?;
    assert_eq!(
        (
            rep.outcome,
            rep.telemetry.rows_upserted,
            rep.telemetry.batches_committed
        ),
        (ExternalSyncOutcome::Completed, 1000, 16)
    );

    // Simulate interrupted mid-pass generation bump + 3 deleted keys before clean EOF.
    pool.with_writer(|w| {
        w.execute(
            "UPDATE external_pk_state SET sync_gen = sync_gen + 1 WHERE pk_text < 'k-0010'",
            [],
        )
        .map_err(|e| RsvuError::Storage {
            category: "bump",
            detail: e.to_string(),
        })?;
        Ok(())
    })?;
    ext.execute(
        "DELETE FROM docs WHERE k IN ('k-0005', 'k-0500', 'k-0999')",
        [],
    )?;
    let rep2 = sync_external_sqlite_source(
        &pool,
        "cursor",
        &sid,
        &ext_db,
        &spec,
        &cfg,
        apply_typed_strict,
    )?;
    assert_eq!(
        (rep2.outcome, rep2.telemetry.rows_deleted),
        (ExternalSyncOutcome::Completed, 3)
    );
    let (remain, distinct_gens): (i64, i64) = pool.with_reader(|r| {
        let a = r
            .query_row("SELECT COUNT(*) FROM typed_rows", [], |x| x.get(0))
            .map_err(|e| RsvuError::Storage {
                category: "rem",
                detail: e.to_string(),
            })?;
        let b = r
            .query_row(
                "SELECT COUNT(DISTINCT sync_gen) FROM external_pk_state",
                [],
                |x| x.get(0),
            )
            .map_err(|e| RsvuError::Storage {
                category: "gens",
                detail: e.to_string(),
            })?;
        Ok((a, b))
    })?;
    assert_eq!((remain, distinct_gens), (997, 1));
    Ok(())
}

#[test]
fn external_pk_sync_ignores_null_primary_keys_without_check_failure()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let ext_db = tmp.path().join("ext_null_pk.db");
    let ext = Connection::open(&ext_db)?;
    ext.execute_batch(
        "PRAGMA journal_mode = WAL;
         CREATE TABLE docs (k TEXT, v TEXT);
         INSERT INTO docs (k, v) VALUES (NULL, 'orphan-null-pk'), ('valid-1', 'ok-val');",
    )?;
    let pool = StoragePool::open(&tmp.path().join("rsvu_null_pk.db"), MemoryBudget::default())?;
    init_typed_sink(&pool)?;
    let sid = SourceId::parse("null-pk-src")?;
    let spec = ExternalTableSpec::MonotonicPkWithFingerprint {
        table: "docs".to_owned(),
        pk_col: "k".to_owned(),
        payload_cols: vec!["v".to_owned()],
    };
    let rep = sync_external_sqlite_source(
        &pool,
        "cursor",
        &sid,
        &ext_db,
        &spec,
        &ExternalOpenConfig::default(),
        apply_typed_strict,
    )?;
    assert_eq!(rep.outcome, ExternalSyncOutcome::Completed);
    assert_eq!(rep.telemetry.rows_upserted, 1);
    Ok(())
}
