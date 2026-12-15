//! `500+ MiB` active WAL concurrency & checkpoint stress benchmark (`DRS-204`).
#![forbid(unsafe_code)]

use std::env;
use std::fs;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use rsvu_core::{RsvuError, SourceId};
use rsvu_sqlite_ffi::current_heap_limits;
use rsvu_storage::{
    ExternalOpenConfig, ExternalRowChange, ExternalSyncOutcome, ExternalTableSpec, MemoryBudget,
    SqlKeyValue, StoragePool, sync_external_sqlite_source,
};
use rusqlite::{Connection, TransactionBehavior, params};
use serde::Serialize;

#[derive(Serialize)]
struct StressSummary {
    ext_db_bytes: u64,
    ext_db_mib: f64,
    expected_total_rows: i64,
    synced_rows_count: i64,
    missing_rows: i64,
    duplicate_rows: i64,
    writer_busy_errors: u64,
    baseline_writer_p50_ms: f64,
    baseline_writer_p95_ms: f64,
    concurrent_writer_p50_ms: f64,
    concurrent_writer_p95_ms: f64,
    external_tx_count: u64,
    external_tx_us_p50: u64,
    external_tx_us_p95: u64,
    external_tx_us_max: u64,
    wal_bytes_max: u64,
    wal_bytes_after_truncate: u64,
    sqlite_heap_highwater_bytes: u64,
    hard_heap_limit_bytes: u64,
}

fn parse_u64_arg(args: &[String], flag: &str, default: u64) -> u64 {
    args.windows(2)
        .find(|w| w[0] == flag)
        .and_then(|w| w[1].parse::<u64>().ok())
        .unwrap_or(default)
}

fn parse_path_arg(args: &[String], flag: &str) -> Option<PathBuf> {
    args.windows(2)
        .find(|w| w[0] == flag)
        .map(|w| PathBuf::from(&w[1]))
}

fn pct_f64(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = (((sorted.len() - 1) as f64) * (p / 100.0)).round() as usize;
    (sorted[idx.min(sorted.len() - 1)] * 1000.0).round() / 1000.0
}

fn pct_u64(sorted: &[u64], p: u64) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let idx = (u64::try_from(sorted.len() - 1).unwrap_or(0) * p) / 100;
    sorted[usize::try_from(idx)
        .unwrap_or(sorted.len() - 1)
        .min(sorted.len() - 1)]
}

fn apply_strict(conn: &Connection, changes: &[ExternalRowChange]) -> Result<(), RsvuError> {
    for ch in changes {
        if let ExternalRowChange::Upsert(r) = ch {
            let seq = match r.change_seq {
                SqlKeyValue::Integer(v) => v,
                _ => 0,
            };
            conn.execute(
                "INSERT INTO synced_rows (pk, seq, sha) VALUES (?1, ?2, ?3)",
                params![r.pk.display_key(), seq, r.content_sha256],
            )
            .map_err(|e| RsvuError::Storage {
                category: "stress_dup_or_insert",
                detail: e.to_string(),
            })?;
        }
    }
    Ok(())
}

fn main() -> ExitCode {
    match run_main() {
        Ok(()) => ExitCode::SUCCESS,
        Err(msg) => {
            eprintln!("wal_stress_bench failed: {msg}");
            ExitCode::from(1)
        }
    }
}

fn run_main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = env::args().collect();
    let target_mib = parse_u64_arg(&args, "--target-mib", 520).max(500);
    let live_rows = parse_u64_arg(&args, "--live-rows", 4_000);
    let checkpoint_every = parse_u64_arg(&args, "--checkpoint-every", 500).max(50);
    let out_json = parse_path_arg(&args, "--out-json");

    let tmp = tempfile::tempdir()?;
    let ext_db = tmp.path().join("host_520m.db");
    let local_db = tmp.path().join("rsvu_local.db");

    // 1. Seed a real >= target_mib WAL database cleanly.
    let target_bytes = target_mib * 1024 * 1024;
    let payload_block = "X".repeat(3800);
    let mut seed_conn = Connection::open(&ext_db)?;
    seed_conn.execute_batch(
        "PRAGMA journal_mode = WAL;
         PRAGMA synchronous = NORMAL;
         PRAGMA cache_size = -16384;
         CREATE TABLE events (
             id INTEGER PRIMARY KEY,
             change_seq INTEGER NOT NULL,
             body TEXT NOT NULL
         );
         CREATE INDEX idx_events_seq_id ON events(change_seq, id);",
    )?;

    let mut next_id = 1_i64;
    loop {
        let tx = seed_conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        {
            let mut st =
                tx.prepare_cached("INSERT INTO events(id, change_seq, body) VALUES (?1, ?2, ?3)")?;
            for _ in 0..2_000 {
                st.execute(params![next_id, next_id * 10, &payload_block])?;
                next_id += 1;
            }
        }
        tx.commit()?;
        if next_id % 10_000 == 1 {
            let _ = seed_conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);");
            let sz = fs::metadata(&ext_db)?.len();
            if sz >= target_bytes {
                break;
            }
        }
    }
    seed_conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")?;
    let seeded_rows = next_id - 1;
    let ext_db_bytes = fs::metadata(&ext_db)?.len();
    if ext_db_bytes < target_bytes {
        return Err(format!("seeded DB {ext_db_bytes} B < target {target_bytes} B").into());
    }

    // 2. Measure isolated host writer baseline (500 single-row commits, no sync reader active).
    let baseline_n = 500_i64;
    let mut baseline_lat_ms = Vec::with_capacity(500);
    seed_conn.busy_timeout(Duration::from_millis(500))?;
    for _ in 0..baseline_n {
        let t0 = Instant::now();
        let tx = seed_conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            "INSERT INTO events(id, change_seq, body) VALUES (?1, ?2, ?3)",
            params![next_id, next_id * 10, format!("base-{next_id}")],
        )?;
        tx.commit()?;
        next_id += 1;
        baseline_lat_ms.push(t0.elapsed().as_secs_f64() * 1000.0);
    }
    seed_conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")?;
    drop(seed_conn);

    // 3. Initial catch-up of the 520+ MiB host DB under default 32 MiB SQLite hard heap cap.
    let pool = StoragePool::open(&local_db, MemoryBudget::default())?;
    pool.with_writer(|w| {
        w.execute_batch(
            "CREATE TABLE synced_rows (pk TEXT PRIMARY KEY, seq INTEGER NOT NULL, sha TEXT NOT NULL);",
        )
        .map_err(|e| RsvuError::Storage {
            category: "sink_ddl",
            detail: e.to_string(),
        })
    })?;

    let src = SourceId::parse("stress-520m")?;
    let spec = ExternalTableSpec::IndexedWatermark {
        table: "events".to_owned(),
        seq_col: "change_seq".to_owned(),
        pk_col: "id".to_owned(),
        payload_cols: vec!["body".to_owned()],
    };
    let cfg = ExternalOpenConfig {
        busy_timeout_ms: 50,
        max_batch_rows: 512,
        max_batch_bytes: 2 * 1024 * 1024,
        ..ExternalOpenConfig::default()
    };

    let init_rep =
        sync_external_sqlite_source(&pool, "cursor", &src, &ext_db, &spec, &cfg, apply_strict)?;
    if init_rep.outcome != ExternalSyncOutcome::Completed {
        return Err(format!("initial sync deferred unexpectedly: {:?}", init_rep.outcome).into());
    }

    // 4. Launch concurrent live host writer + periodic WAL checkpoints while sync catches up.
    let wal_path = PathBuf::from(format!("{}-wal", ext_db.display()));
    let stop_flag = Arc::new(AtomicBool::new(false));
    let busy_errs = Arc::new(AtomicU64::new(0));
    let wal_max = Arc::new(AtomicU64::new(0));

    let stop_w = Arc::clone(&stop_flag);
    let busy_w = Arc::clone(&busy_errs);
    let wal_w = Arc::clone(&wal_max);
    let ext_w = ext_db.clone();
    let wal_path_w = wal_path.clone();
    let live_start_id = next_id;
    let live_end_id = live_start_id + i64::try_from(live_rows).unwrap_or(4_000) - 1;

    let writer_handle = thread::spawn(move || -> Result<Vec<f64>, String> {
        struct StopOnDrop(Arc<AtomicBool>);
        impl Drop for StopOnDrop {
            fn drop(&mut self) {
                self.0.store(true, Ordering::Release);
            }
        }
        let _stop_guard = StopOnDrop(stop_w);
        let mut conn = Connection::open(&ext_w).map_err(|e| e.to_string())?;
        conn.execute_batch("PRAGMA synchronous = NORMAL;")
            .map_err(|e| e.to_string())?;
        conn.busy_timeout(Duration::from_millis(500))
            .map_err(|e| e.to_string())?;
        let mut lats = Vec::with_capacity(usize::try_from(live_rows).unwrap_or(4_000));
        for id in live_start_id..=live_end_id {
            let t0 = Instant::now();
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(|e| {
                    busy_w.fetch_add(1, Ordering::Relaxed);
                    e.to_string()
                })?;
            tx.execute(
                "INSERT INTO events(id, change_seq, body) VALUES (?1, ?2, ?3)",
                params![id, id * 10, format!("live-{id}")],
            )
            .map_err(|e| e.to_string())?;
            tx.commit().map_err(|e| e.to_string())?;
            lats.push(t0.elapsed().as_secs_f64() * 1000.0);

            if let Ok(md) = fs::metadata(&wal_path_w) {
                wal_w.fetch_max(md.len(), Ordering::Relaxed);
            }
            if (id - live_start_id + 1) % i64::try_from(checkpoint_every).unwrap_or(500) == 0 {
                let _ = conn.execute_batch("PRAGMA wal_checkpoint(PASSIVE);");
            }
        }
        let _ = conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);");
        Ok(lats)
    });

    let mut ext_tx_samples = init_rep.telemetry.external_tx_us_samples;
    while !stop_flag.load(Ordering::Acquire) {
        let rep =
            sync_external_sqlite_source(&pool, "cursor", &src, &ext_db, &spec, &cfg, apply_strict)?;
        ext_tx_samples.extend(rep.telemetry.external_tx_us_samples);
        if let Ok(md) = fs::metadata(&wal_path) {
            wal_max.fetch_max(md.len(), Ordering::Relaxed);
        }
        thread::sleep(Duration::from_millis(2));
    }
    let mut concurrent_lat_ms = writer_handle.join().map_err(|_| "writer join")??;

    // Final catch-up sync after writer completed.
    let tail_rep =
        sync_external_sqlite_source(&pool, "cursor", &src, &ext_db, &spec, &cfg, apply_strict)?;
    ext_tx_samples.extend(tail_rep.telemetry.external_tx_us_samples);

    let wal_bytes_after_truncate = fs::metadata(&wal_path).map_or(0, |m| m.len());
    let expected_total_rows = seeded_rows + baseline_n + i64::try_from(live_rows).unwrap_or(4_000);
    let (synced_rows_count, max_pk, min_pk): (i64, i64, i64) = pool.with_reader(|r| {
        r.query_row(
            "SELECT COUNT(*), MAX(CAST(pk AS INTEGER)), MIN(CAST(pk AS INTEGER)) FROM synced_rows",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .map_err(|e| RsvuError::Storage {
            category: "stress_verify",
            detail: e.to_string(),
        })
    })?;
    let missing_rows = (expected_total_rows - synced_rows_count).max(0);
    let duplicate_rows = if synced_rows_count > expected_total_rows
        || min_pk != 1
        || max_pk != expected_total_rows
    {
        (synced_rows_count - expected_total_rows).abs().max(1)
    } else {
        0
    };

    baseline_lat_ms.sort_by(f64::total_cmp);
    concurrent_lat_ms.sort_by(f64::total_cmp);
    ext_tx_samples.sort_unstable();
    let heap = current_heap_limits();

    let summary = StressSummary {
        ext_db_bytes,
        ext_db_mib: ((ext_db_bytes as f64 / (1024.0 * 1024.0)) * 1000.0).round() / 1000.0,
        expected_total_rows,
        synced_rows_count,
        missing_rows,
        duplicate_rows,
        writer_busy_errors: busy_errs.load(Ordering::Relaxed),
        baseline_writer_p50_ms: pct_f64(&baseline_lat_ms, 50.0),
        baseline_writer_p95_ms: pct_f64(&baseline_lat_ms, 95.0),
        concurrent_writer_p50_ms: pct_f64(&concurrent_lat_ms, 50.0),
        concurrent_writer_p95_ms: pct_f64(&concurrent_lat_ms, 95.0),
        external_tx_count: u64::try_from(ext_tx_samples.len()).unwrap_or(0),
        external_tx_us_p50: pct_u64(&ext_tx_samples, 50),
        external_tx_us_p95: pct_u64(&ext_tx_samples, 95),
        external_tx_us_max: *ext_tx_samples.last().unwrap_or(&0),
        wal_bytes_max: wal_max.load(Ordering::Relaxed),
        wal_bytes_after_truncate,
        sqlite_heap_highwater_bytes: u64::try_from(heap.memory_highwater_bytes.max(0)).unwrap_or(0),
        hard_heap_limit_bytes: u64::try_from(heap.hard_limit_bytes.max(0)).unwrap_or(0),
    };

    let json = serde_json::to_string_pretty(&summary)?;
    if let Some(p) = out_json {
        if let Some(parent) = p.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::write(p, format!("{json}\n"))?;
    } else {
        println!("{json}");
    }
    Ok(())
}
