//! Bounded `O(batch_size)` PK-state generation-epoch reconciliation & `SQLITE_NOMEM` shrink-retry (`DRS-204`).

use std::thread;
use std::time::Duration;

use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};

use rsvu_core::{RsvuError, SourceId};

use crate::external_wal::{
    ExternalDbCursor, ExternalOpenConfig, ExternalRow, ExternalRowChange, ExternalSqlErr,
    ExternalSyncDeferReason, ExternalSyncOutcome, ExternalSyncTelemetry, SqlKeyValue,
    classify_external_sql_err,
};
use crate::external_wal_tx::{
    SyncTargetCtx, collect_bounded_rows, commit_local_delta_with_state, run_short_read_tx,
};
use crate::schema::map_sql_err;

#[allow(clippy::too_many_arguments)]
pub(crate) fn sync_monotonic_pk_fingerprint<F>(
    ctx: &SyncTargetCtx<'_>,
    ext_conn: &Connection,
    table: &str,
    pk_col: &str,
    payload_cols: &[String],
    cfg: &ExternalOpenConfig,
    cursor: &mut ExternalDbCursor,
    telemetry: &mut ExternalSyncTelemetry,
    on_batch: &mut F,
) -> Result<ExternalSyncOutcome, RsvuError>
where
    F: FnMut(&Connection, &[ExternalRowChange]) -> Result<(), RsvuError>,
{
    let select_cols = payload_cols.join(", ");
    let batch_limit = i64::try_from(cfg.max_batch_rows.max(1)).unwrap_or(i64::MAX);
    let init_sql =
        format!("SELECT {pk_col}, {select_cols} FROM {table} ORDER BY {pk_col} ASC LIMIT ?1");
    let next_sql = format!(
        "SELECT {pk_col}, {select_cols} FROM {table} WHERE {pk_col} > ?1 ORDER BY {pk_col} ASC LIMIT ?2"
    );
    let mut scan_pk = SqlKeyValue::None;
    let mut next_page = |c: &Connection, _max_rows: usize, max_bytes: usize| {
        let mut st = if scan_pk == SqlKeyValue::None {
            c.prepare(&init_sql).map_err(classify_external_sql_err)?
        } else {
            c.prepare(&next_sql).map_err(classify_external_sql_err)?
        };
        let mut q = if scan_pk == SqlKeyValue::None {
            st.query(params![batch_limit])
        } else {
            st.query(params![&scan_pk, batch_limit])
        }
        .map_err(classify_external_sql_err)?;
        let rows = collect_bounded_rows(&mut q, payload_cols.len(), false, max_bytes)?;
        match rows.last() {
            None => Ok(None),
            Some(last) => {
                scan_pk = last.pk.clone();
                Ok(Some(rows))
            }
        }
    };
    sync_pk_fingerprint_paged(
        ctx,
        ext_conn,
        cfg,
        cursor,
        telemetry,
        &mut next_page,
        on_batch,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn sync_pk_fingerprint_paged<P, F>(
    ctx: &SyncTargetCtx<'_>,
    ext_conn: &Connection,
    cfg: &ExternalOpenConfig,
    cursor: &mut ExternalDbCursor,
    telemetry: &mut ExternalSyncTelemetry,
    next_page: &mut P,
    on_batch: &mut F,
) -> Result<ExternalSyncOutcome, RsvuError>
where
    P: FnMut(&Connection, usize, usize) -> Result<Option<Vec<ExternalRow>>, ExternalSqlErr>,
    F: FnMut(&Connection, &[ExternalRowChange]) -> Result<(), RsvuError>,
{
    let Some(pass_gen_u64) = compute_next_pass_gen(ctx, cursor)? else {
        return Ok(ExternalSyncOutcome::Deferred(ExternalSyncDeferReason::Busy));
    };
    let pass_gen = i64::try_from(pass_gen_u64).map_err(|_| RsvuError::Storage {
        category: "external_pk_gen",
        detail: "sync_gen overflow".to_owned(),
    })?;

    let max_rows = cfg.max_batch_rows.max(1);
    let max_bytes = cfg.max_batch_bytes.max(1024);
    let mut last_seen_pk = SqlKeyValue::None;

    loop {
        let ext_rows_opt = match run_short_read_tx(ext_conn, telemetry, |c| {
            next_page(c, max_rows, max_bytes)
        }) {
            Ok(v) => v,
            Err(ExternalSqlErr::Defer(reason)) => return Ok(ExternalSyncOutcome::Deferred(reason)),
            Err(ExternalSqlErr::Fatal(e)) => return Err(e),
        };
        let Some(ext_rows) = ext_rows_opt else {
            break;
        };
        if ext_rows.is_empty() {
            continue;
        }
        let end_pk = ext_rows.last().map(|r| r.pk.clone());

        let (batch_changes, unchanged_pks) = match classify_external_batch(ctx, &ext_rows) {
            Ok(v) => v,
            Err(RsvuError::SqliteBusy) => {
                return Ok(ExternalSyncOutcome::Deferred(ExternalSyncDeferReason::Busy));
            }
            Err(e) => return Err(e),
        };

        if !batch_changes.is_empty() {
            commit_pk_changes_with_nomem_shrink(
                ctx,
                &batch_changes,
                pass_gen,
                cursor,
                telemetry,
                on_batch,
            )?;
        }
        if !unchanged_pks.is_empty() {
            touch_unchanged_sync_gen_with_shrink(ctx, &unchanged_pks, pass_gen)?;
        }

        if let Some(pk) = end_pk {
            last_seen_pk = pk;
        }
        if cfg.inter_batch_pause_ms > 0 {
            thread::sleep(Duration::from_millis(cfg.inter_batch_pause_ms));
        }
    }

    if let Some(defer) = prune_stale_pks(ctx, pass_gen, max_rows, cursor, telemetry, on_batch)? {
        return Ok(defer);
    }

    cursor.last_pk = last_seen_pk;
    cursor.sync_gen = pass_gen_u64;
    persist_cursor_only(ctx, cursor)?;
    Ok(ExternalSyncOutcome::Completed)
}

fn compute_next_pass_gen(
    ctx: &SyncTargetCtx<'_>,
    cursor: &ExternalDbCursor,
) -> Result<Option<u64>, RsvuError> {
    let db_max = match ctx.pool.with_reader_timeout(ctx.timeout, |conn| {
        conn.query_row(
            "SELECT COALESCE(MAX(sync_gen), 0) FROM external_pk_state WHERE host = ?1 AND source_id = ?2",
            params![ctx.host, ctx.source_id.as_str()],
            |r| r.get::<_, i64>(0),
        )
        .map_err(map_sql_err)
    }) {
        Ok(v) => v,
        Err(RsvuError::SqliteBusy) => return Ok(None),
        Err(e) => return Err(e),
    };
    let db_max_u64 = u64::try_from(db_max.max(0)).unwrap_or(0);
    Ok(Some(db_max_u64.max(cursor.sync_gen).saturating_add(1)))
}

fn classify_external_batch(
    ctx: &SyncTargetCtx<'_>,
    ext_rows: &[ExternalRow],
) -> Result<(Vec<ExternalRowChange>, Vec<SqlKeyValue>), RsvuError> {
    ctx.pool.with_reader_timeout(ctx.timeout, |conn| {
        let mut st = conn
            .prepare_cached(
                "SELECT content_sha256 FROM external_pk_state
                 WHERE host = ?1 AND source_id = ?2 AND pk_kind = ?3 AND pk_int = ?4 AND pk_text = ?5",
            )
            .map_err(map_sql_err)?;
        let mut changes = Vec::new();
        let mut unchanged = Vec::new();
        for row in ext_rows {
            if matches!(row.pk, SqlKeyValue::None) {
                continue;
            }
            let (kind, pi, pt) = row.pk.sql_parts();
            let prev: Option<String> = st
                .query_row(params![ctx.host, ctx.source_id.as_str(), kind, pi, pt], |r| {
                    r.get(0)
                })
                .optional()
                .map_err(map_sql_err)?;
            match prev {
                None => changes.push(ExternalRowChange::Upsert(row.clone())),
                Some(old_sha) if old_sha != row.content_sha256 => {
                    changes.push(ExternalRowChange::Update(row.clone()));
                }
                Some(_) => unchanged.push(row.pk.clone()),
            }
        }
        Ok((changes, unchanged))
    })
}

fn touch_unchanged_sync_gen_with_shrink(
    ctx: &SyncTargetCtx<'_>,
    pks: &[SqlKeyValue],
    pass_gen: i64,
) -> Result<(), RsvuError> {
    let mut offset = 0_usize;
    let mut chunk_len = pks.len().max(1);
    while offset < pks.len() {
        let end = (offset + chunk_len).min(pks.len());
        let slice = &pks[offset..end];
        let res = ctx.pool.with_writer(|w| {
            let tx = w
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(map_sql_err)?;
            {
                let mut st = tx
                    .prepare_cached(
                        "UPDATE external_pk_state SET sync_gen = ?1
                         WHERE host = ?2 AND source_id = ?3 AND pk_kind = ?4 AND pk_int = ?5 AND pk_text = ?6",
                    )
                    .map_err(map_sql_err)?;
                for pk in slice {
                    let (k, i, t) = pk.sql_parts();
                    st.execute(params![pass_gen, ctx.host, ctx.source_id.as_str(), k, i, t])
                        .map_err(map_sql_err)?;
                }
            }
            tx.commit().map_err(map_sql_err)
        });
        match res {
            Ok(()) => offset = end,
            Err(RsvuError::SqliteNoMem { .. }) if slice.len() > 1 => {
                chunk_len = (slice.len() / 2).max(1);
            }
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

fn prune_stale_pks<F>(
    ctx: &SyncTargetCtx<'_>,
    pass_gen: i64,
    page_limit: usize,
    cursor: &mut ExternalDbCursor,
    telemetry: &mut ExternalSyncTelemetry,
    on_batch: &mut F,
) -> Result<Option<ExternalSyncOutcome>, RsvuError>
where
    F: FnMut(&Connection, &[ExternalRowChange]) -> Result<(), RsvuError>,
{
    let limit_i64 = i64::try_from(page_limit.max(1)).unwrap_or(i64::MAX);
    loop {
        let stale_pks = match ctx.pool.with_reader_timeout(ctx.timeout, |r| {
            load_stale_pks_page(r, ctx.host, ctx.source_id, pass_gen, limit_i64)
        }) {
            Ok(v) => v,
            Err(RsvuError::SqliteBusy) => {
                return Ok(Some(ExternalSyncOutcome::Deferred(
                    ExternalSyncDeferReason::Busy,
                )));
            }
            Err(e) => return Err(e),
        };
        if stale_pks.is_empty() {
            break;
        }
        let deletions: Vec<ExternalRowChange> = stale_pks
            .into_iter()
            .map(ExternalRowChange::Delete)
            .collect();
        commit_pk_changes_with_nomem_shrink(
            ctx, &deletions, pass_gen, cursor, telemetry, on_batch,
        )?;
    }
    Ok(None)
}

fn load_stale_pks_page(
    conn: &Connection,
    host: &str,
    source_id: &SourceId,
    pass_gen: i64,
    limit: i64,
) -> Result<Vec<SqlKeyValue>, RsvuError> {
    let mut st = conn
        .prepare_cached(
            "SELECT pk_kind, pk_int, pk_text FROM external_pk_state
             WHERE host = ?1 AND source_id = ?2 AND sync_gen < ?3
             LIMIT ?4",
        )
        .map_err(map_sql_err)?;
    let mut rows = st
        .query(params![host, source_id.as_str(), pass_gen, limit])
        .map_err(map_sql_err)?;
    let mut out = Vec::new();
    while let Some(r) = rows.next().map_err(map_sql_err)? {
        out.push(SqlKeyValue::from_sql_parts(
            r.get(0).map_err(map_sql_err)?,
            r.get(1).map_err(map_sql_err)?,
            r.get(2).map_err(map_sql_err)?,
        )?);
    }
    Ok(out)
}

fn commit_pk_changes_with_nomem_shrink<F>(
    ctx: &SyncTargetCtx<'_>,
    changes: &[ExternalRowChange],
    pass_gen: i64,
    cursor: &mut ExternalDbCursor,
    telemetry: &mut ExternalSyncTelemetry,
    on_batch: &mut F,
) -> Result<(), RsvuError>
where
    F: FnMut(&Connection, &[ExternalRowChange]) -> Result<(), RsvuError>,
{
    let mut offset = 0_usize;
    let mut chunk_len = changes.len().max(1);
    while offset < changes.len() {
        let end = (offset + chunk_len).min(changes.len());
        let slice = &changes[offset..end];
        let mut next_cursor = cursor.clone();
        let (upserts, updates, deletes) = count_change_kinds(slice);
        next_cursor.total_synced_rows = next_cursor.total_synced_rows.saturating_add(upserts);

        let res = commit_local_delta_with_state(ctx, slice, &next_cursor, on_batch, |tx, sc| {
            apply_pk_state_tx(tx, ctx.host, ctx.source_id, pass_gen, sc)
        });
        match res {
            Ok(()) => {
                *cursor = next_cursor;
                telemetry.batches_committed = telemetry.batches_committed.saturating_add(1);
                telemetry.rows_upserted = telemetry.rows_upserted.saturating_add(upserts);
                telemetry.rows_updated = telemetry.rows_updated.saturating_add(updates);
                telemetry.rows_deleted = telemetry.rows_deleted.saturating_add(deletes);
                offset = end;
            }
            Err(RsvuError::SqliteNoMem { .. }) if slice.len() > 1 => {
                chunk_len = (slice.len() / 2).max(1);
            }
            Err(err) => return Err(err),
        }
    }
    Ok(())
}

fn count_change_kinds(changes: &[ExternalRowChange]) -> (u64, u64, u64) {
    let (mut u, mut m, mut d) = (0_u64, 0_u64, 0_u64);
    for ch in changes {
        match ch {
            ExternalRowChange::Upsert(_) => u += 1,
            ExternalRowChange::Update(_) => m += 1,
            ExternalRowChange::Delete(_) => d += 1,
        }
    }
    (u, m, d)
}

fn apply_pk_state_tx(
    tx: &Transaction<'_>,
    host: &str,
    source_id: &SourceId,
    pass_gen: i64,
    changes: &[ExternalRowChange],
) -> Result<(), RsvuError> {
    let mut upsert_st = tx
        .prepare_cached(
            "INSERT INTO external_pk_state
             (host, source_id, pk_kind, pk_int, pk_text, content_sha256, sync_gen)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
             ON CONFLICT(host, source_id, pk_kind, pk_int, pk_text)
             DO UPDATE SET content_sha256 = excluded.content_sha256, sync_gen = excluded.sync_gen",
        )
        .map_err(map_sql_err)?;
    let mut del_st = tx
        .prepare_cached(
            "DELETE FROM external_pk_state
             WHERE host = ?1 AND source_id = ?2 AND pk_kind = ?3 AND pk_int = ?4 AND pk_text = ?5",
        )
        .map_err(map_sql_err)?;
    for ch in changes {
        match ch {
            ExternalRowChange::Upsert(r) | ExternalRowChange::Update(r) => {
                let (k, i, t) = r.pk.sql_parts();
                upsert_st
                    .execute(params![
                        host,
                        source_id.as_str(),
                        k,
                        i,
                        t,
                        &r.content_sha256,
                        pass_gen
                    ])
                    .map_err(map_sql_err)?;
            }
            ExternalRowChange::Delete(pk) => {
                let (k, i, t) = pk.sql_parts();
                del_st
                    .execute(params![host, source_id.as_str(), k, i, t])
                    .map_err(map_sql_err)?;
            }
        }
    }
    Ok(())
}

fn persist_cursor_only(
    ctx: &SyncTargetCtx<'_>,
    cursor: &ExternalDbCursor,
) -> Result<(), RsvuError> {
    let mut noop = |_conn: &Connection, _ch: &[ExternalRowChange]| Ok(());
    commit_local_delta_with_state(ctx, &[], cursor, &mut noop, |_, _| Ok(()))
}
