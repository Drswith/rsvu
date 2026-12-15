//! Bounded `O(batch_size)` PK-state streaming reconciliation & `SQLITE_NOMEM` shrink-retry (`DRS-204`).

use std::collections::BTreeMap;

use rusqlite::{Connection, OptionalExtension, Transaction, params};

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
    let mut last_seen_pk = SqlKeyValue::None;

    loop {
        let ext_rows = match run_short_read_tx(ext_conn, telemetry, |c| {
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
            collect_bounded_rows(&mut q, payload_cols.len(), false, cfg.max_batch_bytes)
        }) {
            Ok(v) => v,
            Err(ExternalSqlErr::Defer(reason)) => return Ok(ExternalSyncOutcome::Deferred(reason)),
            Err(ExternalSqlErr::Fatal(e)) => return Err(e),
        };

        let window_end = ext_rows.last().map(|r| r.pk.clone());
        let present_map: BTreeMap<SqlKeyValue, ()> =
            ext_rows.iter().map(|r| (r.pk.clone(), ())).collect();

        if let Some(defer) = prune_missing_pks_in_window(
            ctx,
            &scan_pk,
            window_end.as_ref(),
            &present_map,
            cfg.max_batch_rows.max(1),
            cursor,
            telemetry,
            on_batch,
        )? {
            return Ok(defer);
        }

        if ext_rows.is_empty() {
            break;
        }
        let batch_changes = classify_external_batch(ctx, &ext_rows)?;
        if !batch_changes.is_empty() {
            commit_pk_changes_with_nomem_shrink(ctx, &batch_changes, cursor, telemetry, on_batch)?;
        }

        if let Some(end_pk) = window_end {
            scan_pk = end_pk.clone();
            last_seen_pk = end_pk;
        }
    }

    cursor.last_pk = last_seen_pk;
    persist_cursor_only(ctx, cursor)?;
    Ok(ExternalSyncOutcome::Completed)
}

#[allow(clippy::too_many_arguments)]
fn prune_missing_pks_in_window<F>(
    ctx: &SyncTargetCtx<'_>,
    after_pk: &SqlKeyValue,
    up_to_pk: Option<&SqlKeyValue>,
    present_map: &BTreeMap<SqlKeyValue, ()>,
    page_limit: usize,
    cursor: &mut ExternalDbCursor,
    telemetry: &mut ExternalSyncTelemetry,
    on_batch: &mut F,
) -> Result<Option<ExternalSyncOutcome>, RsvuError>
where
    F: FnMut(&Connection, &[ExternalRowChange]) -> Result<(), RsvuError>,
{
    let mut page_after = after_pk.clone();
    let limit_i64 = i64::try_from(page_limit.max(1)).unwrap_or(i64::MAX);

    loop {
        let local_keys = match ctx.pool.with_reader_timeout(ctx.timeout, |r| {
            load_local_pks_window(r, ctx.host, ctx.source_id, &page_after, up_to_pk, limit_i64)
        }) {
            Ok(v) => v,
            Err(RsvuError::SqliteBusy) => {
                return Ok(Some(ExternalSyncOutcome::Deferred(
                    ExternalSyncDeferReason::Busy,
                )));
            }
            Err(e) => return Err(e),
        };
        if local_keys.is_empty() {
            break;
        }
        let Some(next_after) = local_keys.last().cloned() else {
            break;
        };
        let deletions: Vec<ExternalRowChange> = local_keys
            .into_iter()
            .filter(|k| !present_map.contains_key(k))
            .map(ExternalRowChange::Delete)
            .collect();
        if !deletions.is_empty() {
            commit_pk_changes_with_nomem_shrink(ctx, &deletions, cursor, telemetry, on_batch)?;
        }
        page_after = next_after;
    }
    Ok(None)
}

fn load_local_pks_window(
    conn: &Connection,
    host: &str,
    source_id: &SourceId,
    after_pk: &SqlKeyValue,
    up_to_pk: Option<&SqlKeyValue>,
    limit: i64,
) -> Result<Vec<SqlKeyValue>, RsvuError> {
    let (ak, ai, at) = after_pk.sql_parts();
    let mut out = Vec::new();
    match up_to_pk {
        Some(end_pk) => {
            let (ek, ei, et) = end_pk.sql_parts();
            let mut st = conn
                .prepare(
                    "SELECT pk_kind, pk_int, pk_text FROM external_pk_state
                     WHERE host = ?1 AND source_id = ?2
                       AND (pk_kind > ?3 OR (pk_kind = ?3 AND ((?3 = 1 AND pk_int > ?4) OR (?3 = 2 AND pk_text > ?5))))
                       AND (pk_kind < ?6 OR (pk_kind = ?6 AND ((?6 = 1 AND pk_int <= ?7) OR (?6 = 2 AND pk_text <= ?8))))
                     ORDER BY pk_kind ASC, pk_int ASC, pk_text ASC
                     LIMIT ?9",
                )
                .map_err(map_sql_err)?;
            let mut rows = st
                .query(params![
                    host,
                    source_id.as_str(),
                    ak,
                    ai,
                    at,
                    ek,
                    ei,
                    et,
                    limit
                ])
                .map_err(map_sql_err)?;
            while let Some(r) = rows.next().map_err(map_sql_err)? {
                out.push(SqlKeyValue::from_sql_parts(
                    r.get(0).map_err(map_sql_err)?,
                    r.get(1).map_err(map_sql_err)?,
                    r.get(2).map_err(map_sql_err)?,
                )?);
            }
        }
        None => {
            let mut st = conn
                .prepare(
                    "SELECT pk_kind, pk_int, pk_text FROM external_pk_state
                     WHERE host = ?1 AND source_id = ?2
                       AND (pk_kind > ?3 OR (pk_kind = ?3 AND ((?3 = 1 AND pk_int > ?4) OR (?3 = 2 AND pk_text > ?5))))
                     ORDER BY pk_kind ASC, pk_int ASC, pk_text ASC
                     LIMIT ?6",
                )
                .map_err(map_sql_err)?;
            let mut rows = st
                .query(params![host, source_id.as_str(), ak, ai, at, limit])
                .map_err(map_sql_err)?;
            while let Some(r) = rows.next().map_err(map_sql_err)? {
                out.push(SqlKeyValue::from_sql_parts(
                    r.get(0).map_err(map_sql_err)?,
                    r.get(1).map_err(map_sql_err)?,
                    r.get(2).map_err(map_sql_err)?,
                )?);
            }
        }
    }
    Ok(out)
}

fn classify_external_batch(
    ctx: &SyncTargetCtx<'_>,
    ext_rows: &[ExternalRow],
) -> Result<Vec<ExternalRowChange>, RsvuError> {
    ctx.pool.with_reader_timeout(ctx.timeout, |conn| {
        let mut st = conn
            .prepare_cached(
                "SELECT content_sha256 FROM external_pk_state
                 WHERE host = ?1 AND source_id = ?2 AND pk_kind = ?3 AND pk_int = ?4 AND pk_text = ?5",
            )
            .map_err(map_sql_err)?;
        let mut changes = Vec::new();
        for row in ext_rows {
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
                Some(_) => {}
            }
        }
        Ok(changes)
    })
}

fn commit_pk_changes_with_nomem_shrink<F>(
    ctx: &SyncTargetCtx<'_>,
    changes: &[ExternalRowChange],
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
            apply_pk_state_tx(tx, ctx.host, ctx.source_id, sc)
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
    changes: &[ExternalRowChange],
) -> Result<(), RsvuError> {
    let mut upsert_st = tx
        .prepare_cached(
            "INSERT INTO external_pk_state (host, source_id, pk_kind, pk_int, pk_text, content_sha256)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT(host, source_id, pk_kind, pk_int, pk_text)
             DO UPDATE SET content_sha256 = excluded.content_sha256",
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
                        &r.content_sha256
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
