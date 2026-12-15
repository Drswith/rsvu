//! `SQLITE_NOMEM` detection, atomic rollback, cursor preservation, and batch-shrinking retry.

use rusqlite::{Connection, ErrorCode, Transaction, TransactionBehavior};

use rsvu_core::RsvuError;
use rsvu_sqlite_ffi::release_reclaimable_memory;

/// Summary of an incremental batch execution under `SQLITE_NOMEM` protection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BatchCommitStats {
    /// Total items committed across one or more shrunk sub-transactions.
    pub committed_items: usize,
    /// Number of transactions committed.
    pub transactions_committed: usize,
    /// Number of `SQLITE_NOMEM` shrink retries encountered and recovered.
    pub nomem_retries: usize,
}

/// Checks whether a `rusqlite::Error` represents `SQLITE_NOMEM`.
#[must_use]
pub fn is_sqlite_nomem(err: &rusqlite::Error) -> bool {
    matches!(
        err,
        rusqlite::Error::SqliteFailure(ffi_err, _)
            if ffi_err.code == ErrorCode::OutOfMemory
                || ffi_err.extended_code == rusqlite::ffi::SQLITE_NOMEM
    )
}

/// Commits `items` in bounded transactional chunks, rolling back and halving chunk size on `SQLITE_NOMEM`.
pub fn commit_chunks_with_nomem_retry<T, F>(
    conn: &mut Connection,
    items: &[T],
    initial_chunk_size: usize,
    max_shrink_retries: usize,
    mut apply_chunk: F,
) -> Result<BatchCommitStats, RsvuError>
where
    F: FnMut(&Transaction<'_>, &[T]) -> Result<(), rusqlite::Error>,
{
    if items.is_empty() {
        return Ok(BatchCommitStats {
            committed_items: 0,
            transactions_committed: 0,
            nomem_retries: 0,
        });
    }

    let mut committed_items = 0_usize;
    let mut transactions_committed = 0_usize;
    let mut nomem_retries = 0_usize;
    let mut chunk_size = initial_chunk_size.max(1).min(items.len());

    while committed_items < items.len() {
        let end = (committed_items + chunk_size).min(items.len());
        let slice = &items[committed_items..end];

        let tx = match conn.transaction_with_behavior(TransactionBehavior::Immediate) {
            Ok(tx) => tx,
            Err(e) if is_sqlite_nomem(&e) => {
                handle_nomem_backoff(
                    &mut chunk_size,
                    &mut nomem_retries,
                    max_shrink_retries,
                    committed_items,
                    items.len() - committed_items,
                )?;
                continue;
            }
            Err(e) => return Err(crate::schema::map_sql_err(e)),
        };

        match apply_chunk(&tx, slice) {
            Ok(()) => match tx.commit() {
                Ok(()) => {
                    committed_items += slice.len();
                    transactions_committed += 1;
                }
                Err(e) if is_sqlite_nomem(&e) => {
                    finalize_failed_tx(conn, Ok(()))?;
                    handle_nomem_backoff(
                        &mut chunk_size,
                        &mut nomem_retries,
                        max_shrink_retries,
                        committed_items,
                        items.len() - committed_items,
                    )?;
                }
                Err(e) => {
                    finalize_failed_tx(conn, Ok(()))?;
                    return Err(crate::schema::map_sql_err(e));
                }
            },
            Err(e) if is_sqlite_nomem(&e) => {
                let rb = tx.rollback();
                finalize_failed_tx(conn, rb)?;
                handle_nomem_backoff(
                    &mut chunk_size,
                    &mut nomem_retries,
                    max_shrink_retries,
                    committed_items,
                    items.len() - committed_items,
                )?;
            }
            Err(e) => {
                let rb = tx.rollback();
                finalize_failed_tx(conn, rb)?;
                return Err(crate::schema::map_sql_err(e));
            }
        }
    }

    Ok(BatchCommitStats {
        committed_items,
        transactions_committed,
        nomem_retries,
    })
}

fn finalize_failed_tx(
    conn: &Connection,
    explicit_rb: Result<(), rusqlite::Error>,
) -> Result<(), RsvuError> {
    finalize_failed_tx_with(conn, explicit_rb, |c| c.execute_batch("ROLLBACK;"))
}

fn finalize_failed_tx_with<R>(
    conn: &Connection,
    explicit_rb: Result<(), rusqlite::Error>,
    rollback_conn: R,
) -> Result<(), RsvuError>
where
    R: FnOnce(&Connection) -> Result<(), rusqlite::Error>,
{
    if let Err(err) = explicit_rb
        && !conn.is_autocommit()
    {
        return Err(RsvuError::Storage {
            category: "sqlite_rollback",
            detail: format!("transaction rollback failed while active: {err}"),
        });
    }
    if !conn.is_autocommit() {
        rollback_conn(conn).map_err(|e| RsvuError::Storage {
            category: "sqlite_rollback",
            detail: format!("fallback ROLLBACK failed: {e}"),
        })?;
    }
    if !conn.is_autocommit() {
        return Err(RsvuError::Storage {
            category: "sqlite_rollback",
            detail: "connection remained in non-autocommit transaction state".to_owned(),
        });
    }
    Ok(())
}

fn handle_nomem_backoff(
    chunk_size: &mut usize,
    nomem_retries: &mut usize,
    max_shrink_retries: usize,
    committed_items: usize,
    remaining_items: usize,
) -> Result<(), RsvuError> {
    let _ = release_reclaimable_memory(4 * 1024 * 1024);
    if *nomem_retries >= max_shrink_retries {
        return Err(RsvuError::SqliteNoMem {
            committed_items,
            remaining_items,
            retries: *nomem_retries,
        });
    }
    *nomem_retries += 1;
    *chunk_size = (*chunk_size / 2).max(1);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{MemoryBudget, StoragePool};
    use rsvu_core::ByteOffset;
    use rusqlite::params;

    #[derive(Clone, Copy)]
    struct FakeRecord {
        seq: i64,
        end_offset: ByteOffset,
    }

    fn seed_progress(pool: &StoragePool, offset: i64) -> Result<(), Box<dyn std::error::Error>> {
        pool.with_writer(|w| {
            w.execute(
                "INSERT INTO source_progress (
                    host, source_id, file_identity, byte_offset, fingerprint, parser_version, updated_at
                ) VALUES ('codex', 'src-1', 'inode-1', ?1, 'fp-0', 1, 1)",
                params![offset],
            )
            .map_err(crate::schema::map_sql_err)?;
            Ok(())
        })?;
        Ok(())
    }

    fn read_state(pool: &StoragePool) -> Result<(ByteOffset, i64), Box<dyn std::error::Error>> {
        let res = pool.with_reader(|r| {
            let raw: i64 = r
                .query_row(
                    "SELECT byte_offset FROM source_progress WHERE host = 'codex' AND source_id = 'src-1'",
                    [],
                    |row| row.get(0),
                )
                .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
            let cnt: i64 = r
                .query_row("SELECT COUNT(*) FROM messages", [], |row| row.get(0))
                .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
            Ok((ByteOffset::from_sqlite_i64(raw)?, cnt))
        })?;
        Ok(res)
    }

    fn write_records(tx: &Transaction<'_>, slice: &[FakeRecord]) -> Result<(), rusqlite::Error> {
        for rec in slice {
            tx.execute(
                "INSERT INTO messages (
                    host, source_id, session_id, message_id, repo_id, worktree_id,
                    turn_seq, role, created_at, byte_offset, byte_len,
                    content_hash, redacted_content, summary
                ) VALUES (
                    'codex', 'src-1', 'sess-1', ?1, 'repo-a', 'wt-a',
                    ?2, 'user', 1700000000, ?3, 128, 'h1', 'hello', 'hello'
                )
                ON CONFLICT(host, source_id, session_id, message_id) DO NOTHING",
                params![
                    format!("msg-{}", rec.seq),
                    rec.seq,
                    i64::try_from(rec.end_offset.as_u64()).unwrap_or(0)
                ],
            )?;
        }
        if let Some(last) = slice.last() {
            tx.execute(
                "UPDATE source_progress SET byte_offset = ?1
                 WHERE host = 'codex' AND source_id = 'src-1'",
                params![i64::try_from(last.end_offset.as_u64()).unwrap_or(0)],
            )?;
        }
        Ok(())
    }

    fn fake_records(n: i64) -> Vec<FakeRecord> {
        (1..=n)
            .map(|i| FakeRecord {
                seq: i,
                end_offset: ByteOffset::new(100 + u64::try_from(i).unwrap_or(0) * 50),
            })
            .collect()
    }

    #[test]
    fn injected_nomem_rolls_back_preserves_cursor_shrinks_and_replays_idempotently()
    -> Result<(), Box<dyn std::error::Error>> {
        let tmp = tempfile::tempdir()?;
        let pool = StoragePool::open(&tmp.path().join("nomem.db"), MemoryBudget::default())?;
        seed_progress(&pool, 100)?;
        let records = fake_records(8);

        let persistent_res = pool.with_writer(|w| {
            commit_chunks_with_nomem_retry(w, &records, 8, 2, |tx, slice| {
                write_records(tx, &slice[..1])?;
                Err(rusqlite::Error::SqliteFailure(
                    rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_NOMEM),
                    Some("injected persistent OOM".to_owned()),
                ))
            })
        });
        assert!(matches!(
            persistent_res,
            Err(RsvuError::SqliteNoMem {
                committed_items: 0,
                remaining_items: 8,
                retries: 2
            })
        ));
        assert_eq!(read_state(&pool)?, (ByteOffset::new(100), 0));

        let stats = pool.with_writer(|w| {
            commit_chunks_with_nomem_retry(w, &records, 8, 4, |tx, slice| {
                if slice.len() > 2 {
                    write_records(tx, &slice[..1])?;
                    return Err(rusqlite::Error::SqliteFailure(
                        rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_NOMEM),
                        Some("chunk too large".to_owned()),
                    ));
                }
                write_records(tx, slice)
            })
        })?;
        assert_eq!(stats.committed_items, 8);
        assert_eq!(stats.transactions_committed, 4);
        assert_eq!(stats.nomem_retries, 2);

        let replay =
            pool.with_writer(|w| commit_chunks_with_nomem_retry(w, &records, 8, 2, write_records))?;
        assert_eq!(replay.committed_items, 8);
        assert_eq!(read_state(&pool)?, (ByteOffset::new(500), 8));
        Ok(())
    }

    #[test]
    fn partial_commit_before_persistent_nomem_preserves_prefix_boundary_and_replays()
    -> Result<(), Box<dyn std::error::Error>> {
        let tmp = tempfile::tempdir()?;
        let pool = StoragePool::open(&tmp.path().join("partial.db"), MemoryBudget::default())?;
        seed_progress(&pool, 100)?;
        let records = fake_records(8);

        let err = pool.with_writer(|w| {
            commit_chunks_with_nomem_retry(w, &records, 2, 1, |tx, slice| {
                if slice[0].seq > 2 {
                    write_records(tx, &slice[..1])?;
                    return Err(rusqlite::Error::SqliteFailure(
                        rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_NOMEM),
                        Some("oom on second chunk".to_owned()),
                    ));
                }
                write_records(tx, slice)
            })
        });
        assert!(matches!(
            err,
            Err(RsvuError::SqliteNoMem {
                committed_items: 2,
                remaining_items: 6,
                retries: 1
            })
        ));
        assert_eq!(read_state(&pool)?, (ByteOffset::new(200), 2));

        let finish = pool.with_writer(|w| {
            commit_chunks_with_nomem_retry(w, &records[2..], 2, 1, write_records)
        })?;
        assert_eq!(finish.committed_items, 6);
        assert_eq!(read_state(&pool)?, (ByteOffset::new(500), 8));
        Ok(())
    }

    #[test]
    fn rollback_cleanup_failure_aborts_before_retry_leaving_no_silent_skip()
    -> Result<(), Box<dyn std::error::Error>> {
        let tmp = tempfile::tempdir()?;
        let pool = StoragePool::open(&tmp.path().join("rb-fail.db"), MemoryBudget::default())?;

        pool.with_writer(|w| {
            w.execute_batch("BEGIN IMMEDIATE;")
                .map_err(crate::schema::map_sql_err)?;
            assert!(!w.is_autocommit());
            finalize_failed_tx(w, Ok(()))?;
            assert!(w.is_autocommit());

            w.execute_batch("BEGIN IMMEDIATE;")
                .map_err(crate::schema::map_sql_err)?;
            let err = finalize_failed_tx_with(w, Ok(()), |_| {
                Err(rusqlite::Error::SqliteFailure(
                    rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_BUSY),
                    Some("simulated rollback failure".to_owned()),
                ))
            });
            assert!(matches!(
                err,
                Err(RsvuError::Storage {
                    category: "sqlite_rollback",
                    ..
                })
            ));
            finalize_failed_tx(w, Ok(()))?;
            assert!(w.is_autocommit());
            Ok(())
        })?;
        Ok(())
    }
}
