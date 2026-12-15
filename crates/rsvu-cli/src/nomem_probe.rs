//! Real SQLite C-allocator OOM probe (`self-check --verify-nomem-guard`).

use rusqlite::TransactionBehavior;

use rsvu_core::{ByteOffset, RsvuError};
use rsvu_sqlite_ffi::{configure_and_verify_heap_limits, current_heap_limits};
use rsvu_storage::{StoragePool, is_sqlite_nomem};

struct HeapLimitGuard {
    restore_soft: u64,
    restore_hard: u64,
}

impl Drop for HeapLimitGuard {
    fn drop(&mut self) {
        let _ = configure_and_verify_heap_limits(self.restore_soft, self.restore_hard);
    }
}

pub(crate) fn verify_real_c_allocator_nomem_rollback(pool: &StoragePool) -> Result<(), RsvuError> {
    let budget = pool.budget();
    pool.with_writer(|w| {
        w.execute_batch(
            "CREATE TEMP TABLE IF NOT EXISTS _rsvu_nomem_probe (
                 id INTEGER PRIMARY KEY,
                 byte_offset INTEGER NOT NULL
             );
             INSERT OR REPLACE INTO temp._rsvu_nomem_probe (id, byte_offset) VALUES (1, 4096);",
        )
        .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;

        let tx = w
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        let updated_rows = tx
            .execute(
                "UPDATE temp._rsvu_nomem_probe SET byte_offset = 999999 WHERE id = 1",
                [],
            )
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        if updated_rows != 1 {
            return Err(RsvuError::SelfCheckFailed(format!(
                "expected 1 probe row updated in tx, got {updated_rows}"
            )));
        }
        let in_tx_val: i64 = tx
            .query_row(
                "SELECT byte_offset FROM temp._rsvu_nomem_probe WHERE id = 1",
                [],
                |r| r.get(0),
            )
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        if in_tx_val != 999_999 {
            return Err(RsvuError::SelfCheckFailed(format!(
                "expected updated probe value 999999 in tx, got {in_tx_val}"
            )));
        }

        let alloc_res = {
            let _guard = HeapLimitGuard {
                restore_soft: budget.soft_heap_limit_bytes,
                restore_hard: budget.hard_heap_limit_bytes,
            };
            let baseline_used = u64::try_from(current_heap_limits().memory_used_bytes.max(65_536))
                .unwrap_or(262_144);
            let tight_hard = baseline_used + 64 * 1024;
            let tight_soft = baseline_used + 32 * 1024;
            let _ = configure_and_verify_heap_limits(tight_soft, tight_hard)?;
            tx.query_row("SELECT length(hex(zeroblob(524288)));", [], |r| {
                r.get::<_, usize>(0)
            })
        };

        let _ = configure_and_verify_heap_limits(
            budget.soft_heap_limit_bytes,
            budget.hard_heap_limit_bytes,
        )?;

        let rb_res = tx.rollback();
        if !w.is_autocommit() {
            w.execute_batch("ROLLBACK;")
                .map_err(|e| RsvuError::SelfCheckFailed(format!("probe rollback failed: {e}")))?;
        }
        if !w.is_autocommit() {
            return Err(RsvuError::SelfCheckFailed(
                "writer connection failed to return to autocommit after OOM probe".to_owned(),
            ));
        }
        let _ = rb_res;

        match alloc_res {
            Err(ref e) if is_sqlite_nomem(e) => {}
            other => {
                return Err(RsvuError::SelfCheckFailed(format!(
                    "expected real SQLITE_NOMEM under tight hard limit, got {other:?}"
                )));
            }
        }

        let raw_cursor: i64 = w
            .query_row(
                "SELECT byte_offset FROM temp._rsvu_nomem_probe WHERE id = 1",
                [],
                |r| r.get(0),
            )
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        let preserved = ByteOffset::from_sqlite_i64(raw_cursor)?;
        if preserved != ByteOffset::new(4096) {
            return Err(RsvuError::SelfCheckFailed(format!(
                "cursor corrupted after OOM: expected 4096, got {}",
                preserved.as_u64()
            )));
        }

        w.execute_batch("DROP TABLE IF EXISTS temp._rsvu_nomem_probe;")
            .map_err(|e| RsvuError::SelfCheckFailed(e.to_string()))?;
        Ok(())
    })
}
