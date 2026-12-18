//! Per-connection in-flight SQLite query cancellation registry (`InterruptHandle`).

use rusqlite::InterruptHandle;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

/// Cancellation state shared between a worker thread and the connection monitor loop.
pub(crate) struct InFlightEntry {
    pub cancel: Arc<AtomicBool>,
    interrupt: Mutex<Option<InterruptHandle>>,
}

impl InFlightEntry {
    fn new() -> Self {
        Self {
            cancel: Arc::new(AtomicBool::new(false)),
            interrupt: Mutex::new(None),
        }
    }

    pub fn attach_interrupt(&self, handle: InterruptHandle) {
        if let Ok(mut guard) = self.interrupt.lock() {
            if self.cancel.load(Ordering::Acquire) {
                handle.interrupt();
            }
            *guard = Some(handle);
        }
    }

    /// Detaches any stored SQLite interrupt handle before returning the connection to the pool.
    pub fn detach_interrupt(&self) {
        if let Ok(mut guard) = self.interrupt.lock() {
            *guard = None;
        }
    }

    pub fn trigger_cancel(&self) -> bool {
        let already = self.cancel.swap(true, Ordering::AcqRel);
        if let Ok(guard) = self.interrupt.lock()
            && let Some(ref handle) = *guard
        {
            handle.interrupt();
        }
        !already
    }
}

type InFlightMap = Arc<Mutex<HashMap<(u64, u64), Arc<InFlightEntry>>>>;

/// Thread-safe registry tracking active requests by `(conn_id, request_id)`.
#[derive(Default, Clone)]
pub(crate) struct InFlightRegistry {
    entries: InFlightMap,
}

impl InFlightRegistry {
    pub fn register(&self, conn_id: u64, request_id: u64) -> Arc<InFlightEntry> {
        let entry = Arc::new(InFlightEntry::new());
        if let Ok(mut guard) = self.entries.lock() {
            guard.insert((conn_id, request_id), Arc::clone(&entry));
        }
        entry
    }

    pub fn unregister(&self, conn_id: u64, request_id: u64) {
        if let Ok(mut guard) = self.entries.lock() {
            guard.remove(&(conn_id, request_id));
        }
    }

    /// Interrupts one explicit request (`IpcRequest::Cancel`).
    pub fn cancel_request(&self, conn_id: u64, target_request_id: u64) -> bool {
        let entry = self
            .entries
            .lock()
            .ok()
            .and_then(|g| g.get(&(conn_id, target_request_id)).cloned());
        entry.is_some_and(|e| e.trigger_cancel())
    }

    /// Interrupts ALL active requests belonging to `conn_id` on socket disconnect/EOF.
    pub fn cancel_connection(&self, conn_id: u64) -> usize {
        let matched: Vec<Arc<InFlightEntry>> = self
            .entries
            .lock()
            .map(|g| {
                g.iter()
                    .filter(|((cid, _), _)| *cid == conn_id)
                    .map(|(_, e)| Arc::clone(e))
                    .collect()
            })
            .unwrap_or_default();
        let mut newly_cancelled = 0_usize;
        for entry in matched {
            if entry.trigger_cancel() {
                newly_cancelled += 1;
            }
        }
        newly_cancelled
    }

    /// Returns total currently tracked in-flight requests across all connections.
    pub fn len(&self) -> usize {
        self.entries.lock().map(|g| g.len()).unwrap_or(0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detach_interrupt_prevents_late_cancel_after_release()
    -> Result<(), Box<dyn std::error::Error>> {
        let conn = rusqlite::Connection::open_in_memory()?;
        let reg = InFlightRegistry::default();
        let entry = reg.register(1, 1);
        let handle = conn.get_interrupt_handle();
        entry.attach_interrupt(handle);
        entry.detach_interrupt();
        assert!(reg.cancel_request(1, 1));
        // Subsequent query on the same connection is NOT interrupted.
        let val: i64 = conn.query_row(
            "WITH RECURSIVE cnt(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM cnt WHERE x < 5000) SELECT SUM(x) FROM cnt",
            [],
            |r| r.get(0),
        )?;
        assert!(val > 0);
        Ok(())
    }
}
