//! Debounced + bounded-delay filesystem event coalescer preventing write starvation.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

#[derive(Debug, Clone, Copy)]
struct PendingPath {
    first_seen: Instant,
    last_seen: Instant,
}

/// Coalesces bursty FSEvents updates per canonical path while enforcing a max coalesce ceiling.
#[derive(Debug)]
pub struct EventCoalescer {
    debounce_window: Duration,
    max_coalesce_delay: Duration,
    pending: BTreeMap<PathBuf, PendingPath>,
    raw_events: u64,
    flushed_batches: u64,
}

impl EventCoalescer {
    /// Creates a coalescer with `debounce_window` and starvation guard `max_coalesce_delay`.
    #[must_use]
    pub fn new(debounce_window: Duration, max_coalesce_delay: Duration) -> Self {
        let clamped_max = max_coalesce_delay.max(debounce_window);
        Self {
            debounce_window,
            max_coalesce_delay: clamped_max,
            pending: BTreeMap::new(),
            raw_events: 0,
            flushed_batches: 0,
        }
    }

    /// Records a path change observed at `now`.
    pub fn record(&mut self, path: &Path, now: Instant) {
        let normalized = normalize_watch_path(path);
        self.raw_events = self.raw_events.saturating_add(1);
        match self.pending.get_mut(&normalized) {
            Some(entry) => {
                entry.last_seen = now;
            }
            None => {
                self.pending.insert(
                    normalized,
                    PendingPath {
                        first_seen: now,
                        last_seen: now,
                    },
                );
            }
        }
    }

    /// True if any path is currently buffered waiting for debounce or max delay.
    #[must_use]
    pub fn has_pending(&self) -> bool {
        !self.pending.is_empty()
    }

    /// Returns all paths ready to flush at `now` (`debounce` elapsed OR `max_coalesce_delay` reached).
    pub fn poll_ready(&mut self, now: Instant) -> Vec<PathBuf> {
        let mut ready = Vec::new();
        for (path, entry) in &self.pending {
            let quiet_elapsed =
                now.saturating_duration_since(entry.last_seen) >= self.debounce_window;
            let cap_elapsed =
                now.saturating_duration_since(entry.first_seen) >= self.max_coalesce_delay;
            if quiet_elapsed || cap_elapsed {
                ready.push(path.clone());
            }
        }
        for p in &ready {
            self.pending.remove(p);
        }
        if !ready.is_empty() {
            self.flushed_batches = self.flushed_batches.saturating_add(1);
        }
        ready
    }

    /// Drains all currently pending paths immediately (used on graceful daemon shutdown).
    pub fn drain_all(&mut self) -> Vec<PathBuf> {
        let out: Vec<PathBuf> = self.pending.keys().cloned().collect();
        self.pending.clear();
        if !out.is_empty() {
            self.flushed_batches = self.flushed_batches.saturating_add(1);
        }
        out
    }

    /// Total raw events recorded so far.
    #[must_use]
    pub const fn raw_events(&self) -> u64 {
        self.raw_events
    }

    /// Total non-empty flushed batches produced so far.
    #[must_use]
    pub const fn flushed_batches(&self) -> u64 {
        self.flushed_batches
    }
}

/// Normalizes a path by canonicalizing it (or its parent + file_name when deleted/pending).
#[must_use]
pub fn normalize_watch_path(path: &Path) -> PathBuf {
    if let Ok(c) = fs::canonicalize(path) {
        return c;
    }
    if let (Some(parent), Some(name)) = (path.parent(), path.file_name())
        && let Ok(c_parent) = fs::canonicalize(parent)
    {
        return c_parent.join(name);
    }
    path.to_path_buf()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn coalesces_bursts_and_flushes_at_max_delay_ceiling() {
        let t0 = Instant::now();
        let mut c = EventCoalescer::new(Duration::from_millis(40), Duration::from_millis(120));
        let p = Path::new("/tmp/nonexistent-rsvu-coalescer/sess.jsonl");

        for step in 0..5_u64 {
            c.record(p, t0 + Duration::from_millis(step * 25));
            let ready = c.poll_ready(t0 + Duration::from_millis(step * 25));
            if step < 4 {
                assert!(ready.is_empty());
            }
        }
        let at_cap = c.poll_ready(t0 + Duration::from_millis(125));
        assert_eq!(at_cap.len(), 1);
        assert_eq!(c.raw_events(), 5);
        assert_eq!(c.flushed_batches(), 1);
    }
}
