//! Bounded NDJSON framer, short-write outbound queues, and direction-isolated in-flight tracking.

use std::collections::{HashMap, VecDeque};

use super::jsonrpc::{Direction, JsonRpcId};
use crate::protocol::MAX_IPC_FRAME_BYTES;

/// Resource limits and queue thresholds for the thin MCP forwarder.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ForwarderConfig {
    /// Maximum allowed single NDJSON line length in bytes (`1 MiB` default).
    pub max_frame_bytes: usize,
    /// Soft outbound queue high-water mark pausing reads from the opposite peer.
    pub outbound_soft_bytes: usize,
    /// Hard outbound queue ceiling for normal data frames.
    pub outbound_hard_bytes: usize,
    /// Soft frame-count limit in an outbound queue before applying read backpressure.
    pub outbound_max_frames: usize,
    /// Reserved extra byte budget for control frames (`notifications/cancelled`, disconnect errors).
    pub control_reserve_bytes: usize,
    /// Reserved extra frame count for control frames.
    pub control_reserve_frames: usize,
    /// Maximum cancelled request IDs retained per direction to drop late responses.
    pub max_cancelled_history: usize,
}

impl Default for ForwarderConfig {
    fn default() -> Self {
        Self {
            max_frame_bytes: MAX_IPC_FRAME_BYTES,
            outbound_soft_bytes: MAX_IPC_FRAME_BYTES,
            outbound_hard_bytes: MAX_IPC_FRAME_BYTES * 2,
            outbound_max_frames: 256,
            control_reserve_bytes: 256 * 1024,
            control_reserve_frames: 256,
            max_cancelled_history: 4096,
        }
    }
}

/// Telemetry counters recorded across one forwarder session (strictly free of raw message text).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct BridgeSummary {
    /// Frames forwarded from stdio host to core daemon.
    pub host_to_core_frames: u64,
    /// Frames forwarded from core daemon to stdio host.
    pub core_to_host_frames: u64,
    /// `notifications/cancelled` frames observed.
    pub cancellations_forwarded: u64,
    /// Late responses arrived after cancellation and dropped silently.
    pub late_responses_dropped: u64,
    /// JSON-RPC `-32001` disconnect error frames synthesized to stdout.
    pub disconnect_errors_synthesized: u64,
    /// Duplicate or spurious responses dropped defensively.
    pub duplicate_responses_dropped: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum FramedLine {
    Complete(Vec<u8>),
    Oversized,
}

/// Incremental bounded NDJSON byte-stream framer supporting arbitrary byte slicing (`1..=4096`).
#[derive(Debug, Default)]
pub(crate) struct LineFramer {
    buf: Vec<u8>,
    discarding_oversized: bool,
}

impl LineFramer {
    pub(crate) fn push_bytes(&mut self, bytes: &[u8], max_frame_bytes: usize) -> Vec<FramedLine> {
        let mut out = Vec::new();
        let mut idx = 0_usize;
        while idx < bytes.len() {
            if self.discarding_oversized {
                if let Some(rel_nl) = bytes[idx..].iter().position(|&b| b == b'\n') {
                    idx += rel_nl + 1;
                    self.discarding_oversized = false;
                    self.buf.clear();
                    out.push(FramedLine::Oversized);
                } else {
                    idx = bytes.len();
                }
                continue;
            }
            if let Some(rel_nl) = bytes[idx..].iter().position(|&b| b == b'\n') {
                let seg = &bytes[idx..idx + rel_nl];
                let line_len = self.buf.len().saturating_add(seg.len()).saturating_add(1);
                if line_len > max_frame_bytes {
                    self.buf.clear();
                    self.buf.shrink_to(1024);
                    idx += rel_nl + 1;
                    out.push(FramedLine::Oversized);
                } else {
                    let mut line = Vec::with_capacity(self.buf.len() + seg.len() + 1);
                    line.extend_from_slice(&self.buf);
                    line.extend_from_slice(seg);
                    self.buf.clear();
                    idx += rel_nl + 1;
                    out.push(FramedLine::Complete(line));
                }
            } else {
                let rem = &bytes[idx..];
                if self.buf.len().saturating_add(rem.len()).saturating_add(1) > max_frame_bytes {
                    self.buf.clear();
                    self.buf.shrink_to(1024);
                    self.discarding_oversized = true;
                } else {
                    self.buf.extend_from_slice(rem);
                }
                idx = bytes.len();
            }
        }
        out
    }

    pub(crate) fn clear(&mut self) {
        self.buf.clear();
        self.discarding_oversized = false;
    }
}

/// Bounded FIFO byte queue supporting partial short-write continuation from `front_offset`.
#[derive(Debug, Default)]
pub struct OutboundQueue {
    frames: VecDeque<Vec<u8>>,
    front_offset: usize,
    total_bytes: usize,
}

impl OutboundQueue {
    /// Returns `true` when there are no queued bytes waiting to be flushed.
    pub fn is_empty(&self) -> bool {
        self.frames.is_empty()
    }

    /// Current remaining buffered bytes across all queued frames.
    pub fn total_bytes(&self) -> usize {
        self.total_bytes
    }

    /// Number of queued frames (including a partially written front frame).
    pub fn frame_count(&self) -> usize {
        self.frames.len()
    }

    /// Returns `true` when incoming reads from the source side should pause for backpressure.
    pub fn is_pressured(&self, cfg: &ForwarderConfig) -> bool {
        self.total_bytes >= cfg.outbound_soft_bytes || self.frames.len() >= cfg.outbound_max_frames
    }

    /// Returns the remaining contiguous slice of the front frame, if any.
    pub fn peek_front(&self) -> Option<&[u8]> {
        let front = self.frames.front()?;
        front.get(self.front_offset..)
    }

    /// Advances the front frame offset by `n` written bytes, popping completed frames.
    pub fn advance(&mut self, n: usize) {
        if n == 0 {
            return;
        }
        let mut remaining = n;
        while remaining > 0 {
            let Some(front) = self.frames.front() else {
                break;
            };
            let avail = front.len().saturating_sub(self.front_offset);
            if remaining < avail {
                self.front_offset += remaining;
                self.total_bytes = self.total_bytes.saturating_sub(remaining);
                break;
            }
            remaining -= avail;
            self.total_bytes = self.total_bytes.saturating_sub(avail);
            let _ = self.frames.pop_front();
            self.front_offset = 0;
        }
    }

    pub(crate) fn push_data(&mut self, frame: Vec<u8>, cfg: &ForwarderConfig) -> bool {
        if self.total_bytes.saturating_add(frame.len()) > cfg.outbound_hard_bytes
            && !self.frames.is_empty()
        {
            return false;
        }
        self.total_bytes = self.total_bytes.saturating_add(frame.len());
        self.frames.push_back(frame);
        true
    }

    pub(crate) fn push_control_reserved(&mut self, frame: Vec<u8>, cfg: &ForwarderConfig) -> bool {
        let max_bytes = cfg
            .outbound_hard_bytes
            .saturating_add(cfg.control_reserve_bytes);
        let max_frames = cfg
            .outbound_max_frames
            .saturating_add(cfg.control_reserve_frames);
        if (self.total_bytes.saturating_add(frame.len()) > max_bytes
            || self.frames.len() >= max_frames)
            && !self.frames.is_empty()
        {
            return false;
        }
        self.total_bytes = self.total_bytes.saturating_add(frame.len());
        self.frames.push_back(frame);
        true
    }

    pub(crate) fn push_control(&mut self, frame: Vec<u8>) {
        self.total_bytes = self.total_bytes.saturating_add(frame.len());
        self.frames.push_back(frame);
    }

    pub(crate) fn clear(&mut self) {
        self.frames.clear();
        self.front_offset = 0;
        self.total_bytes = 0;
    }
}

#[derive(Debug, Default)]
pub(crate) struct BoundedIdSet {
    entries: HashMap<JsonRpcId, u64>,
    order: VecDeque<(u64, JsonRpcId)>,
    next_seq: u64,
}

impl BoundedIdSet {
    pub(crate) fn insert(&mut self, id: JsonRpcId, limit: usize) {
        if limit == 0 {
            return;
        }
        let seq = self.next_seq;
        self.next_seq = self.next_seq.saturating_add(1);
        self.entries.insert(id.clone(), seq);
        self.order.push_back((seq, id));

        // Evict stale tombstones or oldest entries so `order.len()` stays strictly bounded.
        while self.entries.len() > limit {
            let Some((old_seq, old_id)) = self.order.pop_front() else {
                break;
            };
            if self.entries.get(&old_id).copied() == Some(old_seq) {
                let _ = self.entries.remove(&old_id);
            }
        }
        if self.order.len() > limit.saturating_mul(2) {
            self.order
                .retain(|(s, k)| self.entries.get(k).copied() == Some(*s));
        }
    }

    pub(crate) fn remove(&mut self, id: &JsonRpcId) -> bool {
        let removed = self.entries.remove(id).is_some();
        if removed && self.order.len() > self.entries.len().saturating_mul(2).saturating_add(16) {
            self.order
                .retain(|(s, k)| self.entries.get(k).copied() == Some(*s));
        }
        removed
    }

    pub(crate) fn contains(&self, id: &JsonRpcId) -> bool {
        self.entries.contains_key(id)
    }

    pub(crate) fn clear(&mut self) {
        self.entries.clear();
        self.order.clear();
    }
}

/// Direction-isolated tracker of in-flight JSON-RPC requests and recently cancelled IDs.
#[derive(Debug, Default)]
pub struct InFlightTracker {
    next_seq: u64,
    host_to_core: HashMap<JsonRpcId, u64>,
    core_to_host: HashMap<JsonRpcId, u64>,
    pub(crate) cancelled_host_to_core: BoundedIdSet,
    cancelled_core_to_host: BoundedIdSet,
}

impl InFlightTracker {
    /// Returns the number of currently pending `Host -> Core` requests.
    pub fn pending_host_to_core(&self) -> usize {
        self.host_to_core.len()
    }

    /// Returns the number of currently pending `Core -> Host` requests.
    pub fn pending_core_to_host(&self) -> usize {
        self.core_to_host.len()
    }

    pub(crate) fn track_request(&mut self, dir: Direction, id: JsonRpcId) -> bool {
        let map = match dir {
            Direction::HostToCore => {
                self.cancelled_host_to_core.remove(&id);
                &mut self.host_to_core
            }
            Direction::CoreToHost => {
                self.cancelled_core_to_host.remove(&id);
                &mut self.core_to_host
            }
        };
        if map.contains_key(&id) {
            return false;
        }
        let seq = self.next_seq;
        self.next_seq = self.next_seq.saturating_add(1);
        map.insert(id, seq);
        true
    }

    pub(crate) fn untrack_request(&mut self, dir: Direction, id: &JsonRpcId) {
        match dir {
            Direction::HostToCore => {
                let _ = self.host_to_core.remove(id);
            }
            Direction::CoreToHost => {
                let _ = self.core_to_host.remove(id);
            }
        }
    }

    pub(crate) fn cancel_request(&mut self, dir: Direction, id: &JsonRpcId, limit: usize) {
        match dir {
            Direction::HostToCore => {
                if self.host_to_core.remove(id).is_some() {
                    self.cancelled_host_to_core.insert(id.clone(), limit);
                }
            }
            Direction::CoreToHost => {
                if self.core_to_host.remove(id).is_some() {
                    self.cancelled_core_to_host.insert(id.clone(), limit);
                }
            }
        }
    }

    /// Resolves a response arriving in `response_dir` matching an original request in the
    /// opposite direction.
    pub(crate) fn resolve_response(
        &mut self,
        response_dir: Direction,
        id: &JsonRpcId,
    ) -> ResponseDisposition {
        match response_dir {
            Direction::CoreToHost => {
                if self.host_to_core.remove(id).is_some() {
                    ResponseDisposition::Forward
                } else if self.cancelled_host_to_core.remove(id) {
                    ResponseDisposition::DropLateCancelled
                } else {
                    ResponseDisposition::DropUnknown
                }
            }
            Direction::HostToCore => {
                if self.core_to_host.remove(id).is_some() {
                    ResponseDisposition::Forward
                } else if self.cancelled_core_to_host.remove(id) {
                    ResponseDisposition::DropLateCancelled
                } else {
                    ResponseDisposition::DropUnknown
                }
            }
        }
    }

    pub(crate) fn drain_host_pending_sorted(&mut self) -> Vec<JsonRpcId> {
        let mut entries: Vec<(u64, JsonRpcId)> = self
            .host_to_core
            .drain()
            .map(|(id, seq)| (seq, id))
            .collect();
        entries.sort_by_key(|(seq, _)| *seq);
        self.core_to_host.clear();
        self.cancelled_host_to_core.clear();
        self.cancelled_core_to_host.clear();
        entries.into_iter().map(|(_, id)| id).collect()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ResponseDisposition {
    Forward,
    DropLateCancelled,
    DropUnknown,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bounded_id_set_stays_bounded_under_repeated_remove_churn_and_reinsert() {
        let mut set = BoundedIdSet::default();
        for i in 0..10_000_i64 {
            let id = JsonRpcId::Int(i);
            set.insert(id.clone(), 16);
            assert!(set.remove(&id));
        }
        assert!(
            set.order.len() <= 32,
            "deque tombstones leaked: len={}",
            set.order.len()
        );

        // Generation safety: re-inserting ID 1 must NOT be evicted by an older tombstone.
        set.clear();
        let target = JsonRpcId::Int(1);
        set.insert(target.clone(), 4);
        assert!(set.remove(&target));
        set.insert(target.clone(), 4);
        for i in 2..=4 {
            set.insert(JsonRpcId::Int(i), 4);
        }
        assert!(set.contains(&target));
    }
}
