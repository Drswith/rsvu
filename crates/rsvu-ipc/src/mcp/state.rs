//! Deterministic zero-I/O state machine for full-duplex MCP stdio forwarding (`DRS-201`).

use std::collections::VecDeque;

use super::jsonrpc::{
    Direction, JSONRPC_INVALID_REQUEST, JsonRpcFrameKind, JsonRpcId, classify_jsonrpc_line,
    synthesize_disconnect_error_line, synthesize_incompatible_error_line,
    synthesize_jsonrpc_error_line, synthesize_protocol_error_line,
};
use super::queues::{
    BridgeSummary, ForwarderConfig, FramedLine, InFlightTracker, LineFramer, OutboundQueue,
    ResponseDisposition,
};
use super::session::{FatalReconnectReason, McpSessionCache};

/// Complete deterministic full-duplex state machine for MCP stdio <-> core forwarding.
pub struct McpForwarderState {
    config: ForwarderConfig,
    host_framer: LineFramer,
    core_framer: LineFramer,
    /// Outbound queue destined for the core daemon socket.
    pub core_out: OutboundQueue,
    /// Outbound queue destined for stdio `stdout`.
    pub host_out: OutboundQueue,
    /// Direction-isolated in-flight tracker.
    pub tracker: InFlightTracker,
    /// In-memory MCP `initialize` & capabilities cache for transparent reconnect.
    pub session_cache: McpSessionCache,
    /// Session counters.
    pub summary: BridgeSummary,
    stdin_eof: bool,
    core_disconnected: bool,
    stdout_closed: bool,
    reconnect_enabled: bool,
    fatal_exit: bool,
    deferred_reconnect_requests: VecDeque<(JsonRpcId, Vec<u8>)>,
}

impl McpForwarderState {
    /// Creates a fresh state machine with the supplied [`ForwarderConfig`].
    pub fn new(config: ForwarderConfig) -> Self {
        Self {
            config,
            host_framer: LineFramer::default(),
            core_framer: LineFramer::default(),
            core_out: OutboundQueue::default(),
            host_out: OutboundQueue::default(),
            tracker: InFlightTracker::default(),
            session_cache: McpSessionCache::default(),
            summary: BridgeSummary::default(),
            stdin_eof: false,
            core_disconnected: false,
            stdout_closed: false,
            reconnect_enabled: false,
            fatal_exit: false,
            deferred_reconnect_requests: VecDeque::new(),
        }
    }

    /// Enables deferring new `Host -> Core` requests after disconnect until `CoreReconnector`
    /// runs on demand.
    pub fn enable_reconnect(&mut self) {
        self.reconnect_enabled = true;
    }

    /// Returns `true` if one or more new host requests are awaiting core reconnection.
    pub fn has_deferred_reconnect_requests(&self) -> bool {
        !self.deferred_reconnect_requests.is_empty()
    }

    /// Returns `true` if a non-recoverable protocol/capability error ended the session.
    pub fn is_fatal_exit(&self) -> bool {
        self.fatal_exit
    }

    /// Returns `true` if `stdin` has reached EOF.
    pub fn is_stdin_eof(&self) -> bool {
        self.stdin_eof
    }

    /// Returns `true` if the core socket has disconnected.
    pub fn is_core_disconnected(&self) -> bool {
        self.core_disconnected
    }

    /// Marks `stdin` EOF.
    pub fn mark_stdin_eof(&mut self) {
        self.stdin_eof = true;
    }

    /// Marks `stdout` broken/closed (e.g. `EPIPE`).
    pub fn mark_stdout_closed(&mut self) {
        self.stdout_closed = true;
        self.host_out.clear();
    }

    /// Returns `true` if `poll` should watch `stdin` for readable bytes.
    pub fn should_poll_stdin(&self) -> bool {
        !self.stdin_eof
            && !self.stdout_closed
            && !self.fatal_exit
            && self.deferred_reconnect_requests.is_empty()
            && !self.core_out.is_pressured(&self.config)
            && !self.host_out.is_pressured(&self.config)
    }

    /// Returns `true` if `poll` should watch the core socket for readable bytes.
    pub fn should_poll_core_read(&self) -> bool {
        !self.core_disconnected && !self.stdout_closed && !self.host_out.is_pressured(&self.config)
    }

    /// Returns `true` if the bridge can terminate cleanly with all required output drained.
    pub fn is_finished(&self) -> bool {
        if self.stdout_closed {
            return true;
        }
        if !self.deferred_reconnect_requests.is_empty() {
            return false;
        }
        if self.fatal_exit {
            return self.host_out.is_empty();
        }
        if self.core_disconnected {
            return self.stdin_eof && self.host_out.is_empty();
        }
        self.stdin_eof
            && self.core_out.is_empty()
            && self.host_out.is_empty()
            && self.tracker.pending_host_to_core() == 0
            && self.tracker.pending_core_to_host() == 0
    }

    /// Feeds raw bytes received from the stdio host (`stdin`).
    pub fn on_host_bytes(&mut self, bytes: &[u8]) {
        let lines = self
            .host_framer
            .push_bytes(bytes, self.config.max_frame_bytes);
        for item in lines {
            match item {
                FramedLine::Oversized => {
                    self.host_out.push_control(synthesize_protocol_error_line(
                        JSONRPC_INVALID_REQUEST,
                        "MCP frame exceeds max_frame_bytes",
                    ));
                }
                FramedLine::Complete(line) => self.handle_host_line(line),
            }
        }
    }

    /// Feeds raw bytes received from the core daemon socket.
    pub fn on_core_bytes(&mut self, bytes: &[u8]) {
        if self.core_disconnected {
            return;
        }
        let lines = self
            .core_framer
            .push_bytes(bytes, self.config.max_frame_bytes);
        for item in lines {
            match item {
                FramedLine::Oversized => {
                    let _ = self.on_core_disconnect();
                    break;
                }
                FramedLine::Complete(line) => self.handle_core_line(line),
            }
        }
    }

    /// Transitions idempotently into core-disconnected state, clearing unsent core queue and
    /// synthesizing exactly one `-32001` error frame per still-pending `Host -> Core` request.
    pub fn on_core_disconnect(&mut self) -> usize {
        if self.core_disconnected {
            return 0;
        }
        self.core_disconnected = true;
        self.core_out.clear();
        self.core_framer.clear();
        let pending = self.tracker.drain_host_pending_sorted();
        let count = pending.len();
        for id in &pending {
            self.host_out
                .push_control(synthesize_disconnect_error_line(id));
        }
        self.summary.disconnect_errors_synthesized = self
            .summary
            .disconnect_errors_synthesized
            .saturating_add(u64::try_from(count).unwrap_or(u64::MAX));
        count
    }

    /// Resumes forwarding after [`super::session::CoreReconnector`] connects and restores MCP
    /// session state, submitting only the new host request(s) that triggered reconnection.
    pub fn on_core_reconnected(&mut self) {
        self.core_disconnected = false;
        let pending_new: Vec<(JsonRpcId, Vec<u8>)> =
            self.deferred_reconnect_requests.drain(..).collect();
        for (_, line) in pending_new {
            self.handle_host_line(line);
        }
    }

    /// Settles deferred request(s) with `-32001` when reconnect fails transiently.
    pub fn fail_deferred_as_disconnected(&mut self) -> usize {
        let pending: Vec<(JsonRpcId, Vec<u8>)> =
            self.deferred_reconnect_requests.drain(..).collect();
        let n = pending.len();
        for (id, _) in &pending {
            self.host_out
                .push_control(synthesize_disconnect_error_line(id));
        }
        self.summary.disconnect_errors_synthesized = self
            .summary
            .disconnect_errors_synthesized
            .saturating_add(u64::try_from(n).unwrap_or(u64::MAX));
        n
    }

    /// Settles deferred request(s) with `-32004` (`action: restart_client`) and marks fatal exit.
    pub fn fail_deferred_as_incompatible(&mut self, reason: FatalReconnectReason) {
        self.fatal_exit = true;
        let pending: Vec<(JsonRpcId, Vec<u8>)> =
            self.deferred_reconnect_requests.drain(..).collect();
        for (id, _) in &pending {
            self.host_out
                .push_control(synthesize_incompatible_error_line(id, reason.as_tag()));
        }
    }

    fn handle_host_line(&mut self, line: Vec<u8>) {
        if is_blank_line(&line) {
            return;
        }
        let kind = classify_jsonrpc_line(&line);
        if !self.core_disconnected
            && matches!(
                &kind,
                JsonRpcFrameKind::Request { method, .. } if method == "initialize"
            )
            || (!self.core_disconnected
                && matches!(
                    &kind,
                    JsonRpcFrameKind::Notification { method } if method == "notifications/initialized"
                ))
        {
            self.session_cache.observe_host_frame(&line);
        }
        match kind {
            JsonRpcFrameKind::Request { id, .. } => {
                if self.core_disconnected {
                    if self.reconnect_enabled {
                        self.deferred_reconnect_requests.push_back((id, line));
                    } else {
                        self.host_out
                            .push_control(synthesize_disconnect_error_line(&id));
                        self.summary.disconnect_errors_synthesized += 1;
                    }
                    return;
                }
                if !self
                    .tracker
                    .track_request(Direction::HostToCore, id.clone())
                {
                    self.host_out.push_control(synthesize_jsonrpc_error_line(
                        &id,
                        JSONRPC_INVALID_REQUEST,
                        "duplicate in-flight request id",
                    ));
                    return;
                }
                let mut framed = strip_cr_owned(line);
                framed.push(b'\n');
                if self.core_out.push_data(framed, &self.config) {
                    self.summary.host_to_core_frames += 1;
                } else {
                    self.tracker.untrack_request(Direction::HostToCore, &id);
                    self.host_out.push_control(synthesize_jsonrpc_error_line(
                        &id,
                        JSONRPC_INVALID_REQUEST,
                        "core outbound queue saturated",
                    ));
                }
            }
            JsonRpcFrameKind::CancelNotification { request_id } => {
                if let Some(ref target_id) = request_id {
                    self.deferred_reconnect_requests
                        .retain(|(id, _)| id != target_id);
                    self.tracker.cancel_request(
                        Direction::HostToCore,
                        target_id,
                        self.config.max_cancelled_history,
                    );
                }
                if !self.core_disconnected {
                    let mut framed = strip_cr_owned(line);
                    framed.push(b'\n');
                    if self.core_out.push_control_reserved(framed, &self.config) {
                        self.summary.cancellations_forwarded += 1;
                        self.summary.host_to_core_frames += 1;
                    }
                }
            }
            JsonRpcFrameKind::Notification { .. } => {
                if !self.core_disconnected {
                    let mut framed = strip_cr_owned(line);
                    framed.push(b'\n');
                    if self.core_out.push_data(framed, &self.config) {
                        self.summary.host_to_core_frames += 1;
                    }
                }
            }
            JsonRpcFrameKind::Response { id } => {
                match self.tracker.resolve_response(Direction::HostToCore, &id) {
                    ResponseDisposition::Forward => {
                        if !self.core_disconnected {
                            let mut framed = strip_cr_owned(line);
                            framed.push(b'\n');
                            // Tracked 1:1 responses are never dropped by data/reserve caps.
                            self.core_out.push_control(framed);
                            self.summary.host_to_core_frames += 1;
                        }
                    }
                    ResponseDisposition::DropLateCancelled => {
                        self.summary.late_responses_dropped += 1;
                    }
                    ResponseDisposition::DropUnknown => {
                        self.summary.duplicate_responses_dropped += 1;
                    }
                }
            }
            JsonRpcFrameKind::Invalid { code, reason } => {
                self.host_out
                    .push_control(synthesize_protocol_error_line(code, reason));
            }
        }
    }

    fn handle_core_line(&mut self, line: Vec<u8>) {
        if is_blank_line(&line) {
            return;
        }
        match classify_jsonrpc_line(&line) {
            JsonRpcFrameKind::Request { id, .. } => {
                if self
                    .tracker
                    .track_request(Direction::CoreToHost, id.clone())
                {
                    let mut framed = strip_cr_owned(line);
                    framed.push(b'\n');
                    if self.host_out.push_data(framed, &self.config) {
                        self.summary.core_to_host_frames += 1;
                    } else {
                        self.tracker.untrack_request(Direction::CoreToHost, &id);
                        self.core_out.push_control(synthesize_jsonrpc_error_line(
                            &id,
                            JSONRPC_INVALID_REQUEST,
                            "host outbound queue saturated",
                        ));
                    }
                }
            }
            JsonRpcFrameKind::CancelNotification { request_id } => {
                if let Some(ref target_id) = request_id {
                    self.tracker.cancel_request(
                        Direction::CoreToHost,
                        target_id,
                        self.config.max_cancelled_history,
                    );
                }
                let mut framed = strip_cr_owned(line);
                framed.push(b'\n');
                if self.host_out.push_control_reserved(framed, &self.config) {
                    self.summary.cancellations_forwarded += 1;
                    self.summary.core_to_host_frames += 1;
                }
            }
            JsonRpcFrameKind::Notification { .. } => {
                let mut framed = strip_cr_owned(line);
                framed.push(b'\n');
                if self.host_out.push_data(framed, &self.config) {
                    self.summary.core_to_host_frames += 1;
                }
            }
            JsonRpcFrameKind::Response { id } => {
                self.session_cache.observe_core_response(&line);
                match self.tracker.resolve_response(Direction::CoreToHost, &id) {
                    ResponseDisposition::Forward => {
                        let mut framed = strip_cr_owned(line);
                        framed.push(b'\n');
                        // Tracked 1:1 responses are never dropped by data/reserve caps.
                        self.host_out.push_control(framed);
                        self.summary.core_to_host_frames += 1;
                    }
                    ResponseDisposition::DropLateCancelled => {
                        self.summary.late_responses_dropped += 1;
                    }
                    ResponseDisposition::DropUnknown => {
                        self.summary.duplicate_responses_dropped += 1;
                    }
                }
            }
            JsonRpcFrameKind::Invalid { .. } => {
                // Ignore malformed core frames without crashing or leaking internal details.
            }
        }
    }

    /// Exposes whether `id` is currently tracked as cancelled (used in state-machine assertions).
    pub fn is_host_id_cancelled(&self, id: &JsonRpcId) -> bool {
        self.tracker.cancelled_host_to_core.contains(id)
    }
}

fn is_blank_line(line: &[u8]) -> bool {
    line.iter().all(|b| b.is_ascii_whitespace())
}

fn strip_cr_owned(mut line: Vec<u8>) -> Vec<u8> {
    if line.last() == Some(&b'\r') {
        let _ = line.pop();
    }
    line
}
