//! `proptest` state-machine & chunked framing invariants for the zero-Tokio MCP forwarder (`DRS-201`).
#![forbid(unsafe_code)]

use std::collections::{HashMap, HashSet};

use proptest::prelude::*;
use rsvu_ipc::mcp::{
    ForwarderConfig, JSONRPC_CORE_DISCONNECTED, JsonRpcFrameKind, JsonRpcId, McpForwarderState,
    OutboundQueue, classify_jsonrpc_line,
};

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum TestId {
    Int(i64),
    Str(String),
}

impl TestId {
    fn to_json_id(&self) -> JsonRpcId {
        match self {
            Self::Int(i) => JsonRpcId::Int(*i),
            Self::Str(s) => JsonRpcId::String(s.clone()),
        }
    }

    fn to_json_val(&self) -> serde_json::Value {
        match self {
            Self::Int(i) => serde_json::Value::Number((*i).into()),
            Self::Str(s) => serde_json::Value::String(s.clone()),
        }
    }
}

#[derive(Debug, Clone)]
enum SimOp {
    HostReq(TestId),
    HostCancel(TestId),
    HostNotify(u16),
    CoreReq(TestId),
    CoreCancel(TestId),
    CoreNotify(u16),
    CoreRespond(TestId),
    HostRespond(TestId),
    DisconnectCore,
}

fn arb_test_id() -> impl Strategy<Value = TestId> {
    prop_oneof![
        (1_i64..=6_i64).prop_map(TestId::Int),
        (1_u8..=4_u8).prop_map(|n| TestId::Str(format!("id-{n}"))),
    ]
}

fn arb_sim_op() -> impl Strategy<Value = SimOp> {
    prop_oneof![
        3 => arb_test_id().prop_map(SimOp::HostReq),
        2 => arb_test_id().prop_map(SimOp::HostCancel),
        1 => any::<u16>().prop_map(SimOp::HostNotify),
        2 => arb_test_id().prop_map(SimOp::CoreReq),
        1 => arb_test_id().prop_map(SimOp::CoreCancel),
        1 => any::<u16>().prop_map(SimOp::CoreNotify),
        3 => arb_test_id().prop_map(SimOp::CoreRespond),
        2 => arb_test_id().prop_map(SimOp::HostRespond),
        1 => Just(SimOp::DisconnectCore),
    ]
}

fn drain_queue_short_writes(
    q: &mut OutboundQueue,
    chunk_sizes: &[usize],
    cursor: &mut usize,
) -> Vec<Vec<u8>> {
    let mut raw = Vec::new();
    while let Some(front) = q.peek_front() {
        let step = chunk_sizes[*cursor % chunk_sizes.len()].max(1);
        *cursor = cursor.wrapping_add(1);
        let take = front.len().min(step);
        raw.extend_from_slice(&front[..take]);
        q.advance(take);
    }
    raw.split(|&b| b == b'\n')
        .filter(|s| !s.is_empty())
        .map(|s| s.to_vec())
        .collect()
}

fn feed_chunked(
    bytes: &[u8],
    chunk_sizes: &[usize],
    cursor: &mut usize,
    mut sink: impl FnMut(&[u8]),
) {
    let mut pos = 0_usize;
    while pos < bytes.len() {
        let step = chunk_sizes[*cursor % chunk_sizes.len()].clamp(1, 4096);
        *cursor = cursor.wrapping_add(1);
        let end = (pos + step).min(bytes.len());
        sink(&bytes[pos..end]);
        pos = end;
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(96))]

    #[test]
    fn prop_chunked_duplex_cancel_same_id_and_disconnect_synthesis(
        ops in prop::collection::vec(arb_sim_op(), 5..60),
        chunk_sizes in prop::collection::vec(1_usize..=4096_usize, 8..64),
        write_sizes in prop::collection::vec(1_usize..=64_usize, 8..64),
    ) {
        let mut state = McpForwarderState::new(ForwarderConfig::default());
        let mut read_cur = 0_usize;
        let mut write_cur = 0_usize;

        let mut host_pending: HashSet<TestId> = HashSet::new();
        let mut core_pending: HashSet<TestId> = HashSet::new();
        let mut disconnected = false;

        let mut delivered_host_resps: HashMap<TestId, usize> = HashMap::new();
        let mut synth_disconnect_errors: HashMap<TestId, usize> = HashMap::new();
        let mut core_to_host_reqs_seen: usize = 0;

        for op in ops {
            match op {
                SimOp::HostReq(id) => {
                    if !disconnected && host_pending.contains(&id) {
                        continue;
                    }
                    let line = format!(
                        "{{\"jsonrpc\":\"2.0\",\"id\":{},\"method\":\"tools/call\"}}\n",
                        id.to_json_val()
                    );
                    if !disconnected {
                        host_pending.insert(id.clone());
                    }
                    feed_chunked(line.as_bytes(), &chunk_sizes, &mut read_cur, |c| {
                        state.on_host_bytes(c);
                    });
                    if disconnected {
                        let out = drain_queue_short_writes(&mut state.host_out, &write_sizes, &mut write_cur);
                        prop_assert_eq!(out.len(), 1);
                        let v: serde_json::Value = serde_json::from_slice(&out[0])
                            .map_err(|e| TestCaseError::fail(e.to_string()))?;
                        prop_assert_eq!(&v["id"], &id.to_json_val());
                        prop_assert_eq!(v["error"]["code"].as_i64(), Some(JSONRPC_CORE_DISCONNECTED));
                    } else {
                        let core_frames = drain_queue_short_writes(&mut state.core_out, &write_sizes, &mut write_cur);
                        prop_assert_eq!(core_frames.len(), 1);
                    }
                }
                SimOp::HostCancel(id) => {
                    let was_pending = host_pending.remove(&id);
                    let line = format!(
                        "{{\"jsonrpc\":\"2.0\",\"method\":\"notifications/cancelled\",\"params\":{{\"requestId\":{}}}}}\n",
                        id.to_json_val()
                    );
                    feed_chunked(line.as_bytes(), &chunk_sizes, &mut read_cur, |c| {
                        state.on_host_bytes(c);
                    });
                    if was_pending && !disconnected {
                        prop_assert!(state.is_host_id_cancelled(&id.to_json_id()));
                    }
                    // Cancellation of host->core NEVER removes same-ID core->host requests.
                    prop_assert_eq!(state.tracker.pending_core_to_host(), core_pending.len());
                    let _ = drain_queue_short_writes(&mut state.core_out, &write_sizes, &mut write_cur);
                }
                SimOp::HostNotify(seq) => {
                    let line = format!(
                        "{{\"jsonrpc\":\"2.0\",\"method\":\"notifications/progress\",\"params\":{{\"n\":{seq}}}}}\n"
                    );
                    feed_chunked(line.as_bytes(), &chunk_sizes, &mut read_cur, |c| {
                        state.on_host_bytes(c);
                    });
                    let out = drain_queue_short_writes(&mut state.host_out, &write_sizes, &mut write_cur);
                    prop_assert!(out.is_empty(), "notifications must never trigger stdout responses");
                    let _ = drain_queue_short_writes(&mut state.core_out, &write_sizes, &mut write_cur);
                }
                SimOp::CoreReq(id) => {
                    if disconnected || core_pending.contains(&id) {
                        continue;
                    }
                    core_pending.insert(id.clone());
                    let line = format!(
                        "{{\"jsonrpc\":\"2.0\",\"id\":{},\"method\":\"roots/list\"}}\n",
                        id.to_json_val()
                    );
                    feed_chunked(line.as_bytes(), &chunk_sizes, &mut read_cur, |c| {
                        state.on_core_bytes(c);
                    });
                    let out = drain_queue_short_writes(&mut state.host_out, &write_sizes, &mut write_cur);
                    prop_assert_eq!(out.len(), 1);
                    core_to_host_reqs_seen += 1;
                    let is_req = matches!(
                        classify_jsonrpc_line(&out[0]),
                        JsonRpcFrameKind::Request { .. }
                    );
                    prop_assert!(is_req);
                }
                SimOp::CoreCancel(id) => {
                    if disconnected {
                        continue;
                    }
                    core_pending.remove(&id);
                    let line = format!(
                        "{{\"jsonrpc\":\"2.0\",\"method\":\"notifications/cancelled\",\"params\":{{\"requestId\":{}}}}}\n",
                        id.to_json_val()
                    );
                    feed_chunked(line.as_bytes(), &chunk_sizes, &mut read_cur, |c| {
                        state.on_core_bytes(c);
                    });
                    // Core cancel of core->host NEVER cancels host->core same ID.
                    prop_assert_eq!(state.tracker.pending_host_to_core(), host_pending.len());
                    let _ = drain_queue_short_writes(&mut state.host_out, &write_sizes, &mut write_cur);
                }
                SimOp::CoreNotify(seq) => {
                    if disconnected {
                        continue;
                    }
                    let line = format!(
                        "{{\"jsonrpc\":\"2.0\",\"method\":\"notifications/tools/list_changed\",\"params\":{{\"n\":{seq}}}}}\n"
                    );
                    feed_chunked(line.as_bytes(), &chunk_sizes, &mut read_cur, |c| {
                        state.on_core_bytes(c);
                    });
                    let out = drain_queue_short_writes(&mut state.host_out, &write_sizes, &mut write_cur);
                    prop_assert_eq!(out.len(), 1);
                }
                SimOp::CoreRespond(id) => {
                    if disconnected {
                        continue;
                    }
                    let line = format!(
                        "{{\"jsonrpc\":\"2.0\",\"id\":{},\"result\":{{\"ok\":true}}}}\n",
                        id.to_json_val()
                    );
                    let was_expected = host_pending.remove(&id);
                    feed_chunked(line.as_bytes(), &chunk_sizes, &mut read_cur, |c| {
                        state.on_core_bytes(c);
                    });
                    let out = drain_queue_short_writes(&mut state.host_out, &write_sizes, &mut write_cur);
                    if was_expected {
                        prop_assert_eq!(out.len(), 1);
                        *delivered_host_resps.entry(id).or_insert(0) += 1;
                    } else {
                        // Cancelled or unknown late responses are silently dropped!
                        prop_assert!(out.is_empty());
                    }
                }
                SimOp::HostRespond(id) => {
                    let was_expected = core_pending.remove(&id);
                    let line = format!(
                        "{{\"jsonrpc\":\"2.0\",\"id\":{},\"result\":{{\"roots\":[]}}}}\n",
                        id.to_json_val()
                    );
                    feed_chunked(line.as_bytes(), &chunk_sizes, &mut read_cur, |c| {
                        state.on_host_bytes(c);
                    });
                    let core_frames = drain_queue_short_writes(&mut state.core_out, &write_sizes, &mut write_cur);
                    if was_expected && !disconnected {
                        prop_assert_eq!(core_frames.len(), 1);
                    } else {
                        prop_assert!(core_frames.is_empty());
                    }
                }
                SimOp::DisconnectCore => {
                    let expected_pending = host_pending.len();
                    let count = state.on_core_disconnect();
                    let out = drain_queue_short_writes(&mut state.host_out, &write_sizes, &mut write_cur);
                    if disconnected {
                        prop_assert_eq!(count, 0);
                        prop_assert!(out.is_empty());
                    } else {
                        disconnected = true;
                        prop_assert_eq!(count, expected_pending);
                        prop_assert_eq!(out.len(), expected_pending);
                        for raw in out {
                            let v: serde_json::Value = serde_json::from_slice(&raw)
                                .map_err(|e| TestCaseError::fail(e.to_string()))?;
                            prop_assert_eq!(v["error"]["code"].as_i64(), Some(JSONRPC_CORE_DISCONNECTED));
                            let parsed_id = JsonRpcId::from_value(&v["id"])
                                .ok_or_else(|| TestCaseError::fail("missing id in synthesized error"))?;
                            let key = match parsed_id {
                                JsonRpcId::Int(i) => TestId::Int(i),
                                JsonRpcId::String(s) => TestId::Str(s),
                                JsonRpcId::Uint(u) => TestId::Str(u.to_string()),
                            };
                            prop_assert!(host_pending.remove(&key), "synthesized error for unexpected id");
                            *synth_disconnect_errors.entry(key).or_insert(0) += 1;
                        }
                        prop_assert!(host_pending.is_empty());
                        core_pending.clear();
                    }
                }
            }
        }

        // Calling disconnect again at the end must never emit duplicates.
        if disconnected {
            prop_assert_eq!(state.on_core_disconnect(), 0);
            prop_assert!(state.host_out.is_empty());
        } else {
            let expected_count = host_pending.len();
            let count = state.on_core_disconnect();
            prop_assert_eq!(count, expected_count);
            let out = drain_queue_short_writes(&mut state.host_out, &write_sizes, &mut write_cur);
            prop_assert_eq!(out.len(), expected_count);
            for raw in out {
                let v: serde_json::Value = serde_json::from_slice(&raw)
                    .map_err(|e| TestCaseError::fail(e.to_string()))?;
                prop_assert_eq!(v["error"]["code"].as_i64(), Some(JSONRPC_CORE_DISCONNECTED));
            }
        }
        prop_assert!(synth_disconnect_errors.values().all(|&n| n == 1));
        let _ = core_to_host_reqs_seen;
    }

    #[test]
    fn prop_arbitrary_chunked_bytes_and_oversized_lines_never_panic_and_recover(
        junk in prop::collection::vec(any::<u8>(), 0..512),
        chunk_sizes in prop::collection::vec(1_usize..=4096_usize, 4..32),
    ) {
        let cfg = ForwarderConfig {
            max_frame_bytes: 256,
            ..ForwarderConfig::default()
        };
        let mut state = McpForwarderState::new(cfg);
        let mut cur = 0_usize;

        let mut payload = junk;
        payload.extend_from_slice(&vec![b'x'; 512]);
        payload.push(b'\n');
        payload.extend_from_slice(b"{\"jsonrpc\":\"2.0\",\"id\":77,\"method\":\"ping\"}\n");

        feed_chunked(&payload, &chunk_sizes, &mut cur, |c| state.on_host_bytes(c));

        let mut got_ping = false;
        while let Some(slice) = state.core_out.peek_front() {
            let line = slice.to_vec();
            let n = line.len();
            state.core_out.advance(n);
            if line.ends_with(b"\"id\":77,\"method\":\"ping\"}\n") {
                got_ping = true;
            }
        }
        prop_assert!(got_ping, "framer must recover cleanly after arbitrary bytes and oversized line");
    }
}

#[test]
fn core_to_host_saturation_rolls_back_tracking_while_control_reserve_accepts_cancel()
-> Result<(), Box<dyn std::error::Error>> {
    let cfg = ForwarderConfig {
        outbound_soft_bytes: 64,
        outbound_hard_bytes: 96,
        outbound_max_frames: 2,
        control_reserve_bytes: 256,
        control_reserve_frames: 4,
        ..ForwarderConfig::default()
    };
    let mut state = McpForwarderState::new(cfg);

    // Fill host_out above hard limit with first Core->Host request.
    state.on_core_bytes(
        b"{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"roots/list\",\"params\":{\"pad\":\"123456789012345678901234567890\"}}\n",
    );
    assert_eq!(state.tracker.pending_core_to_host(), 1);

    // Second Core->Host request exceeds host_out hard limit -> MUST roll back tracking & reply -32600.
    state.on_core_bytes(
        b"{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"roots/list\",\"params\":{\"pad\":\"12345678901234567890\"}}\n",
    );
    assert_eq!(state.tracker.pending_core_to_host(), 1);

    // Meanwhile control reserve STILL accepts a cancellation frame even though data is saturated.
    state.on_core_bytes(
        b"{\"jsonrpc\":\"2.0\",\"method\":\"notifications/cancelled\",\"params\":{\"requestId\":1}}\n",
    );
    assert_eq!(state.tracker.pending_core_to_host(), 0);
    Ok(())
}

#[test]
fn large_tracked_responses_are_never_dropped_under_small_max_queue_bytes()
-> Result<(), Box<dyn std::error::Error>> {
    let cfg = ForwarderConfig {
        outbound_soft_bytes: 4096,
        outbound_hard_bytes: 8192,
        ..ForwarderConfig::default()
    };
    let mut state = McpForwarderState::new(cfg);

    // Register two Host->Core requests (id=1, id=2) and two Core->Host requests (id=10, id=11).
    state.on_host_bytes(b"{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"ping\"}\n");
    state.on_host_bytes(b"{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"ping\"}\n");
    state.on_core_bytes(b"{\"jsonrpc\":\"2.0\",\"id\":10,\"method\":\"roots/list\"}\n");
    state.on_core_bytes(b"{\"jsonrpc\":\"2.0\",\"id\":11,\"method\":\"roots/list\"}\n");

    let mut cur = 0_usize;
    let _ = drain_queue_short_writes(&mut state.core_out, &[4096], &mut cur);
    let _ = drain_queue_short_writes(&mut state.host_out, &[4096], &mut cur);

    // Seed both outbound queues past outbound_hard_bytes (8192 B), then deliver 300 KiB tracked responses.
    let pad_small = "a".repeat(8000);
    let pad_300k = "b".repeat(300 * 1024);
    let core_resp_1 =
        format!("{{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{{\"p\":\"{pad_small}\"}}}}\n");
    let core_resp_2 =
        format!("{{\"jsonrpc\":\"2.0\",\"id\":2,\"result\":{{\"p\":\"{pad_300k}\"}}}}\n");
    state.on_core_bytes(core_resp_1.as_bytes());
    state.on_core_bytes(core_resp_2.as_bytes());

    let host_resp_10 =
        format!("{{\"jsonrpc\":\"2.0\",\"id\":10,\"result\":{{\"p\":\"{pad_small}\"}}}}\n");
    let host_resp_11 =
        format!("{{\"jsonrpc\":\"2.0\",\"id\":11,\"result\":{{\"p\":\"{pad_300k}\"}}}}\n");
    state.on_host_bytes(host_resp_10.as_bytes());
    state.on_host_bytes(host_resp_11.as_bytes());

    assert_eq!(state.tracker.pending_host_to_core(), 0);
    assert_eq!(state.tracker.pending_core_to_host(), 0);

    let host_frames = drain_queue_short_writes(&mut state.host_out, &[4096], &mut cur);
    assert_eq!(host_frames.len(), 2);
    let core_frames = drain_queue_short_writes(&mut state.core_out, &[4096], &mut cur);
    assert_eq!(core_frames.len(), 2);
    Ok(())
}
