//! Unit & socket-level tests for `compare_semver`, `McpSessionCache`, and on-demand
//! reconnect + incompatible clean exit (`DRS-202`).
#![forbid(unsafe_code)]

use std::cmp::Ordering;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::Shutdown;
use std::os::unix::net::UnixStream;
use std::time::Duration;

use rsvu_core::RsvuError;
use rsvu_ipc::compare_semver;
use rsvu_ipc::mcp::{
    CoreReconnector, FatalReconnectReason, ForwarderConfig, JSONRPC_CORE_DISCONNECTED,
    JSONRPC_PROTOCOL_INCOMPATIBLE, McpSessionCache, ReconnectOutcome,
    run_poll_bridge_with_reconnect,
};

#[test]
fn semver_ordering_handles_upgrades_equalities_and_downgrade_checks() {
    assert_eq!(compare_semver("0.0.9", "0.1.0"), Ordering::Less);
    assert_eq!(compare_semver("0.1.0", "0.1.0"), Ordering::Equal);
    assert_eq!(compare_semver("0.1.1", "0.1.0"), Ordering::Greater);
    assert_eq!(compare_semver("1.0.0", "0.99.99"), Ordering::Greater);
    assert_eq!(compare_semver("0.2.0-rc1", "0.1.9"), Ordering::Greater);
}

#[test]
fn session_cache_captures_initialize_params_capabilities_and_initialized_flag() {
    let mut cache = McpSessionCache::default();
    cache.observe_host_frame(
        br#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{"roots":{}}}}"#,
    );
    cache.observe_core_response(
        br#"{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":"2025-06-18","capabilities":{"tools":{"listChanged":false}}}}"#,
    );
    cache.observe_host_frame(br#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#);

    assert!(cache.initialized_seen);
    assert_eq!(
        cache.negotiated_protocol_version.as_deref(),
        Some("2025-06-18")
    );
    assert_eq!(
        cache
            .negotiated_capabilities
            .as_ref()
            .map(|c| &c["tools"]["listChanged"]),
        Some(&serde_json::json!(false))
    );
    assert_eq!(
        cache
            .initialize_params
            .as_ref()
            .map(|p| &p["capabilities"]["roots"]),
        Some(&serde_json::json!({}))
    );
}

struct MockSequenceReconnector {
    outcomes: Vec<ReconnectOutcome>,
    observed_init_versions: Vec<Option<String>>,
}

impl CoreReconnector for MockSequenceReconnector {
    fn try_reconnect(&mut self, cache: &McpSessionCache) -> ReconnectOutcome {
        self.observed_init_versions
            .push(cache.negotiated_protocol_version.clone());
        if self.outcomes.is_empty() {
            ReconnectOutcome::TransientUnavailable
        } else {
            self.outcomes.remove(0)
        }
    }
}

#[test]
fn bridge_reconnects_on_next_request_without_replaying_old_inflight_and_exits_on_incompat()
-> Result<(), Box<dyn std::error::Error>> {
    let (mut host_w, host_r) = UnixStream::pair()?;
    let (stdout_r, stdout_w) = UnixStream::pair()?;
    let (core1_cli, mut core1_srv) = UnixStream::pair()?;
    let (core2_cli, mut core2_srv) = UnixStream::pair()?;
    let (diag_r, diag_w) = UnixStream::pair()?;

    let mut reconnector = MockSequenceReconnector {
        outcomes: vec![
            ReconnectOutcome::Reconnected {
                stream: core2_cli,
                trailing: Vec::new(),
            },
            ReconnectOutcome::FatalIncompatible(FatalReconnectReason::CapabilityChanged),
        ],
        observed_init_versions: Vec::new(),
    };

    let bridge = std::thread::spawn(move || {
        use std::os::fd::AsFd;
        run_poll_bridge_with_reconnect(
            &host_r,
            &stdout_w,
            Some(diag_w.as_fd()),
            core1_cli,
            &[],
            ForwarderConfig::default(),
            &mut reconnector,
        )
    });

    // Core #1: handle initialize + capture capabilities, then die mid-flight during request id=2.
    let mut c1_rdr = BufReader::new(core1_srv.try_clone()?);
    let mut out_rdr = BufReader::new(stdout_r);

    host_w.write_all(
        b"{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\",\"params\":{\"protocolVersion\":\"2025-06-18\"}}\n",
    )?;
    let mut line = String::new();
    let _ = c1_rdr.read_line(&mut line)?;
    core1_srv.write_all(
        b"{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"protocolVersion\":\"2025-06-18\",\"capabilities\":{\"tools\":{}}}}\n",
    )?;
    core1_srv.flush()?;

    line.clear();
    let _ = out_rdr.read_line(&mut line)?;

    host_w.write_all(b"{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}\n")?;
    line.clear();
    let _ = c1_rdr.read_line(&mut line)?;

    host_w.write_all(b"{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"ping\"}\n")?;
    line.clear();
    let _ = c1_rdr.read_line(&mut line)?;
    let _ = core1_srv.shutdown(Shutdown::Both);
    drop(core1_srv);

    // Expect single -32001 error for id=2.
    line.clear();
    let _ = out_rdr.read_line(&mut line)?;
    let v2: serde_json::Value = serde_json::from_str(&line)?;
    assert_eq!(v2["id"], 2);
    assert_eq!(v2["error"]["code"], JSONRPC_CORE_DISCONNECTED);

    // Send id=3 -> triggers Reconnected #1; core #2 MUST only receive id=3 (NEVER id=2!).
    let c2_thread = std::thread::spawn(move || -> Result<String, String> {
        let mut rdr = BufReader::new(core2_srv.try_clone().map_err(|e| e.to_string())?);
        let mut s = String::new();
        let _ = rdr.read_line(&mut s).map_err(|e| e.to_string())?;
        core2_srv
            .write_all(b"{\"jsonrpc\":\"2.0\",\"id\":3,\"result\":{\"reconnected\":true}}\n")
            .map_err(|e| e.to_string())?;
        let _ = core2_srv.flush();
        std::thread::sleep(Duration::from_millis(30));
        let _ = core2_srv.shutdown(Shutdown::Both);
        Ok(s)
    });

    host_w.write_all(b"{\"jsonrpc\":\"2.0\",\"id\":3,\"method\":\"ping\"}\n")?;
    line.clear();
    let _ = out_rdr.read_line(&mut line)?;
    let v3: serde_json::Value = serde_json::from_str(&line)?;
    assert_eq!(v3["id"], 3);
    assert_eq!(v3["result"]["reconnected"], true);
    let c2_seen = c2_thread.join().map_err(|_| "c2 join")??;
    assert!(c2_seen.contains("\"id\":3"), "unexpected frame: {c2_seen}");

    // Send id=4 after core #2 drops -> triggers FatalIncompatible -> -32004 + clean exit.
    host_w.write_all(b"{\"jsonrpc\":\"2.0\",\"id\":4,\"method\":\"ping\"}\n")?;
    line.clear();
    let _ = out_rdr.read_line(&mut line)?;
    let v4: serde_json::Value = serde_json::from_str(&line)?;
    assert_eq!(v4["id"], 4);
    assert_eq!(v4["error"]["code"], JSONRPC_PROTOCOL_INCOMPATIBLE);
    assert_eq!(v4["error"]["data"]["action"], "restart_client");

    let res = bridge.join().map_err(|_| "bridge join")?;
    assert!(matches!(res, Err(RsvuError::ProtocolMismatch { .. })));

    let mut diag_str = String::new();
    let mut dr = diag_r;
    let _ = dr.read_to_string(&mut diag_str)?;
    assert!(diag_str.contains("event=core_reconnected"));
    assert!(
        diag_str
            .contains("event=fatal_incompatible reason=capability_changed action=restart_client")
    );
    Ok(())
}

#[test]
fn deferred_cancelled_request_is_dropped_and_unnegotiated_init_does_not_duplicate()
-> Result<(), Box<dyn std::error::Error>> {
    let (mut host_w, host_r) = UnixStream::pair()?;
    let (stdout_r, stdout_w) = UnixStream::pair()?;
    let (core1_cli, core1_srv) = UnixStream::pair()?;
    let (core2_cli, mut core2_srv) = UnixStream::pair()?;

    let mut reconnector = MockSequenceReconnector {
        outcomes: vec![ReconnectOutcome::Reconnected {
            stream: core2_cli,
            trailing: Vec::new(),
        }],
        observed_init_versions: Vec::new(),
    };

    let bridge = std::thread::spawn(move || {
        run_poll_bridge_with_reconnect(
            &host_r,
            &stdout_w,
            None,
            core1_cli,
            &[],
            ForwarderConfig::default(),
            &mut reconnector,
        )
    });

    // Drop core #1 immediately before ANY initialize succeeded.
    let _ = core1_srv.shutdown(Shutdown::Both);
    drop(core1_srv);
    std::thread::sleep(Duration::from_millis(25));

    let c2_thread = std::thread::spawn(move || -> Result<Vec<serde_json::Value>, String> {
        let mut rdr = BufReader::new(core2_srv.try_clone().map_err(|e| e.to_string())?);
        let mut received = Vec::new();
        for _ in 0..2 {
            let mut s = String::new();
            let n = rdr.read_line(&mut s).map_err(|e| e.to_string())?;
            if n == 0 {
                break;
            }
            let v: serde_json::Value = serde_json::from_str(&s).map_err(|e| e.to_string())?;
            if v.get("method").and_then(serde_json::Value::as_str) == Some("initialize") {
                core2_srv
                    .write_all(
                        b"{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"protocolVersion\":\"2025-06-18\",\"capabilities\":{}}}\n",
                    )
                    .map_err(|e| e.to_string())?;
                let _ = core2_srv.flush();
            }
            received.push(v);
        }
        Ok(received)
    });

    // Send first initialize + request id=2 + immediate cancel(2) while disconnected.
    host_w.write_all(
        b"{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\",\"params\":{\"protocolVersion\":\"2025-06-18\"}}\n\
          {\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"ping\"}\n\
          {\"jsonrpc\":\"2.0\",\"method\":\"notifications/cancelled\",\"params\":{\"requestId\":2}}\n",
    )?;
    host_w.flush()?;

    let mut out_rdr = BufReader::new(stdout_r);
    let mut out_line = String::new();
    let _ = out_rdr.read_line(&mut out_line)?;
    let init_resp: serde_json::Value = serde_json::from_str(&out_line)?;
    assert_eq!(init_resp["id"], 1);

    drop(host_w);
    let _ = bridge.join().map_err(|_| "bridge join")??;
    let c2_msgs = c2_thread.join().map_err(|_| "c2 join")??;
    let init_count = c2_msgs
        .iter()
        .filter(|v| v.get("method").and_then(serde_json::Value::as_str) == Some("initialize"))
        .count();
    assert_eq!(
        init_count, 1,
        "initialize must not be replayed twice: {c2_msgs:?}"
    );
    let ping2_count = c2_msgs
        .iter()
        .filter(|v| v.get("method").and_then(serde_json::Value::as_str) == Some("ping"))
        .count();
    assert_eq!(
        ping2_count, 0,
        "cancelled deferred request id=2 must not run: {c2_msgs:?}"
    );
    Ok(())
}
