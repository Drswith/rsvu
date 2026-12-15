#!/usr/bin/env python3
"""Collect DRS-203 Stage 2.4 acceptance telemetry under `--release --locked`:
1) 17-way concurrent mcp-stdio cold-start -> single daemon + 60s idle footprint/CPU (< 100 MiB),
2) Hot/cold hook-prompt & search latency SLOs under 17-way residency (N >= 20),
3) 20x Project A online ingests vs Project B zero-reload cache isolation + fail-open,
4) Full workspace release test matrix + pre/post frozen corpus SHA-256 integrity.
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import re
import socket
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

TIME_REAL_RE = re.compile(
    r"([0-9]+(?:\.[0-9]+)?)\s+real\s+([0-9]+(?:\.[0-9]+)?)\s+user\s+([0-9]+(?:\.[0-9]+)?)\s+sys"
)
TIME_FP_RE = re.compile(r"([0-9]+)\s+peak memory footprint")


def pct(sorted_vals: list[float], p: float) -> float:
    if not sorted_vals:
        return 0.0
    idx = min(len(sorted_vals) - 1, max(0, int(((len(sorted_vals) - 1) * p) / 100.0)))
    return round(sorted_vals[idx], 3)


def verify_frozen_public(repo_root: Path) -> str:
    res = subprocess.run(
        ["bash", str(repo_root / "scripts/frozen/verify_frozen_v1.sh")],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    if res.returncode != 0:
        raise RuntimeError(f"Frozen verification failed:\n{res.stdout}\n{res.stderr}")
    m = re.search(r"tree_root_sha256=([0-9a-f]{64})", res.stdout)
    return m.group(1) if m else ""


def run_timed(cmd: list[str], *, env: dict[str, str], timeout: float = 30.0) -> tuple[int, str, dict[str, float]]:
    t0 = time.perf_counter()
    res = subprocess.run(
        ["/usr/bin/time", "-l", *cmd],
        env=env,
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
    )
    wall_py = (time.perf_counter() - t0) * 1000.0
    m_time = TIME_REAL_RE.search(res.stderr)
    m_fp = TIME_FP_RE.search(res.stderr)
    raw_real_ms = float(m_time.group(1)) * 1000.0 if m_time else 0.0
    return (
        res.returncode,
        res.stdout,
        {
            "wall_ms": round(raw_real_ms if raw_real_ms > 0.0 else wall_py, 3),
            "user_ms": round(float(m_time.group(2)) * 1000.0, 3) if m_time else 0.0,
            "sys_ms": round(float(m_time.group(3)) * 1000.0, 3) if m_time else 0.0,
            "peak_mib": round(float(m_fp.group(1)) / (1024.0 * 1024.0), 3) if m_fp else 0.0,
        },
    )


def summarize_timings(samples: list[dict[str, float]]) -> dict[str, Any]:
    walls = sorted(s["wall_ms"] for s in samples)
    peaks = sorted(s["peak_mib"] for s in samples)
    return {
        "runs": len(samples),
        "wall_ms_p50": pct(walls, 50.0),
        "wall_ms_p95": pct(walls, 95.0),
        "wall_ms_max": round(max(walls), 3) if walls else 0.0,
        "peak_footprint_mib_max": round(max(peaks), 3) if peaks else 0.0,
    }


def ipc_roundtrip(sock_path: Path, payload: dict[str, Any], req_id: int = 1) -> dict[str, Any]:
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as s:
        s.settimeout(5.0)
        s.connect(str(sock_path))
        f = s.makefile("rwb", buffering=0)
        hello = {
            "request_id": 1,
            "payload": {
                "op": "hello",
                "client_version": "0.1.0",
                "min_protocol": 1,
                "max_protocol": 1,
            },
        }
        f.write((json.dumps(hello) + "\n").encode("utf-8"))
        ack = json.loads(f.readline().decode("utf-8"))
        if ack.get("payload", {}).get("kind") != "hello_ack":
            raise RuntimeError(f"Unexpected hello response: {ack}")
        req = {"request_id": req_id + 1, "payload": payload}
        f.write((json.dumps(req) + "\n").encode("utf-8"))
        resp = json.loads(f.readline().decode("utf-8"))
        return resp


def count_daemons_for_rt(rt_dir: Path) -> list[int]:
    res = subprocess.run(
        ["pgrep", "-f", f"daemon --runtime-dir {rt_dir}"],
        capture_output=True,
        text=True,
        check=False,
    )
    pids = []
    for line in res.stdout.splitlines():
        line = line.strip()
        if line.isdigit():
            pids.append(int(line))
    return pids


def sample_footprint_and_cpu(daemon_pid: int, fwd_pids: list[int], out_json: Path) -> dict[str, Any]:
    all_pids = [daemon_pid, *fwd_pids]
    cmd = ["footprint", "-j", str(out_json)]
    for pid in all_pids:
        cmd.extend(["-p", str(pid)])
    res = subprocess.run(cmd, capture_output=True, text=True, check=False)
    if res.returncode != 0 or not out_json.exists():
        raise RuntimeError(f"footprint failed rc={res.returncode}: {res.stderr}")
    data = json.loads(out_json.read_text(encoding="utf-8"))
    by_pid: dict[int, int] = {}
    for pinfo in data.get("processes", []):
        pid = pinfo.get("pid")
        fp = int(pinfo.get("footprint", 0))
        if isinstance(pid, int) and fp > 0:
            by_pid[pid] = fp
    if daemon_pid not in by_pid or any(p not in by_pid for p in fwd_pids):
        raise RuntimeError(f"Missing footprint entries: got={sorted(by_pid)} expected={sorted(all_pids)}")

    ps_res = subprocess.run(
        ["ps", "-o", "pid=,pcpu=", "-p", ",".join(str(p) for p in all_pids)],
        capture_output=True,
        text=True,
        check=False,
    )
    if ps_res.returncode != 0:
        raise RuntimeError(f"ps failed: {ps_res.stderr}")
    cpu_by_pid: dict[int, float] = {}
    for line in ps_res.stdout.splitlines():
        parts = line.split()
        if len(parts) == 2 and parts[0].isdigit():
            cpu_by_pid[int(parts[0])] = float(parts[1])

    daemon_bytes = by_pid[daemon_pid]
    fwd_bytes_list = [by_pid[p] for p in fwd_pids]
    fwd_bytes_max = max(fwd_bytes_list)
    combined_bytes = daemon_bytes + sum(fwd_bytes_list)
    daemon_mib = daemon_bytes / (1024.0 * 1024.0)
    fwd_mibs = [b / (1024.0 * 1024.0) for b in fwd_bytes_list]
    combined_mib = combined_bytes / (1024.0 * 1024.0)
    return {
        "daemon_mib": round(daemon_mib, 3),
        "forwarders_mib_sum": round(sum(fwd_mibs), 3),
        "forwarder_mib_max": round(max(fwd_mibs), 3),
        "forwarder_bytes_max": fwd_bytes_max,
        "combined_mib": round(combined_mib, 3),
        "combined_bytes": combined_bytes,
        "daemon_cpu_pct": round(cpu_by_pid.get(daemon_pid, 0.0), 3),
        "forwarders_cpu_pct_sum": round(sum(cpu_by_pid.get(p, 0.0) for p in fwd_pids), 3),
    }


def run_acceptance(repo_root: Path, *, idle_ticks: int, runs: int) -> dict[str, Any]:
    if idle_ticks < 12:
        raise ValueError(f"idle_ticks must be >= 12 (60s steady window), got {idle_ticks}")
    if runs < 20:
        raise ValueError(f"runs must be >= 20 per AGENTS.md/DRS-193 §6, got {runs}")

    build_env = dict(os.environ)
    build_env.pop("RUSTUP_TOOLCHAIN", None)
    build_res = subprocess.run(
        ["cargo", "build", "--release", "--locked"],
        cwd=repo_root,
        env=build_env,
        capture_output=True,
        text=True,
        check=False,
    )
    if build_res.returncode != 0:
        raise RuntimeError(f"Release build failed:\n{build_res.stdout}\n{build_res.stderr}")

    rsvu_bin = repo_root / "target/release/rsvu"
    if not rsvu_bin.is_file():
        raise RuntimeError(f"Missing release binary: {rsvu_bin}")

    frozen = repo_root / "fixtures/frozen/v1"
    pre_sha = verify_frozen_public(repo_root)
    clean_env = dict(os.environ)

    with tempfile.TemporaryDirectory(prefix="rsvu_drs203_", ignore_cleanup_errors=True) as td:
        tmp = Path(td)
        ws_root = tmp / "ws"
        mat = subprocess.run(
            ["bash", str(frozen / "workspaces/materialize_git_skeleton.sh"), str(ws_root)],
            capture_output=True,
            text=True,
            check=True,
        )
        topo = json.loads(mat.stdout)
        mat_root = Path(topo["root"])
        proj_a = Path(topo["proj_a_main_order"])
        proj_a_billing = Path(topo["proj_a_main_billing"])
        proj_a_feat = Path(topo["proj_a_wt_feature"])
        proj_b = Path(topo["proj_b_independent"])

        db_path = tmp / "stage2.db"
        for rel, cwd_p in [
            ("project_a/wt_main/sess_a_001_decisions.jsonl", proj_a),
            ("project_a/wt_main/sess_a_002_lifecycle.jsonl", proj_a),
            ("project_a/wt_main/sess_a_003_traps.jsonl", proj_a),
            ("project_a/wt_main/sess_a_004_billing_sync.jsonl", proj_a_billing),
            ("project_a/wt_main/sess_a_005_cross_session_restore.jsonl", proj_a),
            ("project_a/wt_feature/sess_a_wt2_local.jsonl", proj_a_feat),
            ("project_b/wt_main/sess_b_001_baseline.jsonl", proj_b),
        ]:
            src = frozen / "sources/codex" / rel
            subprocess.run(
                [
                    str(rsvu_bin),
                    "ingest-codex",
                    "--db",
                    str(db_path),
                    "--file",
                    str(src),
                    "--cwd",
                    str(cwd_p),
                    "--source-id",
                    src.name,
                    "--path-remap",
                    f"/workspace={mat_root}",
                    "--mode",
                    "offline",
                ],
                env=clean_env,
                check=True,
                stdout=subprocess.DEVNULL,
            )

        rt_dir = tmp / "rt"
        sock_path = rt_dir / "rsvu.sock"
        pid_path = rt_dir / "daemon.pid"
        clients = (["cursor"] * 10) + (["codex"] * 6) + ["grok"]
        procs: list[subprocess.Popen[str]] = []

        try:
            for idx, host in enumerate(clients):
                p = subprocess.Popen(
                    [
                        str(rsvu_bin),
                        "mcp-stdio",
                        "--runtime-dir",
                        str(rt_dir),
                        "--spawn-db",
                        str(db_path),
                        "--cwd",
                        str(proj_a),
                        "--host",
                        host,
                        "--session",
                        f"s24-17-{idx}",
                        "--connect-timeout-ms",
                        "5000",
                    ],
                    env=clean_env,
                    stdin=subprocess.PIPE,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    text=True,
                )
                procs.append(p)

            for idx, p in enumerate(procs):
                assert p.stdin is not None and p.stdout is not None
                p.stdin.write(
                    json.dumps(
                        {
                            "jsonrpc": "2.0",
                            "id": 1,
                            "method": "initialize",
                            "params": {
                                "protocolVersion": "2025-03-26",
                                "capabilities": {},
                                "clientInfo": {"name": clients[idx]},
                            },
                        }
                    )
                    + "\n"
                )
                p.stdin.write(json.dumps({"jsonrpc": "2.0", "method": "notifications/initialized"}) + "\n")
                p.stdin.flush()

            for p in procs:
                assert p.stdout is not None
                line = p.stdout.readline()
                resp = json.loads(line)
                if resp.get("id") != 1 or "result" not in resp:
                    raise RuntimeError(f"Invalid init response from pid={p.pid}: {line}")

            daemon_pids = count_daemons_for_rt(rt_dir)
            daemon_pid_file = int(pid_path.read_text(encoding="utf-8").strip())
            if len(daemon_pids) != 1 or daemon_pids[0] != daemon_pid_file:
                raise RuntimeError(f"Expected 1 daemon pid={daemon_pid_file}, found {daemon_pids}")

            fwd_pids = [p.pid for p in procs]
            ticks: list[dict[str, Any]] = []
            for tick in range(idle_ticks):
                time.sleep(5.0)
                exited = [(p.pid, p.poll()) for p in procs if p.poll() is not None]
                if exited:
                    raise RuntimeError(f"Forwarder exited early at tick {tick}: {exited}")
                sample = sample_footprint_and_cpu(daemon_pid_file, fwd_pids, tmp / f"fp_{tick}.json")
                ticks.append(sample)

            steady_footprint = {
                "instances": len(procs),
                "daemon_instances": len(daemon_pids),
                "idle_ticks": len(ticks),
                "steady_window_sec": len(ticks) * 5,
                "daemon_mib_p50": pct(sorted(t["daemon_mib"] for t in ticks), 50.0),
                "daemon_mib_max": round(max(t["daemon_mib"] for t in ticks), 3),
                "forwarder_single_mib_max": round(max(t["forwarder_mib_max"] for t in ticks), 3),
                "forwarder_single_bytes_max": max(t["forwarder_bytes_max"] for t in ticks),
                "forwarders_sum_mib_max": round(max(t["forwarders_mib_sum"] for t in ticks), 3),
                "combined_footprint_mib_max": round(max(t["combined_mib"] for t in ticks), 3),
                "combined_footprint_bytes_max": max(t["combined_bytes"] for t in ticks),
                "daemon_idle_cpu_pct_mean": round(sum(t["daemon_cpu_pct"] for t in ticks) / len(ticks), 3),
                "forwarders_idle_cpu_pct_sum_mean": round(
                    sum(t["forwarders_cpu_pct_sum"] for t in ticks) / len(ticks), 3
                ),
            }

            # Latency under 17-way residency: hot hook-prompt, cold hook-prompt, search.
            audit_tmp = tmp / "audit.json"
            hot_cmd = [
                str(rsvu_bin),
                "hook-prompt",
                "--runtime-dir",
                str(rt_dir),
                "--cwd",
                str(proj_a),
                "--host",
                "codex",
                "--session",
                "s24-hot",
                "--prompt",
                "修改 packages/order/src/qual.rs 订单资格",
                "--audit-json",
                str(audit_tmp),
            ]
            rc_w, _, _ = run_timed(hot_cmd, env=clean_env)
            if rc_w != 0:
                raise RuntimeError("Hot hook warmup failed")

            hot_samples: list[dict[str, float]] = []
            for _ in range(runs):
                rc, _, metrics = run_timed(hot_cmd, env=clean_env)
                audit_doc = json.loads(audit_tmp.read_text(encoding="utf-8"))
                if rc != 0 or not audit_doc.get("cache_hit") or audit_doc.get("degraded_reason") is not None:
                    raise RuntimeError(f"Hot hook assertion failed: rc={rc}, audit={audit_doc}")
                hot_samples.append(metrics)

            cold_samples: list[dict[str, float]] = []
            for i in range(runs):
                cold_cmd = [
                    str(rsvu_bin),
                    "hook-prompt",
                    "--runtime-dir",
                    str(rt_dir),
                    "--cwd",
                    str(proj_a),
                    "--host",
                    "codex",
                    "--session",
                    "s24-cold",
                    "--prompt",
                    f"核验 packages/order/src/qual.rs 独立冷探针 #{i}",
                    "--audit-json",
                    str(audit_tmp),
                ]
                rc, _, metrics = run_timed(cold_cmd, env=clean_env)
                audit_doc = json.loads(audit_tmp.read_text(encoding="utf-8"))
                scanned = sum((audit_doc.get("audit") or {}).get("experience_rows_scanned", {}).values())
                if rc != 0 or audit_doc.get("cache_hit") or audit_doc.get("degraded_reason") is not None or scanned <= 0:
                    raise RuntimeError(f"Cold hook assertion failed: rc={rc}, audit={audit_doc}")
                cold_samples.append(metrics)

            search_cmd = [
                str(rsvu_bin),
                "search",
                "--runtime-dir",
                str(rt_dir),
                "--cwd",
                str(proj_a),
                "--host",
                "codex",
                "--session",
                "s24-search",
                "--query",
                "订单资格",
                "--limit",
                "5",
            ]
            rc_sw, _, _ = run_timed(search_cmd, env=clean_env)
            if rc_sw != 0:
                raise RuntimeError("Search warmup failed")
            search_samples: list[dict[str, float]] = []
            for _ in range(runs):
                rc, out, metrics = run_timed(search_cmd, env=clean_env)
                if rc != 0 or not json.loads(out).get("hits"):
                    raise RuntimeError(f"Search assertion failed: rc={rc}, out={out}")
                search_samples.append(metrics)

            # Isolation audit: warm B, do 20x online A ingests, then check 20x B hook-prompt has 0 reloads/scans.
            b_audit = tmp / "b_audit.json"
            b_cmd = [
                str(rsvu_bin),
                "hook-prompt",
                "--runtime-dir",
                str(rt_dir),
                "--cwd",
                str(proj_b),
                "--host",
                "codex",
                "--session",
                "s24-projb",
                "--prompt",
                "payment gateway cert",
                "--audit-json",
                str(b_audit),
            ]
            run_timed(b_cmd, env=clean_env)
            b_warm = json.loads(b_audit.read_text(encoding="utf-8"))
            if b_warm.get("degraded_reason") is not None:
                raise RuntimeError(f"Project B warmup degraded: {b_warm}")

            live_a_jsonl = tmp / "live_proj_a.jsonl"
            with live_a_jsonl.open("w", encoding="utf-8") as fh:
                fh.write(
                    json.dumps(
                        {
                            "timestamp": "2026-12-16T01:00:00Z",
                            "type": "session_meta",
                            "payload": {"session_id": "s-live-a", "cwd": str(proj_a)},
                        }
                    )
                    + "\n"
                )
            prev_offset = 0
            for idx in range(20):
                with live_a_jsonl.open("a", encoding="utf-8") as fh:
                    fh.write(
                        json.dumps(
                            {
                                "timestamp": f"2026-12-16T01:00:{idx + 1:02d}Z",
                                "role": "user",
                                "id": f"m-live-a-{idx}",
                                "content": f"拍板确认：订单隔离压测规则 #{idx} packages/order/live_{idx}.rs",
                            }
                        )
                        + "\n"
                    )
                ack = ipc_roundtrip(
                    sock_path,
                    {
                        "op": "ingest_hint",
                        "ctx": {"cwd": str(proj_a), "host": "codex", "session_id": "s-live-a"},
                        "file_path": str(live_a_jsonl),
                        "source_id": "live_proj_a.jsonl",
                        "mode": "online",
                    },
                    req_id=idx + 1,
                )
                ack_payload = ack.get("payload", {})
                committed_msgs = ack_payload.get("committed_messages", 0)
                committed_off = ack_payload.get("committed_offset", 0)
                if (
                    ack_payload.get("kind") != "ingest_ack"
                    or committed_msgs < 1
                    or committed_off <= prev_offset
                ):
                    raise RuntimeError(
                        f"Project A ingest_hint {idx} no-op or failed (prev_offset={prev_offset}): {ack}"
                    )
                prev_offset = committed_off

            b_cache_hits = 0
            b_nonzero_reloads = 0
            b_nonzero_scans = 0
            for _ in range(runs):
                rc, _, _ = run_timed(b_cmd, env=clean_env)
                b_doc = json.loads(b_audit.read_text(encoding="utf-8"))
                if rc != 0 or b_doc.get("degraded_reason") is not None:
                    raise RuntimeError(f"Project B audit run failed: {b_doc}")
                if b_doc.get("cache_hit"):
                    b_cache_hits += 1
                aud = b_doc.get("audit") or {}
                if sum(aud.get("cache_reloads_by_project", {}).values()) > 0:
                    b_nonzero_reloads += 1
                if sum(aud.get("experience_rows_scanned", {}).values()) > 0:
                    b_nonzero_scans += 1

            # Fail-open fast degradation when daemon unavailable.
            empty_rt = tmp / "empty_rt"
            empty_rt.mkdir()
            failopen_audit = tmp / "failopen.json"
            t_fo0 = time.perf_counter()
            fo_res = subprocess.run(
                [
                    str(rsvu_bin),
                    "hook-prompt",
                    "--runtime-dir",
                    str(empty_rt),
                    "--cwd",
                    str(proj_a),
                    "--host",
                    "codex",
                    "--session",
                    "s24-fo",
                    "--prompt",
                    "anything",
                    "--timeout-ms",
                    "120",
                    "--audit-json",
                    str(failopen_audit),
                ],
                env=clean_env,
                capture_output=True,
                text=True,
                timeout=5.0,
                check=False,
            )
            fo_elapsed_ms = round((time.perf_counter() - t_fo0) * 1000.0, 3)
            fo_doc = json.loads(failopen_audit.read_text(encoding="utf-8"))
            fo_in_proc_us = int(fo_doc.get("elapsed_us", 10**9))
            failopen_ok = (
                fo_res.returncode == 0
                and fo_res.stdout == ""
                and fo_doc.get("degraded_reason") == "daemon_unavailable"
                and fo_elapsed_ms < 250.0
                and fo_in_proc_us <= 120_000
            )
            if not failopen_ok:
                raise RuntimeError(
                    f"Fail-open check failed: rc={fo_res.returncode}, wall_ms={fo_elapsed_ms}, audit={fo_doc}"
                )

        finally:
            for p in procs:
                if p.stdin:
                    try:
                        p.stdin.close()
                    except OSError:
                        pass
            for p in procs:
                try:
                    p.wait(timeout=3.0)
                except subprocess.TimeoutExpired:
                    p.kill()
            if sock_path.exists():
                try:
                    ipc_roundtrip(sock_path, {"op": "drain_and_stop", "timeout_ms": 1500}, req_id=999)
                except Exception:
                    pass

    # Run complete workspace release test suite (covering all fault-injection & proptest matrices).
    test_env = dict(os.environ)
    test_env.pop("RUSTUP_TOOLCHAIN", None)
    rel_test = subprocess.run(
        ["cargo", "test", "--workspace", "--release", "--locked"],
        cwd=repo_root,
        env=test_env,
        capture_output=True,
        text=True,
        check=False,
    )
    if rel_test.returncode != 0:
        raise RuntimeError(f"Workspace release tests failed:\n{rel_test.stdout}\n{rel_test.stderr}")

    post_sha = verify_frozen_public(repo_root)
    hot_sum = summarize_timings(hot_samples)
    cold_sum = summarize_timings(cold_samples)
    search_sum = summarize_timings(search_samples)

    gates = {
        "minimum_sample_counts_met": (
            steady_footprint["idle_ticks"] >= 12
            and hot_sum["runs"] >= 20
            and cold_sum["runs"] >= 20
            and search_sum["runs"] >= 20
        ),
        "single_daemon_under_17way": steady_footprint["daemon_instances"] == 1,
        "forwarder_single_footprint_le_2_mib": (
            steady_footprint["forwarder_single_bytes_max"] <= 2 * 1024 * 1024
        ),
        "combined_footprint_lt_100_mib": (
            steady_footprint["combined_footprint_bytes_max"] < 100 * 1024 * 1024
        ),
        "hot_hook_p95_lt_30ms": hot_sum["wall_ms_p95"] < 30.0,
        "cold_hook_p95_lt_150ms": cold_sum["wall_ms_p95"] < 150.0,
        "search_p95_lt_80ms": search_sum["wall_ms_p95"] < 80.0,
        "project_b_zero_reloads_after_20x_project_a_writes": (
            b_cache_hits == runs and b_nonzero_reloads == 0 and b_nonzero_scans == 0
        ),
        "failopen_fast_degrade": failopen_ok,
        "release_test_matrix_passed": rel_test.returncode == 0,
        "frozen_sha_unchanged": pre_sha == post_sha and len(pre_sha) == 64,
    }
    all_passed = all(gates.values())
    if not all_passed:
        raise RuntimeError(f"Stage 2 gates failed: {gates}")

    return {
        "schema_version": 1,
        "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "machine": {"platform": platform.platform(), "arch": platform.machine()},
        "frozen_corpus_sha256": {"pre": pre_sha, "post": post_sha, "unchanged": pre_sha == post_sha},
        "steady_17way_footprint": steady_footprint,
        "latency_under_17way_residency": {
            "hook_hot_ipc": hot_sum,
            "hook_cold_ipc": cold_sum,
            "search_ipc": search_sum,
        },
        "cross_project_isolation": {
            "project_a_online_ingests": 20,
            "project_b_queries": runs,
            "project_b_cache_hits": b_cache_hits,
            "project_b_nonzero_reloads": b_nonzero_reloads,
            "project_b_nonzero_scans": b_nonzero_scans,
        },
        "failopen_check": {
            "degraded_reason": fo_doc.get("degraded_reason"),
            "empty_stdout": True,
            "wall_ms": fo_elapsed_ms,
            "in_proc_us": fo_in_proc_us,
        },
        "gates": gates,
        "all_gates_passed": all_passed,
    }


def write_markdown_report(summary: dict[str, Any], out_md: Path) -> None:
    fp = summary["steady_17way_footprint"]
    lat = summary["latency_under_17way_residency"]
    iso = summary["cross_project_isolation"]
    fo = summary["failopen_check"]
    n_runs = lat["hook_hot_ipc"]["runs"]
    lines = [
        "# DRS-203 阶段 2 共享服务并发内存、竞态矩阵与全链路验收报告",
        "",
        f"- **验收时间**：`{summary['generated_at']}`",
        f"- **总门禁状态**：`all_gates_passed={summary['all_gates_passed']}`",
        f"- **运行平台**：`{summary['machine']['platform']}` (`{summary['machine']['arch']}`)",
        f"- **冻结真值目录 SHA-256 校验**：`unchanged={summary['frozen_corpus_sha256']['unchanged']}` (`{summary['frozen_corpus_sha256']['post']}`)",
        "",
        f"## 1. 17 路并发 MCP（10 Cursor + 6 Codex + 1 Grok）稳态 `physical footprint`（{fp['steady_window_sec']} 秒同步采样）",
        "",
        f"- **并发冷启动核心实例数**：`{fp['daemon_instances']}`（唯一单实例，零双核并发）",
        f"- **稳态驻留窗口**：`{fp['steady_window_sec']} s`（{fp['idle_ticks']} ticks × 5s，`footprint -j` 同步采样 18 进程）",
        "",
        "| 指标 | Stage 2 目标 | rsvu `--release` 实测 | `v0.25.5` S5 同口径基线 |",
        "| --- | ---: | ---: | ---: |",
        f"| 核心守护进程 `footprint` (P50 / Max) | - | {fp['daemon_mib_p50']} / {fp['daemon_mib_max']} MiB | - |",
        f"| 17 路 `mcp-stdio` 单进程 Max / 合计 Max | ≤ 2 MiB/路 | {fp['forwarder_single_mib_max']} MiB ({fp['forwarder_single_bytes_max']} B) / {fp['forwarders_sum_mib_max']} MiB | - |",
        f"| **1 核心 + 17 转发合计峰值 `footprint`** | **< 100.0 MiB** | **{fp['combined_footprint_mib_max']} MiB** ({fp['combined_footprint_bytes_max']} B) | **1518.8 MiB** |",
        f"| 空闲期 CPU 均值（核心 / 17 转发合计） | 无轮询风暴 | {fp['daemon_idle_cpu_pct_mean']}% / {fp['forwarders_idle_cpu_pct_sum_mean']}% | 0.00% |",
        "",
        f"## 2. 17 路驻留下的共享服务全链路延迟（`--release --locked`, `N = {n_runs}`）",
        "",
        "| 场景 | Stage 2 SLO | P50 (ms) | P95 (ms) | Max (ms) | 进程峰值内存 (MiB) |",
        "| --- | ---: | ---: | ---: | ---: | ---: |",
        f"| `hook-prompt`（热缓存命中） | P95 < 30 ms | {lat['hook_hot_ipc']['wall_ms_p50']} | {lat['hook_hot_ipc']['wall_ms_p95']} | {lat['hook_hot_ipc']['wall_ms_max']} | {lat['hook_hot_ipc']['peak_footprint_mib_max']} |",
        f"| `hook-prompt`（冷缓存未命中） | P95 < 150 ms | {lat['hook_cold_ipc']['wall_ms_p50']} | {lat['hook_cold_ipc']['wall_ms_p95']} | {lat['hook_cold_ipc']['wall_ms_max']} | {lat['hook_cold_ipc']['peak_footprint_mib_max']} |",
        f"| `search`（IPC 搜索） | P95 < 80 ms | {lat['search_ipc']['wall_ms_p50']} | {lat['search_ipc']['wall_ms_p95']} | {lat['search_ipc']['wall_ms_max']} | {lat['search_ipc']['peak_footprint_mib_max']} |",
        "",
        "## 3. 跨项目隔离、故障注入矩阵与快速降级验收",
        "",
        f"- **项目 A 连续写入 vs 项目 B 零重载隔离**：向项目 A 连续推送 `{iso['project_a_online_ingests']}` 次 `IngestHint`（`online`）并收到 `IngestAck` 后，项目 B 执行 `{iso['project_b_queries']}` 次热查询全部命中缓存（`cache_hits={iso['project_b_cache_hits']}/{iso['project_b_queries']}`），`cache_reloads_by_project` 非零次数 = `{iso['project_b_nonzero_reloads']}`，`experience_rows_scanned` 非零次数 = `{iso['project_b_nonzero_scans']}`。",
        f"- **无守护进程快速降级**：`empty_stdout={fo['empty_stdout']}`，`degraded_reason={fo['degraded_reason']}`，wall 耗时 = `{fo['wall_ms']} ms`（进程内 `{fo['in_proc_us']} us`），退出码 = `0`。",
        "- **协议竞态、取消与滚动升级矩阵（`cargo test --workspace --release --locked` 全通过）**：",
        "  - 17 路并发冷启动单守护进程与滚动升级后 17/17 透明重连（`e2e_17way_concurrent_cold_start_and_rolling_upgrade_transparent_recovery`）",
        "  - 响应写回瞬间断线竞态精确单次投递零重复（`e2e_response_writeback_disconnect_race_exact_once_no_dup`）",
        "  - 核心 `SIGKILL` 崩溃按需透明重连且不重放旧在途请求（`e2e_daemon_sigkill_crash_transparent_reconnect_without_replaying_inflight`）",
        "  - 长请求中途 `notifications/cancelled` 中断 SQLite 读槽位、双向同 ID 交错零串扰、协议断代干净退出、流式与滑窗 `proptest` 属性测试全通过。",
        "",
        "## 4. 阶段 2 准出清单与门禁核对",
        "",
    ]
    for k, v in summary["gates"].items():
        lines.append(f"- [{'x' if v else ' '}] `{k}` = `{v}`")
    out_md.write_text("\n".join(lines) + "\n", encoding="utf-8")


def main() -> int:
    parser = argparse.ArgumentParser(description="Run DRS-203 Stage 2 acceptance verification.")
    parser.add_argument("--idle-ticks", type=int, default=12, help="Number of 5s idle ticks (>= 12, default: 12 = 60s).")
    parser.add_argument("--runs", type=int, default=20, help="Latency sample size per scenario (>= 20, default: 20).")
    args = parser.parse_args()
    if args.idle_ticks < 12 or args.runs < 20:
        parser.error("--idle-ticks must be >= 12 and --runs must be >= 20")

    repo_root = Path(__file__).resolve().parents[2]
    out_dir = repo_root / "baselines/stage2"
    out_dir.mkdir(parents=True, exist_ok=True)
    summary = run_acceptance(repo_root, idle_ticks=args.idle_ticks, runs=args.runs)
    (out_dir / "telemetry_summary.json").write_text(
        json.dumps(summary, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
    )
    write_markdown_report(summary, out_dir / "report.md")
    print(f"DRS-203 Stage 2 acceptance PASS -> {out_dir / 'report.md'}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
