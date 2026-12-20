#!/usr/bin/env python3
"""Collect DRS-205 `--release --locked` single-client MCP/Search/Evidence/Hook telemetry & SHA-256 checks."""

from __future__ import annotations

import json
import os
import platform
import re
import shutil
import socket
import sqlite3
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
FORWARDER_BUDGET_BYTES = 2 * 1024 * 1024


def pct(sorted_vals: list[float], p: float) -> float:
    if not sorted_vals:
        return 0.0
    idx = min(len(sorted_vals) - 1, max(0, int(((len(sorted_vals) - 1) * p) / 100.0)))
    return round(sorted_vals[idx], 3)


def verify_frozen(repo_root: Path, script_rel: str) -> str:
    res = subprocess.run(
        ["bash", str(repo_root / script_rel)],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    if res.returncode != 0:
        raise RuntimeError(f"Frozen verification failed ({script_rel}):\n{res.stdout}\n{res.stderr}")
    m = re.search(r"tree_root_sha256=([0-9a-f]{64})", res.stdout)
    return m.group(1) if m else "OK"


def sample_footprint(daemon_pid: int, mcp_pid: int, out_json: Path) -> tuple[int, int]:
    res = subprocess.run(
        ["/usr/bin/footprint", "-j", str(out_json), "-p", str(daemon_pid), "-p", str(mcp_pid)],
        capture_output=True,
        text=True,
        check=False,
    )
    if res.returncode != 0:
        raise RuntimeError(f"footprint failed rc={res.returncode}: {res.stderr}")
    data = json.loads(out_json.read_text())
    by_pid: dict[int, int] = {}
    for proc in data.get("processes", []):
        pid = int(proc.get("pid", 0))
        by_pid[pid] = int(proc.get("footprint", 0))
    if daemon_pid not in by_pid or mcp_pid not in by_pid:
        raise RuntimeError(f"Missing footprint entries: got={sorted(by_pid)}")
    return by_pid[daemon_pid], by_pid[mcp_pid]


def run_timed(cmd: list[str], *, stdin_text: str | None = None, timeout: float = 30.0) -> tuple[int, str, float, float]:
    t0 = time.perf_counter()
    res = subprocess.run(
        ["/usr/bin/time", "-l", *cmd],
        input=stdin_text,
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
    )
    wall_py = (time.perf_counter() - t0) * 1000.0
    m_time = TIME_REAL_RE.search(res.stderr)
    m_fp = TIME_FP_RE.search(res.stderr)
    raw_ms = float(m_time.group(1)) * 1000.0 if m_time else 0.0
    peak_mib = float(m_fp.group(1)) / (1024.0 * 1024.0) if m_fp else 0.0
    return (
        res.returncode,
        res.stdout,
        round(raw_ms if raw_ms > 0.0 else wall_py, 3),
        round(peak_mib, 3),
    )


def build_release(repo_root: Path) -> Path:
    env = dict(os.environ)
    env.pop("RUSTUP_TOOLCHAIN", None)
    res = subprocess.run(
        ["cargo", "build", "--release", "--locked", "-p", "rsvu-cli"],
        cwd=repo_root,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    if res.returncode != 0:
        raise RuntimeError(f"cargo build --release failed:\n{res.stdout}\n{res.stderr}")
    return repo_root / "target/release/rsvu"


def materialize_cursor_env(base: Path, repo_root: Path, rsvu_bin: Path) -> tuple[Path, Path, Path]:
    repo_a = base / "repo_a_main"
    (repo_a / "packages/pay").mkdir(parents=True, exist_ok=True)
    for args in (
        ["git", "init"],
        ["git", "config", "user.email", "bench@rsvu.local"],
        ["git", "config", "user.name", "Bench"],
    ):
        subprocess.run(args, cwd=repo_a, check=True, capture_output=True)
    (repo_a / "README.md").write_text("seed\n")
    subprocess.run(["git", "add", "README.md"], cwd=repo_a, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "init"], cwd=repo_a, check=True, capture_output=True)

    ds_raw = (repo_root / "fixtures/frozen/cursor_v1/sources/cursor_dataset.json").read_text()
    ds_raw = (
        ds_raw.replace("__REPO_A_MAIN__", str(repo_a))
        .replace("__REPO_A_FEAT__", str(base / "repo_a_feat"))
        .replace("__REPO_B_MAIN__", str(base / "repo_b_main"))
        .replace("__REPO_A_SSH__", str(repo_a / ".ssh"))
    )
    dataset = json.loads(ds_raw)
    cursor_db = base / "state.vscdb"
    conn = sqlite3.connect(cursor_db)
    conn.executescript("PRAGMA journal_mode = WAL; CREATE TABLE cursorDiskKV (key TEXT PRIMARY KEY, value BLOB);")
    for kname in ("phase1_composers", "phase1_bubbles"):
        for item in dataset[kname]:
            conn.execute("INSERT INTO cursorDiskKV (key, value) VALUES (?, ?)", (item["key"], json.dumps(item["value"])))
    conn.commit()
    conn.close()

    rsvu_db = base / "rsvu.db"
    res = subprocess.run(
        [str(rsvu_bin), "ingest-cursor", "--db", str(rsvu_db), "--cursor-db", str(cursor_db), "--source-id", "cursor-frozen-v1"],
        capture_output=True,
        text=True,
        check=False,
    )
    if res.returncode != 0:
        raise RuntimeError(f"ingest-cursor failed:\n{res.stdout}\n{res.stderr}")
    return repo_a, rsvu_db, base / "rt"


def extract_first_coordinate(text: str) -> tuple[str, str, int] | None:
    m = re.search(r"source: cursor:([^/\s]+)/([^\s]+) @ts=\d+ #off=(\d+)", text)
    if not m:
        return None
    return m.group(1), m.group(2), int(m.group(3))


def main() -> int:
    repo_root = Path(__file__).resolve().parents[2]
    pre_v1 = verify_frozen(repo_root, "scripts/frozen/verify_frozen_v1.sh")
    _ = verify_frozen(repo_root, "scripts/frozen/verify_frozen_cursor_v1.sh")
    rsvu_bin = build_release(repo_root)

    tmp = Path(tempfile.mkdtemp(prefix="rsvu-drs205-bench-"))
    daemon_proc: subprocess.Popen[str] | None = None
    mcp_proc: subprocess.Popen[str] | None = None
    try:
        repo_a, rsvu_db, rt_dir = materialize_cursor_env(tmp, repo_root, rsvu_bin)
        sock_path = rt_dir / "rsvu.sock"
        daemon_proc = subprocess.Popen(
            [str(rsvu_bin), "daemon", "--db", str(rsvu_db), "--runtime-dir", str(rt_dir)],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        deadline = time.perf_counter() + 10.0
        while not sock_path.exists() and time.perf_counter() < deadline:
            time.sleep(0.02)
        if not sock_path.exists():
            raise RuntimeError("daemon socket did not appear in time")

        mcp_proc = subprocess.Popen(
            [str(rsvu_bin), "mcp-stdio", "--cwd", str(repo_a), "--host", "cursor", "--session", "bench-mcp", "--socket", str(sock_path)],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            text=True,
        )
        assert mcp_proc.stdin and mcp_proc.stdout
        mcp_proc.stdin.write(json.dumps({"jsonrpc": "2.0", "id": 1, "method": "initialize"}) + "\n")
        mcp_proc.stdin.flush()
        _ = mcp_proc.stdout.readline()

        d_max, m_max = sample_footprint(daemon_proc.pid, mcp_proc.pid, tmp / "fp_init.json")

        mcp_search_ms: list[float] = []
        mcp_evidence_ms: list[float] = []
        cli_search_ms: list[float] = []
        cli_peak_mib = 0.0
        ev_args: dict[str, Any] | None = None

        for idx in range(30):
            rid = idx + 10
            t0 = time.perf_counter()
            mcp_proc.stdin.write(json.dumps({
                "jsonrpc": "2.0",
                "id": rid,
                "method": "tools/call",
                "params": {"name": "rsvu_search", "arguments": {"query": "idempotency_key packages/pay/idempotency.rs", "limit": 5}},
            }) + "\n")
            mcp_proc.stdin.flush()
            resp = json.loads(mcp_proc.stdout.readline())
            mcp_search_ms.append(round((time.perf_counter() - t0) * 1000.0, 3))
            if ev_args is None:
                ev = resp["result"]["structuredContent"]["hits"][0]["evidence"][0]
                ev_args = {
                    "host": ev["host"],
                    "source_id": ev["source_id"],
                    "session_id": ev["session_id"],
                    "evidence_offset": ev["evidence_offset"],
                }

        d2, m2 = sample_footprint(daemon_proc.pid, mcp_proc.pid, tmp / "fp_search.json")
        d_max, m_max = max(d_max, d2), max(m_max, m2)

        assert ev_args is not None
        for idx in range(30):
            rid = idx + 100
            t0 = time.perf_counter()
            mcp_proc.stdin.write(json.dumps({
                "jsonrpc": "2.0",
                "id": rid,
                "method": "tools/call",
                "params": {"name": "rsvu_read_evidence", "arguments": ev_args},
            }) + "\n")
            mcp_proc.stdin.flush()
            deep = json.loads(mcp_proc.stdout.readline())
            assert deep["result"]["isError"] is False
            mcp_evidence_ms.append(round((time.perf_counter() - t0) * 1000.0, 3))

        d3, m3 = sample_footprint(daemon_proc.pid, mcp_proc.pid, tmp / "fp_ev.json")
        d_max, m_max = max(d_max, d3), max(m_max, m3)

        for _ in range(25):
            rc, _out, ms, pk = run_timed([
                str(rsvu_bin), "search", "--socket", str(sock_path), "--cwd", str(repo_a),
                "--host", "cursor", "--session", "bench-cli", "--query", "idempotency_key packages/pay/idempotency.rs",
            ])
            if rc != 0:
                raise RuntimeError(f"rsvu search failed rc={rc}")
            cli_search_ms.append(ms)
            cli_peak_mib = max(cli_peak_mib, pk)

        hook_payload = json.dumps({
            "hook_event_name": "beforeSubmitPrompt",
            "cwd": str(repo_a),
            "conversation_id": "comp-a-main",
            "prompt": "修改 packages/pay/idempotency.rs 校验",
        })
        h_rc, h_out, hook_ms, hook_peak_mib = run_timed(
            [str(rsvu_bin), "hook-cursor", "--socket", str(sock_path)],
            stdin_text=hook_payload,
        )
        assert h_rc == 0
        h_json = json.loads(h_out)
        coord = extract_first_coordinate(h_json.get("additional_context", ""))
        assert coord is not None, f"missing coordinate in hook output: {h_json}"
        mcp_proc.stdin.write(json.dumps({
            "jsonrpc": "2.0",
            "id": 999,
            "method": "tools/call",
            "params": {
                "name": "rsvu_read_evidence",
                "arguments": {"host": "cursor", "source_id": coord[0], "session_id": coord[1], "evidence_offset": coord[2]},
            },
        }) + "\n")
        mcp_proc.stdin.flush()
        parity_resp = json.loads(mcp_proc.stdout.readline())
        parity_ok = parity_resp["result"]["isError"] is False and len(parity_resp["result"]["structuredContent"]["messages"]) >= 1

        mcp_proc.stdin.close()
        mcp_proc.wait(timeout=5)
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as s:
            s.settimeout(2.0)
            s.connect(str(sock_path))
            s.sendall((json.dumps({"request_id": 1, "payload": {"op": "drain_and_stop", "timeout_ms": 2000}}) + "\n").encode())
            _ = s.recv(4096)
        daemon_proc.wait(timeout=10)

        post_v1 = verify_frozen(repo_root, "scripts/frozen/verify_frozen_v1.sh")
        _ = verify_frozen(repo_root, "scripts/frozen/verify_frozen_cursor_v1.sh")

        mcp_search_sorted = sorted(mcp_search_ms)
        mcp_ev_sorted = sorted(mcp_evidence_ms)
        cli_search_sorted = sorted(cli_search_ms)
        daemon_peak_mib = round(d_max / (1024.0 * 1024.0), 3)
        mcp_peak_mib = round(m_max / (1024.0 * 1024.0), 3)
        combined_peak_mib = round((d_max + m_max) / (1024.0 * 1024.0), 3)

        summary = {
            "schema_version": 1,
            "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "machine": {"platform": platform.platform(), "arch": platform.machine()},
            "frozen_v1_sha256_unchanged": pre_v1 == post_v1,
            "metrics": {
                "mcp_search_runs": len(mcp_search_sorted),
                "mcp_search_p50_ms": pct(mcp_search_sorted, 50.0),
                "mcp_search_p95_ms": pct(mcp_search_sorted, 95.0),
                "mcp_read_evidence_runs": len(mcp_ev_sorted),
                "mcp_read_evidence_p50_ms": pct(mcp_ev_sorted, 50.0),
                "mcp_read_evidence_p95_ms": pct(mcp_ev_sorted, 95.0),
                "cli_search_runs": len(cli_search_sorted),
                "cli_search_p50_ms": pct(cli_search_sorted, 50.0),
                "cli_search_p95_ms": pct(cli_search_sorted, 95.0),
                "hook_cursor_wall_ms": hook_ms,
                "hook_cursor_peak_mib": hook_peak_mib,
                "daemon_peak_bytes": d_max,
                "daemon_peak_mib": daemon_peak_mib,
                "mcp_forwarder_peak_bytes": m_max,
                "mcp_forwarder_peak_mib": mcp_peak_mib,
                "combined_daemon_plus_mcp_mib": combined_peak_mib,
                "cli_client_peak_mib": cli_peak_mib,
                "hook_to_mcp_evidence_parity": parity_ok,
            },
            "gates": {
                "mcp_search_p95_lt_80ms": pct(mcp_search_sorted, 95.0) < 80.0,
                "cli_search_p95_lt_80ms": pct(cli_search_sorted, 95.0) < 80.0,
                "mcp_forwarder_footprint_le_2_mib": m_max <= FORWARDER_BUDGET_BYTES,
                "combined_footprint_lt_50_mib": (d_max + m_max) < 50 * 1024 * 1024,
                "hook_to_mcp_evidence_parity": parity_ok,
                "frozen_integrity_ok": pre_v1 == post_v1,
            },
        }
        summary["all_gates_passed"] = all(summary["gates"].values())

        out_dir = repo_root / "baselines/stage3"
        out_dir.mkdir(parents=True, exist_ok=True)
        (out_dir / "drs205_cursor_mcp_summary.json").write_text(json.dumps(summary, indent=2) + "\n")
        report_md = (
            "# DRS-205 Single-Client Cursor / MCP / Hook `--release --locked` Report\n\n"
            f"- Generated at: `{summary['generated_at']}`\n"
            f"- MCP `rsvu_search` (N={len(mcp_search_sorted)}): P50 `{summary['metrics']['mcp_search_p50_ms']} ms`, "
            f"P95 `{summary['metrics']['mcp_search_p95_ms']} ms` (< 80 ms)\n"
            f"- MCP `rsvu_read_evidence` (N={len(mcp_ev_sorted)}): P50 `{summary['metrics']['mcp_read_evidence_p50_ms']} ms`, "
            f"P95 `{summary['metrics']['mcp_read_evidence_p95_ms']} ms`\n"
            f"- CLI `rsvu search` E2E (N={len(cli_search_sorted)}): P50 `{summary['metrics']['cli_search_p50_ms']} ms`, "
            f"P95 `{summary['metrics']['cli_search_p95_ms']} ms` (< 80 ms)\n"
            f"- `footprint -j` Peak Physical Footprint: daemon `{daemon_peak_mib} MiB` ({d_max} B) + mcp-stdio `{mcp_peak_mib} MiB` ({m_max} B <= 2 MiB) = "
            f"`{combined_peak_mib} MiB` (< 50 MiB), CLI client `{cli_peak_mib} MiB`\n"
            f"- `hook-cursor` (`beforeSubmitPrompt`) -> MCP `rsvu_read_evidence` Parity: `{parity_ok}` (`{hook_ms} ms`)\n"
            f"- All Gates Passed: `{summary['all_gates_passed']}`\n"
        )
        (out_dir / "drs205_cursor_mcp_report.md").write_text(report_md)
        print(f"DRS-205 Cursor/MCP benchmark PASS={summary['all_gates_passed']} -> {out_dir / 'drs205_cursor_mcp_report.md'}")
        return 0 if summary["all_gates_passed"] else 1
    finally:
        for proc in (mcp_proc, daemon_proc):
            if proc is not None and proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=3)
        shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
