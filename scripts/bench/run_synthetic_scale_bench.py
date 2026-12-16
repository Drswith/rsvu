#!/usr/bin/env python3
"""100% open-source, statistically calibrated large-scale benchmark (`rsvu` vs `déjà vu v0.25.5`).

Generates a realistic multi-repo Coding Agent Codex JSONL corpus inside `/tmp`
(1,000 sessions = 910 regular + 80 long + 10 very-long, ~982 MiB raw logs across
30 temporary git repositories and 6,000 unique source paths) featuring:
- Heavy-tailed session sizes & tool outputs calibrated to real aggregate ratios
- Diverse per-module symbols, error codes, configs, and explicit/abandoned/restored decisions
- `S1_search` + `S1_highfreq` (20x each) and `S2_hook_cold`/`S2_hook_warm`/`S3_cross_project` (20x each)
- `S4a` (tail-append to ~15.7 MiB long session), `S4b` (new ~1.2 MiB session), `S4c` (new ~22 MiB long session)
- Same-basis accounting: IPC scenarios measure combined `CLI + shared daemon` peak footprint and CPU
- `S5` 16-way (4x4) concurrent multi-host MCP steady-state footprint (`footprint -j`)

Zero private data or pre-existing snapshots required.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import platform
import random
import re
import shutil
import socket
import sqlite3
import subprocess
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


TIME_REAL_RE = re.compile(
    r"([0-9]+(?:\.[0-9]+)?)\s+real\s+([0-9]+(?:\.[0-9]+)?)\s+user\s+([0-9]+(?:\.[0-9]+)?)\s+sys"
)
TIME_FP_RE = re.compile(r"([0-9]+)\s+peak memory footprint")


def percentile(values: list[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    if len(ordered) == 1:
        return round(ordered[0], 3)
    idx = (len(ordered) - 1) * (pct / 100.0)
    lo = math.floor(idx)
    hi = math.ceil(idx)
    if lo == hi:
        return round(ordered[lo], 3)
    val = ordered[lo] + (ordered[hi] - ordered[lo]) * (idx - lo)
    return round(val, 3)


def summarize_metrics(samples: list[dict[str, float]]) -> dict[str, Any]:
    walls = [s["wall_ms"] for s in samples]
    users = [s["user_ms"] for s in samples]
    syss = [s["sys_ms"] for s in samples]
    is_ipc = bool(samples) and "combined_mib" in samples[0]
    if is_ipc:
        combined_peaks = [s["combined_mib"] for s in samples]
        client_peaks = [s["client_peak_mib"] for s in samples]
        daemon_peaks = [s["daemon_mib"] for s in samples]
        client_cpus = [s["client_cpu_ms"] for s in samples]
        daemon_cpus = [s["daemon_cpu_ms"] for s in samples]
        combined_cpus = [s["combined_cpu_ms"] for s in samples]
        return {
            "runs": len(samples),
            "measurement_scope": "client_plus_shared_daemon",
            "wall_ms_p50": percentile(walls, 50.0),
            "wall_ms_p95": percentile(walls, 95.0),
            "wall_ms_max": round(max(walls), 3),
            "cpu_ms_total_p50": percentile(combined_cpus, 50.0),
            "client_cpu_ms_p50": percentile(client_cpus, 50.0),
            "daemon_cpu_ms_p50": percentile(daemon_cpus, 50.0),
            "peak_mib_p50": percentile(combined_peaks, 50.0),
            "peak_mib_max": round(max(combined_peaks), 3),
            "combined_mib_max": round(max(combined_peaks), 3),
            "client_peak_mib_max": round(max(client_peaks), 3),
            "daemon_mib_max": round(max(daemon_peaks), 3),
        }

    peaks = [s["peak_mib"] for s in samples]
    return {
        "runs": len(samples),
        "measurement_scope": "standalone_process",
        "wall_ms_p50": percentile(walls, 50.0),
        "wall_ms_p95": percentile(walls, 95.0),
        "wall_ms_max": round(max(walls), 3) if walls else 0.0,
        "cpu_ms_total_p50": round(
            percentile([u + sy for u, sy in zip(users, syss, strict=True)], 50.0), 3
        ),
        "peak_mib_p50": percentile(peaks, 50.0),
        "peak_mib_max": round(max(peaks), 3) if peaks else 0.0,
    }


def dir_size_bytes(path: Path) -> int:
    if path.is_file():
        return path.stat().st_size
    if not path.is_dir():
        return 0
    total = 0
    for root, _, files in os.walk(path):
        for name in files:
            p = Path(root) / name
            if not p.is_symlink():
                total += p.stat().st_size
    return total


def cow_clone(src: Path, dst: Path) -> None:
    if dst.exists():
        shutil.rmtree(dst)
    dst.parent.mkdir(parents=True, exist_ok=True)
    if src.is_dir():
        res = subprocess.run(["cp", "-cR", str(src), str(dst)], capture_output=True, text=True)
        if res.returncode != 0:
            subprocess.run(["cp", "-R", str(src), str(dst)], check=True)
    else:
        res = subprocess.run(["cp", "-c", str(src), str(dst)], capture_output=True, text=True)
        if res.returncode != 0:
            shutil.copy2(src, dst)


def build_clean_env() -> dict[str, str]:
    env = dict(os.environ)
    for k in list(env):
        if k.startswith(("DEJA_", "RSVU_")) or k in (
            "CODEX_HOME",
            "XDG_CACHE_HOME",
            "XDG_DATA_HOME",
            "XDG_CONFIG_HOME",
            "XDG_RUNTIME_DIR",
            "RUSTUP_TOOLCHAIN",
        ):
            env.pop(k, None)
    return env


def build_deja_env(
    sandbox: Path,
    idx_dir: Path,
    *,
    codex_home: Path | None = None,
    stores: str | None = "codex",
    no_auto_index: bool = True,
) -> dict[str, str]:
    env = build_clean_env()
    for sub in ("home", "xdg_cache", "xdg_data", "xdg_config"):
        (sandbox / sub).mkdir(parents=True, exist_ok=True)
    env["HOME"] = str(sandbox / "home")
    env["XDG_CACHE_HOME"] = str(sandbox / "xdg_cache")
    env["XDG_DATA_HOME"] = str(sandbox / "xdg_data")
    env["XDG_CONFIG_HOME"] = str(sandbox / "xdg_config")
    env["DEJA_INDEX_DIR"] = str(idx_dir)
    env["DEJA_OFFLINE"] = "1"
    env["DEJA_NO_UPDATE_NOTICE"] = "1"
    if no_auto_index:
        env["DEJA_NO_AUTO_INDEX"] = "1"
    if codex_home is not None:
        env["CODEX_HOME"] = str(codex_home)
        env["DEJA_CODEX_ROOT"] = str(codex_home)
    if stores is not None:
        env["DEJA_STORES"] = stores
    return env


def run_timed(
    cmd: list[str],
    *,
    env: dict[str, str],
    cwd: Path | None = None,
    stdin_text: str | None = None,
    timeout: float = 900.0,
) -> tuple[int, str, str, dict[str, float]]:
    """Measure wall clock via high-resolution perf_counter (sub-ms) and peak footprint via /usr/bin/time -l."""
    t0 = time.perf_counter()
    res = subprocess.run(
        ["/usr/bin/time", "-l", *cmd],
        env=env,
        cwd=cwd,
        input=stdin_text,
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
    )
    wall_ms = (time.perf_counter() - t0) * 1000.0
    m_t = TIME_REAL_RE.search(res.stderr)
    m_fp = TIME_FP_RE.search(res.stderr)
    user_ms = float(m_t.group(2)) * 1000.0 if m_t else 0.0
    sys_ms = float(m_t.group(3)) * 1000.0 if m_t else 0.0
    peak_mib = int(m_fp.group(1)) / (1024.0 * 1024.0) if m_fp else 0.0
    return (
        res.returncode,
        res.stdout,
        res.stderr,
        {
            "wall_ms": round(wall_ms, 3),
            "user_ms": round(user_ms, 3),
            "sys_ms": round(sys_ms, 3),
            "peak_mib": round(peak_mib, 3),
        },
    )


def read_proc_cpu_ms(pid: int) -> float:
    res = subprocess.run(
        ["ps", "-p", str(pid), "-o", "time="],
        capture_output=True,
        text=True,
        check=False,
    )
    raw = res.stdout.strip()
    if res.returncode != 0 or not raw:
        return 0.0
    days = 0
    if "-" in raw:
        d_part, raw = raw.split("-", 1)
        days = int(d_part)
    parts = [float(x) for x in raw.split(":")]
    if len(parts) == 2:
        secs = parts[0] * 60.0 + parts[1]
    elif len(parts) == 3:
        secs = parts[0] * 3600.0 + parts[1] * 60.0 + parts[2]
    else:
        secs = parts[0]
    return (days * 86400.0 + secs) * 1000.0


def run_timed_with_daemon(
    cmd: list[str],
    *,
    daemon_pid: int,
    fp_json: Path,
    env: dict[str, str],
    cwd: Path | None = None,
    stdin_text: str | None = None,
    timeout: float = 900.0,
) -> tuple[int, str, str, dict[str, float]]:
    """Run an IPC client command and record both client and shared daemon memory/CPU."""
    d_cpu_before = read_proc_cpu_ms(daemon_pid)
    rc, out, err, m = run_timed(cmd, env=env, cwd=cwd, stdin_text=stdin_text, timeout=timeout)
    d_cpu_after = read_proc_cpu_ms(daemon_pid)
    d_fp = sample_footprint([daemon_pid], fp_json).get(daemon_pid, 0.0)
    client_cpu = round(m["user_ms"] + m["sys_ms"], 3)
    daemon_cpu = round(max(0.0, d_cpu_after - d_cpu_before), 3)
    m.update(
        {
            "client_peak_mib": m["peak_mib"],
            "daemon_mib": d_fp,
            "combined_mib": round(m["peak_mib"] + d_fp, 3),
            "client_cpu_ms": client_cpu,
            "daemon_cpu_ms": daemon_cpu,
            "combined_cpu_ms": round(client_cpu + daemon_cpu, 3),
        }
    )
    return rc, out, err, m


def sample_footprint(pids: list[int], out_json: Path) -> dict[int, float]:
    cmd = ["/usr/bin/footprint", "-j", str(out_json)]
    for pid in pids:
        cmd.extend(["-p", str(pid)])
    res = subprocess.run(cmd, capture_output=True, text=True, check=False)
    if res.returncode != 0 or not out_json.exists():
        raise RuntimeError(f"footprint failed rc={res.returncode}: {res.stderr}")
    data = json.loads(out_json.read_text(encoding="utf-8"))
    out: dict[int, float] = {}
    for p in data.get("processes", []):
        pid = int(p.get("pid", 0))
        fp_bytes = int(p.get("footprint", 0))
        out[pid] = round(fp_bytes / (1024.0 * 1024.0), 3)
    return out


def ipc_roundtrip(sock_path: Path, payload: dict[str, Any], req_id: int = 1) -> dict[str, Any]:
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as s:
        s.settimeout(15.0)
        s.connect(str(sock_path))
        f = s.makefile("rwb", buffering=0)
        hello = {
            "request_id": 1,
            "payload": {
                "op": "hello",
                "client_version": "0.1.0",
                "min_protocol": 1,
                "max_protocol": 1,
                "host": "bench",
                "session_id": "bench-ipc",
            },
        }
        f.write((json.dumps(hello) + "\n").encode("utf-8"))
        _ = f.readline()
        f.write((json.dumps({"request_id": req_id, "payload": payload}) + "\n").encode("utf-8"))
        line = f.readline()
        return json.loads(line.decode("utf-8")) if line else {}


def start_daemon(
    rsvu_bin: Path,
    db_path: Path,
    rt_dir: Path,
    env: dict[str, str],
) -> tuple[subprocess.Popen[str], Path]:
    rt_dir.mkdir(parents=True, exist_ok=True)
    proc = subprocess.Popen(
        [
            str(rsvu_bin),
            "daemon",
            "--db",
            str(db_path),
            "--runtime-dir",
            str(rt_dir),
            "--memory-profile",
            "baseline",
            "--require-migrated-policy",
        ],
        env=env,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        text=True,
    )
    sock_path = rt_dir / "rsvu.sock"
    deadline = time.perf_counter() + 20.0
    while not sock_path.exists() and time.perf_counter() < deadline:
        if proc.poll() is not None:
            err = proc.stderr.read() if proc.stderr else ""
            raise RuntimeError(f"daemon exited rc={proc.returncode}: {err}")
        time.sleep(0.02)
    if not sock_path.exists():
        proc.kill()
        raise RuntimeError(f"daemon socket missing at {sock_path}")
    return proc, sock_path


def stop_daemon(proc: subprocess.Popen[str], sock_path: Path) -> None:
    if sock_path.exists():
        try:
            ipc_roundtrip(sock_path, {"op": "drain_and_stop", "timeout_ms": 2000}, req_id=9999)
        except Exception:
            pass
    try:
        proc.wait(timeout=5.0)
    except subprocess.TimeoutExpired:
        proc.terminate()
        try:
            proc.wait(timeout=2.0)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()


def clear_deja_ephemeral(idx_dir: Path) -> None:
    for pat in (f"{idx_dir.name}.hookcache*", f"{idx_dir.name}.seen*"):
        for p in idx_dir.parent.glob(pat):
            p.unlink(missing_ok=True)
    for p in idx_dir.glob("*seen*"):
        p.unlink(missing_ok=True)


def build_realistic_session_events(
    *,
    rng: random.Random,
    sid: str,
    repo_dir: Path,
    repo_idx: int,
    sess_idx: int,
    day: int,
    cycles: int,
    seed_decisions: bool,
) -> list[str]:
    """Build realistic Codex JSONL records with tool calls, compiler/SQLite errors, patches,
    successful retries, and distinct module/file/symbol vocabulary per session."""
    err_templates = [
        ("E0308", "mismatched types: expected `Result<TurnSeq, RsvuError>`, found `u64`"),
        ("E0502", "cannot borrow `*pool` as mutable because it is also borrowed as immutable"),
        ("SQLITE_BUSY", "database is locked (code 5) during WAL checkpoint"),
        ("SQLITE_NOMEM", "out of memory (code 7) exceeding 32 MiB hard heap limit"),
        ("FTS5_OOB", "token byte offset spans across UTF-8 continuation byte boundary"),
        ("IPC_TIMEOUT", "unix socket read timed out after 150 ms under queue pressure"),
        ("CARGO_LOCK", "blocking waiting for file lock on package cache"),
        ("ASSERT_FAIL", "assertion failed: left == right in cross-worktree scope isolation"),
        ("E0499", "cannot borrow `writer_queue` as mutable more than once at a time"),
        ("WAL_CORRUPT", "short read on trailing partial JSONL line without newline"),
        ("E0597", "borrowed slice does not live long enough across transaction commit"),
        ("PERM_DENIED", "symlink traversal rejected by fail-closed backup manifest guard"),
    ]
    submodules = [
        "wal_pool", "fts_tokenizer", "scope_guard", "sliding_window", "topic_merge",
        "ipc_frame", "poll_bridge", "redactor_ac", "cursor_sync", "opencode_sync",
        "jsonl_resume", "nomem_retry", "cutover_toml", "hook_cache", "evidence_read",
        "compaction", "backup_manifest", "upgrade_lock", "fsevents_coalescer", "writer_queue",
    ]
    lines: list[str] = [
        json.dumps(
            {
                "timestamp": f"2026-11-{day:02d}T09:00:00Z",
                "type": "session_meta",
                "payload": {
                    "id": sid,
                    "session_id": sid,
                    "cwd": str(repo_dir),
                    "originator": "Codex Desktop",
                    "cli_version": "0.177.4",
                },
            },
            ensure_ascii=False,
        )
    ]

    mod_a = submodules[(repo_idx * 7 + sess_idx) % len(submodules)]
    mod_b = submodules[(repo_idx * 13 + sess_idx + 3) % len(submodules)]
    rel_file_a = f"crates/pkg_{repo_idx:02d}_{mod_a}/src/unit_{sess_idx % 200:03d}.rs"
    rel_file_b = f"crates/pkg_{repo_idx:02d}_{mod_b}/tests/spec_{sess_idx % 200:03d}.rs"
    sym_key = f"sym:{mod_a}_r{repo_idx:02d}_s{sess_idx:04d}"
    cfg_key = f"cfg:{mod_b}_cap_r{repo_idx:02d}_s{sess_idx:04d}"

    # Initial prompt + explicit decision if early session
    if seed_decisions:
        lines.append(
            json.dumps(
                {
                    "timestamp": f"2026-11-{day:02d}T09:00:05Z",
                    "type": "response_item",
                    "payload": {
                        "type": "message",
                        "id": f"m-{sess_idx}-init0",
                        "role": "user",
                        "content": [
                            {
                                "type": "input_text",
                                "text": f"先暂时尝试将 {cfg_key} 的局部批处理上限设为 16 MiB，排查 {rel_file_a} 的锁竞争。",
                            }
                        ],
                    },
                },
                ensure_ascii=False,
            )
        )
        lines.append(
            json.dumps(
                {
                    "timestamp": f"2026-11-{day:02d}T09:00:10Z",
                    "type": "response_item",
                    "payload": {
                        "type": "message",
                        "id": f"m-{sess_idx}-init1",
                        "role": "user",
                        "content": [
                            {
                                "type": "input_text",
                                "text": (
                                    f"压测复核后正式取代旧方案：明确确认 {cfg_key} 统一设为 32 MiB（软上限 22 MiB），"
                                    f"并在 {rel_file_a} 启用 {sym_key}（禁止回退到 16 MiB）。"
                                ),
                            }
                        ],
                    },
                },
                ensure_ascii=False,
            )
        )
    else:
        lines.append(
            json.dumps(
                {
                    "timestamp": f"2026-11-{day:02d}T09:00:05Z",
                    "type": "response_item",
                    "payload": {
                        "type": "message",
                        "id": f"m-{sess_idx}-init0",
                        "role": "user",
                        "content": [
                            {
                                "type": "input_text",
                                "text": (
                                    f"Investigate regression in {rel_file_a} and {rel_file_b} affecting {sym_key}; "
                                    f"check failure logs, patch the root cause, and re-run targeted tests."
                                ),
                            }
                        ],
                    },
                },
                ensure_ascii=False,
            )
        )

    for c_i in range(cycles):
        err_code, err_desc = err_templates[(sess_idx + c_i) % len(err_templates)]
        file_idx = (sess_idx * 7 + c_i * 11) % 200
        target_f = f"crates/pkg_{repo_idx:02d}_{mod_a}/src/unit_{file_idx:03d}.rs"
        test_name = f"test_{mod_a}_{file_idx:03d}_{c_i}"
        call_fail_id = f"call-{sess_idx}-{c_i}-f"
        call_patch_id = f"call-{sess_idx}-{c_i}-p"
        call_ok_id = f"call-{sess_idx}-{c_i}-ok"
        sec = (c_i * 7) % 60
        minute = (c_i // 8) % 60
        ts = f"2026-11-{day:02d}T09:{minute:02d}:{sec:02d}Z"

        # 1. Failing command call
        cmd_str = f"cargo test -p pkg_{repo_idx:02d}_{mod_a} {test_name} -- --nocapture"
        lines.append(
            json.dumps(
                {
                    "timestamp": ts,
                    "type": "response_item",
                    "payload": {
                        "type": "function_call",
                        "id": call_fail_id,
                        "name": "exec_command",
                        "call_id": call_fail_id,
                        "arguments": json.dumps({"cmd": cmd_str, "workdir": str(repo_dir)}),
                    },
                },
                ensure_ascii=False,
            )
        )
        # 2. Failure output: calibrated heavy-tailed distribution (~68 KiB/cycle mean -> ~15 msgs/MiB, ~30-35 actions/MiB)
        if c_i % 3 == 0:
            n_frames, n_notes = 360, 460
        elif c_i % 3 == 2:
            n_frames, n_notes = 110, 120
        else:
            n_frames, n_notes = 0, 0

        if n_frames > 0:
            trace_frames = "\n".join(
                f"  {frame:3d}: 0x{rng.randrange(0x100000000, 0x1ffffffff):09x} - "
                f"pkg_{repo_idx:02d}_{mod_a}::{mod_b}::stage_{frame:03d}::h{rng.randrange(0x100000, 0xffffff):06x} "
                f"({target_f}:{30 + frame * 7 + (c_i % 19)}:{5 + (frame % 24)})"
                for frame in range(1, n_frames + 1)
            )
            diag_notes = "\n".join(
                f"note[D{d_i:03d}]: span={target_f}:{10 + d_i * 4}:{c_i % 40} "
                f"crate=pkg_{repo_idx:02d}_{mod_a} shard={rng.randrange(1000, 9999)} "
                f"queue_depth={16 + (d_i * 3 + c_i) % 128} elapsed_us={420 + rng.randrange(10, 9900)} "
                f"state=retryable_diagnostic_frame_{d_i:03d}"
                for d_i in range(1, n_notes + 1)
            )
            err_out = (
                f"Process exited with code 101\n"
                f"Output:\n"
                f"   Compiling pkg_{repo_idx:02d}_{mod_a} v0.1.{c_i % 90} ({repo_dir}/crates/pkg_{repo_idx:02d}_{mod_a})\n"
                f"error[{err_code}]: {err_desc}\n"
                f" --> {target_f}:{42 + (c_i % 120)}:13\n"
                f"  |\n"
                f"  | let res = {mod_a}::process_batch(&pool, turn_{c_i}, \"{sym_key}\")?;\n"
                f"  |           ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^\n"
                f"  |\n"
                f"  = help: inspect module `{mod_b}` invariants in `{rel_file_b}` around cycle {c_i}\n"
                f"  = note: diagnostic seed {rng.randrange(100000, 999999)} in session {sid}\n\n"
                f"thread 'tests::{test_name}' panicked at {target_f}:{42 + (c_i % 120)}:13:\n"
                f"assertion `left == right` failed: expected state hash {rng.randrange(1000, 9999)}, got {rng.randrange(1000, 9999)}\n"
                f"stack backtrace:\n{trace_frames}\n"
                f"{diag_notes}\n"
                f"test {test_name} ... FAILED\n\n"
                f"failures:\n    tests::{test_name}\n\n"
                f"test result: FAILED. 0 passed; 1 failed; 0 ignored; 0 measured; 14 filtered out; finished in 0.{12 + (c_i % 85):02d}s\n"
            )
        else:
            err_out = (
                f"Process exited with code 101\n"
                f"Output:\n"
                f"error[{err_code}]: {err_desc}\n"
                f" --> {target_f}:{42 + (c_i % 120)}:13\n"
                f"  | let res = {mod_a}::process_batch(&pool, turn_{c_i}, \"{sym_key}\")?;\n"
                f"  |           ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^\n"
                f"test {test_name} ... FAILED (seed={rng.randrange(100000, 999999)})\n"
                f"test result: FAILED. 0 passed; 1 failed; 0 ignored; 0 measured; finished in 0.08s\n"
            )
        lines.append(
            json.dumps(
                {
                    "timestamp": ts,
                    "type": "response_item",
                    "payload": {
                        "type": "function_call_output",
                        "id": f"out-{call_fail_id}",
                        "call_id": call_fail_id,
                        "output": err_out,
                    },
                },
                ensure_ascii=False,
            )
        )
        # 3. User decision/correction rule (~33% of cycles) + Assistant diagnosis (~50% of cycles)
        if c_i == 0 or c_i % 3 == 0:
            rule_phrasing = (
                f"Never bypass {cfg_key}_c{c_i} in {target_f}; always enforce sym:{mod_a}_s{sess_idx}_{c_i} "
                f"with isolated guard after {err_code} (revision r{c_i})."
                if (c_i // 3) % 2 == 0
                else f"注意：在 {target_f} 中遇到 {err_code} 时不要跳过 {cfg_key}_c{c_i}，确认切换到 sym:{mod_a}_s{sess_idx}_{c_i} 分支策略（第 {c_i} 轮复核）。"
            )
            lines.append(
                json.dumps(
                    {
                        "timestamp": ts,
                        "type": "response_item",
                        "payload": {
                            "type": "message",
                            "id": f"msg-{sess_idx}-{c_i}-u",
                            "role": "user",
                            "content": [{"type": "input_text", "text": rule_phrasing}],
                        },
                    },
                    ensure_ascii=False,
                )
            )
        if c_i % 2 == 0:
            is_s1_target = (repo_idx == 0) and (sess_idx == 0 or (sess_idx // 30) % 2 == 0)
            is_s3_noise = (repo_idx != 0) and (sess_idx % 60 == 0) and (c_i == 0)
            extra_notes = ""
            if c_i % 4 == 0:
                extra_notes = "\n" + "\n".join(
                    f"- Check invariant #{k} in `crates/pkg_{repo_idx:02d}_{mod_b}/src/unit_{(file_idx + k) % 200:03d}.rs`: "
                    f"preserve `process_batch` cursor boundary, bounded retry window, and error propagation after `{err_code}` FAILED case."
                    for k in range(1, 10)
                )
            if is_s1_target or is_s3_noise:
                diag_summary = (
                    f"Located error `{err_code}` in `{target_f}` around `{sym_key}` (wal_pool / fts_tokenizer / SQLITE_NOMEM): "
                    f"cargo test `{test_name}` FAILED because previous process_batch attempt missed bounded retry and explicit `{cfg_key}` 32 MiB guard. "
                    f"Applying targeted patch to `{target_f}` and `{rel_file_b}`.{extra_notes}"
                )
            else:
                diag_summary = (
                    f"Located error `{err_code}` in `{target_f}` around `{sym_key}` (crates `{mod_a}` / `{mod_b}` cycle {c_i}): "
                    f"cargo test `{test_name}` FAILED; adjusted guard `{cfg_key}` step={16 + (c_i % 64)} in process_batch and re-verified `{rel_file_b}`.{extra_notes}"
                )
            lines.append(
                json.dumps(
                    {
                        "timestamp": ts,
                        "type": "response_item",
                        "payload": {
                            "type": "message",
                            "id": f"msg-{sess_idx}-{c_i}-a",
                            "role": "assistant",
                            "content": [{"type": "output_text", "text": diag_summary}],
                        },
                    },
                    ensure_ascii=False,
                )
            )
        # 4. Multi-hunk apply_patch diff (~50% of cycles so actions/MiB tracks ~30-45/MiB)
        if c_i % 2 == 0:
            context_block_a = "\n".join(
                f"     let _slot_{k:02d} = queue.slot({k + c_i % 10}, \"{mod_a}_{k}\")?;"
                for k in range(18)
            )
            context_block_b = "\n".join(
                f"+    let _guard_{k:02d} = verify_scope_boundary(&scope, {c_i}, {k})?;"
                for k in range(14)
            )
            patch_text = (
                f"*** Begin Patch\n"
                f"*** Update File: {target_f}\n"
                f"@@ -40,26 +40,38 @@ pub fn process_batch_{file_idx:03d}(limit: usize) -> Result<(), Error> {{\n"
                f"{context_block_a}\n"
                f"-    let prev_cap = legacy_limit_{mod_a}({128 + (c_i % 64)});\n"
                f"-    let prev_mode = legacy_dispatch(&state, {c_i});\n"
                f"+    // Fix {err_code}: enforce {cfg_key} & {sym_key} guard (cycle {c_i})\n"
                f"+    let cur_cap = validated_limit_{mod_a}(limit, {c_i});\n"
                f"+    let _retry = apply_backoff_policy(cur_cap, {c_i}, {rng.randrange(10, 999)});\n"
                f"{context_block_b}\n"
                f"     Ok(())\n"
                f"*** Update File: {rel_file_b}\n"
                f"@@ -120,12 +120,22 @@ mod {mod_b}_checks {{\n"
                f"     #[test]\n"
                f"     fn {test_name}() {{\n"
                f"-        assert!(check_legacy_{mod_b}({c_i}));\n"
                f"+        let ctx = build_test_ctx(\"{sym_key}\", {c_i});\n"
                f"+        assert_eq!(verify_{mod_a}(&ctx), Ok({c_i}));\n"
                f"     }}\n"
                f"*** End Patch\n"
            )
            lines.append(
                json.dumps(
                    {
                        "timestamp": ts,
                        "type": "response_item",
                        "payload": {
                            "type": "function_call",
                            "id": call_patch_id,
                            "name": "apply_patch",
                            "call_id": call_patch_id,
                            "arguments": json.dumps({"patch": patch_text}),
                        },
                    },
                    ensure_ascii=False,
                )
            )
            lines.append(
                json.dumps(
                    {
                        "timestamp": ts,
                        "type": "response_item",
                        "payload": {
                            "type": "function_call_output",
                            "id": f"out-{call_patch_id}",
                            "call_id": call_patch_id,
                            "output": (
                                f"Success. Updated the following files:\n"
                                f"M {target_f}\n"
                                f"M {rel_file_b}\n"
                                + "\n".join(
                                    f"verified hunk {h_i:02d} applied cleanly at offset {200 + h_i * 64 + c_i}"
                                    for h_i in range(1, 11)
                                )
                                + "\n"
                            ),
                        },
                    },
                    ensure_ascii=False,
                )
            )
        # 5. Passing verification command + output (calibrated ~55 KiB heavy vs ~800 B concise)
        pass_case_cnt = 720 if (c_i % 3 == 0) else 6
        ok_cases = "\n".join(
            f"test {mod_a}::tests::case_{k:03d}_{c_i} ... ok (0.{1 + (k + c_i) % 9}ms)"
            for k in range(pass_case_cnt)
        )
        lines.append(
            json.dumps(
                {
                    "timestamp": ts,
                    "type": "response_item",
                    "payload": {
                        "type": "function_call",
                        "id": call_ok_id,
                        "name": "exec_command",
                        "call_id": call_ok_id,
                        "arguments": json.dumps({"cmd": cmd_str, "workdir": str(repo_dir)}),
                    },
                },
                ensure_ascii=False,
            )
        )
        lines.append(
            json.dumps(
                {
                    "timestamp": ts,
                    "type": "response_item",
                    "payload": {
                        "type": "function_call_output",
                        "id": f"out-{call_ok_id}",
                        "call_id": call_ok_id,
                        "output": (
                            f"Process exited with code 0\nOutput:\n"
                            f"   Compiling pkg_{repo_idx:02d}_{mod_a} v0.1.{c_i % 90} ({repo_dir}/crates/pkg_{repo_idx:02d}_{mod_a})\n"
                            f"    Finished `test` profile [unoptimized + debuginfo] target(s) in 1.{10 + (c_i % 80):02d}s\n"
                            f"     Running unittests src/lib.rs (target/debug/deps/pkg_{repo_idx:02d}_{mod_a})\n"
                            f"{ok_cases}\n"
                            f"test {test_name} ... ok\n"
                            f"test result: ok. {pass_case_cnt + 1} passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.0{1 + (c_i % 8)}s\n"
                        ),
                    },
                },
                ensure_ascii=False,
            )
        )

    return lines


def generate_realistic_corpus(
    ws_root: Path,
    codex_home: Path,
    s4b_new_file: Path,
    s4c_new_file: Path,
    *,
    num_repos: int,
    num_sessions: int,
    long_sessions: int,
    very_long_sessions: int,
    regular_cycles: int,
    long_cycles: int,
    very_long_cycles: int,
    seed: int,
) -> dict[str, Any]:
    """Generate statistically calibrated synthetic Coding Agent corpus across `num_repos` real git repos."""
    rng = random.Random(seed)
    repo_dirs: list[Path] = []
    for r_i in range(num_repos):
        rd = (ws_root / f"repo_{r_i:02d}").resolve()
        rd.mkdir(parents=True, exist_ok=True)
        for git_cmd in (
            ["git", "init"],
            ["git", "config", "user.email", "bench@rsvu.local"],
            ["git", "config", "user.name", "SynthBench"],
        ):
            subprocess.run(git_cmd, cwd=rd, check=True, capture_output=True)
        (rd / "README.md").write_text(f"# synthetic repo {r_i}\n", encoding="utf-8")
        subprocess.run(["git", "add", "README.md"], cwd=rd, check=True, capture_output=True)
        subprocess.run(["git", "commit", "-m", "init"], cwd=rd, check=True, capture_output=True)
        repo_dirs.append(rd)

    sessions_dir = codex_home / "sessions"
    sessions_dir.mkdir(parents=True, exist_ok=True)

    total_bytes = 0
    file_sizes: list[int] = []
    active_long_path: Path | None = None
    active_long_bytes = 0

    for s_i in range(num_sessions):
        repo_idx = s_i % num_repos
        repo_dir = repo_dirs[repo_idx]
        day = 1 + (s_i % 28)
        sess_sub = sessions_dir / "2026" / "11" / f"{day:02d}"
        sess_sub.mkdir(parents=True, exist_ok=True)

        if s_i == 0:
            # Dedicated ~16 MiB active long session in repo_00 for S4a tail append
            fname = "rollout-synth-active-long.jsonl"
            cycles = very_long_cycles
            repo_idx = 0
            repo_dir = repo_dirs[0]
        elif s_i < very_long_sessions:
            fname = f"rollout-synth-vlong-{s_i:05d}.jsonl"
            cycles = very_long_cycles
        elif s_i < long_sessions:
            fname = f"rollout-synth-long-{s_i:05d}.jsonl"
            cycles = long_cycles
        else:
            fname = f"rollout-synth-reg-{s_i:05d}.jsonl"
            cycles = regular_cycles

        sess_path = sess_sub / fname
        sid = f"synth-sess-{s_i:05d}"
        seed_dec = (s_i < num_repos * 4) or (s_i % 4 == 0)

        lines = build_realistic_session_events(
            rng=rng,
            sid=sid,
            repo_dir=repo_dir,
            repo_idx=repo_idx,
            sess_idx=s_i,
            day=day,
            cycles=cycles,
            seed_decisions=seed_dec,
        )
        raw_bytes = ("\n".join(lines) + "\n").encode("utf-8")
        sess_path.write_bytes(raw_bytes)
        sz = len(raw_bytes)
        total_bytes += sz
        file_sizes.append(sz)
        if s_i == 0:
            active_long_path = sess_path
            active_long_bytes = sz

    assert active_long_path is not None
    file_sizes_sorted = sorted(file_sizes)

    def _q(q: float) -> int:
        return file_sizes_sorted[min(len(file_sizes_sorted) - 1, int((len(file_sizes_sorted) - 1) * q))]

    # Compute source_id exactly as `rsvu ingest-codex-dir` does (`codex-dir-<sha256[:16]>`)
    canon_sessions = sessions_dir.resolve()
    rel = active_long_path.resolve().relative_to(canon_sessions)
    h = hashlib.sha256()
    h.update(str(canon_sessions).encode("utf-8"))
    h.update(b"\0")
    h.update(str(rel).replace("\\", "/").encode("utf-8"))
    active_long_source_id = f"codex-dir-{h.hexdigest()[:16]}"

    # Generate standalone ~1.1 MiB new session for S4b and ~20 MiB new long session for S4c
    s4b_lines = build_realistic_session_events(
        rng=rng,
        sid="synth-s4b-new-0001",
        repo_dir=repo_dirs[0],
        repo_idx=0,
        sess_idx=9999,
        day=28,
        cycles=max(10, regular_cycles * 2),
        seed_decisions=True,
    )
    s4b_bytes = ("\n".join(s4b_lines) + "\n").encode("utf-8")
    s4b_new_file.write_bytes(s4b_bytes)

    s4c_cycles = max(45, very_long_cycles + max(15, very_long_cycles // 4))
    s4c_lines = build_realistic_session_events(
        rng=rng,
        sid="synth-s4c-new-20m",
        repo_dir=repo_dirs[0],
        repo_idx=0,
        sess_idx=9998,
        day=28,
        cycles=s4c_cycles,
        seed_decisions=True,
    )
    s4c_bytes = ("\n".join(s4c_lines) + "\n").encode("utf-8")
    s4c_new_file.write_bytes(s4c_bytes)

    return {
        "repo_dirs": repo_dirs,
        "total_corpus_bytes": total_bytes,
        "file_size_p50_kib": round(_q(0.50) / 1024.0, 1),
        "file_size_p90_mib": round(_q(0.90) / (1024.0 * 1024.0), 2),
        "file_size_p95_mib": round(_q(0.95) / (1024.0 * 1024.0), 2),
        "active_long_path": active_long_path,
        "active_long_bytes": active_long_bytes,
        "active_long_source_id": active_long_source_id,
        "s4b_bytes": len(s4b_bytes),
        "s4c_bytes": len(s4c_bytes),
    }


def query_rsvu_counts(db_path: Path) -> dict[str, Any]:
    pr20_indexes = (
        "idx_actions_session_turn",
        "idx_actions_evidence_offset",
        "idx_candidates_repo_status_topic",
        "idx_candidates_evidence_offset",
        "idx_decisions_repo_scope_topic",
    )
    with sqlite3.connect(f"file:{db_path}?mode=ro", uri=True) as con:
        sessions = con.execute("SELECT COUNT(*) FROM sessions").fetchone()[0]
        messages = con.execute("SELECT COUNT(*) FROM messages").fetchone()[0]
        actions = con.execute("SELECT COUNT(*) FROM actions").fetchone()[0]
        decisions = con.execute("SELECT COUNT(*) FROM decisions").fetchone()[0]
        pr20_rows = con.execute(
            "SELECT name, COALESCE(SUM(pgsize), 0) FROM dbstat "
            "WHERE name IN (?, ?, ?, ?, ?) GROUP BY name",
            pr20_indexes,
        ).fetchall()
        pr20_bytes = sum(int(sz) for _, sz in pr20_rows)
        idx_total_bytes = int(
            con.execute(
                "SELECT COALESCE(SUM(d.pgsize), 0) FROM dbstat d "
                "JOIN sqlite_master m ON m.name = d.name WHERE m.type = 'index'"
            ).fetchone()[0]
        )
    db_bytes = db_path.stat().st_size if db_path.exists() else 0
    wal_p = db_path.with_name(db_path.name + "-wal")
    shm_p = db_path.with_name(db_path.name + "-shm")
    wal_bytes = wal_p.stat().st_size if wal_p.exists() else 0
    shm_bytes = shm_p.stat().st_size if shm_p.exists() else 0
    total_disk = int(db_bytes + wal_bytes + shm_bytes)
    return {
        "sessions": int(sessions),
        "messages": int(messages),
        "actions": int(actions),
        "decisions": int(decisions),
        "total_disk_bytes": total_disk,
        "total_indexes_mib": round(idx_total_bytes / (1024 * 1024), 2),
        "pr20_five_indexes_mib": round(pr20_bytes / (1024 * 1024), 2),
        "pr20_five_indexes_pct": round((pr20_bytes * 100.0 / total_disk) if total_disk > 0 else 0.0, 2),
    }


def run_benchmark(args: argparse.Namespace) -> dict[str, Any]:
    repo_root = Path(__file__).resolve().parents[2]
    rsvu_bin = (repo_root / "target/release/rsvu").resolve()
    deja_bin = shutil.which("deja") or os.path.expanduser("~/.local/bin/deja")
    if not rsvu_bin.is_file():
        raise RuntimeError(f"Missing release binary: {rsvu_bin}")
    if not Path(deja_bin).is_file():
        raise RuntimeError(f"Missing deja binary: {deja_bin}")

    clean_env = build_clean_env()

    with tempfile.TemporaryDirectory(
        dir="/tmp", prefix="rsvu-synth-real-", ignore_cleanup_errors=True
    ) as td:
        tmp = Path(td).resolve()
        ws_root = tmp / "ws"
        codex_home = tmp / "codex_home"
        s4b_new_src = tmp / "rollout-synth-s4b-new.jsonl"
        s4c_new_src = tmp / "rollout-synth-s4c-new-20m.jsonl"

        print(
            f"[1/8] Generating {args.sessions} calibrated Coding Agent sessions "
            f"({args.long_sessions} long, {args.very_long_sessions} very-long, {args.repos} git repos)...",
            flush=True,
        )
        t_gen0 = time.perf_counter()
        gen_info = generate_realistic_corpus(
            ws_root,
            codex_home,
            s4b_new_src,
            s4c_new_src,
            num_repos=args.repos,
            num_sessions=args.sessions,
            long_sessions=args.long_sessions,
            very_long_sessions=args.very_long_sessions,
            regular_cycles=args.regular_cycles,
            long_cycles=args.long_cycles,
            very_long_cycles=args.very_long_cycles,
            seed=args.seed,
        )
        repo_dirs: list[Path] = gen_info["repo_dirs"]
        repo_0 = repo_dirs[0]
        repo_1 = repo_dirs[1]
        active_long_path: Path = gen_info["active_long_path"]
        active_long_sid: str = gen_info["active_long_source_id"]
        print(
            f"      Generated {round(gen_info['total_corpus_bytes'] / (1024*1024), 2)} MiB corpus "
            f"(p50={gen_info['file_size_p50_kib']} KiB, p90={gen_info['file_size_p90_mib']} MiB, "
            f"active_long={round(gen_info['active_long_bytes']/(1024*1024), 2)} MiB, "
            f"s4b={round(gen_info['s4b_bytes']/(1024*1024), 2)} MiB, "
            f"s4c={round(gen_info['s4c_bytes']/(1024*1024), 2)} MiB) in {round(time.perf_counter()-t_gen0, 2)}s",
            flush=True,
        )

        # Initialize empty legacy dir marker + clean reset helpers for cold build
        empty_lcfg = tmp / "empty_lcfg"
        empty_lidx = tmp / "empty_lidx"
        empty_lcfg.mkdir()
        empty_lidx.mkdir()
        (empty_lcfg / "config.toml").write_text("exclude_projects = []\n", encoding="utf-8")

        rsvu_db = tmp / "rsvu_real.db"
        deja_sbx = tmp / "deja_sbx"
        deja_idx = deja_sbx / "idx/index.db"

        # 2. Cold Build comparison (repeat N=--runs-cold-build against cleanly reset DB/index)
        print(
            f"[2/8] Cold build (N={args.runs_cold_build}): rsvu ingest-codex-dir vs deja index --rebuild...",
            flush=True,
        )
        r_cb_samples: list[dict[str, float]] = []
        d_cb_samples: list[dict[str, float]] = []
        rsvu_ingest_rep: dict[str, Any] = {}
        rsvu_counts: dict[str, Any] = {}
        deja_env_build: dict[str, str] = {}
        deja_env: dict[str, str] = {}
        deja_idx_bytes = 0
        deja_exp_bytes = 0

        for cb_i in range(args.runs_cold_build):
            for p in (rsvu_db, Path(f"{rsvu_db}-wal"), Path(f"{rsvu_db}-shm")):
                p.unlink(missing_ok=True)
            if deja_idx.exists():
                shutil.rmtree(deja_idx)

            subprocess.run(
                [str(rsvu_bin), "init-db", "--db", str(rsvu_db)],
                env=clean_env,
                check=True,
                capture_output=True,
            )
            subprocess.run(
                [
                    str(rsvu_bin),
                    "migrate-legacy-policy",
                    "--db",
                    str(rsvu_db),
                    "--legacy-config-dir",
                    str(empty_lcfg),
                    "--legacy-index-dir",
                    str(empty_lidx),
                ],
                env=clean_env,
                check=True,
                capture_output=True,
            )
            rc_rb, out_rb, err_rb, rsvu_build_m = run_timed(
                [
                    str(rsvu_bin),
                    "ingest-codex-dir",
                    "--db",
                    str(rsvu_db),
                    "--dir",
                    str(codex_home / "sessions"),
                    "--mode",
                    "offline",
                    "--segment-turns",
                    "32",
                    "--require-migrated-policy",
                ],
                env=clean_env,
                timeout=900.0,
            )
            if rc_rb != 0:
                raise RuntimeError(f"rsvu cold build failed (iter={cb_i}) rc={rc_rb}: {err_rb}")
            rsvu_ingest_rep = json.loads(out_rb)
            rsvu_counts = query_rsvu_counts(rsvu_db)
            if int(rsvu_ingest_rep.get("files_ingested", 0)) != args.sessions:
                raise RuntimeError(f"Expected {args.sessions} ingested files, got {rsvu_ingest_rep}")
            r_cb_samples.append(rsvu_build_m)

            deja_idx.parent.mkdir(parents=True, exist_ok=True)
            deja_env_build = build_deja_env(
                deja_sbx, deja_idx, codex_home=codex_home, stores="codex", no_auto_index=False
            )
            rc_db, _, err_db, deja_build_m = run_timed(
                [deja_bin, "index", "--rebuild", "--quiet"],
                env=deja_env_build,
                timeout=900.0,
            )
            if rc_db not in (0, 3):
                raise RuntimeError(f"deja cold build failed (iter={cb_i}) rc={rc_db}: {err_db}")
            deja_env = build_deja_env(
                deja_sbx, deja_idx, codex_home=codex_home, stores="codex", no_auto_index=True
            )
            deja_idx_bytes = dir_size_bytes(deja_idx)
            deja_exp_bytes = (
                (deja_idx / "experience.gob").stat().st_size
                if (deja_idx / "experience.gob").is_file()
                else 0
            )
            d_cb_samples.append(deja_build_m)

        rsvu_cb_sum = summarize_metrics(r_cb_samples)
        deja_cb_sum = summarize_metrics(d_cb_samples)
        print(
            f"      rsvu build P50={round(rsvu_cb_sum['wall_ms_p50']/1000, 2)}s ({rsvu_counts['messages']:,} msgs, "
            f"{rsvu_counts['actions']:,} actions, DB={round(rsvu_counts['total_disk_bytes']/(1024*1024), 1)} MiB) | "
            f"deja build P50={round(deja_cb_sum['wall_ms_p50']/1000, 2)}s (idx={round(deja_idx_bytes/(1024*1024), 1)} MiB, "
            f"experience.gob={round(deja_exp_bytes/(1024*1024), 2)} MiB)",
            flush=True,
        )

        # 3. Interleaved S1_search, S1_highfreq, S2_hook_cold, S2_hook_warm, S3_cross_project
        print(f"[3/8] Running S1/S1_highfreq/S2/S3 interleaved queries (N={args.runs})...", flush=True)
        rt_dir = tmp / "rt_main"
        daemon, sock_path = start_daemon(rsvu_bin, rsvu_db, rt_dir, clean_env)
        queries = [
            "wal_pool",
            "SQLITE_NOMEM",
            "fts_tokenizer",
            "bounded retry",
            "32 MiB",
        ]
        highfreq_queries = [
            "error",
            "cargo",
            "process_batch",
            "FAILED",
            "crates",
        ]
        prompt_text = "检查 cfg:fts_tokenizer_cap_r00 与 sym:wal_pool_r00_s0000 配置约束"
        audit_tmp = tmp / "audit_query.json"
        daemon_fp_tmp = tmp / "daemon_fp.json"
        r_s1, d_s1 = [], []
        r_s1_hf, d_s1_hf = [], []
        r_hf_timeouts, r_hf_errors, d_hf_errors = 0, 0, 0
        r_s2c, d_s2c = [], []
        r_s2w, d_s2w = [], []
        r_s3, d_s3 = [], []

        try:
            for i in range(args.runs + 1):
                q = queries[i % len(queries)]
                # S1_search (IPC: measure CLI + shared daemon)
                rc_r, out_r, err_r, m_r = run_timed_with_daemon(
                    [
                        str(rsvu_bin),
                        "search",
                        "--socket",
                        str(sock_path),
                        "--cwd",
                        str(repo_0),
                        "--host",
                        "codex",
                        "--session",
                        f"s1-{i}",
                        "--query",
                        q,
                    ],
                    daemon_pid=daemon.pid,
                    fp_json=daemon_fp_tmp,
                    env=clean_env,
                )
                rc_d, out_d, err_d, m_d = run_timed(
                    [deja_bin, "--json", q], env=deja_env, cwd=repo_0
                )
                if rc_r != 0 or rc_d != 0:
                    raise RuntimeError(f"S1 failed rc_r={rc_r} ({err_r}) rc_d={rc_d} ({err_d})")
                if not json.loads(out_r).get("hits") or not json.loads(out_d).get("hits"):
                    raise RuntimeError(f"S1 returned empty hits at iter={i} query={q}")
                if i > 0:
                    r_s1.append(m_r)
                    d_s1.append(m_d)

                # S1_highfreq (IPC: measure CLI + shared daemon; never abort on timeout)
                q_hf = highfreq_queries[i % len(highfreq_queries)]
                rc_rhf, _, err_rhf, m_rhf = run_timed_with_daemon(
                    [
                        str(rsvu_bin),
                        "search",
                        "--socket",
                        str(sock_path),
                        "--cwd",
                        str(repo_0),
                        "--host",
                        "codex",
                        "--session",
                        f"s1hf-{i}",
                        "--query",
                        q_hf,
                    ],
                    daemon_pid=daemon.pid,
                    fp_json=daemon_fp_tmp,
                    env=clean_env,
                )
                rc_dhf, _, _, m_dhf = run_timed(
                    [deja_bin, "--json", q_hf], env=deja_env, cwd=repo_0
                )
                if i > 0:
                    r_s1_hf.append(m_rhf)
                    d_s1_hf.append(m_dhf)
                    if rc_rhf != 0:
                        if "timeout" in err_rhf.lower():
                            r_hf_timeouts += 1
                        else:
                            r_hf_errors += 1
                    if rc_dhf != 0:
                        d_hf_errors += 1

                # S2_hook_cold
                clear_deja_ephemeral(deja_idx)
                audit_tmp.unlink(missing_ok=True)
                rc_r, _, err_r, m_rc = run_timed(
                    [
                        str(rsvu_bin),
                        "hook-prompt",
                        "--db",
                        str(rsvu_db),
                        "--cwd",
                        str(repo_0),
                        "--host",
                        "codex",
                        "--session",
                        f"s2c-{i}",
                        "--prompt",
                        prompt_text,
                        "--audit-json",
                        str(audit_tmp),
                    ],
                    env=clean_env,
                )
                dj_payload = json.dumps(
                    {
                        "prompt": prompt_text,
                        "session_id": f"s2c-{i}",
                        "cwd": str(repo_0),
                        "harness": "codex",
                    },
                    ensure_ascii=False,
                )
                rc_d, _, err_d, m_dc = run_timed(
                    [deja_bin, "hook-prompt"], env=deja_env, cwd=repo_0, stdin_text=dj_payload
                )
                if rc_r != 0 or rc_d != 0:
                    raise RuntimeError(f"S2 cold failed rc_r={rc_r} ({err_r}) rc_d={rc_d} ({err_d})")
                aud_c = json.loads(audit_tmp.read_text(encoding="utf-8"))
                if aud_c.get("degraded_reason") is not None or int(aud_c.get("items_returned", 0)) < 1:
                    raise RuntimeError(f"S2 cold rsvu audit failure: {aud_c}")
                if i > 0:
                    r_s2c.append(m_rc)
                    d_s2c.append(m_dc)

                # S2_hook_warm (IPC: measure CLI + shared daemon)
                audit_tmp.unlink(missing_ok=True)
                rc_r, _, err_r, m_rw = run_timed_with_daemon(
                    [
                        str(rsvu_bin),
                        "hook-prompt",
                        "--socket",
                        str(sock_path),
                        "--cwd",
                        str(repo_0),
                        "--host",
                        "codex",
                        "--session",
                        f"s2w-{i}",
                        "--prompt",
                        prompt_text,
                        "--audit-json",
                        str(audit_tmp),
                    ],
                    daemon_pid=daemon.pid,
                    fp_json=daemon_fp_tmp,
                    env=clean_env,
                )
                rc_d, _, err_d, m_dw = run_timed(
                    [deja_bin, "hook-prompt"], env=deja_env, cwd=repo_0, stdin_text=dj_payload
                )
                if rc_r != 0 or rc_d != 0:
                    raise RuntimeError(f"S2 warm failed rc_r={rc_r} rc_d={rc_d}")
                aud_w = json.loads(audit_tmp.read_text(encoding="utf-8"))
                if aud_w.get("degraded_reason") is not None or int(aud_w.get("items_returned", 0)) < 1:
                    raise RuntimeError(f"S2 warm rsvu audit failure: {aud_w}")
                if i > 0:
                    r_s2w.append(m_rw)
                    d_s2w.append(m_dw)

                # S3_cross_project
                hint_file = tmp / f"s3_repo1_{i}.jsonl"
                hint_file.write_text(
                    "\n".join(
                        [
                            json.dumps(
                                {
                                    "timestamp": "2026-11-28T11:00:00Z",
                                    "type": "session_meta",
                                    "payload": {"id": f"s3-r1-{i}", "cwd": str(repo_1)},
                                }
                            ),
                            json.dumps(
                                {
                                    "timestamp": "2026-11-28T11:00:01Z",
                                    "type": "response_item",
                                    "payload": {
                                        "type": "message",
                                        "role": "user",
                                        "content": [
                                            {
                                                "type": "input_text",
                                                "text": f"Cross-project update turn {i} in repo_01",
                                            }
                                        ],
                                    },
                                }
                            ),
                        ]
                    )
                    + "\n",
                    encoding="utf-8",
                )
                ack = ipc_roundtrip(
                    sock_path,
                    {
                        "op": "ingest_hint",
                        "ctx": {"cwd": str(repo_1), "host": "codex", "session_id": f"s3-r1-{i}"},
                        "file_path": str(hint_file),
                        "source_id": f"s3-r1-{i}.jsonl",
                        "mode": "online",
                    },
                    req_id=300 + i,
                )
                ack_p = ack.get("payload") or {}
                if ack_p.get("kind") != "ingest_ack" or int(ack_p.get("committed_messages", 0)) < 1:
                    raise RuntimeError(f"S3 ingest_hint failed: {ack}")

                audit_tmp.unlink(missing_ok=True)
                rc_r3, _, _, m_r3 = run_timed_with_daemon(
                    [
                        str(rsvu_bin),
                        "hook-prompt",
                        "--socket",
                        str(sock_path),
                        "--cwd",
                        str(repo_0),
                        "--host",
                        "codex",
                        "--session",
                        f"s3-r0-{i}",
                        "--prompt",
                        prompt_text,
                        "--audit-json",
                        str(audit_tmp),
                    ],
                    daemon_pid=daemon.pid,
                    fp_json=daemon_fp_tmp,
                    env=clean_env,
                )
                aud_3 = json.loads(audit_tmp.read_text(encoding="utf-8"))
                reloads = sum(
                    int(v)
                    for v in ((aud_3.get("audit") or {}).get("cache_reloads_by_project") or {}).values()
                )
                if rc_r3 != 0 or not aud_3.get("cache_hit") or reloads != 0:
                    raise RuntimeError(f"S3 cross-project zero-reload failed: {aud_3}")

                man_p = deja_idx / "manifest.gob"
                st = man_p.stat()
                os.utime(man_p, ns=(st.st_atime_ns, st.st_mtime_ns + 2_000_000_000))
                rc_d3, _, _, m_d3 = run_timed(
                    [deja_bin, "hook-prompt"], env=deja_env, cwd=repo_0, stdin_text=dj_payload
                )
                if rc_d3 != 0:
                    raise RuntimeError(f"S3 deja failed rc={rc_d3}")
                if i > 0:
                    r_s3.append(m_r3)
                    d_s3.append(m_d3)
        finally:
            stop_daemon(daemon, sock_path)

        # 4. S5 16-way (4x4) concurrent MCP footprint on the untouched 1k-session DB/index
        print(f"[4/8] Measuring 16-way (4x4) concurrent MCP footprint ({args.mcp16_ticks * 5}s)...", flush=True)
        hosts = ["codex"] * 4 + ["cursor"] * 4 + ["claude-code"] * 4 + ["opencode"] * 4
        rt_16 = tmp / "rt_16"
        daemon16, sock16 = start_daemon(rsvu_bin, rsvu_db, rt_16, clean_env)
        r_procs: list[subprocess.Popen[str]] = []
        r_daemon_max = 0.0
        r_fwd_max = 0.0
        r_comb_max = 0.0
        r_cpus: list[float] = []
        try:
            for idx, h in enumerate(hosts):
                p = subprocess.Popen(
                    [
                        str(rsvu_bin),
                        "mcp-stdio",
                        "--socket",
                        str(sock16),
                        "--cwd",
                        str(repo_dirs[idx % len(repo_dirs)]),
                        "--host",
                        h,
                        "--session",
                        f"s5-{idx}",
                    ],
                    env=clean_env,
                    stdin=subprocess.PIPE,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.DEVNULL,
                    text=True,
                )
                r_procs.append(p)
                assert p.stdin is not None and p.stdout is not None
                p.stdin.write(
                    json.dumps(
                        {
                            "jsonrpc": "2.0",
                            "id": 1,
                            "method": "initialize",
                            "params": {"protocolVersion": "2025-03-26", "clientInfo": {"name": h}},
                        }
                    )
                    + "\n"
                )
                p.stdin.write(
                    json.dumps({"jsonrpc": "2.0", "method": "notifications/initialized"}) + "\n"
                )
                p.stdin.flush()
            for p in r_procs:
                assert p.stdout is not None
                if not p.stdout.readline():
                    raise RuntimeError("rsvu mcp-stdio closed before initialize")

            r_pids = [daemon16.pid, *[p.pid for p in r_procs]]
            for tick in range(args.mcp16_ticks):
                time.sleep(5.0)
                fp = sample_footprint(r_pids, tmp / f"fp_r16_{tick}.json")
                d_mib = fp[daemon16.pid]
                f_mibs = [fp[p.pid] for p in r_procs]
                r_daemon_max = max(r_daemon_max, d_mib)
                r_fwd_max = max(r_fwd_max, max(f_mibs))
                r_comb_max = max(r_comb_max, round(d_mib + sum(f_mibs), 3))
                ps = subprocess.run(
                    ["ps", "-o", "pcpu=", "-p", ",".join(str(x) for x in r_pids)],
                    capture_output=True,
                    text=True,
                    check=True,
                )
                r_cpus.append(sum(float(x) for x in ps.stdout.split()))
        finally:
            for p in r_procs:
                p.terminate()
            for p in r_procs:
                try:
                    p.wait(timeout=3.0)
                except subprocess.TimeoutExpired:
                    p.kill()
            stop_daemon(daemon16, sock16)

        d_procs: list[subprocess.Popen[str]] = []
        d_single_max = 0.0
        d_comb_max = 0.0
        d_cpus: list[float] = []
        try:
            for h in hosts:
                p = subprocess.Popen(
                    [deja_bin, "mcp"],
                    env=deja_env,
                    stdin=subprocess.PIPE,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.DEVNULL,
                    text=True,
                )
                d_procs.append(p)
                assert p.stdin is not None and p.stdout is not None
                p.stdin.write(
                    json.dumps(
                        {
                            "jsonrpc": "2.0",
                            "id": 1,
                            "method": "initialize",
                            "params": {"protocolVersion": "2025-03-26", "clientInfo": {"name": h}},
                        }
                    )
                    + "\n"
                )
                p.stdin.write(
                    json.dumps({"jsonrpc": "2.0", "method": "notifications/initialized"}) + "\n"
                )
                p.stdin.flush()
            for p in d_procs:
                assert p.stdout is not None
                if not p.stdout.readline():
                    raise RuntimeError("deja mcp closed before initialize")

            d_pids = [p.pid for p in d_procs]
            for tick in range(args.mcp16_ticks):
                time.sleep(5.0)
                fp = sample_footprint(d_pids, tmp / f"fp_d16_{tick}.json")
                mibs = [fp[pid] for pid in d_pids]
                d_single_max = max(d_single_max, max(mibs))
                d_comb_max = max(d_comb_max, round(sum(mibs), 3))
                ps = subprocess.run(
                    ["ps", "-o", "pcpu=", "-p", ",".join(str(x) for x in d_pids)],
                    capture_output=True,
                    text=True,
                    check=True,
                )
                d_cpus.append(sum(float(x) for x in ps.stdout.split()))
        finally:
            for p in d_procs:
                p.terminate()
            for p in d_procs:
                try:
                    p.wait(timeout=3.0)
                except subprocess.TimeoutExpired:
                    p.kill()

        # 5. S4b: Add a brand-new ~1.1 MiB session on CoW clones (before S4a mutates active_long_path)
        print(f"[5/8] Running S4b_new_session (~{round(gen_info['s4b_bytes']/(1024*1024),2)} MiB file, N={args.runs_s4})...", flush=True)
        r_s4b, d_s4b = [], []
        s4b_deja_dst = codex_home / "sessions/2026/11/28/rollout-synth-s4b-added.jsonl"
        for i in range(args.runs_s4 + 1):
            with tempfile.TemporaryDirectory(
                dir="/tmp", prefix="rsvu-synth-s4b-", ignore_cleanup_errors=True
            ) as s4_td:
                s4_tmp = Path(s4_td)
                r_db_copy = s4_tmp / "rsvu.db"
                cow_clone(rsvu_db, r_db_copy)
                s4b_copy = s4_tmp / "rollout-synth-s4b.jsonl"
                cow_clone(s4b_new_src, s4b_copy)
                rc_r, _, err_r, m_r4b = run_timed(
                    [
                        str(rsvu_bin),
                        "ingest-codex",
                        "--db",
                        str(r_db_copy),
                        "--file",
                        str(s4b_copy),
                        "--cwd",
                        str(repo_0),
                        "--source-id",
                        f"synth-s4b-{i}",
                        "--mode",
                        "online",
                    ],
                    env=clean_env,
                )
                if rc_r != 0:
                    raise RuntimeError(f"rsvu S4b failed rc={rc_r}: {err_r}")

                d_sbx = s4_tmp / "deja_s4b"
                d_idx = d_sbx / "idx/index.db"
                cow_clone(deja_idx, d_idx)
                cow_clone(s4b_new_src, s4b_deja_dst)
                try:
                    d_env_s4b = build_deja_env(
                        d_sbx, d_idx, codex_home=codex_home, stores="codex", no_auto_index=False
                    )
                    rc_d, _, err_d, m_d4b = run_timed([deja_bin, "index", "--quiet"], env=d_env_s4b)
                    if rc_d not in (0, 3):
                        raise RuntimeError(f"deja S4b failed rc={rc_d}: {err_d}")
                finally:
                    s4b_deja_dst.unlink(missing_ok=True)
                if i > 0:
                    r_s4b.append(m_r4b)
                    d_s4b.append(m_d4b)

        # 6. S4c: Add a brand-new ~20 MiB long session from scratch on CoW clones
        print(f"[6/8] Running S4c_new_long_session (~{round(gen_info['s4c_bytes']/(1024*1024),2)} MiB file, N={args.runs_s4})...", flush=True)
        r_s4c, d_s4c = [], []
        s4c_deja_dst = codex_home / "sessions/2026/11/28/rollout-synth-s4c-added-20m.jsonl"
        for i in range(args.runs_s4 + 1):
            with tempfile.TemporaryDirectory(
                dir="/tmp", prefix="rsvu-synth-s4c-", ignore_cleanup_errors=True
            ) as s4c_td:
                s4c_tmp = Path(s4c_td)
                r_db_copy = s4c_tmp / "rsvu.db"
                cow_clone(rsvu_db, r_db_copy)
                s4c_copy = s4c_tmp / "rollout-synth-s4c.jsonl"
                cow_clone(s4c_new_src, s4c_copy)
                rc_r, _, err_r, m_r4c = run_timed(
                    [
                        str(rsvu_bin),
                        "ingest-codex",
                        "--db",
                        str(r_db_copy),
                        "--file",
                        str(s4c_copy),
                        "--cwd",
                        str(repo_0),
                        "--source-id",
                        f"synth-s4c-{i}",
                        "--mode",
                        "online",
                    ],
                    env=clean_env,
                )
                if rc_r != 0:
                    raise RuntimeError(f"rsvu S4c failed rc={rc_r}: {err_r}")

                d_sbx = s4c_tmp / "deja_s4c"
                d_idx = d_sbx / "idx/index.db"
                cow_clone(deja_idx, d_idx)
                cow_clone(s4c_new_src, s4c_deja_dst)
                try:
                    d_env_s4c = build_deja_env(
                        d_sbx, d_idx, codex_home=codex_home, stores="codex", no_auto_index=False
                    )
                    rc_d, _, err_d, m_d4c = run_timed([deja_bin, "index", "--quiet"], env=d_env_s4c)
                    if rc_d not in (0, 3):
                        raise RuntimeError(f"deja S4c failed rc={rc_d}: {err_d}")
                finally:
                    s4c_deja_dst.unlink(missing_ok=True)
                if i > 0:
                    r_s4c.append(m_r4c)
                    d_s4c.append(m_d4c)

        # 7. S4a: Tail-append 1 fix cycle to existing ~16 MiB active long session
        # Preserves the exact inode & path so rsvu executes true ByteOffset resume + prefix-freeze sliding window.
        print(
            f"[7/8] Running S4a_long_session_tail_append (appending turns to ~{round(gen_info['active_long_bytes']/(1024*1024),1)} MiB session, N={args.runs_s4})...",
            flush=True,
        )
        r_s4a, d_s4a = [], []
        prev_offset = active_long_path.stat().st_size
        rng_tail = random.Random(args.seed + 999)
        for i in range(args.runs_s4 + 1):
            tail_events = build_realistic_session_events(
                rng=rng_tail,
                sid="synth-sess-00000",
                repo_dir=repo_0,
                repo_idx=0,
                sess_idx=i + 10000,
                day=28,
                cycles=1,
                seed_decisions=False,
            )[1:]  # skip duplicate session_meta
            with active_long_path.open("a", encoding="utf-8") as fh:
                fh.write("\n".join(tail_events) + "\n")

            rc_r, out_r4a, err_r, m_r4a = run_timed(
                [
                    str(rsvu_bin),
                    "ingest-codex",
                    "--db",
                    str(rsvu_db),
                    "--file",
                    str(active_long_path),
                    "--cwd",
                    str(repo_0),
                    "--source-id",
                    active_long_sid,
                    "--mode",
                    "online",
                ],
                env=clean_env,
            )
            if rc_r != 0:
                raise RuntimeError(f"rsvu S4a failed rc={rc_r}: {err_r}")
            s4a_rep = json.loads(out_r4a)
            if int(s4a_rep.get("messages_upserted", 0)) < 1 or int(s4a_rep.get("committed_offset", 0)) <= prev_offset:
                raise RuntimeError(f"rsvu S4a did not advance ByteOffset as expected: prev={prev_offset}, rep={s4a_rep}")
            prev_offset = int(s4a_rep["committed_offset"])

            rc_d, _, err_d, m_d4a = run_timed([deja_bin, "index", "--quiet"], env=deja_env_build)
            if rc_d not in (0, 3):
                raise RuntimeError(f"deja S4a failed rc={rc_d}: {err_d}")

            if i > 0:
                r_s4a.append(m_r4a)
                d_s4a.append(m_d4a)

    mac_ver = subprocess.run(
        ["sw_vers", "-productVersion"], capture_output=True, text=True, check=True
    ).stdout.strip()
    chip = subprocess.run(
        ["sysctl", "-n", "machdep.cpu.brand_string"], capture_output=True, text=True, check=True
    ).stdout.strip()
    ram_gib = int(
        subprocess.run(["sysctl", "-n", "hw.memsize"], capture_output=True, text=True, check=True).stdout.strip()
    ) // (1024**3)

    raw_mib = gen_info["total_corpus_bytes"] / (1024 * 1024)
    return {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "host_env": {
            "os": f"macOS {mac_ver}",
            "arch": platform.machine(),
            "chip": chip,
            "ram_gib": ram_gib,
            "dejavu_version": "0.25.5",
        },
        "corpus": {
            "kind": "100% synthetic statistically calibrated Coding Agent Codex JSONL corpus",
            "calibration_basis": "Aggregate statistical ratios observed on real Coding Agent logs (~15.5 msgs/MiB, ~29.4 calls/MiB, heavy-tailed session & tool-output sizes; zero real content copied)",
            "seed": args.seed,
            "repos": args.repos,
            "unique_file_paths": args.repos * 200,
            "sessions": args.sessions,
            "long_sessions": args.long_sessions,
            "very_long_sessions": args.very_long_sessions,
            "raw_corpus_mib": round(raw_mib, 2),
            "file_size_p50_kib": gen_info["file_size_p50_kib"],
            "file_size_p90_mib": gen_info["file_size_p90_mib"],
            "file_size_p95_mib": gen_info["file_size_p95_mib"],
            "msgs_per_mib": round(rsvu_counts["messages"] / raw_mib, 2) if raw_mib > 0 else 0.0,
            "actions_per_mib": round(rsvu_counts["actions"] / raw_mib, 2) if raw_mib > 0 else 0.0,
            "active_long_session_mib": round(gen_info["active_long_bytes"] / (1024 * 1024), 2),
            "s4b_new_session_mib": round(gen_info["s4b_bytes"] / (1024 * 1024), 2),
            "s4c_new_long_session_mib": round(gen_info["s4c_bytes"] / (1024 * 1024), 2),
            "rsvu_files_ingested": int(rsvu_ingest_rep.get("files_ingested", 0)),
            "rsvu_files_skipped": int(rsvu_ingest_rep.get("files_skipped_unresolvable_scope", 0)),
        },
        "cold_build": {
            "rsvu": {
                **rsvu_cb_sum,
                "wall_ms": rsvu_cb_sum["wall_ms_p50"],
                "peak_mib": rsvu_cb_sum["peak_mib_max"],
                "db_total_mib": round(rsvu_counts["total_disk_bytes"] / (1024 * 1024), 2),
                "total_indexes_mib": rsvu_counts["total_indexes_mib"],
                "pr20_five_indexes_mib": rsvu_counts["pr20_five_indexes_mib"],
                "pr20_five_indexes_pct": rsvu_counts["pr20_five_indexes_pct"],
                "sessions": rsvu_counts["sessions"],
                "messages": rsvu_counts["messages"],
                "actions": rsvu_counts["actions"],
                "decisions": rsvu_counts["decisions"],
            },
            "deja_v0255": {
                **deja_cb_sum,
                "wall_ms": deja_cb_sum["wall_ms_p50"],
                "peak_mib": deja_cb_sum["peak_mib_max"],
                "index_total_mib": round(deja_idx_bytes / (1024 * 1024), 2),
                "experience_gob_mib": round(deja_exp_bytes / (1024 * 1024), 2),
            },
        },
        "scenarios": {
            "S1_search": {"rsvu_ipc": summarize_metrics(r_s1), "deja_v0255": summarize_metrics(d_s1)},
            "S1_highfreq": {
                "rsvu_ipc": {
                    **summarize_metrics(r_s1_hf),
                    "timeouts": r_hf_timeouts,
                    "errors": r_hf_errors,
                    "ok_runs": len(r_s1_hf) - r_hf_timeouts - r_hf_errors,
                },
                "deja_v0255": {
                    **summarize_metrics(d_s1_hf),
                    "errors": d_hf_errors,
                    "ok_runs": len(d_s1_hf) - d_hf_errors,
                },
            },
            "S2_hook_cold": {"rsvu_cli_db": summarize_metrics(r_s2c), "deja_v0255": summarize_metrics(d_s2c)},
            "S2_hook_warm": {"rsvu_ipc": summarize_metrics(r_s2w), "deja_v0255": summarize_metrics(d_s2w)},
            "S3_cross_project": {
                "rsvu_ipc_zero_reload": summarize_metrics(r_s3),
                "deja_v0255_manifest_touch": summarize_metrics(d_s3),
            },
            "S4a_long_session_tail_append": {
                "rsvu_cli_online": summarize_metrics(r_s4a),
                "deja_v0255": summarize_metrics(d_s4a),
            },
            "S4b_new_session_1mib": {
                "rsvu_cli_online": summarize_metrics(r_s4b),
                "deja_v0255": summarize_metrics(d_s4b),
            },
            "S4c_new_long_session_20mib": {
                "rsvu_cli_online": summarize_metrics(r_s4c),
                "deja_v0255": summarize_metrics(d_s4c),
            },
        },
        "mcp_16way_idle_4x4": {
            "clients": "4 Codex + 4 Cursor + 4 Claude Code + 4 OpenCode (16 MCP connections)",
            "steady_window_sec": args.mcp16_ticks * 5,
            "rsvu": {
                "processes": "1 daemon + 16 mcp-stdio",
                "daemon_mib_max": round(r_daemon_max, 3),
                "forwarder_single_mib_max": round(r_fwd_max, 3),
                "combined_mib_max": round(r_comb_max, 3),
                "idle_cpu_pct_mean": round(sum(r_cpus) / len(r_cpus), 3),
            },
            "deja_v0255": {
                "processes": "16 deja mcp",
                "single_proc_mib_max": round(d_single_max, 3),
                "combined_mib_max": round(d_comb_max, 3),
                "idle_cpu_pct_mean": round(sum(d_cpus) / len(d_cpus), 3),
            },
        },
    }


def _fmt_rsvu_peak_mib(m: dict[str, Any]) -> str:
    if m.get("measurement_scope") == "client_plus_shared_daemon":
        return (
            f"{m['combined_mib_max']} MiB"
            f"（CLI `{m['client_peak_mib_max']}` + 共享 Daemon `{m['daemon_mib_max']}`）"
        )
    return f"{m['peak_mib_max']} MiB"


def render_report_md(summary: dict[str, Any]) -> str:
    env = summary["host_env"]
    c = summary["corpus"]
    cb = summary["cold_build"]
    sc = summary["scenarios"]
    m16 = summary["mcp_16way_idle_4x4"]
    cb_runs = cb["rsvu"]["runs"]
    lines = [
        "# 公开可复现统计校准大规模对比基准：`rsvu` vs `déjà vu v0.25.5`",
        "",
        f"- **测试时间**：`{summary['generated_at']}`",
        f"- **硬件与系统**：`{env['chip']}, {env['ram_gib']} GiB, {env['os']} ({env['arch']})`",
        f"- **语料规模**：`{c['sessions']}` 份按真实聚合统计比例校准的合成 Codex JSONL（含 `{c['long_sessions']}` 份长会话 / `{c['very_long_sessions']}` 份超长会话，总计 `{c['raw_corpus_mib']} MiB`、`{cb['rsvu']['messages']:,}` 消息（`{c['msgs_per_mib']} msg/MiB`）、`{cb['rsvu']['actions']:,}` 工具调用（`{c['actions_per_mib']} action/MiB`），文件大小 `P50={c['file_size_p50_kib']} KiB / P90={c['file_size_p90_mib']} MiB / P95={c['file_size_p95_mib']} MiB`，覆盖 `{c['repos']}` 个 git 仓库与 `{c['unique_file_paths']:,}` 个源码路径，`seed={c['seed']}`），双方 **100% 完整入库**（`rsvu` 入库 `{c['rsvu_files_ingested']}` / 跳过 `{c['rsvu_files_skipped']}`）",
        "- **测量口径**：查询、钩子与增量更新 8 项场景严格每组 **`N=20`** 次独立测量；所有经 Daemon 处理的 IPC 场景均按 **`CLI + 共享 Daemon` 合并物理内存与合并 CPU** 报告（与独立运行 `deja` 同口径对比）。首次 1 GiB 全量冷建库作为初始化观测单独列出。",
        "- **复现命令**：`python3 scripts/bench/run_synthetic_scale_bench.py`（可用 `--runs-cold-build K` 重复冷建库）",
        "",
        f"## 1. 首次 ~1 GiB 全量冷建库初始化成本（`N={cb_runs}` 观测，独立清库重跑可用 `--runs-cold-build`）",
        "",
        "| 场景 | `rsvu` P50 / P95 | `rsvu` 峰值内存 & 磁盘产物 | `deja v0.25.5` P50 / P95 | `deja` 峰值内存 & 磁盘产物 |",
        "| --- | ---: | ---: | ---: | ---: |",
        f"| 首次全量建库 (`{c['sessions']}` 会话 / `{c['raw_corpus_mib']} MiB`, `N={cb_runs}`) | {round(cb['rsvu']['wall_ms_p50']/1000.0, 2)} / {round(cb['rsvu']['wall_ms_p95']/1000.0, 2)} s | {cb['rsvu']['peak_mib_max']} MiB（DB `{cb['rsvu']['db_total_mib']} MiB`，总索引 `{cb['rsvu']['total_indexes_mib']} MiB`，PR #20 5 索引 `{cb['rsvu']['pr20_five_indexes_mib']} MiB` / `{cb['rsvu']['pr20_five_indexes_pct']}%`） | {round(cb['deja_v0255']['wall_ms_p50']/1000.0, 2)} / {round(cb['deja_v0255']['wall_ms_p95']/1000.0, 2)} s | {cb['deja_v0255']['peak_mib_max']} MiB（索引 `{cb['deja_v0255']['index_total_mib']} MiB` / `experience.gob` `{cb['deja_v0255']['experience_gob_mib']} MiB`） |",
        "",
        "## 2. 查询、钩子与增量更新对比（全部 8 项场景严格每组 `N=20`，IPC 含共享 Daemon 同口径）",
        "",
        "| 场景 | `rsvu` P50 / P95 | `rsvu` 合并峰值内存 | `rsvu` CPU P50 | `deja v0.25.5` P50 / P95 | `deja` 峰值内存 |",
        "| --- | ---: | ---: | ---: | ---: | ---: |",
    ]
    for key, label in [
        ("S1_search", "S1_search 限定/低频技术词搜索 (IPC)"),
        ("S1_highfreq", "S1_highfreq 高频通用词搜索 (IPC: `error`/`cargo` 等)"),
        ("S2_hook_cold", "S2_hook_cold 冷钩子 (独立进程)"),
        ("S2_hook_warm", "S2_hook_warm 热钩子 (IPC)"),
        ("S3_cross_project", "S3_cross_project 跨项目隔离/失效 (IPC)"),
        ("S4a_long_session_tail_append", f"S4a_tail_append {c['active_long_session_mib']} MiB 长会话尾部追加 (独立进程)"),
        ("S4b_new_session_1mib", f"S4b_new_session 新增 {c['s4b_new_session_mib']} MiB 会话 (独立进程)"),
        ("S4c_new_long_session_20mib", f"S4c_new_long_session 新增 {c['s4c_new_long_session_mib']} MiB 长会话（首导，独立进程）"),
    ]:
        row = sc[key]
        r_k = next(k for k in row if k.startswith("rsvu"))
        d_k = next(k for k in row if k.startswith("deja"))
        r_m, d_m = row[r_k], row[d_k]
        extra_r = f"（timeouts={r_m['timeouts']}, errors={r_m['errors']}）" if "timeouts" in r_m and (r_m["timeouts"] or r_m["errors"]) else ""
        lines.append(
            f"| {label} (`N={r_m['runs']}`) | {r_m['wall_ms_p50']} / {r_m['wall_ms_p95']} ms{extra_r} | {_fmt_rsvu_peak_mib(r_m)} | "
            f"{r_m['cpu_ms_total_p50']} ms | {d_m['wall_ms_p50']} / {d_m['wall_ms_p95']} ms | {d_m['peak_mib_max']} MiB |"
        )

    lines.extend([
        "",
        f"## 3. 16 路四宿主并发 MCP 稳态内存（4×4，{m16['steady_window_sec']}s `footprint -j`）",
        "",
        "| 指标 | `rsvu` (`1 daemon + 16 mcp-stdio`) | `deja v0.25.5` (`16 deja mcp`) |",
        "| --- | ---: | ---: |",
        f"| 合计物理内存峰值 | **{m16['rsvu']['combined_mib_max']} MiB**（Daemon `{m16['rsvu']['daemon_mib_max']} MiB` + 单转发 `<= {m16['rsvu']['forwarder_single_mib_max']} MiB`） | **{m16['deja_v0255']['combined_mib_max']} MiB**（单进程 `<= {m16['deja_v0255']['single_proc_mib_max']} MiB`） |",
        f"| 空闲期 CPU 均值 | {m16['rsvu']['idle_cpu_pct_mean']}% | {m16['deja_v0255']['idle_cpu_pct_mean']}% |",
    ])
    return "\n".join(lines) + "\n"


def main() -> int:
    ap = argparse.ArgumentParser(description="Run 100% reproducible calibrated large-scale benchmark.")
    ap.add_argument("--sessions", type=int, default=1000)
    ap.add_argument("--long-sessions", type=int, default=80)
    ap.add_argument("--very-long-sessions", type=int, default=10)
    ap.add_argument("--regular-cycles", type=int, default=8)
    ap.add_argument("--long-cycles", type=int, default=60)
    ap.add_argument("--very-long-cycles", type=int, default=240)
    ap.add_argument("--repos", type=int, default=30)
    ap.add_argument("--runs", type=int, default=20)
    ap.add_argument("--runs-s4", type=int, default=20)
    ap.add_argument(
        "--runs-cold-build",
        type=int,
        default=1,
        help="Full cold-build runs against cleanly reset DB/index (default 1 since a 1 GiB build takes ~6 min)",
    )
    ap.add_argument("--mcp16-ticks", type=int, default=6)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--dry-run-smoke", action="store_true", help="Run a tiny 50-session smoke check only")
    args = ap.parse_args()

    if args.dry_run_smoke:
        args.sessions = 50
        args.long_sessions = 4
        args.very_long_sessions = 1
        args.regular_cycles = 3
        args.long_cycles = 12
        args.very_long_cycles = 36
        args.repos = 5
        args.runs = 2
        args.runs_s4 = 2
        args.runs_cold_build = 1
        args.mcp16_ticks = 1

    repo_root = Path(__file__).resolve().parents[2]
    out_dir = repo_root / "baselines/synthetic_scale"
    out_dir.mkdir(parents=True, exist_ok=True)

    summary = run_benchmark(args)
    if args.dry_run_smoke:
        print("[8/8] Smoke run passed:", json.dumps({
            "corpus": summary["corpus"],
            "pr20_five_indexes_mib": summary["cold_build"]["rsvu"]["pr20_five_indexes_mib"],
            "s1_highfreq": summary["scenarios"]["S1_highfreq"],
            "s4a": summary["scenarios"]["S4a_long_session_tail_append"],
            "s4c": summary["scenarios"]["S4c_new_long_session_20mib"],
        }, ensure_ascii=False), flush=True)
        return 0

    (out_dir / "synthetic_realistic_summary.json").write_text(
        json.dumps(summary, indent=2, ensure_ascii=False) + "\n",
        encoding="utf-8",
    )
    (out_dir / "synthetic_realistic_report.md").write_text(
        render_report_md(summary),
        encoding="utf-8",
    )
    for old_f in ("synthetic_5k_summary.json", "synthetic_5k_report.md"):
        (out_dir / old_f).unlink(missing_ok=True)
    print(f"[8/8] DONE: wrote {out_dir / 'synthetic_realistic_summary.json'} and synthetic_realistic_report.md", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
