#!/usr/bin/env python3
"""Reproducible 4-way & 8-way concurrent `PreToolUse` / `hook-tool` stress benchmark
(`rsvu` vs `déjà vu v0.25.5`).

Generates a statistically calibrated 256 MiB Claude Code corpus inside `/tmp`,
performs a pre-flight payload check confirming both tools exercise their
experience/hook paths, and measures 6 concurrent wave scenarios (`N=20` waves each
plus 1 warmup wave) with same-basis kernel `proc_pid_rusage(RUSAGE_INFO_V4)`
accounting (`K` concurrent workers + shared `rsvu daemon`, or `K` workers +
concurrent `deja index` writer).
"""

from __future__ import annotations

import argparse
import collections
import hashlib
import json
import os
import platform
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

BENCH_DIR = Path(__file__).resolve().parent
REPO_ROOT = BENCH_DIR.parent.parent
if str(BENCH_DIR) not in sys.path:
    sys.path.insert(0, str(BENCH_DIR))

from run_multihost_scale_bench import (  # noqa: E402
    _build_rusage_probes,
    _clean_rsvu_db_files,
    _extract_audit_totals,
    _parse_rusage_line,
    _rsvu_storage_bytes,
    _sample_pid_rusage,
    _select_claude_queries,
    build_host_deja_env,
    run_timed_rusage,
)
from run_synthetic_scale_bench import (  # noqa: E402
    build_clean_env,
    clear_deja_ephemeral,
    dir_size_bytes,
    percentile,
    query_rsvu_counts,
    start_daemon,
    stop_daemon,
)
from synth_hosts.claude import (  # noqa: E402
    ClaudeSessionMeta,
    append_claude_turns,
    generate_claude_corpus,
)


def _run_worker_rusage(
    cmd: list[str],
    *,
    dylib_path: Path,
    probe_out: Path,
    env: dict[str, str],
    cwd: Path,
    stdin_text: str,
    barrier: threading.Barrier | None,
    timeout: float = 300.0,
) -> dict[str, Any]:
    probe_out.unlink(missing_ok=True)
    run_env = dict(env)
    run_env.pop("BENCH_RUSAGE_ROOT", None)
    run_env["DYLD_INSERT_LIBRARIES"] = str(dylib_path)
    run_env["BENCH_RUSAGE_OUT"] = str(probe_out)

    if barrier is not None:
        barrier.wait(timeout=30.0)

    t0 = time.perf_counter()
    proc = subprocess.Popen(
        cmd,
        env=run_env,
        cwd=cwd,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        out, err = proc.communicate(input=stdin_text, timeout=timeout)
    except BaseException:
        proc.kill()
        try:
            proc.communicate(timeout=5.0)
        except Exception:
            proc.wait()
        raise
    wall_ms = (time.perf_counter() - t0) * 1000.0

    if proc.returncode == 0 and not probe_out.is_file():
        raise RuntimeError(f"rusage_probe failed to write {probe_out} for cmd={cmd}")

    if probe_out.is_file():
        user_ms, sys_ms, fp_bytes, logical_w, disk_w = _parse_rusage_line(
            probe_out.read_text(encoding="utf-8").strip()
        )
    else:
        user_ms, sys_ms, fp_bytes, logical_w, disk_w = 0.0, 0.0, 0, 0, 0

    return {
        "rc": proc.returncode,
        "stdout": out,
        "stderr": err,
        "wall_ms": round(wall_ms, 3),
        "user_ms": round(user_ms, 3),
        "sys_ms": round(sys_ms, 3),
        "cpu_ms": round(user_ms + sys_ms, 3),
        "peak_mib": round(fp_bytes / 1048576.0, 3),
        "logical_write_bytes": int(logical_w),
        "disk_write_bytes": int(disk_w),
    }


def _make_payload(
    repo_path: Path, session_id: str, symbol: str, focus_file: str, worker_idx: int = 0
) -> str:
    abs_file = str(repo_path / focus_file)
    if worker_idx % 2 == 0:
        return json.dumps(
            {
                "session_id": session_id,
                "cwd": str(repo_path),
                "hook_event_name": "PreToolUse",
                "tool_name": "Edit",
                "tool_input": {
                    "file_path": abs_file,
                    "old_string": f"fn {symbol}()",
                    "new_string": f"fn {symbol}_v2()",
                },
            },
            ensure_ascii=False,
        )
    return json.dumps(
        {
            "session_id": session_id,
            "cwd": str(repo_path),
            "hook_event_name": "PreToolUse",
            "tool_name": "Bash",
            "tool_input": {
                "command": f"cargo test --test {symbol} && pytest -k {symbol}",
                "file_path": abs_file,
            },
        },
        ensure_ascii=False,
    )


def _check_system_free_pct() -> int | None:
    res = subprocess.run(["memory_pressure"], capture_output=True, text=True, check=False)
    if res.returncode != 0:
        return None
    for line in res.stdout.splitlines():
        if "System-wide memory free percentage:" in line:
            try:
                return int(line.split(":")[-1].strip().rstrip("%"))
            except ValueError:
                return None
    return None


def _run_rsvu_wave(
    *,
    k: int,
    wave_idx: int,
    rsvu_bin: Path,
    sock_path: Path,
    rt_dir: Path,
    daemon_pid: int,
    probes: tuple[Path, Path],
    work_dir: Path,
    env: dict[str, str],
    repo_path: Path,
    queries: list[str],
    focus_files: tuple[str, ...],
    bg_write_fn: Any | None = None,
) -> dict[str, Any]:
    dylib_path, pid_bin = probes
    d_user_b, d_sys_b, _, d_log_b, d_disk_b = _sample_pid_rusage(pid_bin, daemon_pid)

    total_parties = k + (1 if bg_write_fn is not None else 0)
    barrier = threading.Barrier(total_parties)

    t0 = time.perf_counter()
    with ThreadPoolExecutor(max_workers=total_parties) as ex:
        bg_fut = ex.submit(bg_write_fn, barrier) if bg_write_fn is not None else None
        worker_futs = []
        for w in range(k):
            probe_out = work_dir / f"rsvu_probe_w{w}.txt"
            audit_out = work_dir / f"rsvu_audit_w{w}.json"
            audit_out.unlink(missing_ok=True)
            sym = queries[(wave_idx + w) % len(queries)]
            ffile = focus_files[w % len(focus_files)] if focus_files else "src/main.rs"
            payload = _make_payload(repo_path, f"hook-wave-{wave_idx}-{w}", sym, ffile, worker_idx=w)
            cmd = [
                str(rsvu_bin),
                "hook-claude",
                "--runtime-dir",
                str(rt_dir),
                "--event",
                "PreToolUse",
                "--audit-json",
                str(audit_out),
            ]
            worker_futs.append(
                (
                    w,
                    audit_out,
                    ex.submit(
                        _run_worker_rusage,
                        cmd,
                        dylib_path=dylib_path,
                        probe_out=probe_out,
                        env=env,
                        cwd=repo_path,
                        stdin_text=payload,
                        barrier=barrier,
                    ),
                )
            )
        worker_results = [(w, aud_p, fut.result()) for w, aud_p, fut in worker_futs]
        bg_result = bg_fut.result() if bg_fut is not None else None
    wave_wall_ms = round((time.perf_counter() - t0) * 1000.0, 3)

    d_user_a, d_sys_a, d_peak_fp_a, d_log_a, d_disk_a = _sample_pid_rusage(pid_bin, daemon_pid)
    daemon_peak_mib = round(d_peak_fp_a / 1048576.0, 3)
    daemon_cpu_ms = round(max(0.0, (d_user_a + d_sys_a) - (d_user_b + d_sys_b)), 3)
    daemon_log_w = max(0, d_log_a - d_log_b)
    daemon_disk_w = max(0, d_disk_a - d_disk_b)

    workers_sum_peak_mib = 0.0
    workers_sum_cpu_ms = 0.0
    workers_sum_log_w = 0
    workers_sum_disk_w = 0
    worker_walls: list[float] = []
    degraded_count = 0
    degraded_reasons: collections.Counter[str] = collections.Counter()
    items_returned: list[int] = []
    total_reloads = 0
    total_scanned = 0
    rc_nonzero = 0

    for _, aud_p, wr in worker_results:
        if wr["rc"] != 0:
            rc_nonzero += 1
        worker_walls.append(wr["wall_ms"])
        workers_sum_peak_mib += wr["peak_mib"]
        workers_sum_cpu_ms += wr["cpu_ms"]
        workers_sum_log_w += wr["logical_write_bytes"]
        workers_sum_disk_w += wr["disk_write_bytes"]
        if aud_p.is_file():
            aud = json.loads(aud_p.read_text(encoding="utf-8"))
            dr = aud.get("degraded_reason")
            if dr is not None:
                degraded_count += 1
                degraded_reasons[str(dr)] += 1
            items_returned.append(int(aud.get("items_returned", 0)))
            _, _, rel_cnt, scan_cnt = _extract_audit_totals(aud)
            total_reloads += rel_cnt
            total_scanned += scan_cnt
        else:
            degraded_count += 1
            degraded_reasons["missing_audit_json"] += 1

    bg_peak_mib = float(bg_result["peak_mib"]) if bg_result else 0.0
    bg_cpu_ms = float(bg_result["cpu_ms"]) if bg_result else 0.0
    bg_log_w = int(bg_result["logical_write_bytes"]) if bg_result else 0
    bg_disk_w = int(bg_result["disk_write_bytes"]) if bg_result else 0
    if bg_result and bg_result["rc"] != 0:
        raise RuntimeError(f"rsvu background writer failed rc={bg_result['rc']}: {bg_result['stderr']}")

    return {
        "wave_wall_ms": wave_wall_ms,
        "worker_walls_ms": worker_walls,
        "workers_sum_peak_mib": round(workers_sum_peak_mib, 3),
        "daemon_peak_mib": daemon_peak_mib,
        "bg_writer_peak_mib": round(bg_peak_mib, 3),
        "combined_wave_mib": round(workers_sum_peak_mib + daemon_peak_mib + bg_peak_mib, 3),
        "combined_cpu_ms": round(workers_sum_cpu_ms + daemon_cpu_ms + bg_cpu_ms, 3),
        "logical_write_bytes": int(workers_sum_log_w + daemon_log_w + bg_log_w),
        "disk_write_bytes": int(workers_sum_disk_w + daemon_disk_w + bg_disk_w),
        "rc_nonzero": rc_nonzero,
        "degraded_count": degraded_count,
        "degraded_reasons": dict(degraded_reasons),
        "items_returned": items_returned,
        "cache_reloads": total_reloads,
        "experience_rows_scanned": total_scanned,
    }


def _run_deja_wave(
    *,
    k: int,
    wave_idx: int,
    deja_bin: str,
    probes: tuple[Path, Path],
    work_dir: Path,
    deja_env: dict[str, str],
    repo_path: Path,
    queries: list[str],
    focus_files: tuple[str, ...],
    bg_index_fn: Any | None = None,
) -> dict[str, Any]:
    dylib_path, _ = probes
    total_parties = k + (1 if bg_index_fn is not None else 0)
    barrier = threading.Barrier(total_parties)

    t0 = time.perf_counter()
    with ThreadPoolExecutor(max_workers=total_parties) as ex:
        bg_fut = ex.submit(bg_index_fn, barrier) if bg_index_fn is not None else None
        worker_futs = []
        for w in range(k):
            probe_out = work_dir / f"deja_probe_w{w}.txt"
            sym = queries[(wave_idx + w) % len(queries)]
            ffile = focus_files[w % len(focus_files)] if focus_files else "src/main.rs"
            payload = _make_payload(repo_path, f"deja-wave-{wave_idx}-{w}", sym, ffile, worker_idx=w)
            cmd = [deja_bin, "hook-tool"]
            worker_futs.append(
                ex.submit(
                    _run_worker_rusage,
                    cmd,
                    dylib_path=dylib_path,
                    probe_out=probe_out,
                    env=deja_env,
                    cwd=repo_path,
                    stdin_text=payload,
                    barrier=barrier,
                )
            )
        worker_results = [fut.result() for fut in worker_futs]
        bg_result = bg_fut.result() if bg_fut is not None else None
    wave_wall_ms = round((time.perf_counter() - t0) * 1000.0, 3)

    workers_sum_peak_mib = sum(wr["peak_mib"] for wr in worker_results)
    workers_sum_cpu_ms = sum(wr["cpu_ms"] for wr in worker_results)
    workers_sum_log_w = sum(wr["logical_write_bytes"] for wr in worker_results)
    workers_sum_disk_w = sum(wr["disk_write_bytes"] for wr in worker_results)
    worker_walls = [wr["wall_ms"] for wr in worker_results]
    rc_nonzero = sum(1 for wr in worker_results if wr["rc"] != 0)

    bg_peak_mib = float(bg_result["peak_mib"]) if bg_result else 0.0
    bg_cpu_ms = float(bg_result["cpu_ms"]) if bg_result else 0.0
    bg_log_w = int(bg_result["logical_write_bytes"]) if bg_result else 0
    bg_disk_w = int(bg_result["disk_write_bytes"]) if bg_result else 0
    if bg_result and bg_result["rc"] not in (0, 3):
        raise RuntimeError(f"deja background index failed rc={bg_result['rc']}: {bg_result['stderr']}")

    return {
        "wave_wall_ms": wave_wall_ms,
        "worker_walls_ms": worker_walls,
        "workers_sum_peak_mib": round(workers_sum_peak_mib, 3),
        "bg_writer_peak_mib": round(bg_peak_mib, 3),
        "combined_wave_mib": round(workers_sum_peak_mib + bg_peak_mib, 3),
        "combined_cpu_ms": round(workers_sum_cpu_ms + bg_cpu_ms, 3),
        "logical_write_bytes": int(workers_sum_log_w + bg_log_w),
        "disk_write_bytes": int(workers_sum_disk_w + bg_disk_w),
        "rc_nonzero": rc_nonzero,
    }


def _summarize_waves(waves: list[dict[str, Any]], *, is_rsvu: bool) -> dict[str, Any]:
    wave_walls = [w["wave_wall_ms"] for w in waves]
    all_worker_walls = [t for w in waves for t in w["worker_walls_ms"]]
    worker_sum_peaks = [w["workers_sum_peak_mib"] for w in waves]
    combined_peaks = [w["combined_wave_mib"] for w in waves]
    combined_cpus = [w["combined_cpu_ms"] for w in waves]
    log_writes = [float(w["logical_write_bytes"]) for w in waves]
    disk_writes = [float(w["disk_write_bytes"]) for w in waves]
    bg_peaks = [w.get("bg_writer_peak_mib", 0.0) for w in waves]

    out: dict[str, Any] = {
        "waves": len(waves),
        "wave_wall_ms_p50": percentile(wave_walls, 50.0),
        "wave_wall_ms_p95": percentile(wave_walls, 95.0),
        "wave_wall_ms_max": round(max(wave_walls), 3),
        "worker_wall_ms_p50": percentile(all_worker_walls, 50.0),
        "worker_wall_ms_p95": percentile(all_worker_walls, 95.0),
        "worker_wall_ms_max": round(max(all_worker_walls), 3),
        "workers_sum_peak_mib_p50": percentile(worker_sum_peaks, 50.0),
        "workers_sum_peak_mib_max": round(max(worker_sum_peaks), 3),
        "combined_wave_mib_p50": percentile(combined_peaks, 50.0),
        "combined_wave_mib_max": round(max(combined_peaks), 3),
        "bg_writer_peak_mib_max": round(max(bg_peaks), 3),
        "combined_cpu_ms_p50": percentile(combined_cpus, 50.0),
        "logical_write_bytes_p50": percentile(log_writes, 50.0),
        "disk_write_bytes_p50": percentile(disk_writes, 50.0),
        "rc_nonzero_total": sum(int(w["rc_nonzero"]) for w in waves),
    }
    if is_rsvu:
        daemon_peaks = [w["daemon_peak_mib"] for w in waves]
        items_all = [float(it) for w in waves for it in w["items_returned"]]
        reasons: collections.Counter[str] = collections.Counter()
        for w in waves:
            for rk, rv in w["degraded_reasons"].items():
                reasons[rk] += int(rv)
        out.update(
            {
                "daemon_peak_mib_max": round(max(daemon_peaks), 3),
                "degraded_total": sum(int(w["degraded_count"]) for w in waves),
                "degraded_reasons": dict(reasons),
                "items_returned_p50": percentile(items_all, 50.0) if items_all else 0.0,
                "cache_reloads_total": sum(int(w["cache_reloads"]) for w in waves),
                "experience_rows_scanned_total": sum(int(w["experience_rows_scanned"]) for w in waves),
            }
        )
    return out


def _pick_other_session(sessions: tuple[ClaudeSessionMeta, ...], target_repo_idx: int) -> ClaudeSessionMeta:
    others = [s for s in sessions if s.repo_idx != target_repo_idx]
    if others:
        return others[0]
    return sessions[-1]


def _claude_dir_source_id(projects_dir: Path, file_path: Path) -> str:
    """Derive the exact `claude-dir-<16hex>` source ID used by `ingest-claude-dir`."""
    canon_dir = projects_dir.resolve()
    canon_file = file_path.resolve()
    try:
        rel = canon_file.relative_to(canon_dir)
    except ValueError:
        rel = canon_file
    digest = hashlib.sha256(
        str(canon_dir).encode("utf-8") + b"\0" + str(rel).encode("utf-8")
    ).hexdigest()
    return f"claude-dir-{digest[:16]}"


def _verify_source_progress_ids(db_path: Path, expected_ids: list[str]) -> None:
    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    try:
        placeholders = ",".join("?" for _ in expected_ids)
        rows = conn.execute(
            f"SELECT source_id FROM source_progress WHERE host = 'claude-code' AND source_id IN ({placeholders})",
            expected_ids,
        ).fetchall()
    finally:
        conn.close()
    found = {r[0] for r in rows}
    missing = [sid for sid in expected_ids if sid not in found]
    if missing:
        raise RuntimeError(
            f"Derived claude-dir source IDs missing from source_progress: {missing}"
        )


def main() -> int:
    ap = argparse.ArgumentParser(description="4-way & 8-way concurrent hook stress benchmark (rsvu vs deja)")
    ap.add_argument("--corpus-mib", type=float, default=256.0)
    ap.add_argument("--waves", type=int, default=20)
    ap.add_argument("--seed", type=int, default=20261217)
    ap.add_argument("--rsvu-bin", type=Path, default=REPO_ROOT / "target" / "release" / "rsvu")
    ap.add_argument("--deja-bin", type=str, default=shutil.which("deja") or str(Path.home() / ".local/bin/deja"))
    ap.add_argument(
        "--out-json",
        type=Path,
        default=REPO_ROOT / "baselines" / "live_deja_analysis" / "rsvu_concurrent_hook_summary.json",
    )
    ap.add_argument("--dry-run-smoke", action="store_true")
    args = ap.parse_args()

    corpus_mib = 24.0 if args.dry_run_smoke else args.corpus_mib
    waves = 2 if args.dry_run_smoke else args.waves
    if waves < 1:
        ap.error("--waves must be >= 1")

    rsvu_bin = args.rsvu_bin.resolve()
    if not rsvu_bin.is_file():
        raise SystemExit(f"Missing rsvu release binary: {rsvu_bin}")
    deja_bin = args.deja_bin
    if not Path(deja_bin).is_file() and shutil.which(deja_bin) is None:
        raise SystemExit(f"Missing deja binary: {deja_bin}")

    clean_env = build_clean_env()

    with tempfile.TemporaryDirectory(dir="/tmp", prefix="rsvu_conchook_") as td:
        root_tmp = Path(td)
        probes = _build_rusage_probes(root_tmp)
        probe_out = root_tmp / "single_probe.txt"

        print(f"[setup] Generating {corpus_mib} MiB Claude corpus (seed={args.seed})...", flush=True)
        corpus_dir = root_tmp / "corpus"
        info = generate_claude_corpus(corpus_dir, corpus_mib, args.seed)
        sel = _select_claude_queries(info)
        repo_0 = sel["repo_0"]
        queries: list[str] = sel["queries"]
        other_sess = _pick_other_session(info.sessions, repo_0.idx)
        other_repo = info.repos[other_sess.repo_idx]
        print(
            f"[setup] Corpus: {len(info.sessions)} sessions, {len(info.repos)} repos, "
            f"{info.total_bytes / 1048576.0:.2f} MiB; target_repo={repo_0.name}",
            flush=True,
        )

        # Build rsvu DB
        rsvu_db = root_tmp / "rsvu.db"
        empty_lcfg = root_tmp / "empty_lcfg"
        empty_lidx = root_tmp / "empty_lidx"
        empty_lcfg.mkdir(parents=True, exist_ok=True)
        empty_lidx.mkdir(parents=True, exist_ok=True)
        _clean_rsvu_db_files(rsvu_db)
        subprocess.run([str(rsvu_bin), "init-db", "--db", str(rsvu_db)], env=clean_env, check=True, stdout=subprocess.DEVNULL)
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
            stdout=subprocess.DEVNULL,
        )
        print("[setup] Ingesting corpus into rsvu via ingest-claude-dir...", flush=True)
        rc_ing, out_ing, err_ing, m_ing = run_timed_rusage(
            [
                str(rsvu_bin),
                "ingest-claude-dir",
                "--db",
                str(rsvu_db),
                "--dir",
                str(info.projects_dir),
                "--mode",
                "offline",
                "--segment-turns",
                "32",
            ],
            probes=probes,
            probe_out=probe_out,
            env=clean_env,
            timeout=600.0,
        )
        if rc_ing != 0:
            raise RuntimeError(f"rsvu ingest-claude-dir failed: {err_ing}")
        other_source_id = _claude_dir_source_id(info.projects_dir, other_sess.file_path)
        active_source_id = _claude_dir_source_id(info.projects_dir, info.active_session.file_path)
        _verify_source_progress_ids(rsvu_db, [other_source_id, active_source_id])
        rsvu_counts = query_rsvu_counts(rsvu_db)
        rsvu_db_mib = round(max(rsvu_counts["total_disk_bytes"], _rsvu_storage_bytes(rsvu_db)) / 1048576.0, 2)
        print(
            f"[setup] rsvu DB ready in {m_ing['wall_ms']:.1f} ms, peak={m_ing['peak_mib']:.2f} MiB, "
            f"db={rsvu_db_mib} MiB, counts={rsvu_counts['messages']} msgs / {rsvu_counts['decisions']} decisions",
            flush=True,
        )

        # Build deja index
        deja_sbx = root_tmp / "deja_sandbox"
        deja_idx = deja_sbx / "idx"
        deja_idx.mkdir(parents=True, exist_ok=True)
        deja_build_env = build_host_deja_env(deja_sbx, deja_idx, "claude", info.projects_dir, no_auto_index=False)
        deja_hook_env = build_host_deja_env(deja_sbx, deja_idx, "claude", info.projects_dir, no_auto_index=True)
        print("[setup] Building isolated deja v0.25.5 index...", flush=True)
        rc_db, _, err_db, m_db = run_timed_rusage(
            [deja_bin, "index", "--rebuild", "--quiet"],
            probes=probes,
            probe_out=probe_out,
            env=deja_build_env,
            timeout=600.0,
        )
        if rc_db not in (0, 3):
            raise RuntimeError(f"deja cold build failed rc={rc_db}: {err_db}")
        deja_idx_mib = round(dir_size_bytes(deja_idx) / 1048576.0, 2)
        exp_gob = deja_idx / "experience.gob"
        exp_gob_mib = round(exp_gob.stat().st_size / 1048576.0, 2) if exp_gob.is_file() else 0.0
        print(
            f"[setup] deja index ready in {m_db['wall_ms']:.1f} ms, peak={m_db['peak_mib']:.2f} MiB, "
            f"total_idx={deja_idx_mib} MiB, experience.gob={exp_gob_mib} MiB",
            flush=True,
        )

        # Pre-flight payload check
        print("[preflight] Verifying PreToolUse / hook-tool payloads...", flush=True)
        rt_dir = root_tmp / "rt"
        work_dir = root_tmp / "work"
        work_dir.mkdir(parents=True, exist_ok=True)

        daemon, sock_path = start_daemon(rsvu_bin, rsvu_db, rt_dir, clean_env)
        try:
            pf_audit = work_dir / "preflight_audit.json"
            pf_payload = _make_payload(repo_0.path, "preflight-0", queries[0], repo_0.files[0], worker_idx=0)
            rc_pr, out_pr, err_pr, m_pr = run_timed_rusage(
                [
                    str(rsvu_bin),
                    "hook-claude",
                    "--runtime-dir",
                    str(rt_dir),
                    "--event",
                    "PreToolUse",
                    "--audit-json",
                    str(pf_audit),
                ],
                probes=probes,
                probe_out=probe_out,
                env=clean_env,
                cwd=repo_0.path,
                stdin_text=pf_payload,
            )
            if rc_pr != 0:
                raise RuntimeError(f"rsvu preflight failed rc={rc_pr}: {err_pr}")
            pf_aud_data = json.loads(pf_audit.read_text(encoding="utf-8"))
            if pf_aud_data.get("degraded_reason") is not None:
                raise RuntimeError(f"rsvu preflight degraded: {pf_aud_data}")

            clear_deja_ephemeral(deja_idx)
            rc_pd, out_pd, err_pd, m_pd = run_timed_rusage(
                [deja_bin, "hook-tool"],
                probes=probes,
                probe_out=probe_out,
                env=deja_hook_env,
                cwd=repo_0.path,
                stdin_text=pf_payload,
            )
            if rc_pd != 0:
                raise RuntimeError(f"deja preflight failed rc={rc_pd}: {err_pd}")

            preflight_info = {
                "rsvu_rc": rc_pr,
                "rsvu_wall_ms": m_pr["wall_ms"],
                "rsvu_client_peak_mib": m_pr["peak_mib"],
                "rsvu_audit_degraded_reason": pf_aud_data.get("degraded_reason"),
                "rsvu_items_returned": pf_aud_data.get("items_returned"),
                "rsvu_stdout_bytes": len(out_pr.encode("utf-8")),
                "deja_rc": rc_pd,
                "deja_cold_wall_ms": m_pd["wall_ms"],
                "deja_cold_peak_mib": m_pd["peak_mib"],
                "deja_stdout_bytes": len(out_pd.encode("utf-8")),
                "system_free_pct": _check_system_free_pct(),
            }
            print(f"[preflight] Result: {json.dumps(preflight_info)}", flush=True)

            # Safety guard for 8-way deja cold memory
            est_8way_deja_mib = m_pd["peak_mib"] * 8.0
            if not args.dry_run_smoke and est_8way_deja_mib > 16384.0:
                raise RuntimeError(
                    f"Aborted for host safety: single deja cold hook-tool peak={m_pd['peak_mib']} MiB "
                    f"implies 8-way={est_8way_deja_mib:.0f} MiB > 16 GiB safety cap"
                )

            # Dedicated 1-shot cold daemon burst (fresh daemon restart)
            stop_daemon(daemon, sock_path)
            daemon, sock_path = start_daemon(rsvu_bin, rsvu_db, rt_dir, clean_env)
            rsvu_cold_daemon_4way = _run_rsvu_wave(
                k=4,
                wave_idx=900,
                rsvu_bin=rsvu_bin,
                sock_path=sock_path,
                rt_dir=rt_dir,
                daemon_pid=daemon.pid,
                probes=probes,
                work_dir=work_dir,
                env=clean_env,
                repo_path=repo_0.path,
                queries=queries,
                focus_files=repo_0.files,
            )
            stop_daemon(daemon, sock_path)
            daemon, sock_path = start_daemon(rsvu_bin, rsvu_db, rt_dir, clean_env)
            rsvu_cold_daemon_8way = _run_rsvu_wave(
                k=8,
                wave_idx=901,
                rsvu_bin=rsvu_bin,
                sock_path=sock_path,
                rt_dir=rt_dir,
                daemon_pid=daemon.pid,
                probes=probes,
                work_dir=work_dir,
                env=clean_env,
                repo_path=repo_0.path,
                queries=queries,
                focus_files=repo_0.files,
            )
            print(
                f"[cold-daemon-burst] 4-way={rsvu_cold_daemon_4way['combined_wave_mib']} MiB / "
                f"{rsvu_cold_daemon_4way['wave_wall_ms']} ms (reloads={rsvu_cold_daemon_4way['cache_reloads']}); "
                f"8-way={rsvu_cold_daemon_8way['combined_wave_mib']} MiB / "
                f"{rsvu_cold_daemon_8way['wave_wall_ms']} ms (reloads={rsvu_cold_daemon_8way['cache_reloads']})",
                flush=True,
            )

            scenarios: dict[str, Any] = {}
            other_turn = other_sess.turns
            active_turn = info.active_session.turns

            scenario_specs = [
                ("W1_4way_cold", 4, "cold"),
                ("W2_4way_warm", 4, "warm"),
                ("W3_8way_cold", 8, "cold"),
                ("W4_8way_warm", 8, "warm"),
                ("W5_4way_under_write", 4, "under_write"),
                ("W6_8way_under_write", 8, "under_write"),
            ]

            for sc_name, k_ways, mode in scenario_specs:
                print(f"[bench] Running {sc_name} (K={k_ways}, N={waves} + 1 warmup)...", flush=True)
                rsvu_waves: list[dict[str, Any]] = []
                deja_waves: list[dict[str, Any]] = []

                # Warm up both caches once before warm scenarios
                if mode == "warm":
                    _run_rsvu_wave(
                        k=k_ways,
                        wave_idx=0,
                        rsvu_bin=rsvu_bin,
                        sock_path=sock_path,
                        rt_dir=rt_dir,
                        daemon_pid=daemon.pid,
                        probes=probes,
                        work_dir=work_dir,
                        env=clean_env,
                        repo_path=repo_0.path,
                        queries=queries,
                        focus_files=repo_0.files,
                    )
                    _run_deja_wave(
                        k=k_ways,
                        wave_idx=0,
                        deja_bin=deja_bin,
                        probes=probes,
                        work_dir=work_dir,
                        deja_env=deja_hook_env,
                        repo_path=repo_0.path,
                        queries=queries,
                        focus_files=repo_0.files,
                    )

                for w_i in range(waves + 1):
                    r_bg_fn = None
                    d_bg_fn = None

                    if mode == "cold":
                        # Cross-project update: unrelated repo append + rsvu ingest, and deja hookcache invalidation
                        append_claude_turns(
                            other_sess.file_path,
                            other_repo,
                            other_sess.session_id,
                            1,
                            other_turn,
                            args.seed + 5000 + w_i,
                        )
                        other_turn += 1
                        rc_o, _, err_o, _ = run_timed_rusage(
                            [
                                str(rsvu_bin),
                                "ingest-claude",
                                "--db",
                                str(rsvu_db),
                                "--jsonl",
                                str(other_sess.file_path),
                                "--cwd",
                                str(other_repo.path),
                                "--source-id",
                                other_source_id,
                                "--mode",
                                "online",
                            ],
                            probes=probes,
                            probe_out=probe_out,
                            env=clean_env,
                        )
                        if rc_o != 0:
                            raise RuntimeError(f"rsvu cross-project ingest failed: {err_o}")
                        clear_deja_ephemeral(deja_idx)

                    elif mode == "under_write":
                        # Append 2 turns to active session and race writer concurrently with K hooks
                        append_claude_turns(
                            info.active_session.file_path,
                            repo_0,
                            info.active_session.session_id,
                            2,
                            active_turn,
                            args.seed + 9000 + w_i,
                        )
                        active_turn += 2

                        def _r_writer(barrier: threading.Barrier) -> dict[str, Any]:
                            return _run_worker_rusage(
                                [
                                    str(rsvu_bin),
                                    "ingest-claude",
                                    "--db",
                                    str(rsvu_db),
                                    "--jsonl",
                                    str(info.active_session.file_path),
                                    "--cwd",
                                    str(info.active_session.repo_path),
                                    "--source-id",
                                    active_source_id,
                                    "--mode",
                                    "online",
                                ],
                                dylib_path=probes[0],
                                probe_out=work_dir / "rsvu_bg_writer.txt",
                                env=clean_env,
                                cwd=repo_0.path,
                                stdin_text="",
                                barrier=barrier,
                            )

                        clear_deja_ephemeral(deja_idx)

                        def _d_writer(barrier: threading.Barrier) -> dict[str, Any]:
                            return _run_worker_rusage(
                                [deja_bin, "index", "--quiet"],
                                dylib_path=probes[0],
                                probe_out=work_dir / "deja_bg_writer.txt",
                                env=deja_build_env,
                                cwd=repo_0.path,
                                stdin_text="",
                                barrier=barrier,
                            )

                        r_bg_fn = _r_writer
                        d_bg_fn = _d_writer

                    rw = _run_rsvu_wave(
                        k=k_ways,
                        wave_idx=w_i,
                        rsvu_bin=rsvu_bin,
                        sock_path=sock_path,
                        rt_dir=rt_dir,
                        daemon_pid=daemon.pid,
                        probes=probes,
                        work_dir=work_dir,
                        env=clean_env,
                        repo_path=repo_0.path,
                        queries=queries,
                        focus_files=repo_0.files,
                        bg_write_fn=r_bg_fn,
                    )
                    dw = _run_deja_wave(
                        k=k_ways,
                        wave_idx=w_i,
                        deja_bin=deja_bin,
                        probes=probes,
                        work_dir=work_dir,
                        deja_env=deja_hook_env,
                        repo_path=repo_0.path,
                        queries=queries,
                        focus_files=repo_0.files,
                        bg_index_fn=d_bg_fn,
                    )
                    if w_i > 0:
                        rsvu_waves.append(rw)
                        deja_waves.append(dw)

                r_sum = _summarize_waves(rsvu_waves, is_rsvu=True)
                d_sum = _summarize_waves(deja_waves, is_rsvu=False)
                scenarios[sc_name] = {
                    "k_ways": k_ways,
                    "mode": mode,
                    "rsvu_ipc": r_sum,
                    "deja_v0255": d_sum,
                }
                print(
                    f"  [{sc_name}] rsvu: wave P50={r_sum['wave_wall_ms_p50']}ms P95={r_sum['wave_wall_ms_p95']}ms "
                    f"peak={r_sum['combined_wave_mib_max']}MiB degraded={r_sum['degraded_total']} | "
                    f"deja: wave P50={d_sum['wave_wall_ms_p50']}ms P95={d_sum['wave_wall_ms_p95']}ms "
                    f"peak={d_sum['combined_wave_mib_max']}MiB",
                    flush=True,
                )
        finally:
            stop_daemon(daemon, sock_path)

    summary = {
        "schema_version": 1,
        "generated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "platform": f"{platform.system()} {platform.machine()}",
        "seed": args.seed,
        "waves": waves,
        "dry_run_smoke": bool(args.dry_run_smoke),
        "corpus": {
            "host": "claude",
            "raw_payload_mib": round(info.total_bytes / 1048576.0, 2),
            "sessions": len(info.sessions),
            "repos": len(info.repos),
            "messages": rsvu_counts["messages"],
            "actions": rsvu_counts["actions"],
            "decisions": rsvu_counts["decisions"],
            "rsvu_db_mib": rsvu_db_mib,
            "deja_index_mib": deja_idx_mib,
            "deja_experience_gob_mib": exp_gob_mib,
        },
        "preflight": preflight_info,
        "rsvu_cold_daemon_bursts": {
            "4way_cold_daemon": rsvu_cold_daemon_4way,
            "8way_cold_daemon": rsvu_cold_daemon_8way,
        },
        "scenarios": scenarios,
    }

    if args.dry_run_smoke:
        print("[SMOKE] Passed cleanly:")
        print(json.dumps(summary, indent=2, ensure_ascii=False)[:2400])
        return 0

    args.out_json.parent.mkdir(parents=True, exist_ok=True)
    args.out_json.write_text(json.dumps(summary, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print(f"[done] Wrote {args.out_json}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
