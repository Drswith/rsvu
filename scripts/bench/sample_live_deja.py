#!/usr/bin/env python3
"""Read-only continuous macOS telemetry sampler for live `deja` processes.

Collects per-process `proc_pid_rusage(RUSAGE_INFO_V4)` physical footprint, peak
footprint, CPU time, and disk writes at fixed intervals (default 0.5s for 180s),
plus system swap/memory_pressure snapshots and sanitized `~/.cache/deja` disk
inventory metadata.

Privacy & safety invariants:
- Strictly read-only: never kills, signals, or modifies any process or file.
- Zero private data: records only PIDs, sanitized parent basenames, normalized
  subcommand names, byte sizes, timings, and aggregate counts.
"""

from __future__ import annotations

import argparse
import collections
import json
import math
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


_PID_BATCH_RUSAGE_C = r"""
#include <libproc.h>
#include <mach/mach_time.h>
#include <stdio.h>
#include <stdlib.h>

int main(int argc, char **argv) {
    mach_timebase_info_data_t tb;
    mach_timebase_info(&tb);
    double scale = (double)tb.numer / (double)tb.denom / 1e6;
    for (int i = 1; i < argc; i++) {
        pid_t pid = (pid_t)atoi(argv[i]);
        if (pid <= 0) continue;
        struct rusage_info_v4 ri;
        if (proc_pid_rusage(pid, RUSAGE_INFO_V4, (rusage_info_t *)&ri) != 0) {
            continue;
        }
        printf("%d %llu %llu %.3f %.3f %llu %llu\n",
            (int)pid,
            (unsigned long long)ri.ri_phys_footprint,
            (unsigned long long)ri.ri_lifetime_max_phys_footprint,
            (double)ri.ri_user_time * scale,
            (double)ri.ri_system_time * scale,
            (unsigned long long)ri.ri_logical_writes,
            (unsigned long long)ri.ri_diskio_byteswritten);
    }
    return 0;
}
"""

ALLOWED_SUBCMDS = {
    "mcp",
    "index",
    "hook-tool",
    "hook-prompt",
    "hook-refresh",
    "search",
    "doctor",
    "install",
    "status",
    "recall",
    "blame",
    "how",
    "fix",
    "dejavu",
}

SWAP_RE = re.compile(
    r"total\s*=\s*([0-9.]+)([MGK])\s+used\s*=\s*([0-9.]+)([MGK])\s+free\s*=\s*([0-9.]+)([MGK])"
)
FREE_PCT_RE = re.compile(r"System-wide memory free percentage:\s*([0-9]+)%")
COMP_PAGES_RE = re.compile(r"Pages used by compressor:\s*([0-9]+)")
DECOMP_RE = re.compile(r"Pages decompressed:\s*([0-9]+)")
COMP_RE = re.compile(r"Pages compressed:\s*([0-9]+)")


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
    return round(ordered[lo] + (ordered[hi] - ordered[lo]) * (idx - lo), 3)


def _to_mib(val: str, unit: str) -> float:
    num = float(val)
    if unit == "G":
        return round(num * 1024.0, 2)
    if unit == "K":
        return round(num / 1024.0, 3)
    return round(num, 2)


def _compile_probe(tmp_dir: Path) -> Path:
    src = tmp_dir / "pid_batch_rusage.c"
    exe = tmp_dir / "pid_batch_rusage"
    src.write_text(_PID_BATCH_RUSAGE_C, encoding="utf-8")
    cc = shutil.which("cc") or "/usr/bin/cc"
    subprocess.run([cc, "-O2", str(src), "-o", str(exe)], check=True)
    return exe


def _normalize_subcmd(tokens: list[str]) -> str:
    for tok in tokens[1:]:
        if tok.startswith("-"):
            continue
        clean = tok.strip().lower()
        if clean in ALLOWED_SUBCMDS:
            return clean
        return "other"
    return "root"


def _sanitize_comm(raw_comm: str) -> str:
    base = os.path.basename(raw_comm.strip())
    if not base:
        return "unknown"
    # Keep only safe printable characters without path separators
    return re.sub(r"[^A-Za-z0-9._ +-]", "_", base)[:64]


def _get_parent_comm(ppid: int, cache: dict[int, str]) -> str:
    if ppid <= 0:
        return "unknown"
    if ppid in cache:
        return cache[ppid]
    res = subprocess.run(
        ["ps", "-o", "comm=", "-p", str(ppid)],
        capture_output=True,
        text=True,
        check=False,
    )
    comm = _sanitize_comm(res.stdout) if res.returncode == 0 and res.stdout.strip() else "exited"
    if comm != "exited":
        cache[ppid] = comm
    return comm


def _list_deja_procs(parent_cache: dict[int, str]) -> tuple[list[dict[str, Any]], int]:
    res = subprocess.run(
        ["ps", "-axo", "pid=,ppid=,pcpu=,etime=,command="],
        capture_output=True,
        text=True,
        check=True,
    )
    procs: list[dict[str, Any]] = []
    wrapper_count = 0
    for line in res.stdout.splitlines():
        line = line.strip()
        if not line:
            continue
        parts = line.split(None, 4)
        if len(parts) < 5:
            continue
        try:
            pid = int(parts[0])
            ppid = int(parts[1])
            pcpu = float(parts[2])
        except ValueError:
            continue
        cmd = parts[4]
        tokens = cmd.split()
        if not tokens:
            continue
        exe_base = os.path.basename(tokens[0])
        if exe_base in ("sh", "bash", "zsh") and len(tokens) >= 2 and os.path.basename(tokens[1]) == "deja-hook":
            wrapper_count += 1
            continue
        if exe_base != "deja":
            continue
        procs.append(
            {
                "pid": pid,
                "ppid": ppid,
                "parent_comm": _get_parent_comm(ppid, parent_cache),
                "subcmd": _normalize_subcmd(tokens),
                "pcpu": pcpu,
            }
        )
    return procs, wrapper_count


def _sample_rusage(probe_bin: Path, pids: list[int]) -> dict[int, dict[str, Any]]:
    if not pids:
        return {}
    res = subprocess.run(
        [str(probe_bin)] + [str(p) for p in pids],
        capture_output=True,
        text=True,
        check=False,
    )
    out: dict[int, dict[str, Any]] = {}
    if res.returncode != 0:
        return out
    for line in res.stdout.splitlines():
        cols = line.strip().split()
        if len(cols) != 7:
            continue
        try:
            pid = int(cols[0])
            phys_b = int(cols[1])
            peak_b = int(cols[2])
            user_ms = float(cols[3])
            sys_ms = float(cols[4])
            log_w = int(cols[5])
            disk_w = int(cols[6])
        except ValueError:
            continue
        out[pid] = {
            "phys_mib": round(phys_b / 1048576.0, 3),
            "peak_mib": round(peak_b / 1048576.0, 3),
            "cpu_ms": round(user_ms + sys_ms, 3),
            "logical_writes_mib": round(log_w / 1048576.0, 3),
            "disk_writes_mib": round(disk_w / 1048576.0, 3),
        }
    return out


def _sample_system_mem() -> dict[str, Any]:
    info: dict[str, Any] = {}
    sw = subprocess.run(["sysctl", "-n", "vm.swapusage"], capture_output=True, text=True, check=False)
    if sw.returncode == 0:
        m = SWAP_RE.search(sw.stdout)
        if m:
            info["swap_total_mib"] = _to_mib(m.group(1), m.group(2))
            info["swap_used_mib"] = _to_mib(m.group(3), m.group(4))
            info["swap_free_mib"] = _to_mib(m.group(5), m.group(6))
    mp = subprocess.run(["memory_pressure"], capture_output=True, text=True, check=False)
    if mp.returncode == 0:
        txt = mp.stdout
        if m := FREE_PCT_RE.search(txt):
            info["system_free_pct"] = int(m.group(1))
        if m := COMP_PAGES_RE.search(txt):
            info["compressor_pages"] = int(m.group(1))
        if m := DECOMP_RE.search(txt):
            info["pages_decompressed"] = int(m.group(1))
        if m := COMP_RE.search(txt):
            info["pages_compressed"] = int(m.group(1))
    return info


def _scan_cache_disk_inventory() -> dict[str, Any]:
    base = Path.home() / ".cache" / "deja"
    if not base.is_dir():
        return {"present": False}

    cats_bytes: collections.Counter[str] = collections.Counter()
    cats_count: collections.Counter[str] = collections.Counter()
    hookcache_sizes: list[int] = []
    hookcache_refreshing = 0
    index_v114_files: list[dict[str, Any]] = []

    for entry in os.scandir(base):
        name = entry.name
        if entry.is_dir(follow_symlinks=False):
            sz = 0
            fcount = 0
            for root, _, files in os.walk(entry.path):
                for fn in files:
                    fp = os.path.join(root, fn)
                    if not os.path.islink(fp):
                        try:
                            st = os.stat(fp, follow_symlinks=False)
                            sz += st.st_size
                            fcount += 1
                        except OSError:
                            pass
            if name == "index-v114.db":
                cats_bytes["index_v114_db"] += sz
                cats_count["index_v114_db"] += fcount
            elif name == "index.db":
                cats_bytes["legacy_index_db"] += sz
                cats_count["legacy_index_db"] += fcount
            else:
                cats_bytes["other_dirs"] += sz
                cats_count["other_dirs"] += 1
        else:
            try:
                sz = entry.stat(follow_symlinks=False).st_size
            except OSError:
                continue
            if ".hookcache-" in name:
                cats_bytes["hookcache"] += sz
                cats_count["hookcache"] += 1
                hookcache_sizes.append(sz)
                if name.endswith(".refreshing"):
                    hookcache_refreshing += 1
            elif ".symmap-" in name:
                cats_bytes["symmap"] += sz
                cats_count["symmap"] += 1
            elif ".repotree-" in name:
                cats_bytes["repotree"] += sz
                cats_count["repotree"] += 1
            else:
                cats_bytes["other_files"] += sz
                cats_count["other_files"] += 1

    v114_dir = base / "index-v114.db"
    if v114_dir.is_dir():
        for entry in os.scandir(v114_dir):
            if entry.is_dir(follow_symlinks=False):
                sub_sz = 0
                sub_cnt = 0
                for root, _, files in os.walk(entry.path):
                    for fn in files:
                        fp = os.path.join(root, fn)
                        if not os.path.islink(fp):
                            try:
                                sub_sz += os.stat(fp, follow_symlinks=False).st_size
                                sub_cnt += 1
                            except OSError:
                                pass
                index_v114_files.append(
                    {"name": f"{entry.name}/", "size_mib": round(sub_sz / 1048576.0, 2), "files": sub_cnt}
                )
            else:
                try:
                    sz = entry.stat(follow_symlinks=False).st_size
                except OSError:
                    continue
                index_v114_files.append(
                    {"name": entry.name, "size_mib": round(sz / 1048576.0, 2), "files": 1}
                )
        index_v114_files.sort(key=lambda x: x["size_mib"], reverse=True)

    buckets = [
        (0, 10240, "lt_10kib"),
        (10240, 102400, "10kib_100kib"),
        (102400, 1048576, "100kib_1mib"),
        (1048576, 10485760, "1mib_10mib"),
        (10485760, 10**12, "ge_10mib"),
    ]
    hc_hist: dict[str, Any] = {}
    for lo, hi, label in buckets:
        vals = [s for s in hookcache_sizes if lo <= s < hi]
        hc_hist[label] = {"count": len(vals), "size_mib": round(sum(vals) / 1048576.0, 2)}

    usage_kinds: collections.Counter[str] = collections.Counter()
    usage_total = 0
    usage_path = base / "index-v114.db.usage.jsonl"
    if usage_path.is_file():
        with usage_path.open("rb") as fh:
            for raw in fh:
                usage_total += 1
                try:
                    obj = json.loads(raw)
                except Exception:
                    continue
                kind = obj.get("kind")
                if isinstance(kind, str) and kind:
                    usage_kinds[kind] += 1

    inj_kinds: collections.Counter[str] = collections.Counter()
    inj_total = 0
    inj_path = base / "index-v114.db.injections.jsonl"
    if inj_path.is_file():
        with inj_path.open("rb") as fh:
            for raw in fh:
                inj_total += 1
                try:
                    obj = json.loads(raw)
                except Exception:
                    continue
                kind = obj.get("kind")
                if isinstance(kind, str) and kind:
                    inj_kinds[kind] += 1

    total_bytes = sum(cats_bytes.values())
    return {
        "present": True,
        "total_mib": round(total_bytes / 1048576.0, 2),
        "categories": {
            k: {"size_mib": round(v / 1048576.0, 2), "items": cats_count[k]}
            for k, v in cats_bytes.most_common()
        },
        "index_v114_breakdown": index_v114_files,
        "hookcache_histogram": hc_hist,
        "hookcache_max_file_mib": round(max(hookcache_sizes) / 1048576.0, 2) if hookcache_sizes else 0.0,
        "hookcache_refreshing_files": hookcache_refreshing,
        "usage_jsonl_summary": {"total_events": usage_total, "by_kind": dict(usage_kinds.most_common())},
        "injections_jsonl_summary": {"total_events": inj_total, "by_kind": dict(inj_kinds.most_common())},
    }


def main() -> int:
    ap = argparse.ArgumentParser(description="Read-only continuous macOS telemetry sampler for live deja processes")
    ap.add_argument("--duration-secs", type=float, default=180.0)
    ap.add_argument("--interval-secs", type=float, default=0.5)
    ap.add_argument(
        "--out-json",
        type=Path,
        default=Path("baselines/live_deja_analysis/live_deja_timeline_summary.json"),
    )
    ap.add_argument("--no-disk-scan", action="store_true")
    args = ap.parse_args()

    out_path: Path = args.out_json
    out_path.parent.mkdir(parents=True, exist_ok=True)

    with tempfile.TemporaryDirectory(prefix="sample_live_deja_") as td:
        probe_bin = _compile_probe(Path(td))
        parent_cache: dict[int, str] = {}
        timeline: list[dict[str, Any]] = []
        swap_samples: list[dict[str, Any]] = []
        observed: dict[int, dict[str, Any]] = {}
        initial_pids: set[int] = set()

        t_start = time.monotonic()
        started_utc = datetime.now(timezone.utc).isoformat()
        tick = 0
        next_tick = t_start

        while True:
            now = time.monotonic()
            offset_s = round(now - t_start, 3)
            if tick > 0 and offset_s > args.duration_secs:
                break

            procs, wrapper_count = _list_deja_procs(parent_cache)
            pids = [p["pid"] for p in procs]
            rusage_map = _sample_rusage(probe_bin, pids)

            tick_pids: list[dict[str, Any]] = []
            by_subcmd: collections.Counter[str] = collections.Counter()
            subcmd_mib: collections.Counter[str] = collections.Counter()
            total_phys = 0.0
            total_peak = 0.0
            max_single = 0.0

            for p in procs:
                pid = p["pid"]
                ru = rusage_map.get(pid)
                if ru is None:
                    continue
                if tick == 0:
                    initial_pids.add(pid)
                sub = p["subcmd"]
                phys = ru["phys_mib"]
                peak = ru["peak_mib"]
                total_phys += phys
                total_peak += peak
                max_single = max(max_single, phys)
                by_subcmd[sub] += 1
                subcmd_mib[sub] += phys

                tick_pids.append(
                    {
                        "pid": pid,
                        "ppid": p["ppid"],
                        "parent_comm": p["parent_comm"],
                        "subcmd": sub,
                        "phys_mib": phys,
                        "peak_mib": peak,
                        "cpu_ms": ru["cpu_ms"],
                    }
                )

                rec = observed.get(pid)
                if rec is None:
                    observed[pid] = {
                        "pid": pid,
                        "ppid": p["ppid"],
                        "parent_comm": p["parent_comm"],
                        "subcmd": sub,
                        "pre_existing": pid in initial_pids,
                        "first_seen_s": offset_s,
                        "last_seen_s": offset_s,
                        "samples": 1,
                        "first_phys_mib": phys,
                        "max_phys_mib": phys,
                        "last_phys_mib": phys,
                        "max_lifetime_peak_mib": peak,
                        "first_cpu_ms": ru["cpu_ms"],
                        "last_cpu_ms": ru["cpu_ms"],
                        "first_logical_writes_mib": ru["logical_writes_mib"],
                        "last_logical_writes_mib": ru["logical_writes_mib"],
                    }
                else:
                    rec["last_seen_s"] = offset_s
                    rec["samples"] += 1
                    rec["max_phys_mib"] = max(rec["max_phys_mib"], phys)
                    rec["last_phys_mib"] = phys
                    rec["max_lifetime_peak_mib"] = max(rec["max_lifetime_peak_mib"], peak)
                    rec["last_cpu_ms"] = ru["cpu_ms"]
                    rec["last_logical_writes_mib"] = ru["logical_writes_mib"]

            tick_entry = {
                "tick": tick,
                "t_offset_s": offset_s,
                "ts_utc": datetime.now(timezone.utc).isoformat(),
                "active_deja_pids": len(tick_pids),
                "wrapper_pids": wrapper_count,
                "by_subcmd_count": dict(by_subcmd),
                "by_subcmd_phys_mib": {k: round(v, 2) for k, v in subcmd_mib.items()},
                "total_phys_footprint_mib": round(total_phys, 2),
                "total_lifetime_peak_mib": round(total_peak, 2),
                "max_single_pid_mib": round(max_single, 2),
                "pids": tick_pids,
            }
            timeline.append(tick_entry)

            if tick % 10 == 0:
                mem_snap = _sample_system_mem()
                mem_snap["t_offset_s"] = offset_s
                mem_snap["ts_utc"] = tick_entry["ts_utc"]
                swap_samples.append(mem_snap)

            tick += 1
            next_tick += args.interval_secs
            sleep_for = next_tick - time.monotonic()
            if sleep_for > 0:
                time.sleep(sleep_for)

        ended_utc = datetime.now(timezone.utc).isoformat()
        actual_duration_s = round(time.monotonic() - t_start, 3)

        # Finalize system memory snapshot at end
        end_mem = _sample_system_mem()
        end_mem["t_offset_s"] = actual_duration_s
        end_mem["ts_utc"] = ended_utc
        swap_samples.append(end_mem)

        # Aggregate per-PID lifecycle records
        observed_list: list[dict[str, Any]] = []
        spawned_by_subcmd: collections.Counter[str] = collections.Counter()
        distinct_by_subcmd: collections.Counter[str] = collections.Counter()
        subcmd_max_phys: dict[str, list[float]] = collections.defaultdict(list)
        subcmd_max_peak: dict[str, list[float]] = collections.defaultdict(list)

        for rec in sorted(observed.values(), key=lambda x: (x["first_seen_s"], x["pid"])):
            delta_cpu = round(max(0.0, rec["last_cpu_ms"] - rec["first_cpu_ms"]), 3)
            delta_writes = round(max(0.0, rec["last_logical_writes_mib"] - rec["first_logical_writes_mib"]), 3)
            item = {
                "pid": rec["pid"],
                "ppid": rec["ppid"],
                "parent_comm": rec["parent_comm"],
                "subcmd": rec["subcmd"],
                "pre_existing": rec["pre_existing"],
                "first_seen_s": rec["first_seen_s"],
                "last_seen_s": rec["last_seen_s"],
                "observed_span_s": round(rec["last_seen_s"] - rec["first_seen_s"], 3),
                "samples": rec["samples"],
                "max_phys_mib": round(rec["max_phys_mib"], 2),
                "max_lifetime_peak_mib": round(rec["max_lifetime_peak_mib"], 2),
                "delta_cpu_ms": delta_cpu,
                "delta_logical_writes_mib": delta_writes,
            }
            observed_list.append(item)
            sub = rec["subcmd"]
            distinct_by_subcmd[sub] += 1
            if not rec["pre_existing"]:
                spawned_by_subcmd[sub] += 1
            subcmd_max_phys[sub].append(rec["max_phys_mib"])
            subcmd_max_peak[sub].append(rec["max_lifetime_peak_mib"])

        subcmd_summary: dict[str, Any] = {}
        duration_min = max(actual_duration_s / 60.0, 1e-6)
        for sub, vals in sorted(subcmd_max_phys.items()):
            peaks = subcmd_max_peak[sub]
            subcmd_summary[sub] = {
                "distinct_pids": distinct_by_subcmd[sub],
                "newly_spawned_pids": spawned_by_subcmd[sub],
                "spawn_rate_per_min": round(spawned_by_subcmd[sub] / duration_min, 2),
                "max_phys_mib_p50": percentile(vals, 50.0),
                "max_phys_mib_p95": percentile(vals, 95.0),
                "max_phys_mib_max": round(max(vals), 2),
                "lifetime_peak_mib_max": round(max(peaks), 2),
            }

        totals = [t["total_phys_footprint_mib"] for t in timeline]
        counts = [t["active_deja_pids"] for t in timeline]
        peak_tick = max(timeline, key=lambda t: t["total_phys_footprint_mib"]) if timeline else None
        disk_inv = {"skipped": True} if args.no_disk_scan else _scan_cache_disk_inventory()

        summary = {
            "schema_version": 1,
            "generated_utc": ended_utc,
            "window": {
                "started_utc": started_utc,
                "ended_utc": ended_utc,
                "configured_duration_secs": args.duration_secs,
                "actual_duration_secs": actual_duration_s,
                "interval_secs": args.interval_secs,
                "ticks": len(timeline),
            },
            "aggregate": {
                "distinct_pids_total": len(observed_list),
                "newly_spawned_pids_total": sum(spawned_by_subcmd.values()),
                "active_pids_p50": percentile([float(c) for c in counts], 50.0),
                "active_pids_max": max(counts) if counts else 0,
                "total_phys_footprint_mib_p50": percentile(totals, 50.0),
                "total_phys_footprint_mib_p95": percentile(totals, 95.0),
                "total_phys_footprint_mib_max": round(max(totals), 2) if totals else 0.0,
                "peak_tick": {
                    "t_offset_s": peak_tick["t_offset_s"],
                    "ts_utc": peak_tick["ts_utc"],
                    "active_deja_pids": peak_tick["active_deja_pids"],
                    "total_phys_footprint_mib": peak_tick["total_phys_footprint_mib"],
                    "by_subcmd_count": peak_tick["by_subcmd_count"],
                    "by_subcmd_phys_mib": peak_tick["by_subcmd_phys_mib"],
                }
                if peak_tick
                else None,
                "by_subcmd": subcmd_summary,
            },
            "system_memory_samples": swap_samples,
            "observed_processes": observed_list,
            "disk_inventory": disk_inv,
            "timeline": timeline,
        }

        out_path.write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
        print(
            f"[sample_live_deja] ticks={len(timeline)} duration={actual_duration_s}s "
            f"distinct_pids={len(observed_list)} newly_spawned={sum(spawned_by_subcmd.values())} "
            f"peak_total_mib={summary['aggregate']['total_phys_footprint_mib_max']} -> {out_path}",
            flush=True,
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
