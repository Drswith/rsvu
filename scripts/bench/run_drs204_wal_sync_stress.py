#!/usr/bin/env python3
"""Run DRS-204 >=520 MiB active WAL concurrent-write & checkpoint stress benchmark under `--release --locked`."""

from __future__ import annotations

import argparse
import json
import os
import platform
import re
import subprocess
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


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


def main() -> int:
    parser = argparse.ArgumentParser(description="Run DRS-204 >=500 MiB external WAL stress benchmark.")
    parser.add_argument("--target-mib", type=int, default=520, help="External DB minimum MiB (>= 500).")
    parser.add_argument("--live-rows", type=int, default=4000, help="Concurrent live rows written (>= 1000).")
    parser.add_argument("--checkpoint-every", type=int, default=500, help="Checkpoint cadence in rows.")
    args = parser.parse_args()
    if args.target_mib < 500 or args.live_rows < 1000:
        parser.error("--target-mib must be >= 500 and --live-rows must be >= 1000")

    repo_root = Path(__file__).resolve().parents[2]
    pre_sha = verify_frozen_public(repo_root)

    env = dict(os.environ)
    env.pop("RUSTUP_TOOLCHAIN", None)
    build = subprocess.run(
        ["cargo", "build", "--release", "--locked", "-p", "rsvu-storage", "--example", "wal_stress_bench"],
        cwd=repo_root,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    if build.returncode != 0:
        raise RuntimeError(f"Release build failed:\n{build.stdout}\n{build.stderr}")

    out_dir = repo_root / "baselines/stage3"
    out_dir.mkdir(parents=True, exist_ok=True)
    raw_json = out_dir / "drs204_wal_stress_summary.json"
    bench_bin = repo_root / "target/release/examples/wal_stress_bench"
    run_res = subprocess.run(
        [
            str(bench_bin),
            "--target-mib",
            str(args.target_mib),
            "--live-rows",
            str(args.live_rows),
            "--checkpoint-every",
            str(args.checkpoint_every),
            "--out-json",
            str(raw_json),
        ],
        cwd=repo_root,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    if run_res.returncode != 0:
        raise RuntimeError(f"Stress benchmark failed:\n{run_res.stdout}\n{run_res.stderr}")

    raw: dict[str, Any] = json.loads(raw_json.read_text(encoding="utf-8"))
    post_sha = verify_frozen_public(repo_root)

    ext_tx_p95_ms = round(raw["external_tx_us_p95"] / 1000.0, 3)
    ext_tx_max_ms = round(raw["external_tx_us_max"] / 1000.0, 3)
    gates = {
        "ext_db_ge_500_mib": raw["ext_db_bytes"] >= 500 * 1024 * 1024,
        "zero_missing_rows": raw["missing_rows"] == 0,
        "zero_duplicate_rows": raw["duplicate_rows"] == 0,
        "zero_writer_busy_errors": raw["writer_busy_errors"] == 0,
        "external_tx_p95_lt_50ms": ext_tx_p95_ms < 50.0,
        "wal_reclaimed_after_checkpoint": raw["wal_bytes_after_truncate"] <= 4096,
        "heap_within_hard_limit": (
            0 < raw["sqlite_heap_highwater_bytes"] <= raw["hard_heap_limit_bytes"]
        ),
        "frozen_sha_unchanged": pre_sha == post_sha and len(pre_sha) == 64,
    }
    all_passed = all(gates.values())
    if not all_passed:
        raise RuntimeError(f"DRS-204 stress gates failed: {gates} raw={raw}")

    summary = {
        "schema_version": 1,
        "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "machine": {"platform": platform.platform(), "arch": platform.machine()},
        "frozen_corpus_sha256": {"pre": pre_sha, "post": post_sha, "unchanged": pre_sha == post_sha},
        "stress_metrics": raw,
        "gates": gates,
        "all_gates_passed": all_passed,
    }
    raw_json.write_text(json.dumps(summary, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")

    md = [
        "# DRS-204 外部活跃 WAL 数据库短事务只读分批同步压测报告",
        "",
        f"- **验收时间**：`{summary['generated_at']}`",
        f"- **总门禁状态**：`all_gates_passed={all_passed}`",
        f"- **运行平台**：`{summary['machine']['platform']}` (`{summary['machine']['arch']}`)",
        f"- **冻结真值目录 SHA-256**：`unchanged={summary['frozen_corpus_sha256']['unchanged']}` (`{post_sha}`)",
        "",
        "## 1. 活跃并发写入与 Checkpoint 实测汇总（`--release --locked`）",
        "",
        f"- **外部活跃 WAL 库规模**：`{raw['ext_db_mib']} MiB`（`{raw['ext_db_bytes']} B`，共 `{raw['expected_total_rows']}` 条记录，含 `{args.live_rows}` 条并发高频写入 + 每 `{args.checkpoint_every}` 条周期 WAL checkpoint）",
        f"- **漏读 / 重复 / 宿主写锁错误**：`missing={raw['missing_rows']}`、`duplicate={raw['duplicate_rows']}`、`writer_busy_errors={raw['writer_busy_errors']}`",
        "",
        "| 指标 | 实测值 |",
        "| --- | ---: |",
        f"| 外部单批读事务耗时 (P50 / P95 / Max) | {round(raw['external_tx_us_p50']/1000.0, 3)} / {ext_tx_p95_ms} / {ext_tx_max_ms} ms（共 `{raw['external_tx_count']}` 次） |",
        f"| 宿主独立写入基线耗时 (P50 / P95) | {raw['baseline_writer_p50_ms']} / {raw['baseline_writer_p95_ms']} ms |",
        f"| 并发同步期间宿主写入耗时 (P50 / P95) | {raw['concurrent_writer_p50_ms']} / {raw['concurrent_writer_p95_ms']} ms |",
        f"| 宿主 `-wal` 峰值 / `TRUNCATE` 回收后体积 | {round(raw['wal_bytes_max']/(1024*1024), 3)} MiB / {raw['wal_bytes_after_truncate']} B |",
        f"| SQLite 堆峰值 / `hard_heap_limit64` | {round(raw['sqlite_heap_highwater_bytes']/(1024*1024), 3)} / {round(raw['hard_heap_limit_bytes']/(1024*1024), 3)} MiB |",
        "",
        "## 2. 门禁核对",
        "",
    ]
    for k, v in gates.items():
        md.append(f"- [{'x' if v else ' '}] `{k}` = `{v}`")
    (out_dir / "drs204_wal_stress_report.md").write_text("\n".join(md) + "\n", encoding="utf-8")
    print(f"DRS-204 WAL stress benchmark PASS -> {out_dir / 'drs204_wal_stress_report.md'}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
