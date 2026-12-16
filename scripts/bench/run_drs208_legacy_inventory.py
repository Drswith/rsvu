#!/usr/bin/env python3
"""Collect DRS-208 Stage 4.1 real APFS CoW legacy inventory & privacy migration evidence.

Strict safety guarantees:
- Never modifies `~/.config/deja`, `~/.local/share/deja`, or `~/.cache/deja`.
- Snapshots pre/post SHA-256 & mtime signatures of live legacy assets and verifies identity.
- Clones legacy directories with APFS CoW (`cp -cR`) into an ephemeral workspace before testing.
- Emits strictly sanitized counts, timings (`N>=20`), peak footprint, and gate statuses.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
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


def pct(sorted_vals: list[float], p: float) -> float:
    if not sorted_vals:
        return 0.0
    idx = min(len(sorted_vals) - 1, max(0, int(((len(sorted_vals) - 1) * p) / 100.0)))
    return round(sorted_vals[idx], 3)


def snapshot_files(paths: list[Path]) -> dict[str, dict[str, Any]]:
    snap: dict[str, dict[str, Any]] = {}
    for p in paths:
        if not p.exists():
            snap[str(p)] = {"exists": False}
            continue
        if p.is_file():
            targets = [p]
        else:
            targets = sorted(x for x in p.iterdir() if x.is_file() and x.name in ("config.toml", "policy.json", "tombstones", "notes.jsonl", "sessions.bin"))
        for f in targets:
            st = f.stat()
            h = hashlib.sha256()
            with f.open("rb") as fh:
                while chunk := fh.read(1024 * 1024):
                    h.update(chunk)
            snap[str(f)] = {
                "exists": True,
                "size": st.st_size,
                "mtime_ns": st.st_mtime_ns,
                "sha256": h.hexdigest(),
            }
    return snap


def cow_clone(src: Path, dst: Path) -> None:
    if not src.exists():
        dst.mkdir(parents=True, exist_ok=True)
        return
    if dst.exists():
        shutil.rmtree(dst)
    dst.parent.mkdir(parents=True, exist_ok=True)
    res = subprocess.run(["cp", "-cR", str(src), str(dst)], capture_output=True, text=True)
    if res.returncode != 0:
        subprocess.run(["cp", "-R", str(src), str(dst)], check=True)


def run_timed(cmd: list[str], env: dict[str, str] | None = None) -> tuple[subprocess.CompletedProcess[str], float, float]:
    t0 = time.perf_counter()
    res = subprocess.run(
        ["/usr/bin/time", "-l", *cmd],
        capture_output=True,
        text=True,
        env=env,
    )
    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    fp_match = TIME_FP_RE.search(res.stderr)
    peak_mib = round(int(fp_match.group(1)) / (1024.0 * 1024.0), 3) if fp_match else 0.0
    real_match = TIME_REAL_RE.search(res.stderr)
    if real_match:
        elapsed_ms = float(real_match.group(1)) * 1000.0
    return res, round(elapsed_ms, 3), peak_mib


def summarize_samples(samples: list[dict[str, float]]) -> dict[str, Any]:
    walls = sorted(s["wall_ms"] for s in samples)
    peaks = sorted(s["peak_mib"] for s in samples)
    return {
        "runs": len(samples),
        "wall_ms_p50": pct(walls, 50.0),
        "wall_ms_p95": pct(walls, 95.0),
        "wall_ms_max": round(max(walls), 3) if walls else 0.0,
        "peak_footprint_mib_max": round(max(peaks), 3) if peaks else 0.0,
    }


def main() -> int:
    root = Path(__file__).resolve().parents[2]
    rsvu_bin = root / "target" / "release" / "rsvu"
    if not rsvu_bin.is_file():
        raise SystemExit(f"missing release binary: {rsvu_bin}")

    home = Path.home()
    live_cfg = home / ".config" / "deja"
    live_data = home / ".local" / "share" / "deja"
    live_cache = home / ".cache" / "deja"
    live_idx_bundle = live_cache / "index-v114.db"
    if not live_idx_bundle.is_dir():
        cands = sorted(live_cache.glob("index-v*.db"))
        live_idx_bundle = cands[-1] if cands else live_cache / "index.db"

    pre_live = snapshot_files([live_cfg, live_data, live_idx_bundle])

    with tempfile.TemporaryDirectory(prefix="rsvu-drs208-bench-") as tmp_str:
        tmp = Path(tmp_str)
        clone_cfg = tmp / "clone_cfg"
        clone_data = tmp / "clone_data"
        clone_idx = tmp / "clone_idx"
        cow_clone(live_cfg, clone_cfg)
        cow_clone(live_data, clone_data)
        cow_clone(live_idx_bundle, clone_idx)

        pre_clone = snapshot_files([clone_cfg, clone_data, clone_idx])

        rsvu_db = tmp / "rsvu_isolated" / "rsvu.db"
        rsvu_rt = tmp / "rsvu_runtime"
        rsvu_db.parent.mkdir(parents=True, exist_ok=True)
        subprocess.run([str(rsvu_bin), "init-db", "--db", str(rsvu_db)], check=True, capture_output=True)

        # 1. check-isolation positive & negative overlap
        iso_ok_res = subprocess.run(
            [str(rsvu_bin), "check-isolation", "--db", str(rsvu_db), "--runtime-dir", str(rsvu_rt)],
            capture_output=True,
            text=True,
            check=True,
        )
        iso_ok = json.loads(iso_ok_res.stdout)

        bad_db = live_cache / "overlap-probe.db"
        iso_bad_res = subprocess.run(
            [str(rsvu_bin), "check-isolation", "--db", str(bad_db), "--runtime-dir", str(rsvu_rt)],
            capture_output=True,
            text=True,
        )
        iso_bad_json = json.loads(iso_bad_res.stdout)
        iso_bad_blocked = (iso_bad_res.returncode != 0) and (iso_bad_json.get("isolated") is False)

        # 2. inventory-legacy benchmark (N=20)
        inv_samples: list[dict[str, float]] = []
        inv_report: dict[str, Any] = {}
        for _ in range(20):
            res, ms, mib = run_timed([
                str(rsvu_bin),
                "inventory-legacy",
                "--legacy-config-dir",
                str(clone_cfg),
                "--legacy-data-dir",
                str(clone_data),
                "--legacy-index-dir",
                str(clone_idx),
            ])
            if res.returncode != 0:
                raise SystemExit(f"inventory-legacy failed: {res.stderr}")
            inv_report = json.loads(res.stdout)
            inv_samples.append({"wall_ms": ms, "peak_mib": mib})

        # 3. migrate-legacy-policy + pre/post exclusion check
        mig_res = subprocess.run(
            [
                str(rsvu_bin),
                "migrate-legacy-policy",
                "--db",
                str(rsvu_db),
                "--legacy-config-dir",
                str(clone_cfg),
                "--legacy-index-dir",
                str(clone_idx),
                "--extra-forget",
                "codex:sampled-forgotten-probe",
            ],
            check=True,
            capture_output=True,
            text=True,
        )
        mig_report = json.loads(mig_res.stdout)

        # 4. import-legacy-assets (strictly against cloned notes.jsonl into temp rsvu DB)
        imp_res = subprocess.run(
            [
                str(rsvu_bin),
                "import-legacy-assets",
                "--db",
                str(rsvu_db),
                "--legacy-data-dir",
                str(clone_data),
                "--require-migrated-policy",
            ],
            check=True,
            capture_output=True,
            text=True,
        )
        imp_report = json.loads(imp_res.stdout)

        conn = sqlite3.connect(f"file:{rsvu_db}?mode=ro", uri=True)
        migrated_flag = conn.execute("SELECT policy_migrated FROM privacy_migration_state WHERE singleton_id = 1").fetchone()[0]
        persisted_rules = conn.execute("SELECT COUNT(*) FROM privacy_exclusion_rules").fetchone()[0]
        persisted_tombstones = conn.execute("SELECT COUNT(*) FROM forgotten_sessions").fetchone()[0]
        imported_decisions = conn.execute("SELECT COUNT(*) FROM decisions").fetchone()[0]
        conn.close()

        # 5. Readonly legacy fallback script against CoW clone
        ro_script = root / "scripts" / "migration" / "legacy_readonly_query.sh"
        ro_res = subprocess.run(
            [
                "bash",
                str(ro_script),
                "--legacy-config-dir",
                str(clone_cfg),
                "--legacy-data-dir",
                str(clone_data),
                "--legacy-index-dir",
                str(clone_idx),
                "--",
                "search",
                "--limit",
                "1",
                "rust",
            ],
            capture_output=True,
            text=True,
        )
        ro_ok = ro_res.returncode == 0
        ro_valid_json = False
        if ro_ok:
            try:
                json.loads(ro_res.stdout)
                ro_valid_json = True
            except json.JSONDecodeError:
                ro_valid_json = False

        post_clone = snapshot_files([clone_cfg, clone_data, clone_idx])
        cow_clone_inputs_unchanged = pre_clone == post_clone

    post_live = snapshot_files([live_cfg, live_data, live_idx_bundle])
    live_legacy_unchanged = pre_live == post_live

    gates = {
        "live_legacy_unchanged": live_legacy_unchanged,
        "cow_clone_inputs_unchanged": cow_clone_inputs_unchanged,
        "isolation_positive_passed": iso_ok.get("isolated") is True,
        "isolation_overlap_fail_closed": iso_bad_blocked,
        "policy_migrated_locked": migrated_flag == 1 and mig_report.get("policy_migrated") is True,
        "persisted_rules_match": persisted_rules == mig_report.get("rules_persisted"),
        "persisted_tombstones_match": persisted_tombstones == mig_report.get("tombstones_persisted"),
        "legacy_notes_imported_when_present": imported_decisions == imp_report["notes_report"]["entries_imported"],
        "readonly_fallback_script_ok": ro_ok and ro_valid_json,
    }
    all_gates_passed = all(gates.values())

    # Strip config_summary patterns if any look unusual; keep only counts/harnesses/hashes
    summary = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "real_legacy_inventory": {
            "total_indexed_sessions": inv_report.get("total_indexed_sessions", 0),
            "orphan_sessions_total": inv_report.get("orphan_sessions_total", 0),
            "orphan_sessions_by_harness": inv_report.get("orphan_sessions_by_harness", {}),
            "recoverable_sessions_total": inv_report.get("recoverable_sessions_total", 0),
            "personal_notes_count": inv_report.get("personal_notes_count", 0),
            "repo_memory_files_count": inv_report.get("repo_memory_files_count", 0),
            "repo_memory_entries_count": inv_report.get("repo_memory_entries_count", 0),
            "exclusion_rules_count": inv_report.get("exclusion_rules_count", 0),
            "forgotten_tombstones_count": inv_report.get("forgotten_tombstones_count", 0),
            "legacy_policy_sha256": inv_report.get("legacy_policy_sha256", ""),
            "disposition_plan": inv_report.get("disposition_plan", {}),
        },
        "inventory_benchmark": summarize_samples(inv_samples),
        "migration_counts": {
            "rules_persisted": persisted_rules,
            "tombstones_persisted": persisted_tombstones,
            "notes_imported": imp_report["notes_report"]["entries_imported"],
            "notes_redacted": imp_report["notes_report"]["entries_redacted"],
            "notes_skipped_state": imp_report["notes_report"]["entries_skipped_state"],
            "notes_excluded": imp_report["notes_report"]["entries_excluded"],
        },
        "gates": gates,
        "all_gates_passed": all_gates_passed,
    }

    out_dir = root / "baselines" / "stage4"
    out_dir.mkdir(parents=True, exist_ok=True)
    json_path = out_dir / "drs208_legacy_inventory_summary.json"
    md_path = out_dir / "drs208_legacy_inventory_report.md"
    json_path.write_text(json.dumps(summary, indent=2) + "\n")

    lines = [
        "# DRS-208 Stage 4.1 Legacy Asset Inventory & Privacy Migration Acceptance Report",
        "",
        f"- Generated: `{summary['generated_at']}`",
        f"- All gates passed: `{all_gates_passed}`",
        "",
        "## 1. Real Machine Legacy Store Inventory (APFS CoW Clone, Live Store Read-Only)",
        "",
        "| Metric | Value |",
        "| --- | ---: |",
        f"| Total indexed sessions (`DJSESS01`) | {summary['real_legacy_inventory']['total_indexed_sessions']} |",
        f"| Recoverable sessions (raw source on disk) | {summary['real_legacy_inventory']['recoverable_sessions_total']} |",
        f"| Orphan sessions (log-less, retained via CoW readonly fallback) | {summary['real_legacy_inventory']['orphan_sessions_total']} |",
        f"| Personal notes (`notes.jsonl`) | {summary['real_legacy_inventory']['personal_notes_count']} |",
        f"| Exclusion rules migrated | {summary['real_legacy_inventory']['exclusion_rules_count']} |",
        f"| Tombstones migrated | {summary['real_legacy_inventory']['forgotten_tombstones_count']} |",
        f"| `inventory-legacy` latency p50 / p95 (ms, N=20) | {summary['inventory_benchmark']['wall_ms_p50']} / {summary['inventory_benchmark']['wall_ms_p95']} |",
        f"| `inventory-legacy` peak footprint max (MiB) | {summary['inventory_benchmark']['peak_footprint_mib_max']} |",
        "",
        "## 2. Orphan Sessions Breakdown by Harness",
        "",
        "| Harness | Orphan Count |",
        "| --- | ---: |",
    ]
    for h, cnt in sorted(summary["real_legacy_inventory"]["orphan_sessions_by_harness"].items()):
        lines.append(f"| `{h}` | {cnt} |")
    lines.extend([
        "",
        "## 3. Acceptance Gates",
        "",
        "| Gate | Result |",
        "| --- | --- |",
    ])
    for k, v in gates.items():
        lines.append(f"| `{k}` | `{'PASS' if v else 'FAIL'}` |")
    md_path.write_text("\n".join(lines) + "\n")

    print(json.dumps(summary, indent=2))
    return 0 if all_gates_passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
