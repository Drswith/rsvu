#!/usr/bin/env python3
"""DRS-219 S1_highfreq verification benchmark on >=220k messages + 50k actions."""

from __future__ import annotations

import argparse
import json
import os
import signal
import sqlite3
import subprocess
import sys
import tempfile
import time
from pathlib import Path

HIGHFREQ_TERMS = ["error", "cargo", "test", "failed", "build"]


def resolve_repo_ids_via_cli(
    rsvu_bin: str, db_path: Path, repo_dir: Path, tag: str, base_dir: Path, env: dict[str, str]
) -> tuple[str, str]:
    seed_file = base_dir / f"seed_{tag}.jsonl"
    seed_file.write_text(
        json.dumps(
            {
                "timestamp": "2026-12-16T00:00:00Z",
                "type": "session_meta",
                "payload": {"session_id": f"probe-{tag}", "cwd": str(repo_dir)},
            }
        )
        + "\n"
        + json.dumps(
            {
                "timestamp": "2026-12-16T00:00:01Z",
                "role": "user",
                "id": f"m-probe-{tag}",
                "content": f"seed scope {tag}",
            }
        )
        + "\n",
        encoding="utf-8",
    )
    subprocess.check_call(
        [
            rsvu_bin,
            "ingest-codex",
            "--db",
            str(db_path),
            "--file",
            str(seed_file),
            "--cwd",
            str(repo_dir),
            "--source-id",
            f"probe-{tag}",
        ],
        env=env,
        stdout=subprocess.DEVNULL,
    )
    conn = sqlite3.connect(db_path)
    row = conn.execute(
        "SELECT repo_id, worktree_id FROM messages WHERE source_id = ?",
        (f"probe-{tag}",),
    ).fetchone()
    conn.close()
    assert row is not None
    return str(row[0]), str(row[1])


def percentile(sorted_vals: list[float], pct: float) -> float:
    if not sorted_vals:
        return 0.0
    if len(sorted_vals) == 1:
        return sorted_vals[0]
    rank = (pct / 100.0) * (len(sorted_vals) - 1)
    lo = int(rank)
    hi = min(lo + 1, len(sorted_vals) - 1)
    frac = rank - lo
    return sorted_vals[lo] * (1.0 - frac) + sorted_vals[hi] * frac


def wal_footprint(db_path: Path) -> tuple[int, int]:
    wal = Path(f"{db_path}-wal")
    return db_path.stat().st_size, (wal.stat().st_size if wal.exists() else 0)


def run_repo_queries(
    rsvu_bin: str,
    sock_path: Path,
    repo_dir: Path,
    runs: int,
    env: dict[str, str],
) -> dict[str, object]:
    latencies_ms: list[float] = []
    timeouts = 0
    errors = 0
    empty_hits = 0

    # 1 warmup + N measured queries per repo
    for idx in range(-1, runs):
        q = HIGHFREQ_TERMS[max(idx, 0) % len(HIGHFREQ_TERMS)]
        t0 = time.perf_counter()
        proc = subprocess.run(
            [
                rsvu_bin,
                "search",
                "--socket",
                str(sock_path),
                "--cwd",
                str(repo_dir),
                "--host",
                "codex",
                "--session",
                f"s1hf-bench-{idx}",
                "--query",
                q,
                "--limit",
                "10",
            ],
            env=env,
            capture_output=True,
            text=True,
            timeout=10,
        )
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        if idx < 0:
            continue
        if proc.returncode != 0:
            if "timeout" in proc.stderr.lower():
                timeouts += 1
            else:
                errors += 1
            continue
        payload = json.loads(proc.stdout)
        hits = payload.get("hits") or []
        if not hits:
            empty_hits += 1
        latencies_ms.append(elapsed_ms)

    latencies_ms.sort()
    return {
        "runs": runs,
        "ok": len(latencies_ms),
        "timeouts": timeouts,
        "errors": errors,
        "empty_hits": empty_hits,
        "p50_ms": round(percentile(latencies_ms, 50.0), 2),
        "p95_ms": round(percentile(latencies_ms, 95.0), 2),
        "max_ms": round(max(latencies_ms) if latencies_ms else 0.0, 2),
    }


def main() -> int:
    default_bin = Path(__file__).resolve().parents[2] / "target" / "release" / "rsvu"
    parser = argparse.ArgumentParser(description="Verify DRS-219 on >=220k messages.")
    parser.add_argument(
        "--rsvu-bin",
        default=str(default_bin),
        help="Path to release rsvu binary",
    )
    parser.add_argument("--runs", type=int, default=20)
    args = parser.parse_args()

    if not Path(args.rsvu_bin).is_file():
        print(f"error: missing binary {args.rsvu_bin}", file=sys.stderr)
        return 2

    with tempfile.TemporaryDirectory(prefix="rv219-", dir="/tmp") as td:
        base = Path(os.path.realpath(td))
        repo_old = base / "repo-old"
        repo_big = base / "repo-big"
        rt_dir = base / "rt"
        db_path = base / "s" / "rsvu.db"
        leg_cfg = base / "lc"
        leg_idx = base / "li"
        for d in (repo_old, repo_big, rt_dir, db_path.parent, leg_cfg, leg_idx):
            d.mkdir(parents=True, exist_ok=True)
        for repo in (repo_old, repo_big):
            subprocess.check_call(["git", "init", "-q"], cwd=repo)
        (leg_cfg / "config.toml").write_text("exclude_projects = []\n", encoding="utf-8")

        env = os.environ.copy()
        env["XDG_RUNTIME_DIR"] = str(rt_dir)

        subprocess.check_call([args.rsvu_bin, "init-db", "--db", str(db_path)], env=env)
        subprocess.check_call(
            [
                args.rsvu_bin,
                "migrate-legacy-policy",
                "--db",
                str(db_path),
                "--legacy-config-dir",
                str(leg_cfg),
                "--legacy-index-dir",
                str(leg_idx),
            ],
            env=env,
        )

        old_repo_id, old_wt_id = resolve_repo_ids_via_cli(
            args.rsvu_bin, db_path, repo_old, "old", base, env
        )
        big_repo_id, big_wt_id = resolve_repo_ids_via_cli(
            args.rsvu_bin, db_path, repo_big, "big", base, env
        )

        pad = "module build log context line " * 12
        conn = sqlite3.connect(db_path)
        conn.execute("PRAGMA synchronous = OFF")
        conn.execute("PRAGMA temp_store = MEMORY")
        conn.executemany(
            "INSERT OR IGNORE INTO sessions (host, source_id, session_id, repo_id, worktree_id, subpath, started_at, updated_at, pending_recompute) "
            "VALUES ('codex', 'seed219', ?, ?, ?, NULL, 1700000000, 1700000000, 0)",
            [(f"s-old-{i}", old_repo_id, old_wt_id) for i in range(20)]
            + [(f"s-big-{i}", big_repo_id, big_wt_id) for i in range(100)],
        )

        def gen_rows():
            for i in range(100, 2_100):
                txt = f"error cargo test failed build legacy old item {i} {pad}"
                yield (
                    i,
                    "codex",
                    "seed219",
                    f"s-old-{i % 20}",
                    f"m-{i}",
                    old_repo_id,
                    old_wt_id,
                    i,
                    "user" if i % 5 == 0 else "assistant",
                    1_700_000_000 + i,
                    i * 16,
                    len(txt),
                    "h",
                    txt,
                    txt[:120],
                )
            for i in range(2_100, 220_100):
                if i % 10 < 7:
                    txt = f"error cargo test failed build big item {i} {pad}"
                else:
                    txt = f"normal diagnostic info line {i} {pad}"
                yield (
                    i,
                    "codex",
                    "seed219",
                    f"s-big-{i % 100}",
                    f"m-{i}",
                    big_repo_id,
                    big_wt_id,
                    i,
                    "user" if i % 10 == 0 else "assistant",
                    1_700_000_000 + i,
                    i * 16,
                    len(txt),
                    "h",
                    txt,
                    txt[:120],
                )

        conn.executemany(
            "INSERT INTO messages (id, host, source_id, session_id, message_id, repo_id, worktree_id, turn_seq, role, created_at, byte_offset, byte_len, content_hash, redacted_content, summary) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            gen_rows(),
        )
        conn.executemany(
            "INSERT INTO actions (id, host, source_id, session_id, action_id, repo_id, worktree_id, turn_seq, action_kind, rel_path, command_name, exit_code, reverted, evidence_offset, created_at) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                (
                    i,
                    "codex",
                    "seed219",
                    f"s-big-{i % 100}",
                    f"a-{i}",
                    big_repo_id,
                    big_wt_id,
                    i,
                    "exec",
                    f"src/mod_{i % 50}.rs",
                    "cargo test --locked",
                    0,
                    0,
                    i * 16,
                    1_700_000_000 + i,
                )
                for i in range(2_001, 52_001)
            ),
        )
        # Force `ensure_fts_tokenizer` on daemon startup to rebuild the 220k FTS5 index with `rsvu_code_zh`.
        conn.execute("UPDATE global_meta SET fts_tokenizer_version = 1 WHERE singleton_id = 1")
        conn.commit()
        conn.close()

        # Start daemon once so `ensure_fts_tokenizer` rebuilds the 220k `rsvu_code_zh` FTS5 index, then measure IPC.
        sock_path = rt_dir / "rsvu.sock"
        daemon = subprocess.Popen(
            [
                args.rsvu_bin,
                "daemon",
                "--db",
                str(db_path),
                "--runtime-dir",
                str(rt_dir),
                "--external-poll-ms",
                "0",
            ],
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        try:
            deadline = time.monotonic() + 120.0
            while time.monotonic() < deadline:
                if sock_path.exists():
                    probe = subprocess.run(
                        [
                            args.rsvu_bin,
                            "search",
                            "--socket",
                            str(sock_path),
                            "--cwd",
                            str(repo_big),
                            "--host",
                            "codex",
                            "--session",
                            "probe-ready",
                            "--query",
                            "error",
                            "--limit",
                            "1",
                        ],
                        env=env,
                        capture_output=True,
                        text=True,
                    )
                    if probe.returncode == 0:
                        break
                time.sleep(0.1)
            else:
                raise RuntimeError(f"daemon failed to start: {daemon.stderr.read()}")

            before_sizes = wal_footprint(db_path)
            big_stats = run_repo_queries(args.rsvu_bin, sock_path, repo_big, args.runs, env)
            old_stats = run_repo_queries(args.rsvu_bin, sock_path, repo_old, args.runs, env)
            after_sizes = wal_footprint(db_path)

            report = {
                "messages_seeded": 220_000,
                "actions_seeded": 50_000,
                "db_mib": round(db_path.stat().st_size / (1024 * 1024), 2),
                "hot_query_deltas_bytes": [
                    after_sizes[0] - before_sizes[0],
                    after_sizes[1] - before_sizes[1],
                ],
                "repo_big": big_stats,
                "repo_old": old_stats,
            }
            print(json.dumps(report, indent=2))
            if (
                big_stats["timeouts"] != 0
                or big_stats["errors"] != 0
                or big_stats["empty_hits"] != 0
                or old_stats["timeouts"] != 0
                or old_stats["errors"] != 0
                or old_stats["empty_hits"] != 0
            ):
                return 1
            return 0
        finally:
            daemon.send_signal(signal.SIGTERM)
            try:
                daemon.wait(timeout=5)
            except subprocess.TimeoutExpired:
                daemon.kill()
                daemon.wait(timeout=2)


if __name__ == "__main__":
    raise SystemExit(main())
