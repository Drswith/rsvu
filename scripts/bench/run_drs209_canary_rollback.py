#!/usr/bin/env python3
"""Collect DRS-209 Stage 4.2 real isolated canary cutover, dual-hook guard & rollback evidence.

Strict safety guarantees:
- NEVER modifies live `~/.codex/*`, `~/.cursor/*`, `~/.claude/*`, `~/.config/opencode/*`,
  `~/.config/deja`, `~/.local/share/deja`, or `~/.cache/deja`.
- Snapshots pre/post SHA-256 & mtime signatures of live Codex & legacy deja files and asserts zero diff.
- Operates strictly on copied client configs, APFS CoW clones of legacy assets, and read-only session logs.
- Emits strictly sanitized counts, timings (N>=20), physical footprints, and ready-to-use manual templates.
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
import tomllib
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

TIME_REAL_RE = re.compile(
    r"([0-9]+(?:\.[0-9]+)?)\s+real\s+([0-9]+(?:\.[0-9]+)?)\s+user\s+([0-9]+(?:\.[0-9]+)?)\s+sys"
)
TIME_FP_RE = re.compile(r"([0-9]+)\s+peak memory footprint")
FOOTPRINT_PHYS_RE = re.compile(r"phys_footprint:\s*([0-9]+(?:\.[0-9]+)?)\s*(B|KB|KiB|MB|MiB|GB|GiB)", re.IGNORECASE)


def audit_total(val: Any) -> int:
    if isinstance(val, dict):
        return sum(int(v) for v in val.values())
    if isinstance(val, (int, float)):
        return int(val)
    return 0


def pct(sorted_vals: list[float], p: float) -> float:
    if not sorted_vals:
        return 0.0
    idx = min(len(sorted_vals) - 1, max(0, int(((len(sorted_vals) - 1) * p) / 100.0)))
    return round(sorted_vals[idx], 3)


def snapshot_paths(targets: list[Path]) -> dict[str, dict[str, Any]]:
    snap: dict[str, dict[str, Any]] = {}
    for p in targets:
        if not p.exists():
            snap[str(p)] = {"exists": False}
            continue
        files = [p] if p.is_file() else sorted(
            x for x in p.iterdir()
            if x.is_file() and x.name in ("config.toml", "policy.json", "tombstones", "notes.jsonl", "sessions.bin")
        )
        for f in files:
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


def run_timed(cmd: list[str], stdin_text: str | None = None) -> tuple[subprocess.CompletedProcess[str], float, float]:
    t0 = time.perf_counter()
    res = subprocess.run(
        ["/usr/bin/time", "-l", *cmd],
        input=stdin_text,
        capture_output=True,
        text=True,
    )
    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    fp_match = TIME_FP_RE.search(res.stderr)
    peak_mib = round(int(fp_match.group(1)) / (1024.0 * 1024.0), 3) if fp_match else 0.0
    real_match = TIME_REAL_RE.search(res.stderr)
    if real_match:
        elapsed_ms = float(real_match.group(1)) * 1000.0
    return res, round(elapsed_ms, 3), peak_mib


def sample_pid_footprint_mib(pid: int) -> float:
    # Prefer macOS `footprint` phys_footprint; fall back to `ps -o rss=`.
    fp = subprocess.run(["footprint", str(pid)], capture_output=True, text=True)
    if fp.returncode == 0:
        m = FOOTPRINT_PHYS_RE.search(fp.stdout)
        if m:
            val = float(m.group(1))
            unit = m.group(2).lower()
            mult = {
                "b": 1.0 / (1024.0 * 1024.0),
                "kb": 1000.0 / (1024.0 * 1024.0),
                "kib": 1.0 / 1024.0,
                "mb": 1000.0 * 1000.0 / (1024.0 * 1024.0),
                "mib": 1.0,
                "gb": 1000.0 * 1000.0 * 1000.0 / (1024.0 * 1024.0),
                "gib": 1024.0,
            }[unit]
            return round(val * mult, 3)
    ps = subprocess.run(["ps", "-o", "rss=", "-p", str(pid)], capture_output=True, text=True)
    if ps.returncode == 0 and ps.stdout.strip().isdigit():
        return round(int(ps.stdout.strip()) / 1024.0, 3)
    return 0.0


def init_git_repo(repo: Path) -> None:
    repo.mkdir(parents=True, exist_ok=True)
    for cmd in [
        ["git", "init"],
        ["git", "config", "user.email", "canary@rsvu.local"],
        ["git", "config", "user.name", "Canary"],
    ]:
        subprocess.run(cmd, cwd=repo, check=True, capture_output=True)
    (repo / "README.md").write_text("canary seed\n")
    subprocess.run(["git", "add", "README.md"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "init"], cwd=repo, check=True, capture_output=True)


def wait_daemon(rsvu_bin: Path, rt_dir: Path, db_path: Path) -> subprocess.Popen[str]:
    sock = rt_dir / "rsvu.sock"
    proc = subprocess.Popen(
        [
            str(rsvu_bin),
            "daemon",
            "--runtime-dir",
            str(rt_dir),
            "--db",
            str(db_path),
            "--require-migrated-policy",
        ],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        text=True,
    )
    for _ in range(120):
        if sock.exists():
            return proc
        time.sleep(0.025)
    proc.kill()
    raise SystemExit("daemon socket did not become ready")


def main() -> int:
    root = Path(__file__).resolve().parents[2]
    rsvu_bin = root / "target" / "release" / "rsvu"
    if not rsvu_bin.is_file():
        raise SystemExit(f"missing release binary: {rsvu_bin}")

    home = Path.home()
    live_codex_dir = home / ".codex"
    live_codex_cfg = live_codex_dir / "config.toml"
    live_codex_hooks = live_codex_dir / "hooks.json"
    live_sessions_dir = live_codex_dir / "sessions"
    live_cfg = home / ".config" / "deja"
    live_data = home / ".local" / "share" / "deja"
    live_cache = home / ".cache" / "deja"
    live_idx = live_cache / "index-v114.db"
    if not live_idx.is_dir():
        cands = sorted(live_cache.glob("index-v*.db"))
        live_idx = cands[-1] if cands else live_cache / "index.db"

    pre_live_codex = snapshot_paths([live_codex_cfg, live_codex_hooks])
    pre_live_legacy = snapshot_paths([live_cfg, live_data, live_idx])

    with tempfile.TemporaryDirectory(dir="/tmp", prefix="rsvu-209-") as tmp_str:
        tmp = Path(tmp_str)
        codex_sandbox = tmp / "codex_sandbox"
        codex_sandbox.mkdir(parents=True, exist_ok=True)
        for src_file in (live_codex_cfg, live_codex_hooks):
            if src_file.is_file():
                shutil.copy2(src_file, codex_sandbox / src_file.name)
        pre_sandbox_codex = snapshot_paths(
            [codex_sandbox / "config.toml", codex_sandbox / "hooks.json"]
        )

        clone_cfg = tmp / "legacy_clone" / "cfg"
        clone_data = tmp / "legacy_clone" / "data"
        clone_idx = tmp / "legacy_clone" / "idx"
        cow_clone(live_cfg, clone_cfg)
        cow_clone(live_data, clone_data)
        cow_clone(live_idx, clone_idx)
        pre_clone = snapshot_paths([clone_cfg, clone_data, clone_idx])

        rsvu_dir = tmp / "rsvu_isolated"
        rsvu_db = rsvu_dir / "rsvu.db"
        rsvu_rt = tmp / "rsvu_runtime"
        bak_dir = tmp / "backups" / "codex"
        rsvu_dir.mkdir(parents=True, exist_ok=True)
        rsvu_rt.mkdir(parents=True, exist_ok=True)

        # 1. Init, isolation, and privacy migration
        subprocess.run([str(rsvu_bin), "init-db", "--db", str(rsvu_db)], check=True, capture_output=True)
        iso_res = subprocess.run(
            [
                str(rsvu_bin),
                "check-isolation",
                "--db",
                str(rsvu_db),
                "--runtime-dir",
                str(rsvu_rt),
                "--legacy-config-dir",
                str(clone_cfg),
                "--legacy-data-dir",
                str(clone_data),
                "--legacy-index-dir",
                str(clone_idx),
            ],
            check=True,
            capture_output=True,
            text=True,
        )
        iso_ok = json.loads(iso_res.stdout).get("isolated") is True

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
            ],
            check=True,
            capture_output=True,
            text=True,
        )
        mig_json = json.loads(mig_res.stdout)

        # 2. Segmented real Codex session ingestion (read-only over ~/.codex/sessions, bounded 12 files)
        ingest_real_res, ingest_wall_ms, ingest_peak_mib = run_timed([
            str(rsvu_bin),
            "ingest-codex-dir",
            "--db",
            str(rsvu_db),
            "--dir",
            str(live_sessions_dir),
            "--max-files",
            "12",
            "--segment-turns",
            "32",
            "--require-migrated-policy",
        ])
        if ingest_real_res.returncode != 0:
            raise SystemExit(f"ingest-codex-dir failed: {ingest_real_res.stderr}")
        ingest_real_json = json.loads(ingest_real_res.stdout)

        # Also ingest a controlled deterministic canary repo session for strict hook/MCP telemetry verification
        canary_repo = tmp / "canary_repo"
        init_git_repo(canary_repo)
        canary_sess_dir = tmp / "canary_sessions" / "2026" / "12" / "16"
        canary_sess_dir.mkdir(parents=True, exist_ok=True)
        (canary_sess_dir / "rollout-canary.jsonl").write_text(
            "\n".join([
                json.dumps({
                    "timestamp": "2026-12-16T02:00:00Z",
                    "type": "session_meta",
                    "payload": {"id": "drs209-canary-sess", "cwd": str(canary_repo)},
                }),
                json.dumps({
                    "timestamp": "2026-12-16T02:00:02Z",
                    "type": "response_item",
                    "payload": {
                        "type": "message",
                        "role": "user",
                        "content": [{
                            "type": "input_text",
                            "text": "canonical rule `canary_stage4_probe_v9` always enable WAL pool and single-hook guard",
                        }],
                    },
                }),
            ]) + "\n"
        )
        subprocess.run(
            [
                str(rsvu_bin),
                "ingest-codex-dir",
                "--db",
                str(rsvu_db),
                "--dir",
                str(tmp / "canary_sessions"),
                "--require-migrated-policy",
            ],
            check=True,
            capture_output=True,
            text=True,
        )

        # 3. Backup & Single-Client Canary Cutover (Codex)
        bak_res = subprocess.run(
            [
                str(rsvu_bin),
                "cutover",
                "backup",
                "--client",
                "codex",
                "--client-dir",
                str(codex_sandbox),
                "--backup-dir",
                str(bak_dir),
            ],
            check=True,
            capture_output=True,
            text=True,
        )
        bak_json = json.loads(bak_res.stdout)

        app_res = subprocess.run(
            [
                str(rsvu_bin),
                "cutover",
                "apply",
                "--client",
                "codex",
                "--client-dir",
                str(codex_sandbox),
                "--backup-dir",
                str(bak_dir),
                "--db",
                str(rsvu_db),
                "--runtime-dir",
                str(rsvu_rt),
                "--rsvu-bin",
                str(rsvu_bin),
                "--legacy-config-dir",
                str(clone_cfg),
                "--legacy-data-dir",
                str(clone_data),
                "--legacy-index-dir",
                str(clone_idx),
            ],
            check=True,
            capture_output=True,
            text=True,
        )
        app_json = json.loads(app_res.stdout)

        chk_res = subprocess.run(
            [
                str(rsvu_bin),
                "cutover",
                "check-single-hook",
                "--client",
                "codex",
                "--client-dir",
                str(codex_sandbox),
                "--expect-mode",
                "rsvu",
            ],
            check=True,
            capture_output=True,
            text=True,
        )
        chk_json = json.loads(chk_res.stdout)

        # Validate rewritten config.toml parses cleanly with stdlib tomllib and kept other sections
        parsed_toml = tomllib.loads((codex_sandbox / "config.toml").read_text())
        orig_toml = tomllib.loads(live_codex_cfg.read_text()) if live_codex_cfg.is_file() else {}
        orig_non_deja_mcp = {
            k for k in orig_toml.get("mcp_servers", {}).keys() if k != "deja"
        }
        new_mcp_keys = set(parsed_toml.get("mcp_servers", {}).keys())
        non_deja_mcp_preserved = orig_non_deja_mcp.issubset(new_mcp_keys) and ("deja" not in new_mcp_keys) and ("rsvu" in new_mcp_keys)

        # Dual-hook negative fail-closed check on a copy
        dual_probe_dir = tmp / "codex_dual_probe"
        shutil.copytree(codex_sandbox, dual_probe_dir)
        hooks_dual = json.loads((dual_probe_dir / "hooks.json").read_text())
        hooks_dual.setdefault("hooks", {}).setdefault("UserPromptSubmit", []).append(
            {"hooks": [{"type": "command", "command": "/Users/example/.config/deja/bin/deja-hook dup"}]}
        )
        (dual_probe_dir / "hooks.json").write_text(json.dumps(hooks_dual, indent=2) + "\n")
        dual_res = subprocess.run(
            [
                str(rsvu_bin),
                "cutover",
                "check-single-hook",
                "--client",
                "codex",
                "--client-dir",
                str(dual_probe_dir),
            ],
            capture_output=True,
            text=True,
        )
        dual_blocked = (dual_res.returncode != 0) and (json.loads(dual_res.stdout).get("dual_active") is True)

        # 4. Live Daemon + 20 rounds hook-codex + mcp-stdio footprint measurement
        hooks_cutover = json.loads((codex_sandbox / "hooks.json").read_text())
        ups_cmds = [
            h.get("command", "")
            for grp in hooks_cutover.get("hooks", {}).get("UserPromptSubmit", [])
            for h in grp.get("hooks", [])
            if "hook-codex" in h.get("command", "")
        ]
        if len(ups_cmds) != 1:
            raise SystemExit(f"expected exactly 1 hook-codex entry in UserPromptSubmit, got {len(ups_cmds)}")
        hook_cmd = ups_cmds[0]
        mcp_args = parsed_toml["mcp_servers"]["rsvu"]["args"]
        mcp_bin = parsed_toml["mcp_servers"]["rsvu"]["command"]

        daemon = wait_daemon(rsvu_bin, rsvu_rt, rsvu_db)
        hook_walls: list[float] = []
        hook_peaks: list[float] = []
        hook_hits = 0
        max_rows_scanned = 0
        max_reloads = 0
        mcp_ok = False
        mcp_footprint_mib = 0.0
        daemon_footprint_mib = 0.0
        try:
            payload_str = json.dumps({
                "hook_event_name": "UserPromptSubmit",
                "session_id": "drs209-hook-live",
                "cwd": str(canary_repo),
                "prompt": "Check `canary_stage4_probe_v9` WAL pool and single-hook guard",
            }) + "\n"
            audit_file = tmp / "hook_audit.json"
            hook_cmd_audited = f"{hook_cmd} --audit-json '{audit_file}'"

            # Warmup
            subprocess.run(["sh", "-c", hook_cmd_audited], input=payload_str, capture_output=True, text=True, check=True)
            warm_base_aud = json.loads(audit_file.read_text()).get("audit") or {}
            base_reloads = audit_total(warm_base_aud.get("cache_reloads_by_project"))
            max_reloads_delta = 0
            for _ in range(20):
                h_res, h_ms, h_mib = run_timed(["sh", "-c", hook_cmd_audited], stdin_text=payload_str)
                if h_res.returncode != 0:
                    raise SystemExit(f"hook-codex failed: {h_res.stderr}")
                h_out = json.loads(h_res.stdout)
                ctx = h_out.get("hookSpecificOutput", {}).get("additionalContext", "")
                if "canary_stage4_probe_v9" in ctx:
                    hook_hits += 1
                aud = json.loads(audit_file.read_text())
                if aud.get("degraded_reason"):
                    raise SystemExit(f"hook-codex degraded unexpectedly: {aud.get('degraded_reason')}")
                audit_obj = aud.get("audit") or {}
                max_rows_scanned = max(max_rows_scanned, audit_total(audit_obj.get("experience_rows_scanned")))
                reloads_now = audit_total(audit_obj.get("cache_reloads_by_project"))
                max_reloads = max(max_reloads, reloads_now)
                max_reloads_delta = max(max_reloads_delta, max(0, reloads_now - base_reloads))
                hook_walls.append(h_ms)
                hook_peaks.append(h_mib)

            daemon_footprint_mib = sample_pid_footprint_mib(daemon.pid)

            mcp_proc = subprocess.Popen(
                [mcp_bin, *mcp_args],
                cwd=str(canary_repo),
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
            assert mcp_proc.stdin is not None and mcp_proc.stdout is not None
            mcp_proc.stdin.write(json.dumps({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}}) + "\n")
            mcp_proc.stdin.write(json.dumps({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {"name": "rsvu_project_context", "arguments": {"prompt": "canary_stage4_probe_v9", "mode": "active"}},
            }) + "\n")
            mcp_proc.stdin.flush()
            r1 = json.loads(mcp_proc.stdout.readline())
            r2 = json.loads(mcp_proc.stdout.readline())
            mcp_footprint_mib = sample_pid_footprint_mib(mcp_proc.pid)
            mcp_proc.stdin.close()
            mcp_proc.wait(timeout=5)
            items = r2.get("result", {}).get("structuredContent", {}).get("items", [])
            mcp_ok = (r1.get("id") == 1) and any("canary_stage4_probe_v9" in it.get("summary_text", "") for it in items)
        finally:
            daemon.terminate()
            try:
                daemon.wait(timeout=5)
            except subprocess.TimeoutExpired:
                daemon.kill()
                daemon.wait()

        # 5. One-click rollback & legacy recall verification
        rb_res = subprocess.run(
            [
                str(rsvu_bin),
                "cutover",
                "rollback",
                "--client",
                "codex",
                "--client-dir",
                str(codex_sandbox),
                "--backup-dir",
                str(bak_dir),
            ],
            check=True,
            capture_output=True,
            text=True,
        )
        rb_json = json.loads(rb_res.stdout)

        chk_rb_res = subprocess.run(
            [
                str(rsvu_bin),
                "cutover",
                "check-single-hook",
                "--client",
                "codex",
                "--client-dir",
                str(codex_sandbox),
                "--expect-mode",
                "legacy",
            ],
            check=True,
            capture_output=True,
            text=True,
        )
        chk_rb_json = json.loads(chk_rb_res.stdout)

        post_rollback_codex = snapshot_paths(
            [codex_sandbox / "config.toml", codex_sandbox / "hooks.json"]
        )
        rollback_byte_exact = (
            {k: v.get("sha256") for k, v in pre_sandbox_codex.items()}
            == {k: v.get("sha256") for k, v in post_rollback_codex.items()}
        )

        # Verify legacy deja v0.25.5 search via read-only CoW wrapper still recalls normally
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
        legacy_recall_ok = False
        if ro_res.returncode == 0:
            try:
                json.loads(ro_res.stdout)
                legacy_recall_ok = True
            except json.JSONDecodeError:
                legacy_recall_ok = False

        post_clone = snapshot_paths([clone_cfg, clone_data, clone_idx])
        cow_clone_unchanged = pre_clone == post_clone

        # Check SQLite hard_heap_limit64 via self-check
        sc_res = subprocess.run(
            [str(rsvu_bin), "self-check", "--db", str(rsvu_db)],
            check=True,
            capture_output=True,
            text=True,
        )
        sc_json = json.loads(sc_res.stdout)

        conn = sqlite3.connect(f"file:{rsvu_db}?mode=ro", uri=True)
        db_sessions = conn.execute("SELECT COUNT(*) FROM sessions").fetchone()[0]
        db_decisions = conn.execute("SELECT COUNT(*) FROM decisions").fetchone()[0]
        conn.close()

    post_live_codex = snapshot_paths([live_codex_cfg, live_codex_hooks])
    post_live_legacy = snapshot_paths([live_cfg, live_data, live_idx])

    gates = {
        "live_codex_configs_unchanged": pre_live_codex == post_live_codex,
        "live_legacy_store_unchanged": pre_live_legacy == post_live_legacy,
        "cow_clone_unchanged": cow_clone_unchanged,
        "isolation_passed": iso_ok,
        "privacy_migration_locked": mig_json.get("policy_migrated") is True,
        "ingest_codex_dir_under_200_mib": ingest_peak_mib < 200.0 and ingest_real_json.get("files_selected", 0) > 0,
        "sqlite_hard_heap_limit_enforced": sc_json.get("storage", {}).get("heap", {}).get("hard_limit_bytes", 0) > 0,
        "backup_manifest_created": bak_json.get("files_backed_up") == 2,
        "cutover_apply_single_hook_rsvu": (
            app_json.get("audit", {}).get("rsvu_active") is True
            and chk_json.get("dual_active") is False
            and chk_json.get("legacy_active") is False
        ),
        "codex_toml_valid_and_non_deja_preserved": non_deja_mcp_preserved,
        "dual_hook_fail_closed_blocked": dual_blocked,
        "live_hook_codex_all_20_hits": hook_hits == 20,
        "warm_cache_reloads_delta_zero": max_reloads_delta == 0,
        "live_mcp_stdio_recall_ok": mcp_ok,
        "mcp_stdio_footprint_under_2_mib": 0.0 < mcp_footprint_mib <= 2.0,
        "rollback_byte_exact_and_legacy_only": (
            rollback_byte_exact
            and rb_json.get("all_sha256_matched") is True
            and chk_rb_json.get("rsvu_active") is False
        ),
        "legacy_v0255_recall_ok": legacy_recall_ok,
    }
    all_gates_passed = all(gates.values())

    sorted_walls = sorted(hook_walls)
    summary = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "real_ingest_sample": {
            "files_discovered": ingest_real_json.get("files_discovered", 0),
            "files_selected": ingest_real_json.get("files_selected", 0),
            "files_ingested": ingest_real_json.get("files_ingested", 0),
            "files_excluded": ingest_real_json.get("files_excluded", 0),
            "files_skipped_unresolvable_scope": ingest_real_json.get("files_skipped_unresolvable_scope", 0),
            "messages_upserted": ingest_real_json.get("messages_upserted", 0),
            "actions_upserted": ingest_real_json.get("actions_upserted", 0),
            "wall_ms": ingest_wall_ms,
            "peak_footprint_mib": ingest_peak_mib,
            "sqlite_hard_heap_limit_bytes": sc_json.get("storage", {}).get("heap", {}).get("hard_limit_bytes", 0),
            "db_sessions_total": db_sessions,
            "db_decisions_total": db_decisions,
        },
        "canary_telemetry": {
            "hook_codex_runs": len(hook_walls),
            "hook_codex_hits": hook_hits,
            "hook_codex_wall_ms_p50": pct(sorted_walls, 50.0),
            "hook_codex_wall_ms_p95": pct(sorted_walls, 95.0),
            "hook_codex_peak_mib_max": round(max(hook_peaks), 3) if hook_peaks else 0.0,
            "max_experience_rows_scanned": max_rows_scanned,
            "max_cache_reloads_by_project": max_reloads,
            "warm_cache_reloads_delta": max_reloads_delta,
            "daemon_phys_footprint_mib": daemon_footprint_mib,
            "mcp_stdio_phys_footprint_mib": mcp_footprint_mib,
        },
        "gates": gates,
        "all_gates_passed": all_gates_passed,
    }

    out_dir = root / "baselines" / "stage4"
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "drs209_canary_rollback_summary.json").write_text(json.dumps(summary, indent=2) + "\n")

    md_lines = [
        "# DRS-209 Stage 4.2 Canary Cutover & Verified Rollback Rehearsal Report",
        "",
        f"- Generated: `{summary['generated_at']}`",
        f"- All gates passed: `{all_gates_passed}`",
        "",
        "## 1. Real Codex Session Segmented Build & Sandbox Canary Telemetry",
        "",
        "| Metric | Observed Value | Budget / Contract |",
        "| --- | ---: | --- |",
        f"| Real `~/.codex/sessions` discovered | {summary['real_ingest_sample']['files_discovered']} | Read-only source |",
        f"| Selected segmented build batch | {summary['real_ingest_sample']['files_selected']} files | `segment_turns=32` |",
        f"| Skipped unresolvable scopes (deleted workdirs) | {summary['real_ingest_sample']['files_skipped_unresolvable_scope']} | Fail-closed scope guard |",
        f"| Ingest peak memory footprint | {summary['real_ingest_sample']['peak_footprint_mib']} MiB | `< 200 MiB` |",
        f"| SQLite `hard_heap_limit64` | {summary['real_ingest_sample']['sqlite_hard_heap_limit_bytes']} B | Verified via `self-check` |",
        f"| `hook-codex` latency p50 / p95 (N=20) | {summary['canary_telemetry']['hook_codex_wall_ms_p50']} / {summary['canary_telemetry']['hook_codex_wall_ms_p95']} ms | Warm IPC query |",
        f"| `hook-codex` decision hit count | {summary['canary_telemetry']['hook_codex_hits']} / 20 | `100%` |",
        f"| `daemon` physical footprint | {summary['canary_telemetry']['daemon_phys_footprint_mib']} MiB | Resident daemon |",
        f"| `mcp-stdio` physical footprint | {summary['canary_telemetry']['mcp_stdio_phys_footprint_mib']} MiB | `1.5–2 MiB` budget |",
        f"| Max `cache_reloads_by_project` (total / warm delta) | {summary['canary_telemetry']['max_cache_reloads_by_project']} / {summary['canary_telemetry']['warm_cache_reloads_delta']} | `0` cache reloads on warm path |",
        "",
        "## 2. Acceptance Gates",
        "",
        "| Gate | Result |",
        "| --- | --- |",
    ]
    for k, v in gates.items():
        md_lines.append(f"| `{k}` | `{'PASS' if v else 'FAIL'}` |")
    md_lines.extend([
        "",
        "## 3. Manual Production Cutover & Rollback Runbook (Human Gate Approved Only)",
        "",
        "```bash",
        "# 1. Initialize isolated rsvu storage & migrate legacy privacy rules",
        "rsvu check-isolation --db ~/.local/share/rsvu/rsvu.db --runtime-dir ~/.local/state/rsvu",
        "rsvu migrate-legacy-policy --db ~/.local/share/rsvu/rsvu.db",
        "rsvu ingest-codex-dir --db ~/.local/share/rsvu/rsvu.db --dir ~/.codex/sessions --require-migrated-policy",
        "",
        "# 2. Backup Codex config & verify single-hook canary switch",
        "rsvu cutover backup --client codex --client-dir ~/.codex --backup-dir ~/.local/state/rsvu/backups/codex",
        "rsvu cutover apply --client codex --client-dir ~/.codex --backup-dir ~/.local/state/rsvu/backups/codex --db ~/.local/share/rsvu/rsvu.db --runtime-dir ~/.local/state/rsvu --rsvu-bin $(command -v rsvu)",
        "rsvu cutover check-single-hook --client codex --client-dir ~/.codex --expect-mode rsvu",
        "",
        "# 3. Instant verified one-click rollback to deja v0.25.5",
        "rsvu cutover rollback --client codex --client-dir ~/.codex --backup-dir ~/.local/state/rsvu/backups/codex",
        "rsvu cutover check-single-hook --client codex --client-dir ~/.codex --expect-mode legacy",
        "```",
    ])
    (out_dir / "drs209_canary_rollback_report.md").write_text("\n".join(md_lines) + "\n")

    print(json.dumps(summary, indent=2))
    return 0 if all_gates_passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
