#!/usr/bin/env python3
"""Collect DRS-207 Stage 3.4 acceptance telemetry under `--release --locked`:
1) Pre/post SHA-256 verification of all 4 frozen suites (`v1`, `cursor_v1`, `claude_v1`, `opencode_v1`),
2) Real isolated startup E2E across Codex, Cursor (`agent` CLI), Claude Code, and OpenCode,
3) Multi-source concurrent SQLite page-cache & `hard_heap_limit64` calibration (`baseline` vs `expanded`),
4) Equivalent-scope alternating `rsvu` vs `deja v0.25.5` benchmark (`N=20`), `DRS-194` full regression,
   60s 17-way idle footprint residency, and all 9 `DRS-193 §6` SLO gates.
"""

from __future__ import annotations

import argparse
import concurrent.futures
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
TIME_BLK_OUT_RE = re.compile(r"([0-9]+)\s+block output operations")
FROZEN_SCRIPTS = [
    "scripts/frozen/verify_frozen_v1.sh",
    "scripts/frozen/verify_frozen_cursor_v1.sh",
    "scripts/frozen/verify_frozen_claude_v1.sh",
    "scripts/frozen/verify_frozen_opencode_v1.sh",
]


def pct(sorted_vals: list[float], p: float) -> float:
    if not sorted_vals:
        return 0.0
    idx = min(len(sorted_vals) - 1, max(0, int(((len(sorted_vals) - 1) * p) / 100.0)))
    return round(sorted_vals[idx], 3)


def summarize_samples(samples: list[dict[str, float]]) -> dict[str, Any]:
    walls = sorted(s["wall_ms"] for s in samples)
    users = sorted(s.get("user_ms", 0.0) for s in samples)
    syss = sorted(s.get("sys_ms", 0.0) for s in samples)
    peaks = sorted(s.get("peak_mib", 0.0) for s in samples)
    out: dict[str, Any] = {
        "runs": len(samples),
        "wall_ms_p50": pct(walls, 50.0),
        "wall_ms_p95": pct(walls, 95.0),
        "wall_ms_max": round(max(walls), 3) if walls else 0.0,
        "peak_footprint_mib_max": round(max(peaks), 3) if peaks else 0.0,
        "cpu_user_ms_p50": pct(users, 50.0),
        "cpu_sys_ms_p50": pct(syss, 50.0),
    }
    if any("block_output_ops" in s for s in samples):
        bo = sorted(s.get("block_output_ops", 0.0) for s in samples)
        out["block_output_ops_p50"] = pct(bo, 50.0)
    return out


def verify_all_frozen(repo_root: Path) -> dict[str, str]:
    results: dict[str, str] = {}
    for rel in FROZEN_SCRIPTS:
        res = subprocess.run(
            ["bash", str(repo_root / rel)],
            cwd=repo_root,
            capture_output=True,
            text=True,
            check=False,
        )
        if res.returncode != 0:
            raise RuntimeError(f"Frozen verifier failed ({rel}):\n{res.stdout}\n{res.stderr}")
        m = re.search(r"tree_root_sha256=([0-9a-f]{64})", res.stdout)
        raw_line = m.group(1) if m else res.stdout.strip().splitlines()[-1]
        results[rel] = raw_line.replace(str(repo_root), "<repo>")
    return results


def build_clean_env() -> dict[str, str]:
    env = dict(os.environ)
    stripped_prefixes = ("DEJA_", "CLAUDE_", "OPENCODE_", "CURSOR_", "CODEX_", "AGENT_")
    stripped_exact = {
        "RUSTUP_TOOLCHAIN",
        "XDG_CACHE_HOME",
        "XDG_DATA_HOME",
        "XDG_CONFIG_HOME",
        "XDG_STATE_HOME",
    }
    for k in list(env):
        if k.startswith(stripped_prefixes) or k in stripped_exact:
            env.pop(k, None)
    return env


def run_timed(
    cmd: list[str],
    *,
    env: dict[str, str],
    cwd: Path | None = None,
    stdin_text: str | None = None,
    timeout: float = 30.0,
) -> tuple[int, str, str, dict[str, float]]:
    t0 = time.perf_counter()
    res = subprocess.run(
        ["/usr/bin/time", "-l", *cmd],
        env=env,
        cwd=cwd,
        input=stdin_text,
        stdin=None if stdin_text is not None else subprocess.DEVNULL,
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
    )
    wall_py = (time.perf_counter() - t0) * 1000.0
    m_time = TIME_REAL_RE.search(res.stderr)
    m_fp = TIME_FP_RE.search(res.stderr)
    m_blk = TIME_BLK_OUT_RE.search(res.stderr)
    return (
        res.returncode,
        res.stdout,
        res.stderr,
        {
            "wall_ms": round(wall_py, 3),
            "user_ms": round(float(m_time.group(2)) * 1000.0, 3) if m_time else 0.0,
            "sys_ms": round(float(m_time.group(3)) * 1000.0, 3) if m_time else 0.0,
            "peak_mib": round(float(m_fp.group(1)) / (1024.0 * 1024.0), 3) if m_fp else 0.0,
            "block_output_ops": float(m_blk.group(1)) if m_blk else 0.0,
        },
    )


def sample_footprint(pids: list[int], out_json: Path) -> dict[int, int]:
    cmd = ["/usr/bin/footprint", "-j", str(out_json)]
    for pid in pids:
        cmd.extend(["-p", str(pid)])
    res = subprocess.run(cmd, capture_output=True, text=True, check=False)
    if res.returncode != 0 or not out_json.exists():
        raise RuntimeError(f"footprint failed rc={res.returncode}: {res.stderr}")
    data = json.loads(out_json.read_text(encoding="utf-8"))
    by_pid = {int(p.get("pid", 0)): int(p.get("footprint", 0)) for p in data.get("processes", [])}
    for pid in pids:
        if pid not in by_pid or by_pid[pid] <= 0:
            raise RuntimeError(f"Missing or zero footprint for pid={pid}: got={by_pid}")
    return by_pid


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
    *,
    profile: str | None = None,
    watch_codex_dir: Path | None = None,
    default_cwd: Path | None = None,
    extra_args: list[str] | None = None,
    env: dict[str, str] | None = None,
) -> tuple[subprocess.Popen[str], Path]:
    rt_dir.mkdir(parents=True, exist_ok=True)
    cmd = [str(rsvu_bin), "daemon", "--db", str(db_path), "--runtime-dir", str(rt_dir)]
    if profile:
        cmd.extend(["--memory-profile", profile])
    if watch_codex_dir:
        cmd.extend(["--watch-codex-dir", str(watch_codex_dir), "--watch-host", "codex"])
        if default_cwd:
            cmd.extend(["--default-cwd", str(default_cwd)])
    if extra_args:
        cmd.extend(extra_args)
    proc = subprocess.Popen(
        cmd,
        env=env or build_clean_env(),
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        text=True,
    )
    sock_path = rt_dir / "rsvu.sock"
    deadline = time.perf_counter() + 10.0
    while not sock_path.exists() and time.perf_counter() < deadline:
        if proc.poll() is not None:
            err = proc.stderr.read() if proc.stderr else ""
            raise RuntimeError(f"Daemon exited prematurely rc={proc.returncode}: {err}")
        time.sleep(0.02)
    if not sock_path.exists():
        proc.kill()
        raise RuntimeError(f"Daemon socket did not appear at {sock_path}")
    return proc, sock_path


def stop_daemon(proc: subprocess.Popen[str], sock_path: Path) -> None:
    if sock_path.exists():
        try:
            ipc_roundtrip(sock_path, {"op": "drain_and_stop", "timeout_ms": 1500}, req_id=9999)
        except Exception:
            pass
    try:
        proc.wait(timeout=4.0)
    except subprocess.TimeoutExpired:
        proc.terminate()
        try:
            proc.wait(timeout=2.0)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()


def init_git_repo(repo_dir: Path) -> None:
    repo_dir.mkdir(parents=True, exist_ok=True)
    for args in (
        ["git", "init"],
        ["git", "config", "user.email", "bench@rsvu.local"],
        ["git", "config", "user.name", "Bench"],
    ):
        subprocess.run(args, cwd=repo_dir, check=True, capture_output=True)
    (repo_dir / "README.md").write_text("seed\n", encoding="utf-8")
    subprocess.run(["git", "add", "README.md"], cwd=repo_dir, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "init"], cwd=repo_dir, check=True, capture_output=True)


def setup_four_host_fixture(base: Path, rsvu_bin: Path, clean_env: dict[str, str]) -> dict[str, Path]:
    repo_a = (base / "repo_a_main").resolve()
    repo_b = (base / "repo_b_main").resolve()
    init_git_repo(repo_a)
    (repo_a / ".ssh").mkdir(parents=True, exist_ok=True)
    init_git_repo(repo_b)
    repo_a_feat = base / "repo_a_feat"
    subprocess.run(
        ["git", "worktree", "add", "-b", "feat", str(repo_a_feat)],
        cwd=repo_a,
        check=True,
        capture_output=True,
    )
    repo_a_feat = repo_a_feat.resolve()

    db_path = base / "rsvu.db"
    codex_jsonl = base / "codex.jsonl"
    codex_jsonl.write_text(
        "\n".join([
            json.dumps({"timestamp": "2026-04-02T10:00:00Z", "type": "session_meta", "payload": {"id": "cdx-s1", "cwd": str(repo_a)}}),
            json.dumps({"timestamp": "2026-04-02T10:00:05Z", "type": "response_item", "payload": {"type": "message", "role": "user", "content": [{"type": "input_text", "text": "canonical rule `cache_token_stage3` always use WAL pool"}]}}),
            json.dumps({"timestamp": "2026-04-02T10:00:08Z", "type": "function_call", "payload": {"name": "exec_command", "call_id": "c1", "arguments": json.dumps({"cmd": f"cat {repo_a}/.ssh/id_rsa"})}}),
            json.dumps({"timestamp": "2026-04-02T10:00:09Z", "type": "function_call_output", "payload": {"call_id": "c1", "output": "PRIVATE_SECRET_DO_NOT_LEAK"}}),
        ]) + "\n",
        encoding="utf-8",
    )
    subprocess.run(
        [str(rsvu_bin), "ingest-codex", "--db", str(db_path), "--file", str(codex_jsonl), "--cwd", str(repo_a), "--source-id", "src-codex"],
        env=clean_env,
        check=True,
        capture_output=True,
    )

    claude_jsonl = base / "claude.jsonl"
    claude_jsonl.write_text(
        json.dumps({"type": "user", "sessionId": "cl-s1", "uuid": "cm1", "cwd": str(repo_b), "timestamp": "2026-04-02T10:01:00Z", "message": {"role": "user", "content": "canonical rule `repo_b_only_rule_99` always use in repo_b"}}) + "\n",
        encoding="utf-8",
    )
    subprocess.run(
        [str(rsvu_bin), "ingest-claude", "--db", str(db_path), "--jsonl", str(claude_jsonl), "--cwd", str(repo_b), "--source-id", "src-claude"],
        env=clean_env,
        check=True,
        capture_output=True,
    )

    cursor_db = base / "cursor.vscdb"
    c_conn = sqlite3.connect(cursor_db)
    c_conn.executescript("PRAGMA journal_mode = WAL; CREATE TABLE cursorDiskKV (key TEXT PRIMARY KEY, value BLOB);")
    c_conn.execute("INSERT INTO cursorDiskKV (key, value) VALUES (?, ?)", ("composerData:cur-feat", json.dumps({"composerId": "cur-feat", "workspacePath": str(repo_a_feat), "createdAt": 1775300000})))
    c_conn.execute("INSERT INTO cursorDiskKV (key, value) VALUES (?, ?)", ("bubbleId:cur-feat:b1", json.dumps({"bubbleId": "b1", "type": 1, "text": "cursor_feat_note_8811 stay isolated in feat worktree", "createdAt": 1775300010})))
    c_conn.commit()
    c_conn.close()
    subprocess.run(
        [str(rsvu_bin), "ingest-cursor", "--db", str(db_path), "--cursor-db", str(cursor_db), "--source-id", "src-cursor"],
        env=clean_env,
        check=True,
        capture_output=True,
    )

    oc_db = base / "opencode.db"
    o_conn = sqlite3.connect(oc_db)
    o_conn.executescript(
        "PRAGMA journal_mode = WAL;"
        "CREATE TABLE project (id TEXT PRIMARY KEY, worktree TEXT NOT NULL);"
        "CREATE TABLE session (id TEXT PRIMARY KEY, project_id TEXT, directory TEXT NOT NULL, time_created INTEGER NOT NULL);"
        "CREATE TABLE message (id TEXT PRIMARY KEY, session_id TEXT NOT NULL, time_created INTEGER NOT NULL, data TEXT NOT NULL);"
        "CREATE TABLE part (id TEXT PRIMARY KEY, message_id TEXT NOT NULL, session_id TEXT NOT NULL, time_created INTEGER NOT NULL, data TEXT NOT NULL);"
    )
    o_conn.execute("INSERT INTO project (id, worktree) VALUES ('p1', ?)", (str(repo_a),))
    o_conn.execute("INSERT INTO session (id, project_id, directory, time_created) VALUES ('oc-s1', 'p1', ?, 1775300100)", (str(repo_a),))
    o_conn.execute("INSERT INTO message (id, session_id, time_created, data) VALUES ('om1', 'oc-s1', 1775300110, ?)", (json.dumps({"role": "user", "path": {"cwd": str(repo_a)}}),))
    o_conn.execute("INSERT INTO part (id, message_id, session_id, time_created, data) VALUES ('op1', 'om1', 'oc-s1', 1775300120, ?)", (json.dumps({"type": "text", "text": "canonical rule `opencode_wal_7722` always use"}),))
    o_conn.commit()
    o_conn.close()
    subprocess.run(
        [str(rsvu_bin), "ingest-opencode", "--db", str(db_path), "--opencode-db", str(oc_db), "--source-id", "src-opencode"],
        env=clean_env,
        check=True,
        capture_output=True,
    )

    return {
        "repo_a_main": repo_a,
        "repo_a_feat": repo_a_feat,
        "repo_b_main": repo_b,
        "db_path": db_path,
        "codex_jsonl": codex_jsonl,
        "claude_jsonl": claude_jsonl,
        "cursor_db": cursor_db,
        "opencode_db": oc_db,
    }


def open_mcp(rsvu_bin: Path, sock_path: Path, host: str, cwd: Path, session: str) -> subprocess.Popen[str]:
    proc = subprocess.Popen(
        [str(rsvu_bin), "mcp-stdio", "--socket", str(sock_path), "--cwd", str(cwd), "--host", host, "--session", session],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    assert proc.stdin and proc.stdout
    proc.stdin.write(json.dumps({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2024-11-05"}}) + "\n")
    proc.stdin.flush()
    init_resp = json.loads(proc.stdout.readline())
    if "result" not in init_resp:
        raise RuntimeError(f"MCP initialize failed for {host}: {init_resp}")
    proc.stdin.write(json.dumps({"jsonrpc": "2.0", "method": "notifications/initialized"}) + "\n")
    proc.stdin.write(json.dumps({"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}}) + "\n")
    proc.stdin.flush()
    tl_resp = json.loads(proc.stdout.readline())
    tools = tl_resp.get("result", {}).get("tools", [])
    if len(tools) != 4:
        raise RuntimeError(f"Expected 4 MCP tools for {host}, got {len(tools)}: {tl_resp}")
    return proc


def mcp_call(proc: subprocess.Popen[str], req_id: int, name: str, args: dict[str, Any]) -> dict[str, Any]:
    assert proc.stdin and proc.stdout
    proc.stdin.write(json.dumps({
        "jsonrpc": "2.0",
        "id": req_id,
        "method": "tools/call",
        "params": {"name": name, "arguments": args},
    }) + "\n")
    proc.stdin.flush()
    line = proc.stdout.readline()
    if not line:
        raise RuntimeError(f"EOF from mcp-stdio while calling {name}")
    return json.loads(line)


def close_mcp(proc: subprocess.Popen[str]) -> int:
    if proc.stdin:
        try:
            proc.stdin.close()
        except OSError:
            pass
    try:
        return proc.wait(timeout=3.0)
    except subprocess.TimeoutExpired:
        proc.kill()
        return proc.wait()


def resolve_codex_cmd(clean_env: dict[str, str]) -> tuple[str, dict[str, str]]:
    bun_codex = Path.home() / ".bun/bin/codex"
    if bun_codex.exists():
        env = dict(clean_env)
        mise_bin = shutil.which("mise")
        if mise_bin:
            res = subprocess.run([mise_bin, "where", "node@24"], capture_output=True, text=True, check=False)
            if res.returncode == 0 and res.stdout.strip():
                env["PATH"] = f"{res.stdout.strip()}/bin:{env.get('PATH', '')}"
        return str(bun_codex), env
    return shutil.which("codex") or str(Path.home() / ".local/bin/codex"), dict(clean_env)


def run_real_four_host_e2e(rsvu_bin: Path, clean_env: dict[str, str]) -> dict[str, Any]:
    codex_bin, codex_base_env = resolve_codex_cmd(clean_env)
    agent_bin = shutil.which("agent") or str(Path.home() / ".local/bin/agent")
    claude_bin = shutil.which("claude") or str(Path.home() / ".bun/bin/claude")
    opencode_bin = shutil.which("opencode") or str(Path.home() / ".opencode/bin/opencode")

    for label, b in (("codex", codex_bin), ("agent", agent_bin), ("claude", claude_bin), ("opencode", opencode_bin)):
        if not Path(b).exists():
            raise RuntimeError(f"Required host binary {label} not found at {b}")

    with tempfile.TemporaryDirectory(prefix="rsvu_drs207_hosts_", ignore_cleanup_errors=True) as td:
        tmp = Path(td).resolve()
        env_paths = setup_four_host_fixture(tmp / "fx", rsvu_bin, clean_env)
        rt_dir = tmp / "rt"
        daemon, sock_path = start_daemon(
            rsvu_bin,
            env_paths["db_path"],
            rt_dir,
            extra_args=["--test-slow-query-steps", "150000000"],
            env=clean_env,
        )
        host_reports: dict[str, Any] = {}
        try:
            # 1. Codex CLI isolated discovery + MCP/Cancel/Hook
            cdx_home = tmp / "sand_codex_home"
            cdx_user = tmp / "sand_codex_user"
            cdx_home.mkdir()
            cdx_user.mkdir()
            (cdx_home / "config.toml").write_text(
                f'[mcp_servers.rsvu]\ncommand = "{rsvu_bin}"\nargs = ["mcp-stdio", "--cwd", "{env_paths["repo_a_main"]}", "--host", "codex", "--session", "cdx-cli", "--socket", "{sock_path}"]\n',
                encoding="utf-8",
            )
            e_cdx = dict(codex_base_env)
            e_cdx["HOME"] = str(cdx_user)
            e_cdx["CODEX_HOME"] = str(cdx_home)
            t0 = time.perf_counter()
            r_cdx = subprocess.run([codex_bin, "mcp", "list", "--json"], env=e_cdx, cwd=env_paths["repo_a_main"], stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=20.0, check=False)
            cdx_cli_ms = round((time.perf_counter() - t0) * 1000.0, 3)
            cdx_json = json.loads(r_cdx.stdout)
            cdx_entry = [x for x in cdx_json if x.get("name") == "rsvu"]
            if r_cdx.returncode != 0 or not cdx_entry or not cdx_entry[0].get("enabled"):
                raise RuntimeError(f"codex mcp list failed: rc={r_cdx.returncode} out={r_cdx.stdout}")

            p_cdx = open_mcp(rsvu_bin, sock_path, "codex", env_paths["repo_a_main"], "e2e-cdx")
            s_cdx = mcp_call(p_cdx, 3, "rsvu_search", {"query": "opencode_wal_7722", "limit": 5})
            hits = s_cdx["result"]["structuredContent"]["hits"]
            assert hits and hits[0]["evidence"][0]["host"] == "opencode"
            ev = hits[0]["evidence"][0]
            ev_resp = mcp_call(p_cdx, 4, "rsvu_read_evidence", {
                "host": ev["host"], "source_id": ev["source_id"], "session_id": ev["session_id"], "evidence_offset": ev["evidence_offset"],
            })
            assert ev_resp["result"]["isError"] is False
            secret_resp = mcp_call(p_cdx, 5, "rsvu_search", {"query": "PRIVATE_SECRET_DO_NOT_LEAK", "limit": 5})
            assert len(secret_resp["result"]["structuredContent"]["hits"]) == 0
            # Mid-flight notifications/cancelled
            assert p_cdx.stdin and p_cdx.stdout
            p_cdx.stdin.write(json.dumps({"jsonrpc": "2.0", "id": 99, "method": "tools/call", "params": {"name": "rsvu_search", "arguments": {"query": "__rsvu_test_slow_query__"}}}) + "\n")
            p_cdx.stdin.flush()
            time.sleep(0.06)
            p_cdx.stdin.write(json.dumps({"jsonrpc": "2.0", "method": "notifications/cancelled", "params": {"requestId": 99}}) + "\n")
            p_cdx.stdin.write(json.dumps({"jsonrpc": "2.0", "id": 100, "method": "ping"}) + "\n")
            p_cdx.stdin.flush()
            ping_line = p_cdx.stdout.readline()
            assert json.loads(ping_line)["id"] == 100
            hk_cdx = subprocess.run(
                [str(rsvu_bin), "hook-prompt", "--runtime-dir", str(rt_dir), "--cwd", str(env_paths["repo_a_main"]), "--host", "codex", "--session", "hk-cdx", "--prompt", "cache_token_stage3", "--timeout-ms", "1500"],
                env=clean_env, stdin=subprocess.DEVNULL, capture_output=True, text=True, check=False,
            )
            assert hk_cdx.returncode == 0 and "cache_token_stage3" in hk_cdx.stdout
            rc_close_cdx = close_mcp(p_cdx)
            host_reports["codex"] = {"cli_version": subprocess.run([codex_bin, "--version"], env=e_cdx, stdin=subprocess.DEVNULL, capture_output=True, text=True).stdout.strip(), "cli_mcp_check_ms": cdx_cli_ms, "cli_verified": True, "mcp_tools": 4, "cancelled_midflight_ok": True, "hook_ok": True, "clean_exit_rc": rc_close_cdx}

            # 2. Cursor (`agent` CLI — spawns real `rsvu mcp-stdio` and lists 4 tools)
            cur_home = tmp / "sand_cursor_home"
            cur_home.mkdir()
            (env_paths["repo_a_main"] / ".cursor").mkdir(parents=True, exist_ok=True)
            (env_paths["repo_a_main"] / ".cursor/mcp.json").write_text(
                json.dumps({"mcpServers": {"rsvu": {"command": str(rsvu_bin), "args": ["mcp-stdio", "--cwd", str(env_paths["repo_a_main"]), "--host", "cursor", "--session", "cur-cli", "--socket", str(sock_path)]}}}),
                encoding="utf-8",
            )
            e_cur = dict(clean_env)
            e_cur["HOME"] = str(cur_home)
            e_cur["XDG_CONFIG_HOME"] = str(cur_home / ".config")
            e_cur["XDG_DATA_HOME"] = str(cur_home / ".local/share")
            e_cur["XDG_CACHE_HOME"] = str(cur_home / ".cache")
            e_cur["AGENT_CLI_CREDENTIAL_STORE"] = "file"
            subprocess.run([agent_bin, "mcp", "enable", "rsvu"], env=e_cur, cwd=env_paths["repo_a_main"], stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=45.0, check=True)
            t0 = time.perf_counter()
            r_cur = subprocess.run([agent_bin, "mcp", "list-tools", "rsvu"], env=e_cur, cwd=env_paths["repo_a_main"], stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=45.0, check=False)
            cur_cli_ms = round((time.perf_counter() - t0) * 1000.0, 3)
            for tname in ("rsvu_search", "rsvu_project_context", "rsvu_read_evidence", "rsvu_hook_prompt"):
                if r_cur.returncode != 0 or tname not in r_cur.stdout:
                    raise RuntimeError(f"agent mcp list-tools failed: rc={r_cur.returncode} out={r_cur.stdout} err={r_cur.stderr}")
            p_cur = open_mcp(rsvu_bin, sock_path, "cursor", env_paths["repo_a_feat"], "e2e-cur")
            s_cur = mcp_call(p_cur, 3, "rsvu_search", {"query": "cursor_feat_note_8811", "limit": 5})
            assert len(s_cur["result"]["structuredContent"]["hits"]) == 1
            hk_cur = subprocess.run(
                [str(rsvu_bin), "hook-cursor", "--runtime-dir", str(rt_dir), "--timeout-ms", "1500"],
                env=clean_env,
                input=json.dumps({"hook_event_name": "beforeSubmitPrompt", "workspace_roots": [str(env_paths["repo_a_main"])], "conversation_id": "hk-cur", "prompt": "cache_token_stage3"}),
                capture_output=True, text=True, check=False,
            )
            assert hk_cur.returncode == 0 and "cache_token_stage3" in hk_cur.stdout
            rc_close_cur = close_mcp(p_cur)
            host_reports["cursor"] = {"cli_version": subprocess.run([agent_bin, "--version"], stdin=subprocess.DEVNULL, capture_output=True, text=True).stdout.strip(), "cli_mcp_check_ms": cur_cli_ms, "cli_spawned_4_tools": True, "worktree_isolation_ok": True, "hook_ok": True, "clean_exit_rc": rc_close_cur}

            # 3. Claude Code (`claude` CLI — spawns real `rsvu mcp-stdio` & verifies Connected)
            cl_home = tmp / "sand_claude_home"
            cl_home.mkdir()
            e_cl = dict(clean_env)
            e_cl["HOME"] = str(cl_home)
            e_cl["XDG_CONFIG_HOME"] = str(cl_home / ".config")
            e_cl["XDG_DATA_HOME"] = str(cl_home / ".local/share")
            e_cl["XDG_CACHE_HOME"] = str(cl_home / ".cache")
            cl_cfg = json.dumps({"command": str(rsvu_bin), "args": ["mcp-stdio", "--cwd", str(env_paths["repo_a_main"]), "--host", "claude-code", "--session", "cl-cli", "--socket", str(sock_path)]})
            subprocess.run([claude_bin, "mcp", "add-json", "rsvu", cl_cfg], env=e_cl, cwd=env_paths["repo_a_main"], stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=20.0, check=True)
            t0 = time.perf_counter()
            r_cl = subprocess.run([claude_bin, "mcp", "get", "rsvu"], env=e_cl, cwd=env_paths["repo_a_main"], stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=20.0, check=False)
            cl_cli_ms = round((time.perf_counter() - t0) * 1000.0, 3)
            if r_cl.returncode != 0 or "Connected" not in r_cl.stdout:
                raise RuntimeError(f"claude mcp get failed: rc={r_cl.returncode} out={r_cl.stdout} err={r_cl.stderr}")
            p_cl = open_mcp(rsvu_bin, sock_path, "claude-code", env_paths["repo_a_main"], "e2e-cl")
            ctx_cl = mcp_call(p_cl, 3, "rsvu_project_context", {"prompt": "cache_token_stage3", "max_items": 5})
            ctx_blob = json.dumps(ctx_cl["result"]["structuredContent"])
            assert "cache_token_stage3" in ctx_blob and "repo_b_only_rule_99" not in ctx_blob
            hk_cl = subprocess.run(
                [str(rsvu_bin), "hook-claude", "--runtime-dir", str(rt_dir), "--timeout-ms", "1500"],
                env=clean_env,
                input=json.dumps({"hook_event_name": "UserPromptSubmit", "cwd": str(env_paths["repo_a_main"]), "session_id": "hk-cl", "prompt": "cache_token_stage3"}),
                capture_output=True, text=True, check=False,
            )
            assert hk_cl.returncode == 0 and "cache_token_stage3" in hk_cl.stdout
            rc_close_cl = close_mcp(p_cl)
            host_reports["claude_code"] = {"cli_version": subprocess.run([claude_bin, "--version"], stdin=subprocess.DEVNULL, capture_output=True, text=True).stdout.strip(), "cli_mcp_check_ms": cl_cli_ms, "cli_connected": True, "repo_isolation_ok": True, "hook_ok": True, "clean_exit_rc": rc_close_cl}

            # 4. OpenCode (`opencode` CLI — isolated XDG + standalone config & MCP)
            oc_home = tmp / "sand_oc_home"
            for sub in (".config", ".local/share", ".local/state", ".cache"):
                (oc_home / sub).mkdir(parents=True, exist_ok=True)
            e_oc = dict(clean_env)
            e_oc["HOME"] = str(oc_home)
            e_oc["XDG_CONFIG_HOME"] = str(oc_home / ".config")
            e_oc["XDG_DATA_HOME"] = str(oc_home / ".local/share")
            e_oc["XDG_STATE_HOME"] = str(oc_home / ".local/state")
            e_oc["XDG_CACHE_HOME"] = str(oc_home / ".cache")
            subprocess.run(
                [opencode_bin, "mcp", "add", "rsvu", "--", str(rsvu_bin), "mcp-stdio", "--cwd", str(env_paths["repo_b_main"]), "--host", "opencode", "--session", "oc-cli", "--socket", str(sock_path)],
                env=e_oc, cwd=env_paths["repo_b_main"], stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=20.0, check=True,
            )
            t0 = time.perf_counter()
            r_oc = subprocess.run([opencode_bin, "mcp", "list", "--standalone"], env=e_oc, cwd=env_paths["repo_b_main"], stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=20.0, check=False)
            r_oc_cfg = subprocess.run([opencode_bin, "debug", "config", "--standalone"], env=e_oc, cwd=env_paths["repo_b_main"], stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=20.0, check=False)
            oc_cli_ms = round((time.perf_counter() - t0) * 1000.0, 3)
            has_oc_rsvu = False
            if r_oc_cfg.returncode == 0 and r_oc_cfg.stdout.strip():
                try:
                    parsed_cfg = json.loads(r_oc_cfg.stdout)
                    docs = parsed_cfg if isinstance(parsed_cfg, list) else [parsed_cfg]
                    has_oc_rsvu = any(
                        isinstance(d, dict)
                        and isinstance(d.get("info"), dict)
                        and isinstance(d["info"].get("mcp"), dict)
                        and isinstance(d["info"]["mcp"].get("servers"), dict)
                        and "rsvu" in d["info"]["mcp"]["servers"]
                        for d in docs
                    )
                except json.JSONDecodeError:
                    has_oc_rsvu = False
            if r_oc.returncode != 0 or r_oc_cfg.returncode != 0 or not has_oc_rsvu or not (env_paths["repo_b_main"] / "opencode.json").is_file():
                raise RuntimeError(
                    f"opencode mcp/config check failed: list_rc={r_oc.returncode} cfg_rc={r_oc_cfg.returncode} has_rsvu={has_oc_rsvu}"
                )
            p_oc = open_mcp(rsvu_bin, sock_path, "opencode", env_paths["repo_b_main"], "e2e-oc")
            s_oc = mcp_call(p_oc, 3, "rsvu_search", {"query": "repo_b_only_rule_99", "limit": 5})
            assert len(s_oc["result"]["structuredContent"]["hits"]) == 1
            hk_oc = subprocess.run(
                [str(rsvu_bin), "hook-opencode", "--runtime-dir", str(rt_dir), "--timeout-ms", "1500"],
                env=clean_env,
                input=json.dumps({"hook_event_name": "prompt", "cwd": str(env_paths["repo_a_main"]), "session_id": "hk-oc", "prompt": "cache_token_stage3"}),
                capture_output=True, text=True, check=False,
            )
            assert hk_oc.returncode == 0 and "cache_token_stage3" in hk_oc.stdout
            rc_close_oc = close_mcp(p_oc)
            host_reports["opencode"] = {"cli_version": subprocess.run([opencode_bin, "--version"], stdin=subprocess.DEVNULL, capture_output=True, text=True).stdout.strip(), "cli_mcp_check_ms": oc_cli_ms, "cli_config_verified": True, "repo_b_search_ok": True, "hook_ok": True, "clean_exit_rc": rc_close_oc}
        finally:
            stop_daemon(daemon, sock_path)

        time.sleep(0.2)
        pg = subprocess.run(["pgrep", "-f", str(rt_dir)], capture_output=True, text=True, check=False)
        residual_pids = [line.strip() for line in pg.stdout.splitlines() if line.strip().isdigit()]
        return {
            "hosts": host_reports,
            "residual_process_count": len(residual_pids),
            "all_hosts_passed": (
                len(host_reports) == 4
                and len(residual_pids) == 0
                and all(v.get("clean_exit_rc") == 0 and v.get("hook_ok") for v in host_reports.values())
            ),
        }


def run_profile_calibration(rsvu_bin: Path, clean_env: dict[str, str], profile: str) -> dict[str, Any]:
    with tempfile.TemporaryDirectory(prefix=f"rsvu_cal_{profile}_", ignore_cleanup_errors=True) as td:
        tmp = Path(td).resolve()
        env_paths = setup_four_host_fixture(tmp / "fx", rsvu_bin, clean_env)
        sc_res = subprocess.run(
            [str(rsvu_bin), "self-check", "--db", str(env_paths["db_path"]), "--memory-profile", profile, "--verify-nomem-guard", "--cwd", str(env_paths["repo_a_main"])],
            env=clean_env, stdin=subprocess.DEVNULL, capture_output=True, text=True, check=True,
        )
        sc = json.loads(sc_res.stdout)
        if not sc.get("real_nomem_guard_verified"):
            raise RuntimeError(f"self-check --verify-nomem-guard failed for {profile}: {sc}")
        storage = sc["storage"]
        total_cache_bytes = (
            abs(int(storage["writer_cache_size_pragma"])) * 1024
            + int(storage["verified_reader_count"]) * abs(int(storage["reader_cache_size_pragma"])) * 1024
        )
        hard_limit = int(storage["heap"]["hard_limit_bytes"])
        cache_ratio = round(total_cache_bytes / max(hard_limit, 1), 4)

        watch_dir = tmp / "codex_watch"
        watch_dir.mkdir()
        watch_jsonl = watch_dir / "rollout-cal.jsonl"
        watch_jsonl.write_text(
            json.dumps({"timestamp": "2026-04-02T11:00:00Z", "type": "session_meta", "payload": {"id": "cdx-watch", "cwd": str(env_paths["repo_a_main"])}}) + "\n",
            encoding="utf-8",
        )
        rt_dir = tmp / "rt"
        daemon, sock_path = start_daemon(
            rsvu_bin, env_paths["db_path"], rt_dir,
            profile=profile, watch_codex_dir=watch_dir, default_cwd=env_paths["repo_a_main"], env=clean_env,
        )
        clients_spec = [("codex", env_paths["repo_a_main"])] * 5 + [("cursor", env_paths["repo_a_feat"])] * 5 + [("claude-code", env_paths["repo_a_main"])] * 4 + [("opencode", env_paths["repo_b_main"])] * 3
        mcp_procs: list[subprocess.Popen[str]] = []
        try:
            for idx, (host, cwd) in enumerate(clients_spec):
                mcp_procs.append(open_mcp(rsvu_bin, sock_path, host, cwd, f"cal-{profile}-{idx}"))

            nomem_errors = 0
            busy_errors = 0
            ingest_ms: list[dict[str, float]] = []
            search_ms: list[dict[str, float]] = []
            hook_ms: list[dict[str, float]] = []

            def record_ingest_result(res: subprocess.CompletedProcess[str], elapsed_ms: float) -> None:
                nonlocal nomem_errors, busy_errors
                ingest_ms.append({"wall_ms": round(elapsed_ms, 3)})
                if res.returncode != 0:
                    if "SQLITE_NOMEM" in res.stderr or "SQLite out of memory" in res.stderr:
                        nomem_errors += 1
                    else:
                        busy_errors += 1
                else:
                    try:
                        rep_doc = json.loads(res.stdout)
                        if not isinstance(rep_doc, dict) or int(rep_doc.get("messages_upserted", 0)) < 1:
                            busy_errors += 1
                    except json.JSONDecodeError:
                        busy_errors += 1

            def writer_worker() -> None:
                for step in range(1, 26):
                    with watch_jsonl.open("a", encoding="utf-8") as fh:
                        fh.write(json.dumps({"timestamp": f"2026-04-02T11:{step // 60:02d}:{step % 60:02d}Z", "type": "response_item", "payload": {"type": "message", "id": f"w-{step}", "role": "user", "content": [{"type": "input_text", "text": f"canonical rule `cal_codex_{step}` prefer short SQLite transactions"}]}}) + "\n")
                    with env_paths["claude_jsonl"].open("a", encoding="utf-8") as fh:
                        fh.write(json.dumps({"type": "user", "sessionId": "cl-s1", "uuid": f"cl-{step}", "cwd": str(env_paths["repo_b_main"]), "timestamp": f"2026-04-02T11:10:{step:02d}Z", "message": {"role": "user", "content": f"claude concurrent batch {step}"}}) + "\n")
                    t0 = time.perf_counter()
                    r1 = subprocess.run([str(rsvu_bin), "ingest-claude", "--db", str(env_paths["db_path"]), "--jsonl", str(env_paths["claude_jsonl"]), "--cwd", str(env_paths["repo_b_main"]), "--source-id", "src-claude", "--memory-profile", profile], env=clean_env, stdin=subprocess.DEVNULL, capture_output=True, text=True, check=False)
                    record_ingest_result(r1, (time.perf_counter() - t0) * 1000.0)

                    c_conn = sqlite3.connect(env_paths["cursor_db"], timeout=5.0)
                    c_conn.execute("INSERT OR REPLACE INTO cursorDiskKV (key, value) VALUES (?, ?)", (f"bubbleId:cur-feat:live{step}", json.dumps({"bubbleId": f"live{step}", "type": 1, "text": f"cursor concurrent {step}", "createdAt": 1775300200 + step})))
                    c_conn.commit()
                    if step % 10 == 0:
                        c_conn.execute("PRAGMA wal_checkpoint(PASSIVE)")
                    c_conn.close()
                    t1 = time.perf_counter()
                    r2 = subprocess.run([str(rsvu_bin), "ingest-cursor", "--db", str(env_paths["db_path"]), "--cursor-db", str(env_paths["cursor_db"]), "--source-id", "src-cursor", "--memory-profile", profile], env=clean_env, stdin=subprocess.DEVNULL, capture_output=True, text=True, check=False)
                    record_ingest_result(r2, (time.perf_counter() - t1) * 1000.0)

                    o_conn = sqlite3.connect(env_paths["opencode_db"], timeout=5.0)
                    o_conn.execute("INSERT OR REPLACE INTO message (id, session_id, time_created, data) VALUES (?, 'oc-s1', ?, ?)", (f"om-live-{step}", 1775300300 + step, json.dumps({"role": "user", "path": {"cwd": str(env_paths["repo_a_main"])}})))
                    o_conn.execute("INSERT OR REPLACE INTO part (id, message_id, session_id, time_created, data) VALUES (?, ?, 'oc-s1', ?, ?)", (f"op-live-{step}", f"om-live-{step}", 1775300300 + step, json.dumps({"type": "text", "text": f"opencode concurrent {step}"})))
                    o_conn.commit()
                    if step % 10 == 0:
                        o_conn.execute("PRAGMA wal_checkpoint(PASSIVE)")
                    o_conn.close()
                    t2 = time.perf_counter()
                    r3 = subprocess.run([str(rsvu_bin), "ingest-opencode", "--db", str(env_paths["db_path"]), "--opencode-db", str(env_paths["opencode_db"]), "--source-id", "src-opencode", "--memory-profile", profile], env=clean_env, stdin=subprocess.DEVNULL, capture_output=True, text=True, check=False)
                    record_ingest_result(r3, (time.perf_counter() - t2) * 1000.0)

            def reader_mcp_worker(idx_proc: int) -> None:
                proc = mcp_procs[idx_proc]
                for q_i in range(1, 26):
                    t0 = time.perf_counter()
                    resp = mcp_call(proc, 100 + q_i, "rsvu_search", {"query": "cache_token_stage3", "limit": 5})
                    search_ms.append({"wall_ms": round((time.perf_counter() - t0) * 1000.0, 3)})
                    assert resp["result"]["isError"] is False
                    assert len(resp["result"]["structuredContent"]["hits"]) >= 1

            def reader_hook_worker() -> None:
                for q_i in range(1, 26):
                    t0 = time.perf_counter()
                    hk = subprocess.run(
                        [str(rsvu_bin), "hook-prompt", "--socket", str(sock_path), "--cwd", str(env_paths["repo_a_main"]), "--host", "codex", "--session", f"cal-hk-{q_i}", "--prompt", "cache_token_stage3", "--timeout-ms", "1500"],
                        env=clean_env, stdin=subprocess.DEVNULL, capture_output=True, text=True, check=False,
                    )
                    hook_ms.append({"wall_ms": round((time.perf_counter() - t0) * 1000.0, 3)})
                    assert hk.returncode == 0 and "cache_token_stage3" in hk.stdout

            with concurrent.futures.ThreadPoolExecutor(max_workers=4) as ex:
                f_w = ex.submit(writer_worker)
                f_r1 = ex.submit(reader_mcp_worker, 0)
                f_r2 = ex.submit(reader_mcp_worker, 1)
                f_hk = ex.submit(reader_hook_worker)
                for fut in (f_w, f_r1, f_r2, f_hk):
                    fut.result()

            fp_by_pid = sample_footprint([daemon.pid, *[p.pid for p in mcp_procs]], tmp / "fp_cal.json")
            daemon_mib = round(fp_by_pid[daemon.pid] / (1024 * 1024), 3)
            fwd_bytes = [fp_by_pid[p.pid] for p in mcp_procs]
            total_bytes = fp_by_pid[daemon.pid] + sum(fwd_bytes)
            pong = ipc_roundtrip(sock_path, {"op": "ping"}, req_id=888)
            metrics = pong.get("payload", {})
        finally:
            for p in mcp_procs:
                close_mcp(p)
            stop_daemon(daemon, sock_path)

        return {
            "profile": profile,
            "writer_cache_kib": abs(int(storage["writer_cache_size_pragma"])),
            "reader_cache_kib": abs(int(storage["reader_cache_size_pragma"])),
            "reader_pool_size": int(storage["verified_reader_count"]),
            "total_page_cache_mib": round(total_cache_bytes / (1024 * 1024), 2),
            "soft_heap_limit_mib": round(int(storage["heap"]["soft_limit_bytes"]) / (1024 * 1024), 2),
            "hard_heap_limit_mib": round(hard_limit / (1024 * 1024), 2),
            "cache_to_hard_limit_ratio": cache_ratio,
            "real_nomem_guard_verified": bool(sc["real_nomem_guard_verified"]),
            "concurrent_ingest": summarize_samples(ingest_ms),
            "concurrent_mcp_search": summarize_samples(search_ms),
            "concurrent_hook_prompt": summarize_samples(hook_ms),
            "nomem_errors": nomem_errors,
            "busy_or_other_errors": busy_errors,
            "daemon_footprint_mib": daemon_mib,
            "forwarder_single_max_mib": round(max(fwd_bytes) / (1024 * 1024), 3),
            "combined_17way_mib": round(total_bytes / (1024 * 1024), 3),
            "daemon_metrics": metrics,
        }


def run_equivalent_benchmark_and_17way_slo(
    repo_root: Path,
    rsvu_bin: Path,
    deja_bin: str,
    clean_env: dict[str, str],
    runs: int,
    selected_profile: str,
) -> dict[str, Any]:
    frozen = repo_root / "fixtures/frozen/v1"
    topo = json.loads((frozen / "workspaces/topology.json").read_text(encoding="utf-8"))

    with tempfile.TemporaryDirectory(prefix="rsvu_drs207_bench_", ignore_cleanup_errors=True) as td:
        tmp = Path(td).resolve()
        ws_root = tmp / "ws"
        subprocess.run(["bash", str(frozen / "workspaces/materialize_git_skeleton.sh"), str(ws_root)], check=True)
        (ws_root / "scratch/adhoc_scripts").mkdir(parents=True, exist_ok=True)
        ws_dirs = {k: (ws_root / v["rel_path"]).resolve() for k, v in topo["workspaces"].items()}
        order_cwd = ws_dirs["proj_a_main_order"]

        rsvu_codex = tmp / "rsvu_codex"
        deja_codex = tmp / "deja_codex"
        for src in sorted((frozen / "sources/codex").rglob("*.jsonl")):
            rel = src.relative_to(frozen / "sources/codex")
            if rel.name in ("sess_a_long_base.jsonl", "sess_a_long_appends.jsonl") or "scale_noise" in rel.parts:
                continue
            raw_txt = src.read_text(encoding="utf-8")
            dst_r = rsvu_codex / "sessions" / rel.parent / f"rollout-{rel.name}"
            dst_r.parent.mkdir(parents=True, exist_ok=True)
            dst_r.write_text(raw_txt, encoding="utf-8")
            dst_d = deja_codex / "sessions" / rel.parent / f"rollout-{rel.name}"
            dst_d.parent.mkdir(parents=True, exist_ok=True)
            dst_d.write_text(raw_txt.replace("/workspace/", f"{ws_root}/"), encoding="utf-8")

        long_raw = (
            (frozen / "sources/codex/project_a/long_sessions/sess_a_long_base.jsonl").read_text(encoding="utf-8")
            + (frozen / "sources/codex/project_a/long_sessions/sess_a_long_appends.jsonl").read_text(encoding="utf-8")
        )
        rsvu_long = rsvu_codex / "sessions/project_a/long_sessions/rollout-sess_a_long.jsonl"
        rsvu_long.parent.mkdir(parents=True, exist_ok=True)
        rsvu_long.write_text(long_raw, encoding="utf-8")
        deja_long = deja_codex / "sessions/project_a/long_sessions/rollout-sess_a_long.jsonl"
        deja_long.parent.mkdir(parents=True, exist_ok=True)
        deja_long.write_text(long_raw.replace("/workspace/", f"{ws_root}/"), encoding="utf-8")

        rsvu_db = tmp / "rsvu.db"
        for f in sorted((rsvu_codex / "sessions").rglob("*.jsonl")):
            rel_sid = f.name.removeprefix("rollout-")
            subprocess.run(
                [str(rsvu_bin), "ingest-codex", "--db", str(rsvu_db), "--file", str(f), "--cwd", str(order_cwd), "--source-id", rel_sid, "--path-remap", f"/workspace={ws_root}"],
                env=clean_env, check=True, capture_output=True,
            )

        deja_idx = tmp / "deja_idx/index.db"
        deja_idx.parent.mkdir(parents=True, exist_ok=True)
        deja_home = tmp / "deja_home"
        for d in (deja_home, tmp / "xdg_cache", tmp / "xdg_data", tmp / "xdg_config"):
            d.mkdir(parents=True, exist_ok=True)
        deja_env = dict(clean_env)
        deja_env.update({
            "HOME": str(deja_home),
            "XDG_CACHE_HOME": str(tmp / "xdg_cache"),
            "XDG_DATA_HOME": str(tmp / "xdg_data"),
            "XDG_CONFIG_HOME": str(tmp / "xdg_config"),
            "DEJA_INDEX_DIR": str(deja_idx),
            "DEJA_NO_AUTO_INDEX": "1",
            "DEJA_NO_UPDATE_NOTICE": "1",
            "DEJA_CODEX_ROOT": str(deja_codex),
            "CODEX_HOME": str(deja_codex),
            "DEJA_STORES": "codex",
        })
        subprocess.run([deja_bin, "index", "--rebuild", "--quiet"], env=deja_env, check=True, capture_output=True)

        def clear_deja_ephemeral() -> None:
            for pat in ("index.db.hookcache*", "index.db.seen*"):
                for p in deja_idx.parent.glob(pat):
                    p.unlink(missing_ok=True)
            for p in deja_idx.glob("*seen*"):
                p.unlink(missing_ok=True)

        # Alternating CLI benchmark (S1_search, S2_hook_cold, S4_incr_append) before starting resident daemon
        r_s1, d_s1, r_s2c, d_s2c, r_s2w, d_s2w, r_s4, d_s4 = [], [], [], [], [], [], [], []
        audit_cold = tmp / "audit_s2_cold.json"
        audit_warm = tmp / "audit_s2_warm.json"
        for i in range(runs + 1):
            rc_r, out_r, _, m_r = run_timed([str(rsvu_bin), "search", "--db", str(rsvu_db), "--cwd", str(order_cwd), "--host", "codex", "--session", f"s1-{i}", "--query", "订单资格 qualification.rs"], env=clean_env)
            rc_d, _, _, m_d = run_timed([deja_bin, "--json", "订单资格 qualification.rs"], env=deja_env, cwd=order_cwd)
            if rc_r != 0 or rc_d != 0:
                raise RuntimeError(f"S1 failed rc_r={rc_r} rc_d={rc_d}")
            s1_doc = json.loads(out_r)
            if not s1_doc.get("hits"):
                raise RuntimeError(f"S1 returned empty hits on run {i}")
            if i > 0:
                r_s1.append(m_r)
                d_s1.append(m_d)

            clear_deja_ephemeral()
            audit_cold.unlink(missing_ok=True)
            hk_json = json.dumps({"prompt": "检查 cfg:sqlite_hard_heap_limit 最终定版数值", "session_id": f"s2c-{i}", "cwd": str(order_cwd), "harness": "codex"}, ensure_ascii=False)
            rc_r, out_r, _, m_r = run_timed([str(rsvu_bin), "hook-prompt", "--db", str(rsvu_db), "--cwd", str(order_cwd), "--host", "codex", "--session", f"s2c-{i}", "--prompt", "检查 cfg:sqlite_hard_heap_limit 最终定版数值", "--audit-json", str(audit_cold)], env=clean_env)
            rc_d, _, _, m_d = run_timed([deja_bin, "hook-prompt"], env=deja_env, cwd=order_cwd, stdin_text=hk_json)
            if rc_r != 0 or rc_d != 0:
                raise RuntimeError(f"S2 cold failed rc_r={rc_r} rc_d={rc_d}")
            cold_audit_doc = json.loads(audit_cold.read_text(encoding="utf-8"))
            if (
                cold_audit_doc.get("degraded_reason") is not None
                or int(cold_audit_doc.get("items_returned", 0)) < 1
                or "32 MiB" not in out_r
                or "当前生效上限为 16 MiB" in out_r
            ):
                raise RuntimeError(f"S2 cold failed non-degraded oracle check on run {i}: audit={cold_audit_doc}")
            if i > 0:
                r_s2c.append(m_r)
                d_s2c.append(m_d)

            turn_line = json.dumps({"timestamp": f"2026-12-11T03:{i // 60:02d}:{i % 60:02d}Z", "type": "response_item", "payload": {"type": "message", "id": f"b-{i}", "role": "user", "content": [{"type": "input_text", "text": f"Stage3 等价压测轮次 {i}：继续保持模块化拆分"}]}}, ensure_ascii=False)
            with rsvu_long.open("a", encoding="utf-8") as fh:
                fh.write(turn_line + "\n")
            rc_r, out_r, _, m_r = run_timed([str(rsvu_bin), "ingest-codex", "--db", str(rsvu_db), "--file", str(rsvu_long), "--cwd", str(order_cwd), "--source-id", "sess_a_long.jsonl", "--path-remap", f"/workspace={ws_root}", "--mode", "online"], env=clean_env)
            with deja_long.open("a", encoding="utf-8") as fh:
                fh.write(turn_line + "\n")
            rc_d, _, _, m_d = run_timed([deja_bin, "index", "--quiet"], env=deja_env)
            if rc_r != 0 or rc_d != 0:
                raise RuntimeError(f"S4 failed rc_r={rc_r} rc_d={rc_d}")
            s4_doc = json.loads(out_r)
            if int(s4_doc.get("messages_upserted", 0)) < 1:
                raise RuntimeError(f"S4 failed to upsert appended turn on run {i}: {s4_doc}")
            if i > 0:
                r_s4.append(m_r)
                d_s4.append(m_d)

        # Start live daemon under selected_profile + 17-way heterogeneous MCP clients for S2_hook_warm & 60s idle residency
        rt_dir = tmp / "rt_s5"
        daemon, sock_path = start_daemon(rsvu_bin, rsvu_db, rt_dir, profile=selected_profile, env=clean_env)
        clients_spec = [("codex", order_cwd)] * 5 + [("cursor", order_cwd)] * 5 + [("claude-code", order_cwd)] * 4 + [("opencode", order_cwd)] * 3
        s5_procs: list[subprocess.Popen[str]] = []
        try:
            for idx, (host, cwd) in enumerate(clients_spec):
                s5_procs.append(open_mcp(rsvu_bin, sock_path, host, cwd, f"s5-{idx}"))

            for i in range(runs + 1):
                audit_warm.unlink(missing_ok=True)
                rc_r, out_r, _, m_r = run_timed([str(rsvu_bin), "hook-prompt", "--socket", str(sock_path), "--cwd", str(order_cwd), "--host", "codex", "--session", f"s2w-{i}", "--prompt", "检查 cfg:sqlite_hard_heap_limit 最终定版数值", "--audit-json", str(audit_warm)], env=clean_env)
                rc_d, _, _, m_d = run_timed([deja_bin, "hook-prompt"], env=deja_env, cwd=order_cwd, stdin_text=json.dumps({"prompt": "检查 cfg:sqlite_hard_heap_limit 最终定版数值", "session_id": "s2w-warm", "cwd": str(order_cwd), "harness": "codex"}, ensure_ascii=False))
                if rc_r != 0 or rc_d != 0:
                    raise RuntimeError(f"S2 warm failed rc_r={rc_r} rc_d={rc_d}")
                warm_audit_doc = json.loads(audit_warm.read_text(encoding="utf-8"))
                if (
                    warm_audit_doc.get("degraded_reason") is not None
                    or int(warm_audit_doc.get("items_returned", 0)) < 1
                    or "32 MiB" not in out_r
                    or "当前生效上限为 16 MiB" in out_r
                ):
                    raise RuntimeError(f"S2 warm failed non-degraded oracle check on run {i}: audit={warm_audit_doc}")
                if i > 0:
                    r_s2w.append(m_r)
                    d_s2w.append(m_d)

            # Full 60s (12 x 5s) 17-way heterogeneous idle residency check
            pids = [daemon.pid, *[p.pid for p in s5_procs]]
            fwd_max = 0
            comb_max = 0
            daemon_max = 0
            cpu_means: list[float] = []
            for tick in range(12):
                time.sleep(5.0)
                fp = sample_footprint(pids, tmp / f"fp_s5_{tick}.json")
                d_b = fp[daemon.pid]
                f_bs = [fp[p.pid] for p in s5_procs]
                daemon_max = max(daemon_max, d_b)
                fwd_max = max(fwd_max, max(f_bs))
                comb_max = max(comb_max, d_b + sum(f_bs))
                ps = subprocess.run(["ps", "-o", "pcpu=", "-p", ",".join(str(x) for x in pids)], capture_output=True, text=True, check=True)
                cpu_means.append(sum(float(x) for x in ps.stdout.split()))
        finally:
            for p in s5_procs:
                close_mcp(p)
            stop_daemon(daemon, sock_path)

    return {
        "alternating_1x": {
            "S1_search": {"rsvu": summarize_samples(r_s1), "deja_v0_25_5": summarize_samples(d_s1)},
            "S2_hook_cold": {"rsvu": summarize_samples(r_s2c), "deja_v0_25_5": summarize_samples(d_s2c)},
            "S2_hook_warm": {"rsvu": summarize_samples(r_s2w), "deja_v0_25_5": summarize_samples(d_s2w)},
            "S4_incr_append": {"rsvu": summarize_samples(r_s4), "deja_v0_25_5": summarize_samples(d_s4)},
        },
        "s5_17way_idle": {
            "instances": 17,
            "daemon_instances": 1,
            "profile": selected_profile,
            "steady_window_sec": 60,
            "idle_ticks": 12,
            "daemon_mib_max": round(daemon_max / (1024 * 1024), 3),
            "forwarder_single_mib_max": round(fwd_max / (1024 * 1024), 3),
            "forwarder_single_bytes_max": fwd_max,
            "combined_footprint_mib_max": round(comb_max / (1024 * 1024), 3),
            "combined_footprint_bytes_max": comb_max,
            "idle_cpu_pct_mean": round(sum(cpu_means) / len(cpu_means), 3),
        },
    }


def run_drs194_and_stage3_regression(repo_root: Path, clean_env: dict[str, str]) -> dict[str, Any]:
    res_s1 = subprocess.run(
        ["cargo", "test", "-p", "rsvu-experience", "--test", "stage1_acceptance_oracle", "--release", "--locked"],
        cwd=repo_root, env=clean_env, capture_output=True, text=True, check=False,
    )
    if res_s1.returncode != 0:
        raise RuntimeError(f"DRS-194 oracle suite failed:\n{res_s1.stdout}\n{res_s1.stderr}")
    res_s3 = subprocess.run(
        ["cargo", "test", "-p", "rsvu-cli", "--test", "stage3_multihost_e2e", "--release", "--locked"],
        cwd=repo_root, env=clean_env, capture_output=True, text=True, check=False,
    )
    if res_s3.returncode != 0:
        raise RuntimeError(f"stage3_multihost_e2e failed:\n{res_s3.stdout}\n{res_s3.stderr}")
    return {
        "stage1_acceptance_oracle_passed": True,
        "stage3_multihost_e2e_passed": True,
        "oracle_summary_line": [l for l in res_s1.stdout.splitlines() if "test result:" in l][-1],
        "stage3_summary_line": [l for l in res_s3.stdout.splitlines() if "test result:" in l][-1],
    }


def decide_profile(baseline: dict[str, Any], expanded: dict[str, Any]) -> tuple[str, str]:
    base_ok = baseline["nomem_errors"] == 0 and baseline["busy_or_other_errors"] == 0 and baseline["forwarder_single_max_mib"] <= 2.0 and baseline["combined_17way_mib"] < 100.0
    exp_ok = expanded["nomem_errors"] == 0 and expanded["busy_or_other_errors"] == 0 and expanded["forwarder_single_max_mib"] <= 2.0 and expanded["combined_17way_mib"] < 100.0
    if not base_ok and not exp_ok:
        raise RuntimeError(
            f"Neither baseline nor expanded profile passed concurrent calibration: "
            f"baseline=(nomem={baseline['nomem_errors']}, busy={baseline['busy_or_other_errors']}, comb={baseline['combined_17way_mib']}) "
            f"expanded=(nomem={expanded['nomem_errors']}, busy={expanded['busy_or_other_errors']}, comb={expanded['combined_17way_mib']})"
        )
    if base_ok and not exp_ok:
        return "baseline", "baseline 零 SQLITE_NOMEM/竞争且满足预算，expanded 未达稳态/无错约束，锁定 baseline"
    if exp_ok and not base_ok:
        return "expanded", "expanded 消除了并发 SQLITE_NOMEM/竞争问题且总内存仍在 <100 MiB 预算内，锁定 expanded"
    if expanded["concurrent_ingest"]["wall_ms_p95"] + 1.0 < baseline["concurrent_ingest"]["wall_ms_p95"]:
        return "expanded", f"expanded（28 MiB 页缓存 / 44 MiB 硬上限，总占比 {expanded['cache_to_hard_limit_ratio']*100:.1f}%）在四源并发下入库 P95 更低且 17 路联合仅 {expanded['combined_17way_mib']} MiB (< 100 MiB)"
    return "baseline", f"两档均零 SQLITE_NOMEM/竞争且延迟持平，baseline（16 MiB 页缓存 / 32 MiB 硬上限，占比 50.0%，17 路联合 {baseline['combined_17way_mib']} MiB）内存更低、安全余量更充裕，保留 expanded 供大库显式切换"


def render_report(summary: dict[str, Any]) -> str:
    h = summary["real_four_host_e2e"]["hosts"]
    cal = summary["memory_calibration"]
    base, exp = cal["baseline"], cal["expanded"]
    alt = summary["equivalent_benchmark"]["alternating_1x"]
    s5 = summary["equivalent_benchmark"]["s5_17way_idle"]
    g = summary["gates"]
    chk = lambda k: "x" if g.get(k) else " "

    def alt_row(name: str, slo: str, key: str) -> str:
        r = alt[key]["rsvu"]
        d = alt[key]["deja_v0_25_5"]
        return f"| `{name}` | {slo} | {r['wall_ms_p50']} / {r['wall_ms_p95']} ms | {r['peak_footprint_mib_max']} MiB | {d['wall_ms_p50']} / {d['wall_ms_p95']} ms | {d['peak_footprint_mib_max']} MiB |"

    lines = [
        "# DRS-207 阶段 3 多宿主真实启动联调与 SQLite 配额校准报告",
        "",
        f"- **验收时间**：`{summary['generated_at']}`",
        f"- **运行平台**：`{summary['machine']['platform']}` (`{summary['machine']['arch']}`)",
        f"- **总门禁状态**：`all_gates_passed={summary['all_gates_passed']}`",
        f"- **锁定进入阶段 4 的默认内存档位**：`{cal['selected_profile']}`（{cal['selection_reason']}）",
        "",
        "## 1. 四大目标宿主真实进程隔离启动端到端联调",
        "",
        "| 宿主 | 真实 CLI 版本 | 隔离配置与 MCP 实测 | CLI 拉起耗时 | 工具发现 / 隔离 / Hook / Cancel / 零残留 |",
        "| --- | --- | --- | ---: | --- |",
        f"| Codex | `{h['codex']['cli_version']}` | `codex mcp list --json` 识别 enabled | {h['codex']['cli_mcp_check_ms']} ms | tools=4, `rsvu_search`+`read_evidence`, `notifications/cancelled`=OK, `hook-prompt`=OK, exit={h['codex']['clean_exit_rc']} |",
        f"| Cursor (`agent`) | `{h['cursor']['cli_version']}` | `agent mcp enable/list-tools rsvu` 实测拉起 4 工具 | {h['cursor']['cli_mcp_check_ms']} ms | worktree 隔离=OK, `hook-cursor`=OK, exit={h['cursor']['clean_exit_rc']} |",
        f"| Claude Code | `{h['claude_code']['cli_version']}` | `claude mcp add-json` + `mcp get` = `Connected` | {h['claude_code']['cli_mcp_check_ms']} ms | repo 隔离=OK, `hook-claude`=OK, exit={h['claude_code']['clean_exit_rc']} |",
        f"| OpenCode | `{h['opencode']['cli_version']}` | `opencode mcp add/list --standalone` + `opencode.json` | {h['opencode']['cli_mcp_check_ms']} ms | `repo_b` 搜索=OK, `hook-opencode`=OK, exit={h['opencode']['clean_exit_rc']} |",
        "",
        f"- **退出后残留转发/守护进程检查**：`residual_process_count = {summary['real_four_host_e2e']['residual_process_count']}`（必须为 `0`）。",
        "",
        "## 2. 多源并发 SQLite 页缓存与 `sqlite3_hard_heap_limit64` 联动校准",
        "",
        "| 档位 | 配置 (`W + R = Cache / Soft / Hard`, 占比) | 并发入库 P50/P95 | 并发 MCP 搜索 P50/P95 | 并发 Hook P50/P95 | `SQLITE_NOMEM` / 锁错 | Daemon / 单转发峰值 / 17路联合 |",
        "| --- | --- | ---: | ---: | ---: | ---: | ---: |",
        f"| `baseline` | {base['writer_cache_kib']//1024}W + {base['reader_pool_size']}x{base['reader_cache_kib']//1024}R = {base['total_page_cache_mib']} / {base['soft_heap_limit_mib']} / {base['hard_heap_limit_mib']} MiB ({base['cache_to_hard_limit_ratio']*100:.1f}%) | {base['concurrent_ingest']['wall_ms_p50']} / {base['concurrent_ingest']['wall_ms_p95']} ms | {base['concurrent_mcp_search']['wall_ms_p50']} / {base['concurrent_mcp_search']['wall_ms_p95']} ms | {base['concurrent_hook_prompt']['wall_ms_p50']} / {base['concurrent_hook_prompt']['wall_ms_p95']} ms | {base['nomem_errors']} / {base['busy_or_other_errors']} | {base['daemon_footprint_mib']} / {base['forwarder_single_max_mib']} / {base['combined_17way_mib']} MiB |",
        f"| `expanded` | {exp['writer_cache_kib']//1024}W + {exp['reader_pool_size']}x{exp['reader_cache_kib']//1024}R = {exp['total_page_cache_mib']} / {exp['soft_heap_limit_mib']} / {exp['hard_heap_limit_mib']} MiB ({exp['cache_to_hard_limit_ratio']*100:.1f}%) | {exp['concurrent_ingest']['wall_ms_p50']} / {exp['concurrent_ingest']['wall_ms_p95']} ms | {exp['concurrent_mcp_search']['wall_ms_p50']} / {exp['concurrent_mcp_search']['wall_ms_p95']} ms | {exp['concurrent_hook_prompt']['wall_ms_p50']} / {exp['concurrent_hook_prompt']['wall_ms_p95']} ms | {exp['nomem_errors']} / {exp['busy_or_other_errors']} | {exp['daemon_footprint_mib']} / {exp['forwarder_single_max_mib']} / {exp['combined_17way_mib']} MiB |",
        "",
        "## 3. 等价功能范围交替基准（`N = 20` + warmup）与全部 9 项 SLO 验收",
        "",
        "| 场景 | `DRS-193 §6` SLO | `rsvu` P50 / P95 | `rsvu` Peak Footprint | `deja v0.25.5` P50 / P95 | `deja` Peak Footprint |",
        "| --- | --- | ---: | ---: | ---: | ---: |",
        alt_row("S1_search", "P95 < 80 ms, < 50 MiB", "S1_search"),
        alt_row("S2_hook_cold", "P95 < 150 ms, < 100 MiB", "S2_hook_cold"),
        alt_row("S2_hook_warm", "P95 < 30 ms", "S2_hook_warm"),
        alt_row("S4_incr_append", "P95 < 50 ms, < 200 MiB", "S4_incr_append"),
        "",
        f"- **S5 17 路四宿主异构常驻空闲（60s, `{s5['profile']}` 档）**：`combined_max = {s5['combined_footprint_mib_max']} MiB` (< 100 MiB)，`forwarder_single_max = {s5['forwarder_single_mib_max']} MiB` (≤ 2 MiB)，`daemon_max = {s5['daemon_mib_max']} MiB`，`idle_cpu_mean = {s5['idle_cpu_pct_mean']}%`。",
        "",
        "## 4. 冻结校验、全量回归与准入检查清单",
        "",
        f"- **DRS-194 回归**：`{summary['regression']['oracle_summary_line']}`",
        f"- **Stage 3 E2E**：`{summary['regression']['stage3_summary_line']}`",
        "",
    ]
    for k, v in g.items():
        lines.append(f"- [{chk(k)}] `{k}` = `{v}`")
    lines.extend([
        "",
        f"- **阶段 4 准出说明**：生产 daemon 默认配额锁定为 `{cal['selected_profile']}`；新旧系统目录完全隔离，回退至 `deja v0.25.5` 只需恢复宿主 MCP/Hook 配置。",
    ])
    return "\n".join(lines) + "\n"


def main() -> int:
    parser = argparse.ArgumentParser(description="Run DRS-207 Stage 3 multi-host E2E & SQLite calibration acceptance.")
    parser.add_argument("--runs", type=int, default=20)
    args = parser.parse_args()
    if args.runs < 20:
        parser.error("--runs must be >= 20")

    repo_root = Path(__file__).resolve().parents[2]
    clean_env = build_clean_env()
    pre_frozen = verify_all_frozen(repo_root)

    rsvu_bin = repo_root / "target/release/rsvu"
    if not rsvu_bin.exists():
        raise RuntimeError(f"Release binary missing at {rsvu_bin}; run `cargo build --release --locked` first.")
    deja_bin = shutil.which("deja") or os.path.expanduser("~/.local/bin/deja")
    if not Path(deja_bin).exists():
        raise RuntimeError(f"Legacy baseline `deja` missing at {deja_bin}")

    real_hosts = run_real_four_host_e2e(rsvu_bin, clean_env)
    cal_baseline = run_profile_calibration(rsvu_bin, clean_env, "baseline")
    cal_expanded = run_profile_calibration(rsvu_bin, clean_env, "expanded")
    selected_profile, reason = decide_profile(cal_baseline, cal_expanded)

    eq_bench = run_equivalent_benchmark_and_17way_slo(repo_root, rsvu_bin, deja_bin, clean_env, args.runs, selected_profile)
    regression = run_drs194_and_stage3_regression(repo_root, clean_env)
    post_frozen = verify_all_frozen(repo_root)

    alt = eq_bench["alternating_1x"]
    s5 = eq_bench["s5_17way_idle"]
    selected_cal = cal_baseline if selected_profile == "baseline" else cal_expanded
    gates = {
        "four_real_hosts_e2e_and_zero_residuals": real_hosts["all_hosts_passed"],
        "nomem_guard_readback_both_profiles": cal_baseline["real_nomem_guard_verified"] and cal_expanded["real_nomem_guard_verified"],
        "page_cache_le_70pct_hard_limit": cal_baseline["cache_to_hard_limit_ratio"] <= 0.70 and cal_expanded["cache_to_hard_limit_ratio"] <= 0.70,
        "calibration_selected_profile_zero_errors": (
            selected_cal["nomem_errors"] == 0
            and selected_cal["busy_or_other_errors"] == 0
            and selected_cal["forwarder_single_max_mib"] <= 2.0
            and selected_cal["combined_17way_mib"] < 100.0
        ),
        "S1_search_p95_lt_80ms": alt["S1_search"]["rsvu"]["wall_ms_p95"] < 80.0,
        "S1_search_mem_lt_50mib": alt["S1_search"]["rsvu"]["peak_footprint_mib_max"] < 50.0,
        "S2_hook_cold_p95_lt_150ms": alt["S2_hook_cold"]["rsvu"]["wall_ms_p95"] < 150.0,
        "S2_hook_cold_mem_lt_100mib": alt["S2_hook_cold"]["rsvu"]["peak_footprint_mib_max"] < 100.0,
        "S2_hook_warm_p95_lt_30ms": alt["S2_hook_warm"]["rsvu"]["wall_ms_p95"] < 30.0,
        "S4_incr_append_p95_lt_50ms": alt["S4_incr_append"]["rsvu"]["wall_ms_p95"] < 50.0,
        "S4_incr_append_mem_lt_200mib": alt["S4_incr_append"]["rsvu"]["peak_footprint_mib_max"] < 200.0,
        "S5_17way_idle_lt_100mib": s5["combined_footprint_mib_max"] < 100.0,
        "S5_single_forwarder_le_2mib": s5["forwarder_single_bytes_max"] <= 2 * 1024 * 1024,
        "drs194_full_regression_passed": regression["stage1_acceptance_oracle_passed"] and regression["stage3_multihost_e2e_passed"],
        "frozen_four_suites_sha_unchanged": pre_frozen == post_frozen and len(pre_frozen) == 4,
    }
    all_passed = all(gates.values())

    summary = {
        "schema_version": 1,
        "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "machine": {"platform": platform.platform(), "arch": platform.machine()},
        "frozen_verification": {"pre": pre_frozen, "post": post_frozen, "unchanged": pre_frozen == post_frozen},
        "real_four_host_e2e": real_hosts,
        "memory_calibration": {
            "baseline": cal_baseline,
            "expanded": cal_expanded,
            "selected_profile": selected_profile,
            "selection_reason": reason,
        },
        "equivalent_benchmark": eq_bench,
        "regression": regression,
        "gates": gates,
        "all_gates_passed": all_passed,
    }
    out_dir = repo_root / "baselines/stage3"
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "drs207_stage3_acceptance_summary.json").write_text(json.dumps(summary, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    (out_dir / "drs207_stage3_acceptance_report.md").write_text(render_report(summary), encoding="utf-8")
    print(json.dumps(summary, indent=2, ensure_ascii=False))
    return 0 if all_passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
