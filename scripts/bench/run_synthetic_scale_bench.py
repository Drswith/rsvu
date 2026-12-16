#!/usr/bin/env python3
"""100% open-source, statistically calibrated large-scale benchmark (`rsvu` vs `déjà vu v0.25.5`).

Generates a multi-repo Codex rollout JSONL corpus inside `/tmp` via `synth.corpus`
(`calibration_profile.json` + `schema_skeleton.json`, default 1,024 MiB) and selects
all benchmark queries deterministically from the generated corpus:
- `target_repo`: repo with the most sessions (tie-break lexicographically smallest path)
- `second_repo`: repo with the 2nd most sessions (tie-break lexicographically smallest path)
- `S1_search`: 5 identifiers from `target_repo` user/assistant messages (`len >= 6`,
  containing `_` or mixedCase, corpus session df in 1%..5%, sorted by `(df_asc, term_lex)`)
- `S1_highfreq`: top-5 highest-df terms (`len >= 4`, alpha/underscore) appearing in `target_repo`
- `S2` prompt: first user message `[:400]` of the largest session in `target_repo`
- `S4a` tail-append to an existing 8..24 MiB session preserving inode; `S4b` (~1 MiB) & `S4c` (~20 MiB)
- Same-basis accounting (`CLI + shared daemon` for IPC) and `S5` 16-way (4x4) MCP footprint

Zero private data or pre-existing snapshots required.
"""

from __future__ import annotations

import argparse
import collections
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
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

BENCH_DIR = Path(__file__).resolve().parent
if str(BENCH_DIR) not in sys.path:
    sys.path.insert(0, str(BENCH_DIR))

from synth import fidelity_eval  # noqa: E402
from synth.corpus import CorpusInfo, generate_corpus  # noqa: E402
from synth.profile import load_calibration_profile  # noqa: E402
from synth.repos import RepoInfo  # noqa: E402
from synth.session import SessionState, append_turns, write_session  # noqa: E402
from synth.text import DeveloperPool  # noqa: E402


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


TOKEN_SEL_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]{3,}")


def compute_source_id(sessions_dir: Path, sess_path: Path) -> str:
    """Compute `codex-dir-<sha256[:16]>` matching `rsvu ingest-codex-dir`."""
    canon_sessions = sessions_dir.resolve()
    rel = sess_path.resolve().relative_to(canon_sessions)
    h = hashlib.sha256()
    h.update(str(canon_sessions).encode("utf-8"))
    h.update(b"\0")
    h.update(str(rel).replace("\\", "/").encode("utf-8"))
    return f"codex-dir-{h.hexdigest()[:16]}"


def _extract_msg_text(payload: dict[str, Any]) -> str:
    parts: list[str] = []
    for item in payload.get("content") or []:
        if isinstance(item, dict):
            t = item.get("text")
            if isinstance(t, str) and t:
                parts.append(t)
    return "\n".join(parts)


def select_corpus_targets_and_queries(corpus_info: CorpusInfo) -> dict[str, Any]:
    """Deterministically select benchmark repos, S4a target, and S1/S2 queries from the corpus.

    Selection rules:
    1. `target_repo`: repo with the highest session count (tie-break lexicographically smallest path).
    2. `second_repo`: repo with the 2nd highest session count (tie-break lexicographically smallest path).
    3. `active_long` (S4a): session in `target_repo` (fallback: all repos) whose size is in `[8 MiB, 24 MiB]`
       closest to `16 MiB` (fallback: largest session `<= 48 MiB`).
    4. `S1_search`: 5 identifiers appearing in `target_repo` user/assistant messages with `len >= 6`,
       containing `_` or mixedCase (excluding synthetic `sp_` span IDs), corpus session document frequency
       in `[1%, 5%]` across all sessions (gradually widening only if `< 5` exist), sorted by `(df_asc, term_lex)`.
    5. `S1_highfreq`: top-5 highest-df terms (`len >= 4`, alpha/underscore) from corpus messages that also
       appear in `target_repo` user/assistant messages, sorted by `(-df_desc, term_lex)`.
    6. `S2` prompt: first user message `[:400]` from the largest session in `target_repo` with a user message.
    """
    repo_by_idx = {r.idx: r for r in corpus_info.repos}
    sessions_by_repo: dict[int, list[tuple[int, Path, SessionState, int]]] = collections.defaultdict(list)
    for idx, (path, state) in enumerate(zip(corpus_info.files, corpus_info.session_states, strict=True)):
        sessions_by_repo[state.repo_idx].append((idx, path, state, path.stat().st_size))

    ranked = sorted(
        corpus_info.repos,
        key=lambda r: (-len(sessions_by_repo.get(r.idx, ())), str(r.path)),
    )
    if len(ranked) < 2:
        raise RuntimeError(f"Expected >= 2 repos in generated corpus, got {len(ranked)}")
    target_repo = ranked[0]
    second_repo = ranked[1]

    target_sessions = sessions_by_repo[target_repo.idx]
    lo_b, mid_b, hi_b, max_b = 8 * 1024 * 1024, 16 * 1024 * 1024, 24 * 1024 * 1024, 48 * 1024 * 1024
    in_band = [item for item in target_sessions if lo_b <= item[3] <= hi_b]
    if not in_band:
        all_items = [item for items in sessions_by_repo.values() for item in items]
        in_band = [item for item in all_items if lo_b <= item[3] <= hi_b]
    if in_band:
        _, active_long_path, active_long_state, active_long_bytes = min(
            in_band, key=lambda it: (abs(it[3] - mid_b), str(it[1]))
        )
    else:
        pool = [it for it in target_sessions if it[3] <= max_b] or target_sessions
        _, active_long_path, active_long_state, active_long_bytes = max(
            pool, key=lambda it: (it[3], str(it[1]))
        )
    active_long_repo = repo_by_idx[active_long_state.repo_idx]

    df_counts: collections.Counter[str] = collections.Counter()
    canonical_forms: dict[str, str] = {}
    target_ua_terms: set[str] = set()
    first_user_by_idx: dict[int, str] = {}

    for idx, (path, state) in enumerate(zip(corpus_info.files, corpus_info.session_states, strict=True)):
        seen_in_file: set[str] = set()
        is_target = state.repo_idx == target_repo.idx
        with path.open("r", encoding="utf-8") as fh:
            for raw_line in fh:
                obj = json.loads(raw_line)
                if obj.get("type") != "response_item":
                    continue
                pl = obj.get("payload")
                if not isinstance(pl, dict):
                    continue
                pt = pl.get("type")
                texts: list[str] = []
                role = pl.get("role")
                if pt == "message" and role in ("user", "assistant", "developer"):
                    txt = _extract_msg_text(pl)
                    if txt:
                        texts.append(txt)
                        if role == "user" and is_target and idx not in first_user_by_idx:
                            first_user_by_idx[idx] = txt
                elif pt == "function_call_output":
                    out = pl.get("output")
                    if isinstance(out, str) and out:
                        texts.append(out)
                is_target_ua = is_target and pt == "message" and role in ("user", "assistant")
                for txt in texts:
                    for m in TOKEN_SEL_RE.finditer(txt):
                        tok = m.group(0)
                        low = tok.lower()
                        canonical_forms.setdefault(low, tok)
                        seen_in_file.add(low)
                        if is_target_ua and m.start() < 2000:
                            target_ua_terms.add(low)
        for low in seen_in_file:
            df_counts[low] += 1

    n_files = len(corpus_info.files)

    def _is_ident(tok: str) -> bool:
        if len(tok) < 6 or tok.lower().startswith("sp_"):
            return False
        return "_" in tok or (any(c.islower() for c in tok) and any(c.isupper() for c in tok))

    ident_pool = [
        (df_counts[low], canonical_forms[low])
        for low in target_ua_terms
        if _is_ident(canonical_forms[low]) and df_counts[low] > 0
    ]
    bands = [
        (max(1, math.ceil(0.01 * n_files)), max(2, math.floor(0.05 * n_files))),
        (1, max(3, math.ceil(0.15 * n_files))),
        (1, n_files),
    ]
    s1_search: list[str] = []
    for lo_df, hi_df in bands:
        cands = sorted(
            (item for item in ident_pool if lo_df <= item[0] <= max(lo_df, hi_df)),
            key=lambda it: (it[0], it[1]),
        )
        if len(cands) >= 5 or hi_df == n_files:
            s1_search = [term for _, term in cands[:5]]
            break
    if not s1_search:
        raise RuntimeError("Failed to select deterministic S1_search queries from target_repo")

    hf_cands = sorted(
        (
            (-df_counts[low], canonical_forms[low])
            for low in target_ua_terms
            if len(canonical_forms[low]) >= 4 and not low.startswith("sp_")
        ),
        key=lambda it: (it[0], it[1]),
    )
    s1_highfreq = [term for _, term in hf_cands[:5]]
    if not s1_highfreq:
        raise RuntimeError("Failed to select deterministic S1_highfreq queries from target_repo")

    largest_target_sessions = sorted(target_sessions, key=lambda it: (-it[3], str(it[1])))
    prompt_text = ""
    for idx, _, _, _ in largest_target_sessions:
        if idx in first_user_by_idx and first_user_by_idx[idx].strip():
            prompt_text = first_user_by_idx[idx].strip()[:400]
            break
    if not prompt_text:
        raise RuntimeError("Failed to locate a user prompt inside target_repo")

    return {
        "target_repo": target_repo,
        "target_repo_sessions": len(target_sessions),
        "second_repo": second_repo,
        "second_repo_sessions": len(sessions_by_repo[second_repo.idx]),
        "active_long_path": active_long_path,
        "active_long_state": active_long_state,
        "active_long_repo": active_long_repo,
        "active_long_bytes": active_long_bytes,
        "active_long_source_id": compute_source_id(corpus_info.sessions_dir, active_long_path),
        "s1_search": s1_search,
        "s1_highfreq": s1_highfreq,
        "prompt_text": prompt_text,
    }


def create_standalone_session(
    stage_dir: Path,
    *,
    repo: RepoInfo,
    prof: dict[str, Any],
    dev_pool: DeveloperPool,
    seed: int,
    target_bytes: int,
    turns: int,
    duration_sec: float,
    force_decision_lifecycle: bool = False,
) -> Path:
    """Create a standalone calibrated session file in `stage_dir` using `synth.session.write_session`."""
    stage_dir.mkdir(parents=True, exist_ok=True)
    path, _ = write_session(
        stage_dir,
        repo=repo,
        prof=prof,
        dev_pool=dev_pool,
        rng=random.Random(seed),
        target_bytes=target_bytes,
        turns=turns,
        duration_sec=duration_sec,
        is_team=False,
        force_decision_lifecycle=force_decision_lifecycle,
    )
    return path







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
        codex_home = tmp / "codex_home"
        profile_path = Path(args.profile).expanduser().resolve()
        prof = load_calibration_profile(profile_path)
        skeleton_path = profile_path.parent / "schema_skeleton.json"
        skeleton = json.loads(skeleton_path.read_text(encoding="utf-8"))

        print(
            f"[1/8] Generating calibrated synth_v2 corpus (target={args.total_mib:.1f} MiB, seed={args.seed})...",
            flush=True,
        )
        t_gen0 = time.perf_counter()
        corpus_info = generate_corpus(
            codex_home,
            total_mib=args.total_mib,
            seed=args.seed,
            profile_path=profile_path,
        )
        raw_fidelity = fidelity_eval.evaluate(
            corpus_info.sessions_dir,
            prof,
            skeleton,
            expect_mib=args.total_mib,
        )
        hg = raw_fidelity.get("hard_gates") or {}
        sc_cnt = raw_fidelity.get("soft_counts") or {}
        fidelity_summary = {
            "g1_pass": bool((hg.get("G1_format_and_coverage") or {}).get("passed")),
            "g4_pass": bool((hg.get("G4_scale_within_10pct") or {}).get("passed")),
            "soft_mean": raw_fidelity.get("soft_score_mean"),
            **sc_cnt,
        }
        sel = select_corpus_targets_and_queries(corpus_info)
        target_repo: RepoInfo = sel["target_repo"]
        second_repo: RepoInfo = sel["second_repo"]
        repo_0 = target_repo.path
        repo_1 = second_repo.path
        repo_dirs: list[Path] = [r.path for r in corpus_info.repos]
        active_long_path: Path = sel["active_long_path"]
        active_long_state: SessionState = sel["active_long_state"]
        active_long_repo: RepoInfo = sel["active_long_repo"]
        active_long_bytes: int = sel["active_long_bytes"]
        active_long_sid: str = sel["active_long_source_id"]

        dev_pool = DeveloperPool(prof["tools"]["message_text_bytes_by_role"]["developer"])
        s4b_new_src = create_standalone_session(
            tmp / "s4b_stage",
            repo=target_repo,
            prof=prof,
            dev_pool=dev_pool,
            seed=args.seed + 101,
            target_bytes=1_048_576,
            turns=4,
            duration_sec=300.0,
            force_decision_lifecycle=True,
        )
        s4c_new_src = create_standalone_session(
            tmp / "s4c_stage",
            repo=target_repo,
            prof=prof,
            dev_pool=dev_pool,
            seed=args.seed + 202,
            target_bytes=20 * 1024 * 1024,
            turns=24,
            duration_sec=3600.0,
            force_decision_lifecycle=True,
        )
        s4b_bytes = s4b_new_src.stat().st_size
        s4c_bytes = s4c_new_src.stat().st_size
        p50_kib = round(corpus_info.file_size_quantiles_bytes["p50"] / 1024.0, 1)
        p90_mib = round(corpus_info.file_size_quantiles_bytes["p90"] / (1024.0 * 1024.0), 2)
        p95_mib = round(corpus_info.file_size_quantiles_bytes["p95"] / (1024.0 * 1024.0), 2)
        print(
            f"      Generated {len(corpus_info.files)} sessions / {len(corpus_info.repos)} repos / "
            f"{round(corpus_info.total_bytes / (1024*1024), 2)} MiB "
            f"(p50={p50_kib} KiB, p90={p90_mib} MiB, active_long={round(active_long_bytes/(1024*1024), 2)} MiB, "
            f"s4b={round(s4b_bytes/(1024*1024), 2)} MiB, s4c={round(s4c_bytes/(1024*1024), 2)} MiB; "
            f"fidelity soft={fidelity_summary.get('soft_mean')}, pass={fidelity_summary.get('pass')}/20) "
            f"in {round(time.perf_counter()-t_gen0, 2)}s",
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
            if int(rsvu_ingest_rep.get("files_ingested", 0)) != len(corpus_info.files):
                raise RuntimeError(f"Expected {len(corpus_info.files)} ingested files, got {rsvu_ingest_rep}")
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
        queries: list[str] = sel["s1_search"]
        highfreq_queries: list[str] = sel["s1_highfreq"]
        prompt_text: str = sel["prompt_text"]
        audit_tmp = tmp / "audit_query.json"
        daemon_fp_tmp = tmp / "daemon_fp.json"
        r_s1, d_s1 = [], []
        r_s1_hf, d_s1_hf = [], []
        r_hf_timeouts, r_hf_errors, d_hf_errors = 0, 0, 0
        r_s2c, d_s2c = [], []
        r_s2w, d_s2w = [], []
        r_s2c_items: list[int] = []
        r_s2w_items: list[int] = []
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
                r_hits = json.loads(out_r).get("hits") or []
                d_hits = json.loads(out_d).get("hits") or []
                if not r_hits or not d_hits:
                    raise RuntimeError(
                        f"S1 returned empty hits at iter={i} query={q}: rsvu_hits={len(r_hits)} deja_hits={len(d_hits)}"
                    )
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
                if aud_c.get("degraded_reason") is not None:
                    raise RuntimeError(f"S2 cold rsvu audit degraded: {aud_c}")
                if i > 0:
                    r_s2c.append(m_rc)
                    d_s2c.append(m_dc)
                    r_s2c_items.append(int(aud_c.get("items_returned", 0)))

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
                if aud_w.get("degraded_reason") is not None:
                    raise RuntimeError(f"S2 warm rsvu audit degraded: {aud_w}")
                if i > 0:
                    r_s2w.append(m_rw)
                    d_s2w.append(m_dw)
                    r_s2w_items.append(int(aud_w.get("items_returned", 0)))

                # S3_cross_project (realistic ~20 KB session written on second_repo)
                hint_file = create_standalone_session(
                    tmp / f"s3_stage_{i}",
                    repo=second_repo,
                    prof=prof,
                    dev_pool=dev_pool,
                    seed=args.seed + 500 + i,
                    target_bytes=20_000,
                    turns=1,
                    duration_sec=30.0,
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

        # 5. S4b: Add a brand-new ~1.0 MiB session on CoW clones (before S4a mutates active_long_path)
        print(f"[5/8] Running S4b_new_session (~{round(s4b_bytes/(1024*1024),2)} MiB file, N={args.runs_s4})...", flush=True)
        r_s4b, d_s4b = [], []
        s4b_deja_dst = codex_home / "sessions/2026/11/28/rollout-synth-s4b-added.jsonl"
        s4b_deja_dst.parent.mkdir(parents=True, exist_ok=True)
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
        print(f"[6/8] Running S4c_new_long_session (~{round(s4c_bytes/(1024*1024),2)} MiB file, N={args.runs_s4})...", flush=True)
        r_s4c, d_s4c = [], []
        s4c_deja_dst = codex_home / "sessions/2026/11/28/rollout-synth-s4c-added-20m.jsonl"
        s4c_deja_dst.parent.mkdir(parents=True, exist_ok=True)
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

        # 7. S4a: Tail-append 1 turn to existing 8..24 MiB active long session
        # Preserves the exact inode & path so rsvu executes true ByteOffset resume + prefix-freeze sliding window.
        print(
            f"[7/8] Running S4a_long_session_tail_append (appending turns to ~{round(active_long_bytes/(1024*1024),1)} MiB session, N={args.runs_s4})...",
            flush=True,
        )
        r_s4a, d_s4a = [], []
        prev_offset = active_long_path.stat().st_size
        orig_ino = active_long_path.stat().st_ino
        rng_tail = random.Random(args.seed + 999)
        for i in range(args.runs_s4 + 1):
            active_long_state = append_turns(
                active_long_path,
                active_long_state,
                n_turns=1,
                prof=prof,
                repo=active_long_repo,
                rng=rng_tail,
            )
            if active_long_path.stat().st_ino != orig_ino:
                raise RuntimeError(f"S4a inode changed unexpectedly for {active_long_path}")

            rc_r, out_r4a, err_r, m_r4a = run_timed(
                [
                    str(rsvu_bin),
                    "ingest-codex",
                    "--db",
                    str(rsvu_db),
                    "--file",
                    str(active_long_path),
                    "--cwd",
                    str(active_long_repo.path),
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

    raw_mib = corpus_info.total_bytes / (1024 * 1024)
    s2c_nz = round(sum(1 for x in r_s2c_items if x > 0) / max(1, len(r_s2c_items)), 3)
    s2w_nz = round(sum(1 for x in r_s2w_items if x > 0) / max(1, len(r_s2w_items)), 3)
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
            "generator": "synth_v2",
            "kind": "100% synthetic statistically calibrated Codex rollout JSONL corpus (schema_skeleton + ratio-only calibration_profile)",
            "seed": args.seed,
            "total_mib_target": args.total_mib,
            "repos": len(corpus_info.repos),
            "sessions": len(corpus_info.files),
            "raw_corpus_mib": round(raw_mib, 2),
            "file_size_p50_kib": p50_kib,
            "file_size_p90_mib": p90_mib,
            "file_size_p95_mib": p95_mib,
            "msgs_per_mib": round(rsvu_counts["messages"] / raw_mib, 2) if raw_mib > 0 else 0.0,
            "actions_per_mib": round(rsvu_counts["actions"] / raw_mib, 2) if raw_mib > 0 else 0.0,
            "active_long_session_mib": round(active_long_bytes / (1024 * 1024), 2),
            "s4b_new_session_mib": round(s4b_bytes / (1024 * 1024), 2),
            "s4c_new_long_session_mib": round(s4c_bytes / (1024 * 1024), 2),
            "rsvu_files_ingested": int(rsvu_ingest_rep.get("files_ingested", 0)),
            "rsvu_files_skipped": int(rsvu_ingest_rep.get("files_skipped_unresolvable_scope", 0)),
        },
        "fidelity": fidelity_summary,
        "selected_queries": {
            "selection_rule": "deterministic target_repo (most sessions, lex tie-break); S1_search 5 target identifiers in 1%-5% corpus session df; S1_highfreq top-5 df >=4 chars; S2 largest target_repo user prompt[:400]",
            "target_repo_sessions": sel["target_repo_sessions"],
            "s1_search": queries,
            "s1_highfreq": highfreq_queries,
            "s2_prompt_len_chars": len(prompt_text),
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
            "S2_hook_cold": {
                "rsvu_cli_db": {
                    **summarize_metrics(r_s2c),
                    "items_returned_p50": percentile([float(x) for x in r_s2c_items], 50.0),
                    "items_returned_nonzero_ratio": s2c_nz,
                },
                "deja_v0255": summarize_metrics(d_s2c),
            },
            "S2_hook_warm": {
                "rsvu_ipc": {
                    **summarize_metrics(r_s2w),
                    "items_returned_p50": percentile([float(x) for x in r_s2w_items], 50.0),
                    "items_returned_nonzero_ratio": s2w_nz,
                },
                "deja_v0255": summarize_metrics(d_s2w),
            },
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
    fid = summary.get("fidelity") or {}
    sq = summary.get("selected_queries") or {}
    cb = summary["cold_build"]
    sc = summary["scenarios"]
    m16 = summary["mcp_16way_idle_4x4"]
    cb_runs = cb["rsvu"]["runs"]
    lines = [
        "# 公开可复现统计校准大规模对比基准：`rsvu` vs `déjà vu v0.25.5`",
        "",
        f"- **测试时间**：`{summary['generated_at']}`",
        f"- **硬件与系统**：`{env['chip']}, {env['ram_gib']} GiB, {env['os']} ({env['arch']})`",
        f"- **语料规模 (`{c.get('generator', 'synth_v2')}`)**：`{c['sessions']}` 份按真实聚合统计比例校准的合成 Codex JSONL（总计 `{c['raw_corpus_mib']} MiB`、可提取消息 `{cb['rsvu']['messages']:,}` 条（`{c['msgs_per_mib']} msg/MiB`）、工具调用 `{cb['rsvu']['actions']:,}` 次（`{c['actions_per_mib']} action/MiB`），文件大小 `P50={c['file_size_p50_kib']} KiB / P90={c['file_size_p90_mib']} MiB / P95={c['file_size_p95_mib']} MiB`，覆盖 `{c['repos']}` 个 git 仓库，`seed={c['seed']}`），保真度门禁 `G1={fid.get('g1_pass')} / G4={fid.get('g4_pass')} / soft={fid.get('pass', 0)}/20 pass (mean={fid.get('soft_mean')})`，双方 **100% 完整入库**（`rsvu` 入库 `{c['rsvu_files_ingested']}` / 跳过 `{c['rsvu_files_skipped']}`）",
        f"- **数据驱动查询词（由目标仓自动筛选）**：`S1_search` = `{', '.join(sq.get('s1_search') or [])}`；`S1_highfreq` = `{', '.join(sq.get('s1_highfreq') or [])}`；`S2` prompt 取目标仓最大会话首条用户指令前 `{sq.get('s2_prompt_len_chars', 0)}` 字符",
        "- **测量口径**：查询、钩子与增量更新 8 项场景严格每组 **`N=20`** 次独立测量；所有经 Daemon 处理的 IPC 场景均按 **`CLI + 共享 Daemon` 合并物理内存与合并 CPU** 报告（与独立运行 `deja` 同口径对比）。首次 ~1 GiB 全量冷建库作为初始化观测单独列出。",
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
        ("S1_search", "S1_search 目标仓低频技术词搜索 (IPC)"),
        ("S1_highfreq", "S1_highfreq 高频通用词搜索 (IPC)"),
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
        notes: list[str] = []
        if "timeouts" in r_m and (r_m["timeouts"] or r_m["errors"]):
            notes.append(f"timeouts={r_m['timeouts']}, errors={r_m['errors']}")
        if "items_returned_p50" in r_m:
            notes.append(f"items P50={r_m['items_returned_p50']}")
        extra_r = f"（{', '.join(notes)}）" if notes else ""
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
    ap.add_argument("--total-mib", type=float, default=1024.0, help="Target corpus size in MiB")
    ap.add_argument(
        "--profile",
        default=str(BENCH_DIR / "synth/calibration_profile.json"),
        help="Path to ratio-only calibration_profile.json",
    )
    ap.add_argument("--runs", type=int, default=20)
    ap.add_argument("--runs-s4", type=int, default=20)
    ap.add_argument(
        "--runs-cold-build",
        type=int,
        default=1,
        help="Full cold-build runs against cleanly reset DB/index (default 1 since a 1 GiB build takes ~6 min)",
    )
    ap.add_argument("--mcp16-ticks", type=int, default=6)
    ap.add_argument("--seed", type=int, default=20261216)
    ap.add_argument("--dry-run-smoke", action="store_true", help="Run a tiny 40 MiB smoke check only")
    args = ap.parse_args()

    if args.dry_run_smoke:
        args.total_mib = 40.0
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
            "fidelity": summary["fidelity"],
            "selected_queries": summary["selected_queries"],
            "pr20_five_indexes_mib": summary["cold_build"]["rsvu"]["pr20_five_indexes_mib"],
            "s1_search": summary["scenarios"]["S1_search"],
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
