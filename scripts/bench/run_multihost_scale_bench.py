#!/usr/bin/env python3
"""100% open-source, statistically calibrated multi-host scale benchmark
(Claude Code / Cursor / OpenCode: `rsvu` vs `déjà vu v0.25.5`, `DRS-223`).

Generates calibrated synthetic corpora inside `/tmp` via `synth_hosts/`
(`{claude,cursor,opencode}_calibration_profile.json` + schema skeletons) and runs
identical workloads on both tools with same-basis IPC accounting (`CLI + shared daemon`)
and deterministic data-driven query selection.
"""

from __future__ import annotations

import argparse
import collections
import json
import os
import platform
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

BENCH_DIR = Path(__file__).resolve().parent
REPO_ROOT = BENCH_DIR.parent.parent
if str(BENCH_DIR) not in sys.path:
    sys.path.insert(0, str(BENCH_DIR))

from run_synthetic_scale_bench import (  # noqa: E402
    TOKEN_SEL_RE,
    build_clean_env,
    clear_deja_ephemeral,
    dir_size_bytes,
    percentile,
    query_rsvu_counts,
    run_timed,
    run_timed_with_daemon,
    start_daemon,
    stop_daemon,
    summarize_metrics,
)
from synth_hosts.claude import append_claude_turns, generate_claude_corpus  # noqa: E402
from synth_hosts.cursor import append_cursor_bubbles, generate_cursor_corpus  # noqa: E402
from synth_hosts.fidelity_eval import (  # noqa: E402
    eval_claude_fidelity,
    eval_cursor_fidelity,
    eval_opencode_fidelity,
)
from synth_hosts.opencode import append_opencode_parts, generate_opencode_corpus  # noqa: E402


def build_host_deja_env(
    sandbox: Path,
    idx_dir: Path,
    host: str,
    source_root: Path,
    *,
    no_auto_index: bool,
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
    env["DEJA_STORES"] = host
    if host == "claude":
        env["DEJA_CLAUDE_ROOT"] = str(source_root)
    elif host == "cursor":
        env["DEJA_CURSOR_ROOT"] = str(source_root)
    elif host == "opencode":
        env["DEJA_OPENCODE_DB"] = str(source_root)
    return env


def _is_candidate_ident(tok: str) -> bool:
    if len(tok) < 6 or tok.startswith("sp_"):
        return False
    return ("_" in tok) or (any(c.isupper() for c in tok) and any(c.islower() for c in tok))


def _pick_queries_from_docs(
    target_docs: list[str],
    all_docs: list[str],
    fallback_symbol: str,
    fallback_prompt: str,
) -> dict[str, Any]:
    n_docs = max(1, len(all_docs))
    df: collections.Counter[str] = collections.Counter()
    target_cands: set[str] = set()
    for doc in all_docs:
        seen = set(TOKEN_SEL_RE.findall(doc[:2000]))
        for tok in seen:
            df[tok] += 1
    for doc in target_docs:
        for tok in TOKEN_SEL_RE.findall(doc[:2000]):
            if _is_candidate_ident(tok):
                target_cands.add(tok)

    min_df = max(1, int(round(0.01 * n_docs)))
    max_df = max(2, int(round(0.20 * n_docs)))
    selected: list[str] = []
    for lo, hi in ((min_df, max_df), (1, max(3, int(round(0.45 * n_docs)))), (1, n_docs)):
        cands = [t for t in target_cands if lo <= df[t] <= hi]
        cands.sort(key=lambda t: (df[t], t))
        for t in cands:
            if t not in selected:
                selected.append(t)
                if len(selected) >= 5:
                    break
        if len(selected) >= 5:
            break
    if not selected:
        selected = [fallback_symbol]
    while len(selected) < 5:
        selected.append(selected[len(selected) % len(selected)])

    prompt_text = fallback_prompt[:400]
    for doc in target_docs:
        if len(doc.strip()) >= 40:
            prompt_text = doc.strip()[:400]
            break
    return {"queries": selected[:5], "prompt_text": prompt_text}


def _select_claude_queries(info: Any) -> dict[str, Any]:
    counts = collections.Counter(s.repo_idx for s in info.sessions)
    target_repo_idx = sorted(counts.keys(), key=lambda i: (-counts[i], str(info.repos[i].path)))[0]
    target_docs: list[str] = []
    all_docs: list[str] = []
    for s in info.sessions:
        sess_texts: list[str] = []
        for raw in s.file_path.read_bytes().splitlines():
            try:
                obj = json.loads(raw)
            except Exception:
                continue
            rt = obj.get("type")
            if rt not in ("user", "assistant"):
                continue
            c = (obj.get("message") or {}).get("content")
            if isinstance(c, str) and c.strip():
                sess_texts.append(c[:2000])
            elif isinstance(c, list):
                for b in c:
                    if isinstance(b, dict) and b.get("type") == "text" and isinstance(b.get("text"), str):
                        sess_texts.append(b["text"][:2000])
        joined = "\n".join(sess_texts)
        if joined:
            all_docs.append(joined)
            if s.repo_idx == target_repo_idx:
                target_docs.append(joined)
    repo0 = info.repos[target_repo_idx]
    q = _pick_queries_from_docs(target_docs, all_docs, repo0.symbols[0], f"Check {repo0.mod} state in {repo0.name}")
    q["repo_0"] = repo0
    return q


def _select_cursor_queries(info: Any) -> dict[str, Any]:
    counts = collections.Counter(c.repo_idx for c in info.composers)
    target_repo_idx = sorted(counts.keys(), key=lambda i: (-counts[i], str(info.repos[i].path)))[0]
    target_cids = {c.composer_id for c in info.composers if c.repo_idx == target_repo_idx}
    conn = sqlite3.connect(str(info.global_db))
    per_cid: dict[str, list[str]] = collections.defaultdict(list)
    try:
        for k, v in conn.execute("SELECT key, value FROM cursorDiskKV WHERE key >= 'bubbleId:' AND key < 'bubbleId;'"):
            parts = k.split(":", 2)
            if len(parts) < 3:
                continue
            cid = parts[1]
            bo = json.loads(v)
            t = bo.get("text")
            if isinstance(t, str) and t.strip():
                per_cid[cid].append(t[:2000])
    finally:
        conn.close()
    target_docs: list[str] = []
    all_docs: list[str] = []
    for cid, lst in per_cid.items():
        joined = "\n".join(lst)
        all_docs.append(joined)
        if cid in target_cids:
            target_docs.append(joined)
    repo0 = info.repos[target_repo_idx]
    q = _pick_queries_from_docs(target_docs, all_docs, repo0.symbols[0], f"Check {repo0.mod} state in {repo0.name}")
    q["repo_0"] = repo0
    return q


def _select_opencode_queries(info: Any) -> dict[str, Any]:
    counts = collections.Counter(s.repo_idx for s in info.sessions)
    target_repo_idx = sorted(counts.keys(), key=lambda i: (-counts[i], str(info.repos[i].path)))[0]
    target_sids = {s.session_id for s in info.sessions if s.repo_idx == target_repo_idx}
    conn = sqlite3.connect(str(info.db_path))
    per_sid: dict[str, list[str]] = collections.defaultdict(list)
    try:
        for sid, raw in conn.execute("SELECT session_id, data FROM part"):
            po = json.loads(raw)
            if po.get("type") == "text" and isinstance(po.get("text"), str) and po["text"].strip():
                per_sid[sid].append(po["text"][:2000])
    finally:
        conn.close()
    target_docs: list[str] = []
    all_docs: list[str] = []
    for sid, lst in per_sid.items():
        joined = "\n".join(lst)
        all_docs.append(joined)
        if sid in target_sids:
            target_docs.append(joined)
    repo0 = info.repos[target_repo_idx]
    q = _pick_queries_from_docs(target_docs, all_docs, repo0.symbols[0], f"Check {repo0.mod} state in {repo0.name}")
    q["repo_0"] = repo0
    return q


def benchmark_host(
    host_key: str,
    target_mib: float,
    runs: int,
    seed: int,
    rsvu_bin: Path,
    deja_bin: str,
    root_tmp: Path,
) -> dict[str, Any]:
    print(f"\n=== [{host_key.upper()}] Generating {target_mib:.1f} MiB corpus (seed={seed}) ===", flush=True)
    host_dir = root_tmp / host_key
    src_dir = host_dir / "corpus"
    clean_env = build_clean_env()

    if host_key == "claude":
        info = generate_claude_corpus(src_dir, target_mib, seed)
        fidelity = eval_claude_fidelity(src_dir)
        sel = _select_claude_queries(info)
        rsvu_host = "claude-code"
        deja_store = "claude"
        deja_src_root = info.projects_dir
        raw_mib = round(info.total_bytes / (1024.0 * 1024.0), 2)
        sessions_cnt = len(info.sessions)
        repos_cnt = len(info.repos)
    elif host_key == "cursor":
        info = generate_cursor_corpus(src_dir, target_mib, seed)
        fidelity = eval_cursor_fidelity(src_dir)
        sel = _select_cursor_queries(info)
        rsvu_host = "cursor"
        deja_store = "cursor"
        deja_src_root = info.user_dir
        raw_mib = round(info.total_payload_bytes / (1024.0 * 1024.0), 2)
        sessions_cnt = len(info.composers)
        repos_cnt = len(info.repos)
    elif host_key == "opencode":
        info = generate_opencode_corpus(src_dir, target_mib, seed)
        fidelity = eval_opencode_fidelity(src_dir)
        sel = _select_opencode_queries(info)
        rsvu_host = "opencode"
        deja_store = "opencode"
        deja_src_root = info.db_path
        raw_mib = round(info.total_payload_bytes / (1024.0 * 1024.0), 2)
        sessions_cnt = len(info.sessions)
        repos_cnt = len(info.repos)
    else:
        raise ValueError(f"Unknown host: {host_key}")

    if not fidelity["g1_pass"]:
        raise RuntimeError(f"{host_key} fidelity G1 failed: {fidelity}")
    repo_0 = sel["repo_0"]
    queries: list[str] = sel["queries"]
    prompt_text: str = sel["prompt_text"]

    # 1. Cold Build (N=1)
    print(f"  [{host_key}] S0 cold build (N=1)...", flush=True)
    rsvu_db = host_dir / "rsvu.db"
    empty_lcfg = host_dir / "empty_lcfg"
    empty_lidx = host_dir / "empty_lidx"
    empty_lcfg.mkdir(parents=True, exist_ok=True)
    empty_lidx.mkdir(parents=True, exist_ok=True)
    subprocess.run([str(rsvu_bin), "init-db", "--db", str(rsvu_db)], env=clean_env, check=True, stdout=subprocess.DEVNULL)
    subprocess.run(
        [
            str(rsvu_bin), "migrate-legacy-policy", "--db", str(rsvu_db),
            "--legacy-config-dir", str(empty_lcfg), "--legacy-index-dir", str(empty_lidx),
        ],
        env=clean_env, check=True, stdout=subprocess.DEVNULL,
    )
    cursor_source_id = "cursor-bench-global"
    opencode_source_id = "opencode-bench-db"
    if host_key == "claude":
        wall_sum = 0.0
        user_sum = 0.0
        sys_sum = 0.0
        peak_max = 0.0
        invocations = 0
        for s in info.sessions:
            rc_r, _, err_r, m_f = run_timed(
                [
                    str(rsvu_bin), "ingest-claude", "--db", str(rsvu_db),
                    "--jsonl", str(s.file_path), "--cwd", str(s.repo_path),
                    "--source-id", s.session_id,
                    "--mode", "offline", "--segment-turns", "32",
                ],
                env=clean_env,
                timeout=300.0,
            )
            if rc_r != 0:
                raise RuntimeError(f"rsvu ingest-claude failed on {s.file_path}: {err_r}")
            wall_sum += m_f["wall_ms"]
            user_sum += m_f["user_ms"]
            sys_sum += m_f["sys_ms"]
            peak_max = max(peak_max, m_f["peak_mib"])
            invocations += 1
        rsvu_cb_m = {
            "wall_ms": round(wall_sum, 3),
            "user_ms": round(user_sum, 3),
            "sys_ms": round(sys_sum, 3),
            "peak_mib": round(peak_max, 3),
        }
        rsvu_invocations = invocations
    elif host_key == "cursor":
        rc_r, out_r, err_r, rsvu_cb_m = run_timed(
            [
                str(rsvu_bin), "ingest-cursor", "--db", str(rsvu_db),
                "--cursor-db", str(info.global_db), "--source-id", cursor_source_id,
                "--mode", "offline", "--recent-turns", "32",
            ],
            env=clean_env,
            timeout=900.0,
        )
        if rc_r != 0:
            raise RuntimeError(f"rsvu ingest-cursor failed: {err_r}")
        if json.loads(out_r).get("outcome") != "Completed":
            raise RuntimeError(f"rsvu ingest-cursor did not complete: {out_r}")
        rsvu_invocations = 1
    else:
        rc_r, out_r, err_r, rsvu_cb_m = run_timed(
            [
                str(rsvu_bin), "ingest-opencode", "--db", str(rsvu_db),
                "--opencode-db", str(info.db_path), "--source-id", opencode_source_id,
                "--mode", "offline", "--recent-turns", "32",
            ],
            env=clean_env,
            timeout=900.0,
        )
        if rc_r != 0:
            raise RuntimeError(f"rsvu ingest-opencode failed: {err_r}")
        if json.loads(out_r).get("outcome") != "Completed":
            raise RuntimeError(f"rsvu ingest-opencode did not complete: {out_r}")
        rsvu_invocations = 1

    rsvu_counts = query_rsvu_counts(rsvu_db)
    deja_sbx = host_dir / "deja_sandbox"
    deja_idx = deja_sbx / "idx"
    deja_idx.mkdir(parents=True, exist_ok=True)
    deja_build_env = build_host_deja_env(deja_sbx, deja_idx, deja_store, deja_src_root, no_auto_index=False)
    rc_db, _, err_db, deja_cb_m = run_timed([deja_bin, "index", "--rebuild", "--quiet"], env=deja_build_env, timeout=900.0)
    if rc_db not in (0, 3):
        raise RuntimeError(f"deja {host_key} cold build failed rc={rc_db}: {err_db}")
    deja_env = build_host_deja_env(deja_sbx, deja_idx, deja_store, deja_src_root, no_auto_index=True)
    deja_idx_mib = round(dir_size_bytes(deja_idx) / (1024.0 * 1024.0), 3)

    # 2. Query & Hook Latency (S1_search, S2_hook_cold, S2_hook_warm)
    print(f"  [{host_key}] S1/S2 queries (N={runs})...", flush=True)
    rt_dir = host_dir / "rt"
    daemon, sock_path = start_daemon(rsvu_bin, rsvu_db, rt_dir, clean_env)
    audit_tmp = host_dir / "audit.json"
    fp_tmp = host_dir / "daemon_fp.json"
    r_s1, d_s1, r_s2c, d_s2c, r_s2w, d_s2w = [], [], [], [], [], []
    r_s2c_items: list[int] = []
    r_s2w_items: list[int] = []
    try:
        for i in range(runs + 1):
            q = queries[i % len(queries)]
            rc_r, out_r, err_r, m_r = run_timed_with_daemon(
                [
                    str(rsvu_bin), "search", "--socket", str(sock_path),
                    "--cwd", str(repo_0.path), "--host", rsvu_host,
                    "--session", f"{host_key}-s1-{i}", "--query", q,
                ],
                daemon_pid=daemon.pid, fp_json=fp_tmp, env=clean_env,
            )
            rc_d, out_d, err_d, m_d = run_timed([deja_bin, "search", "--json", "--project", repo_0.name, q], env=deja_env, cwd=repo_0.path)
            if rc_r != 0 or rc_d != 0:
                raise RuntimeError(f"{host_key} S1 failed rc_r={rc_r} ({err_r}) rc_d={rc_d} ({err_d})")
            r_hits = json.loads(out_r).get("hits") or []
            d_hits = json.loads(out_d).get("hits") or []
            if not r_hits or not d_hits:
                raise RuntimeError(f"{host_key} S1 empty hits query={q}: rsvu={len(r_hits)} deja={len(d_hits)}")
            if i > 0:
                r_s1.append(m_r)
                d_s1.append(m_d)

            clear_deja_ephemeral(deja_idx)
            audit_tmp.unlink(missing_ok=True)
            rc_r, _, err_r, m_rc = run_timed(
                [
                    str(rsvu_bin), "hook-prompt", "--db", str(rsvu_db),
                    "--cwd", str(repo_0.path), "--host", rsvu_host,
                    "--session", f"{host_key}-s2c-{i}", "--prompt", prompt_text, "--audit-json", str(audit_tmp),
                ],
                env=clean_env,
            )
            dj_payload = json.dumps({"prompt": prompt_text, "session_id": f"s2c-{i}", "cwd": str(repo_0.path), "harness": deja_store}, ensure_ascii=False)
            rc_d, _, err_d, m_dc = run_timed([deja_bin, "hook-prompt"], env=deja_env, cwd=repo_0.path, stdin_text=dj_payload)
            if rc_r != 0 or rc_d != 0:
                raise RuntimeError(f"{host_key} S2 cold failed rc_r={rc_r} ({err_r}) rc_d={rc_d} ({err_d})")
            aud_c = json.loads(audit_tmp.read_text(encoding="utf-8"))
            if aud_c.get("degraded_reason") is not None:
                raise RuntimeError(f"{host_key} S2 cold rsvu audit degraded: {aud_c}")
            if i > 0:
                r_s2c.append(m_rc)
                d_s2c.append(m_dc)
                r_s2c_items.append(int(aud_c.get("items_returned", 0)))

            audit_tmp.unlink(missing_ok=True)
            rc_r, _, err_r, m_rw = run_timed_with_daemon(
                [
                    str(rsvu_bin), "hook-prompt", "--socket", str(sock_path),
                    "--cwd", str(repo_0.path), "--host", rsvu_host,
                    "--session", f"{host_key}-s2w-{i}", "--prompt", prompt_text, "--audit-json", str(audit_tmp),
                ],
                daemon_pid=daemon.pid, fp_json=fp_tmp, env=clean_env,
            )
            rc_d, _, err_d, m_dw = run_timed([deja_bin, "hook-prompt"], env=deja_env, cwd=repo_0.path, stdin_text=dj_payload)
            if rc_r != 0 or rc_d != 0:
                raise RuntimeError(f"{host_key} S2 warm failed rc_r={rc_r} rc_d={rc_d}")
            aud_w = json.loads(audit_tmp.read_text(encoding="utf-8"))
            if aud_w.get("degraded_reason") is not None:
                raise RuntimeError(f"{host_key} S2 warm rsvu audit degraded: {aud_w}")
            if i > 0:
                r_s2w.append(m_rw)
                d_s2w.append(m_dw)
                r_s2w_items.append(int(aud_w.get("items_returned", 0)))
    finally:
        stop_daemon(daemon, sock_path)

    # 3. Incremental Sync (S4_incremental in-place on S0 sources, preserving exact paths, inodes & source_ids)
    print(f"  [{host_key}] S4 incremental sync (N={runs})...", flush=True)
    r_s4, d_s4 = [], []
    r_s4_upserted: list[int] = []
    if host_key == "claude":
        orig_ino = info.active_session.file_path.stat().st_ino
        prev_offset = info.active_session.file_path.stat().st_size
        cur_turn = info.active_session.turns
    elif host_key == "cursor":
        cur_bubble = info.active_composer.bubbles
    else:
        cur_msg = info.active_session.messages
        cur_part = info.active_session.parts + 100

    for it in range(runs + 1):
        if host_key == "claude":
            append_claude_turns(
                info.active_session.file_path, repo_0, info.active_session.session_id, 4, cur_turn, seed + 8000 + it,
            )
            if info.active_session.file_path.stat().st_ino != orig_ino:
                raise RuntimeError(f"claude S4 inode changed unexpectedly for {info.active_session.file_path}")
            cur_turn += 4
            rc_r, out_r4, err_r, m_r4 = run_timed(
                [
                    str(rsvu_bin), "ingest-claude", "--db", str(rsvu_db),
                    "--jsonl", str(info.active_session.file_path),
                    "--cwd", str(info.active_session.repo_path),
                    "--source-id", info.active_session.session_id,
                    "--mode", "online",
                ],
                env=clean_env,
            )
            if rc_r != 0:
                raise RuntimeError(f"claude S4 failed rc={rc_r}: {err_r}")
            rep4 = json.loads(out_r4)
            upserted = int(rep4.get("messages_upserted", 0))
            if (
                rep4.get("reconciled") is not False
                or int(rep4.get("committed_offset", 0)) <= prev_offset
                or not (1 <= upserted <= 24)
                or int(rep4.get("messages_deleted", 0)) != 0
            ):
                raise RuntimeError(f"claude S4 failed strict incremental check: {rep4}")
            prev_offset = int(rep4["committed_offset"])
        elif host_key == "cursor":
            append_cursor_bubbles(
                info.global_db, info.active_composer.composer_id, repo_0, 4, cur_bubble, seed + 8000 + it,
            )
            cur_bubble += 4
            rc_r, out_r4, err_r, m_r4 = run_timed(
                [
                    str(rsvu_bin), "ingest-cursor", "--db", str(rsvu_db),
                    "--cursor-db", str(info.global_db),
                    "--source-id", cursor_source_id,
                    "--mode", "online",
                ],
                env=clean_env,
            )
            if rc_r != 0:
                raise RuntimeError(f"cursor S4 failed rc={rc_r}: {err_r}")
            rep4 = json.loads(out_r4)
            upserted = int(rep4.get("messages_upserted", 0))
            if (
                rep4.get("outcome") != "Completed"
                or not (1 <= upserted <= 8)
                or int(rep4.get("messages_deleted", 0)) != 0
            ):
                raise RuntimeError(f"cursor S4 failed strict incremental check: {rep4}")
        else:
            append_opencode_parts(
                info.db_path, info.active_session.session_id, repo_0, 4, cur_msg, cur_part, seed + 8000 + it,
            )
            cur_msg += 4
            cur_part += 32
            rc_r, out_r4, err_r, m_r4 = run_timed(
                [
                    str(rsvu_bin), "ingest-opencode", "--db", str(rsvu_db),
                    "--opencode-db", str(info.db_path),
                    "--source-id", opencode_source_id,
                    "--mode", "online",
                ],
                env=clean_env,
            )
            if rc_r != 0:
                raise RuntimeError(f"opencode S4 failed rc={rc_r}: {err_r}")
            rep4 = json.loads(out_r4)
            upserted = int(rep4.get("messages_upserted", 0))
            if (
                rep4.get("outcome") != "Completed"
                or not (1 <= upserted <= 32)
                or int(rep4.get("messages_deleted", 0)) != 0
            ):
                raise RuntimeError(f"opencode S4 failed strict incremental check: {rep4}")

        rc_d, _, err_d, m_d4 = run_timed([deja_bin, "index", "--quiet"], env=deja_build_env)
        if rc_d not in (0, 3):
            raise RuntimeError(f"{host_key} S4 deja failed rc_d={rc_d} ({err_d})")
        if it > 0:
            r_s4.append(m_r4)
            d_s4.append(m_d4)
            r_s4_upserted.append(upserted)

    return {
        "host": rsvu_host,
        "corpus": {
            "target_mib": target_mib,
            "raw_payload_mib": raw_mib,
            "repos": repos_cnt,
            "sessions": sessions_cnt,
            "rsvu_cli_invocations_cold_build": rsvu_invocations,
        },
        "fidelity": fidelity,
        "selected_queries": {"queries": queries, "prompt_len_chars": len(prompt_text)},
        "s0_cold_build": {
            "rsvu": {**summarize_metrics([rsvu_cb_m]), "db_mib": round(rsvu_counts["total_disk_bytes"] / (1024 * 1024), 3), **rsvu_counts},
            "deja_v0255": {**summarize_metrics([deja_cb_m]), "index_mib": deja_idx_mib},
        },
        "s1_search": {"rsvu_ipc": summarize_metrics(r_s1), "deja_v0255": summarize_metrics(d_s1)},
        "s2_hook_cold": {
            "rsvu_standalone": {**summarize_metrics(r_s2c), "items_p50": percentile(r_s2c_items, 50.0)},
            "deja_v0255": summarize_metrics(d_s2c),
        },
        "s2_hook_warm": {
            "rsvu_ipc": {**summarize_metrics(r_s2w), "items_p50": percentile(r_s2w_items, 50.0)},
            "deja_v0255": summarize_metrics(d_s2w),
        },
        "s4_incremental": {
            "rsvu_cli_online": {**summarize_metrics(r_s4), "messages_upserted_p50": percentile(r_s4_upserted, 50.0)},
            "deja_v0255": summarize_metrics(d_s4),
        },
    }


def write_markdown_report(summary: dict[str, Any], out_path: Path) -> None:
    lines = [
        "# 多宿主公开统计校准基准评测报告（Claude Code / Cursor / OpenCode：`rsvu` vs `déjà vu v0.25.5`）",
        "",
        f"- **生成时间 (UTC)**: {summary['generated_at_utc']}",
        f"- **平台**: `{summary['platform']}` | **Seed**: `{summary['seed']}` | **重复次数 N**: `{summary['runs']}`",
        "- **测量口径**: `--release --locked`；IPC 延迟/内存严格按 `CLI + shared daemon` 同口径累加，未省略任何守护进程常驻占用。",
        "",
        "> **诚实边界说明 (V1 Scope Boundaries)**:",
        "> 1. **Claude Code 批导入 (`DRS-214`)**：V1 暂未提供 `ingest-claude-dir`，冷建库按每会话文件调用 `rsvu ingest-claude` 实测汇总，因此在多文件冷全量构建耗时上包含多次进程启动开销；增量 Hook 同步（`S4_incremental`）为单文件增量，仅调用 1 次。",
        "> 2. **OpenCode v2 Schema (`DRS-212`)**：`rsvu` V1 `ingest-opencode` 实现的是 OpenCode v1 SQLite Schema（`project`/`session`/`message`/`part`），本地新版 OpenCode v2（`session_v2`/`session_message`/`session_part`）对齐已在 `DRS-212` 跟踪；本评测从本地 OpenCode 实库提取统计分布比例并在 v1 共享 Schema 上执行双工具同库对比。",
        "",
        "| 宿主 | 语料规模 | 场景 | `rsvu` P50 (ms) | `rsvu` P95 (ms) | `rsvu` Peak (MiB) | `deja` P50 (ms) | `deja` P95 (ms) | `deja` Peak (MiB) |",
        "| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for hk, res in summary["hosts"].items():
        sc = f"{res['corpus']['raw_payload_mib']:.1f} MiB ({res['corpus']['sessions']} sess)"
        rows = [
            ("`S0_cold_build`", res["s0_cold_build"]["rsvu"], res["s0_cold_build"]["deja_v0255"]),
            ("`S1_search` (IPC)", res["s1_search"]["rsvu_ipc"], res["s1_search"]["deja_v0255"]),
            ("`S2_hook_cold`", res["s2_hook_cold"]["rsvu_standalone"], res["s2_hook_cold"]["deja_v0255"]),
            ("`S2_hook_warm` (IPC)", res["s2_hook_warm"]["rsvu_ipc"], res["s2_hook_warm"]["deja_v0255"]),
            ("`S4_incremental`", res["s4_incremental"]["rsvu_cli_online"], res["s4_incremental"]["deja_v0255"]),
        ]
        for label, rm, dm in rows:
            lines.append(
                f"| `{hk}` | {sc} | {label} | {rm['wall_ms_p50']:.2f} | {rm['wall_ms_p95']:.2f} | {rm['peak_mib_max']:.2f} | "
                f"{dm['wall_ms_p50']:.2f} | {dm['wall_ms_p95']:.2f} | {dm['peak_mib_max']:.2f} |"
            )
    out_path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def main() -> None:
    ap = argparse.ArgumentParser(description="Run calibrated multi-host rsvu vs deja benchmark")
    ap.add_argument("--claude-mib", type=float, default=256.0)
    ap.add_argument("--cursor-mib", type=float, default=128.0)
    ap.add_argument("--opencode-mib", type=float, default=64.0)
    ap.add_argument("--runs", type=int, default=20)
    ap.add_argument("--seed", type=int, default=20260417)
    ap.add_argument("--hosts", type=str, default="claude,cursor,opencode")
    ap.add_argument("--out-dir", type=Path, default=REPO_ROOT / "baselines" / "multihost_scale")
    ap.add_argument("--dry-run-smoke", action="store_true")
    args = ap.parse_args()

    if args.dry_run_smoke:
        scales = {"claude": 12.0, "cursor": 8.0, "opencode": 6.0}
        runs = 2
    else:
        scales = {"claude": args.claude_mib, "cursor": args.cursor_mib, "opencode": args.opencode_mib}
        runs = args.runs

    rsvu_bin = REPO_ROOT / "target" / "release" / "rsvu"
    if not rsvu_bin.is_file():
        raise SystemExit(f"Missing release binary {rsvu_bin}; run `RUSTUP_TOOLCHAIN=1.100.1 cargo build --release --locked`")
    deja_bin = shutil.which("deja") or "deja"

    selected_hosts = [h.strip().lower() for h in args.hosts.split(",") if h.strip()]
    results: dict[str, Any] = {}
    with tempfile.TemporaryDirectory(dir="/tmp", prefix="rsvum_") as td:
        root_tmp = Path(td)
        for hk in selected_hosts:
            results[hk] = benchmark_host(hk, scales[hk], runs, args.seed, rsvu_bin, deja_bin, root_tmp)

    summary = {
        "schema_version": 1,
        "generated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "platform": f"{platform.system()} {platform.machine()}",
        "seed": args.seed,
        "runs": runs,
        "dry_run_smoke": bool(args.dry_run_smoke),
        "hosts": results,
    }

    if args.dry_run_smoke:
        print("\n[SMOKE] Multi-host dry-run passed cleanly:", json.dumps(summary, indent=2, ensure_ascii=False)[:1800])
        return

    args.out_dir.mkdir(parents=True, exist_ok=True)
    json_p = args.out_dir / "multihost_realistic_summary.json"
    md_p = args.out_dir / "multihost_realistic_report.md"
    json_p.write_text(json.dumps(summary, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    write_markdown_report(summary, md_p)
    print(f"\nArchived {json_p} and {md_p}")


if __name__ == "__main__":
    main()
