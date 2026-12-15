#!/usr/bin/env python3
"""Collect DRS-195 (Stage 0.2) v0.25.5 baseline telemetry, 9.19s attribution, and public oracle snapshots."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import platform
import re
import shutil
import subprocess
import tempfile
import time
import xml.etree.ElementTree as ET
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from drs195_report import assert_clean_outputs, build_summary_and_report, percentile


TIME_REAL_RE = re.compile(r"([0-9]+(?:\.[0-9]+)?)\s+real\s+([0-9]+(?:\.[0-9]+)?)\s+user\s+([0-9]+(?:\.[0-9]+)?)\s+sys")
TIME_FP_RE = re.compile(r"([0-9]+)\s+peak memory footprint")


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        while chunk := f.read(1024 * 1024):
            h.update(chunk)
    return h.hexdigest()


def verify_frozen_corpora(repo_root: Path, private_root: Path) -> tuple[bool, str]:
    """Verify both public and private frozen datasets without mutating them."""
    pub = subprocess.run(
        ["bash", str(repo_root / "scripts/frozen/verify_frozen_v1.sh")],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    if pub.returncode != 0:
        raise RuntimeError(f"Public frozen verification failed:\n{pub.stderr}\n{pub.stdout}")
    m_root = re.search(r"tree_root_sha256=([0-9a-f]{64})", pub.stdout)
    tree_root = m_root.group(1) if m_root else ""

    priv_sha = subprocess.run(
        ["shasum", "-a", "256", "-c", "SHA256SUMS"],
        cwd=private_root,
        capture_output=True,
        text=True,
        check=False,
    )
    if priv_sha.returncode != 0:
        raise RuntimeError(f"Private SHA256SUMS failed:\n{priv_sha.stderr}\n{priv_sha.stdout}")
    manifest = json.loads((private_root / "manifest.sha256.json").read_text(encoding="utf-8"))
    if len(manifest.get("files", [])) != 2524:
        raise RuntimeError(f"Unexpected private file count: {len(manifest.get('files', []))}")
    return True, tree_root


def clone_cow(src: Path, dst: Path) -> None:
    subprocess.run(["cp", "-cR", str(src), str(dst)], check=True)


def clone_private_index(private_root: Path, idx_parent: Path, *, keep_experience: bool = True) -> Path:
    idx_parent.mkdir(parents=True, exist_ok=True)
    db_dst = idx_parent / "index-v114.db"
    clone_cow(private_root / "index-v114.db", db_dst)
    for f in private_root.glob("index-v114.db.*"):
        subprocess.run(["cp", "-c", str(f), str(idx_parent / f.name)], check=True)
    subprocess.run(["chmod", "-R", "u+w", str(idx_parent)], check=True)
    if not keep_experience:
        (db_dst / "experience.gob").unlink(missing_ok=True)
    return db_dst


def prepare_frozen_codex_inputs(private_root: Path, dst_codex_root: Path) -> Path:
    """Materialize isolated frozen Codex JSONL inputs without reading live user stores."""
    src_dir = private_root / "real_codex_sessions"
    required = ("session_01.jsonl", "session_02.jsonl", "session_03.jsonl")
    sess_dir = dst_codex_root / "sessions/2026/12/15"
    sess_dir.mkdir(parents=True, exist_ok=True)
    for name in required:
        src = src_dir / name
        if not src.is_file():
            raise RuntimeError(f"Missing frozen private Codex input: {src}")
        subprocess.run(["cp", "-c", str(src), str(sess_dir / f"rollout-frozen-{name}")], check=True)
    subprocess.run(["chmod", "-R", "u+w", str(dst_codex_root)], check=True)
    return dst_codex_root


def build_isolated_env(
    sandbox: Path,
    idx_dir: Path,
    *,
    home_dir: Path,
    no_auto_index: bool = True,
    codex_root: Path | None = None,
    trace_jsonl: Path | None = None,
) -> dict[str, str]:
    env = dict(os.environ)
    for k in list(env):
        if k.startswith("DEJA_") or k in ("CODEX_HOME", "XDG_CACHE_HOME", "XDG_DATA_HOME", "XDG_CONFIG_HOME", "RSVU_TRACE_JSONL"):
            env.pop(k, None)
    env["HOME"] = str(home_dir)
    cache_d = sandbox / "xdg_cache"
    data_d = sandbox / "xdg_data"
    cfg_d = sandbox / "xdg_config"
    cache_d.mkdir(parents=True, exist_ok=True)
    data_d.mkdir(parents=True, exist_ok=True)
    cfg_d.mkdir(parents=True, exist_ok=True)
    env["XDG_CACHE_HOME"] = str(cache_d)
    env["XDG_DATA_HOME"] = str(data_d)
    env["XDG_CONFIG_HOME"] = str(cfg_d)
    env["DEJA_INDEX_DIR"] = str(idx_dir)
    if no_auto_index:
        env["DEJA_NO_AUTO_INDEX"] = "1"
    if codex_root is not None:
        env["DEJA_CODEX_ROOT"] = str(codex_root)
        env["CODEX_HOME"] = str(codex_root)
        env["DEJA_STORES"] = "codex"
    if trace_jsonl is not None:
        env["RSVU_TRACE_JSONL"] = str(trace_jsonl)
    return env


def run_timed(
    cmd: list[str],
    *,
    env: dict[str, str],
    cwd: Path | None = None,
    stdin_text: str | None = None,
    timeout: float = 120.0,
) -> tuple[int, str, dict[str, float], bool]:
    full_cmd = ["/usr/bin/time", "-l", *cmd]
    t0 = time.perf_counter()
    try:
        res = subprocess.run(
            full_cmd,
            env=env,
            cwd=cwd,
            input=stdin_text,
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )
    except subprocess.TimeoutExpired:
        return 124, "", {"wall_ms": timeout * 1000.0, "user_ms": 0.0, "sys_ms": 0.0, "peak_mib": 0.0}, True
    wall_py = (time.perf_counter() - t0) * 1000.0
    m_time = TIME_REAL_RE.search(res.stderr)
    m_fp = TIME_FP_RE.search(res.stderr)
    wall_ms = float(m_time.group(1)) * 1000.0 if m_time else wall_py
    user_ms = float(m_time.group(2)) * 1000.0 if m_time else 0.0
    sys_ms = float(m_time.group(3)) * 1000.0 if m_time else 0.0
    peak_mib = (float(m_fp.group(1)) / (1024.0 * 1024.0)) if m_fp else 0.0
    return res.returncode, res.stdout, {
        "wall_ms": round(wall_ms, 3),
        "user_ms": round(user_ms, 3),
        "sys_ms": round(sys_ms, 3),
        "peak_mib": round(peak_mib, 3),
    }, False


def parse_json_stdout(raw: str) -> Any:
    raw = raw.strip()
    if not raw:
        return None
    for idx, ch in enumerate(raw):
        if ch in "{[":
            try:
                return json.loads(raw[idx:])
            except json.JSONDecodeError:
                pass
    return None


def scrub_text(s: str, replacements: list[tuple[str, str]]) -> str:
    out = s
    for old, new in replacements:
        if old:
            out = out.replace(old, new)
    return out


def scrub_obj(obj: Any, replacements: list[tuple[str, str]]) -> Any:
    if isinstance(obj, str):
        return scrub_text(obj, replacements)
    if isinstance(obj, list):
        return [scrub_obj(item, replacements) for item in obj]
    if isinstance(obj, dict):
        return {k: scrub_obj(v, replacements) for k, v in obj.items()}
    return obj


def assert_ok_sample(
    label: str,
    rc: int,
    timed_out: bool,
    metrics: dict[str, float],
    *,
    allowed_rcs: tuple[int, ...] = (0,),
) -> None:
    if timed_out:
        raise RuntimeError(f"{label} timed out")
    if rc not in allowed_rcs:
        raise RuntimeError(f"{label} failed with exit_code={rc}")
    if metrics.get("peak_mib", 0.0) <= 0.0:
        raise RuntimeError(f"{label} produced invalid peak_mib={metrics.get('peak_mib')}")


def collect_public_oracles(
    *,
    repo_root: Path,
    official_bin: str,
    out_dir: Path,
) -> dict[str, Any]:
    """Build isolated index over fixtures/frozen/v1 and capture v0.25.5 oracle snapshots."""
    frozen = repo_root / "fixtures/frozen/v1"
    topo = json.loads((frozen / "workspaces/topology.json").read_text(encoding="utf-8"))

    with tempfile.TemporaryDirectory(prefix="rsvu_pub_oracle_", ignore_cleanup_errors=True) as td:
        tmp = Path(td)
        pub_home = tmp / "home"
        pub_home.mkdir()
        ws_root = tmp / "ws"
        subprocess.run(["bash", str(frozen / "workspaces/materialize_git_skeleton.sh"), str(ws_root)], check=True)
        (ws_root / "scratch/adhoc_scripts").mkdir(parents=True, exist_ok=True)
        noise_root = ws_root / "noise_org"
        for i in range(1, 4):
            (noise_root / f"unrelated_proj_10{i}").mkdir(parents=True, exist_ok=True)
        for i in range(1, 13):
            (noise_root / f"unrelated_proj_5{i:02d}").mkdir(parents=True, exist_ok=True)

        codex_root = tmp / "codex_root"
        sess_root = codex_root / "sessions"
        sess_root.mkdir(parents=True)

        long_dir = sess_root / "project_a/long_sessions"
        long_dir.mkdir(parents=True, exist_ok=True)
        long_base = (frozen / "sources/codex/project_a/long_sessions/sess_a_long_base.jsonl").read_text(encoding="utf-8")
        long_app = (frozen / "sources/codex/project_a/long_sessions/sess_a_long_appends.jsonl").read_text(encoding="utf-8")
        combined_long = (long_base + long_app).replace("/workspace/", f"{ws_root}/")
        (long_dir / "rollout-sess_a_long.jsonl").write_text(combined_long, encoding="utf-8")

        for src in sorted((frozen / "sources/codex").rglob("*.jsonl")):
            rel = src.relative_to(frozen / "sources/codex")
            if rel.name in ("sess_a_long_base.jsonl", "sess_a_long_appends.jsonl"):
                continue
            dst = sess_root / rel.parent / f"rollout-{rel.name}"
            dst.parent.mkdir(parents=True, exist_ok=True)
            dst.write_text(src.read_text(encoding="utf-8").replace("/workspace/", f"{ws_root}/"), encoding="utf-8")

        idx_dir = tmp / "idx/index.db"
        idx_dir.parent.mkdir(parents=True, exist_ok=True)
        env = build_isolated_env(tmp, idx_dir, home_dir=pub_home, no_auto_index=True, codex_root=codex_root)
        subprocess.run([official_bin, "index", "--rebuild", "--quiet"], env=env, check=True)

        repls = [(str(ws_root), "/workspace"), (str(codex_root), "/frozen/codex_root"), (str(tmp), "/tmp/rsvu-oracle")]

        def clear_hook_ephemeral() -> None:
            for p in idx_dir.parent.glob("index.db.hookcache*"):
                p.unlink(missing_ok=True)
            for p in idx_dir.parent.glob("index.db.seen*"):
                p.unlink(missing_ok=True)
            for p in idx_dir.glob("*seen*"):
                p.unlink(missing_ok=True)

        pos_rows = [json.loads(line) for line in (frozen / "oracles/positive_queries.jsonl").read_text(encoding="utf-8").splitlines() if line.strip()]
        search_out: list[str] = []
        hook_out: list[str] = []
        top5_match_count = 0
        hook_non_empty = 0

        for q in pos_rows:
            rel_path = topo["workspaces"][q["workspace_key"]]["rel_path"]
            cwd = ws_root / rel_path
            rc, stdout, metrics, timed_out = run_timed([official_bin, "--json", q["prompt"]], env=env, cwd=cwd, timeout=20.0)
            assert_ok_sample(f"public oracle search {q['query_id']}", rc, timed_out, metrics)
            parsed = parse_json_stdout(stdout) or {}
            hits = parsed.get("hits", [])[:5]
            san_hits = [scrub_obj(h, repls) for h in hits]
            hit_blob = json.dumps(san_hits, ensure_ascii=False)
            concepts_ok = all(c in hit_blob for dec in q.get("expected_top5_decisions", []) for c in dec.get("must_contain_concepts", []))
            if san_hits and concepts_ok:
                top5_match_count += 1
            search_out.append(json.dumps({
                "query_id": q["query_id"],
                "workspace_key": q["workspace_key"],
                "wall_ms": metrics["wall_ms"],
                "timed_out": timed_out,
                "exit_code": rc,
                "total": parsed.get("total", 0),
                "top5_concept_match": bool(hits and concepts_ok),
                "top5": san_hits,
            }, ensure_ascii=False))

            clear_hook_ephemeral()
            payload = json.dumps({
                "prompt": q["prompt"],
                "session_id": f"oracle-pos-{q['query_id']}",
                "cwd": str(cwd),
                "harness": "codex",
            }, ensure_ascii=False)
            rc_h, stdout_h, metrics_h, to_h = run_timed(
                [official_bin, "hook-prompt"], env=env, cwd=cwd, stdin_text=payload, timeout=15.0
            )
            parsed_h = parse_json_stdout(stdout_h) or {}
            ctx = str(parsed_h.get("hookSpecificOutput", {}).get("additionalContext", "") or stdout_h.strip())
            ctx_clean = scrub_text(ctx, repls)
            if ctx_clean:
                hook_non_empty += 1
            hook_out.append(json.dumps({
                "query_id": q["query_id"],
                "workspace_key": q["workspace_key"],
                "wall_ms": metrics_h["wall_ms"],
                "timed_out": to_h,
                "exit_code": rc_h,
                "injected_non_empty": bool(ctx_clean),
                "additional_context": ctx_clean,
            }, ensure_ascii=False))

        mis_rows = [json.loads(line) for line in (frozen / "oracles/legacy_misjudgments.jsonl").read_text(encoding="utf-8").splitlines() if line.strip()]
        mis_out: list[str] = []
        for m in mis_rows:
            rel_path = topo["workspaces"][m["workspace_key"]]["rel_path"]
            cwd = ws_root / rel_path
            clear_hook_ephemeral()
            payload = json.dumps({
                "prompt": f"关于 {m['trigger_source']} 第 {m['trigger_turn_seq']} 轮：{m['raw_input_excerpt'][:120]}",
                "session_id": f"oracle-mis-{m['case_id']}",
                "cwd": str(cwd),
                "harness": "codex",
            }, ensure_ascii=False)
            rc_h, stdout_h, metrics_h, _ = run_timed([official_bin, "hook-prompt"], env=env, cwd=cwd, stdin_text=payload, timeout=15.0)
            parsed_h = parse_json_stdout(stdout_h) or {}
            ctx = scrub_text(str(parsed_h.get("hookSpecificOutput", {}).get("additionalContext", "") or stdout_h.strip()), repls)
            rc_s, stdout_s, _, _ = run_timed([official_bin, "--json", m["raw_input_excerpt"][:80]], env=env, cwd=cwd, timeout=15.0)
            parsed_s = parse_json_stdout(stdout_s) or {}
            mis_out.append(json.dumps({
                "case_id": m["case_id"],
                "category": m["category"],
                "hook_exit_code": rc_h,
                "hook_wall_ms": metrics_h["wall_ms"],
                "hook_injected_non_empty": bool(ctx),
                "hook_context": ctx,
                "search_exit_code": rc_s,
                "search_total": parsed_s.get("total", 0),
            }, ensure_ascii=False))

        neg_rows = [json.loads(line) for line in (frozen / "oracles/negative_tasks.jsonl").read_text(encoding="utf-8").splitlines() if line.strip()]
        neg_out: list[str] = []
        neg_false_inj = 0
        neg_timeouts = 0
        for neg in neg_rows:
            rel_path = topo["workspaces"][neg["workspace_key"]]["rel_path"]
            cwd = ws_root / rel_path
            clear_hook_ephemeral()
            payload = json.dumps({
                "prompt": neg["prompt"],
                "session_id": neg["simulated_session_id"],
                "cwd": str(cwd),
                "harness": "codex",
            }, ensure_ascii=False)
            rc_n, stdout_n, metrics_n, to_n = run_timed(
                [official_bin, "hook-prompt"], env=env, cwd=cwd, stdin_text=payload, timeout=10.0
            )
            parsed_n = parse_json_stdout(stdout_n) or {}
            ctx_n = scrub_text(str(parsed_n.get("hookSpecificOutput", {}).get("additionalContext", "") or stdout_n.strip()), repls)
            if ctx_n:
                neg_false_inj += 1
            if to_n:
                neg_timeouts += 1
            neg_out.append(json.dumps({
                "task_id": neg["task_id"],
                "stratum": neg["stratum"],
                "workspace_key": neg["workspace_key"],
                "exit_code": rc_n,
                "wall_ms": metrics_n["wall_ms"],
                "timed_out": to_n,
                "injected_non_empty": bool(ctx_n),
                "injected_bytes": len(ctx_n.encode("utf-8")),
            }, ensure_ascii=False))

    search_out_path = out_dir / "search_outputs.jsonl"
    search_out_path.write_text("\n".join(search_out) + "\n", encoding="utf-8")
    (out_dir / "hook_prompt_outputs.jsonl").write_text("\n".join(hook_out) + "\n", encoding="utf-8")
    (out_dir / "misjudgment_observations.jsonl").write_text("\n".join(mis_out) + "\n", encoding="utf-8")
    (out_dir / "negative_task_observations.jsonl").write_text("\n".join(neg_out) + "\n", encoding="utf-8")

    # Verify serialized search_outputs.jsonl itself preserves all evidence needed for concept matching.
    saved_rows = [json.loads(line) for line in search_out_path.read_text(encoding="utf-8").splitlines() if line.strip()]
    roundtrip_matches = 0
    for q, saved in zip(pos_rows, saved_rows, strict=True):
        top5 = saved.get("top5", [])
        blob = json.dumps(top5, ensure_ascii=False)
        ok = bool(top5) and all(
            c in blob
            for dec in q.get("expected_top5_decisions", [])
            for c in dec.get("must_contain_concepts", [])
        )
        if ok != bool(saved.get("top5_concept_match")):
            raise RuntimeError(f"Serialized search_outputs.jsonl evidence mismatch for {q['query_id']}")
        if ok:
            roundtrip_matches += 1
    if roundtrip_matches != top5_match_count:
        raise RuntimeError(f"Roundtrip top5_match_count mismatch: {roundtrip_matches} != {top5_match_count}")

    return {
        "positive_total": len(pos_rows),
        "search_top5_concept_match_count": top5_match_count,
        "hook_non_empty_count": hook_non_empty,
        "misjudgment_total": len(mis_rows),
        "negative_total": len(neg_rows),
        "negative_false_injections": neg_false_inj,
        "negative_false_injection_rate_pct": round(neg_false_inj / max(len(neg_rows), 1) * 100.0, 2),
        "negative_timeouts": neg_timeouts,
    }


def discover_private_projects(private_root: Path, official_bin: str) -> tuple[str, str]:
    """Dynamically pick 2 distinct projects from the private index without saving them to disk."""
    with tempfile.TemporaryDirectory(prefix="rsvu_proj_disc_", ignore_cleanup_errors=True) as td:
        tmp = Path(td)
        home_d = tmp / "home"
        home_d.mkdir()
        idx_dir = clone_private_index(private_root, tmp / "idx", keep_experience=True)
        env = build_isolated_env(tmp, idx_dir, home_dir=home_d, no_auto_index=True)
        projs: list[str] = []
        for term in ("sqlite", "the", "error"):
            res = subprocess.run([official_bin, "--json", "--all", term], env=env, capture_output=True, text=True, check=False)
            data = parse_json_stdout(res.stdout) or {}
            for h in data.get("hits", []):
                p = str(h.get("session", {}).get("project", "")).strip()
                if p and p != "-" and "/" not in p and p not in projs:
                    projs.append(p)
                if len(projs) >= 2:
                    return projs[0], projs[1]
            for h in data.get("hits", []):
                p = str(h.get("session", {}).get("project", "")).strip()
                if p and p != "-" and p not in projs:
                    projs.append(p)
                if len(projs) >= 2:
                    return projs[0], projs[1]
    raise RuntimeError("Could not discover 2 distinct projects in private snapshot")


def collect_xctrace_profile(private_root: Path, target_bin: str) -> list[dict[str, Any]]:
    """Run one xcrun xctrace Time Profiler sample on isolated frozen Cond_NoExp."""
    with tempfile.TemporaryDirectory(prefix="rsvu_xctrace_", ignore_cleanup_errors=True) as td:
        tmp = Path(td)
        home_d = tmp / "home"
        home_d.mkdir()
        codex_d = prepare_frozen_codex_inputs(private_root, tmp / "codex_root")
        idx_dir = clone_private_index(private_root, tmp / "idx", keep_experience=False)
        env = build_isolated_env(tmp, idx_dir, home_dir=home_d, no_auto_index=False, codex_root=codex_d)
        trace_path = tmp / "tp.trace"
        xml_path = tmp / "tp.xml"
        cmd = [
            "xcrun", "xctrace", "record", "--template", "Time Profiler",
            "--output", str(trace_path), "--no-prompt",
        ]
        for k in (
            "HOME",
            "XDG_CACHE_HOME",
            "XDG_DATA_HOME",
            "XDG_CONFIG_HOME",
            "DEJA_INDEX_DIR",
            "DEJA_CODEX_ROOT",
            "CODEX_HOME",
            "DEJA_STORES",
        ):
            cmd.extend(["--env", f"{k}={env[k]}"])
        cmd.extend(["--launch", "--", target_bin, "index", "--quiet"])
        rec = subprocess.run(cmd, capture_output=True, text=True, check=False)
        if rec.returncode != 0 or not trace_path.exists():
            return []
        exp = subprocess.run(
            ["xcrun", "xctrace", "export", "--input", str(trace_path), "--xpath", '/trace-toc/run[@number="1"]/data/table[@schema="time-profile"]', "-o", str(xml_path)],
            capture_output=True, text=True, check=False,
        )
        if exp.returncode != 0 or not xml_path.exists():
            return []
        root = ET.parse(xml_path).getroot()
        syms = {el.attrib["id"]: el.attrib.get("name", "") for el in root.iter("frame") if "id" in el.attrib and "name" in el.attrib}
        weights = {el.attrib["id"]: int(el.text) for el in root.iter("weight") if "id" in el.attrib and el.text and el.text.isdigit()}
        backtraces: dict[str, str] = {}

        def first_frame_name(bt_el: ET.Element) -> str:
            for fr in bt_el.findall("frame"):
                nm = fr.attrib.get("name") or syms.get(fr.attrib.get("ref", ""), "")
                if nm and not nm.startswith("0x") and nm != "_sigtramp":
                    return nm
            return ""

        for bt_el in root.iter("tagged-backtrace"):
            if "id" in bt_el.attrib:
                backtraces[bt_el.attrib["id"]] = first_frame_name(bt_el)

        counts: Counter[str] = Counter()
        for row in root.iter("row"):
            w = 1
            wt_el = row.find("weight")
            if wt_el is not None:
                if wt_el.text and wt_el.text.isdigit():
                    w = int(wt_el.text)
                elif "ref" in wt_el.attrib:
                    w = weights.get(wt_el.attrib["ref"], 1)
            bt = row.find("tagged-backtrace")
            if bt is None:
                continue
            leaf = backtraces.get(bt.attrib.get("ref", ""), "") if "ref" in bt.attrib else first_frame_name(bt)
            if leaf:
                if "/" in leaf and not leaf.startswith("-"):
                    head, _, tail = leaf.rpartition("/")
                    pkg = f"{head}/{tail.split('.', 1)[0]}"
                else:
                    pkg = leaf.split(".(", 1)[0].split(".", 1)[0]
                counts[pkg] += w
        tot = sum(counts.values()) or 1
        return [{"symbol_group": k, "weight": v, "share_pct": round(v / tot * 100.0, 2)} for k, v in counts.most_common(12)]


def collect_s5_17way_idle(private_root: Path, official_bin: str, *, ticks: int = 12) -> dict[str, float]:
    """Spawn 17 stdio MCP processes, initialize, hold idle 60s, sample combined footprint & CPU."""
    with tempfile.TemporaryDirectory(prefix="rsvu_s5_", ignore_cleanup_errors=True) as td:
        tmp = Path(td)
        home_d = tmp / "home"
        home_d.mkdir()
        idx_dir = clone_private_index(private_root, tmp / "idx", keep_experience=True)
        env = build_isolated_env(tmp, idx_dir, home_dir=home_d, no_auto_index=True)
        clients = (["cursor"] * 10) + (["codex"] * 6) + ["grok"]
        procs: list[subprocess.Popen[str]] = []
        try:
            for c in clients:
                p = subprocess.Popen(
                    [official_bin, "mcp"],
                    env=env,
                    stdin=subprocess.PIPE,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.DEVNULL,
                    text=True,
                )
                procs.append(p)
                assert p.stdin is not None and p.stdout is not None
                req = json.dumps({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "initialize",
                    "params": {"protocolVersion": "2025-03-26", "clientInfo": {"name": c}},
                })
                p.stdin.write(req + "\n")
                p.stdin.write(json.dumps({"jsonrpc": "2.0", "method": "notifications/initialized"}) + "\n")
                p.stdin.flush()
            for p in procs:
                assert p.stdout is not None
                line = p.stdout.readline()
                if not line:
                    raise RuntimeError(f"S5 MCP pid={p.pid} closed stdout before initialize response (rc={p.poll()})")
                resp = json.loads(line)
                if not isinstance(resp, dict) or "result" not in resp:
                    raise RuntimeError(f"S5 MCP pid={p.pid} returned invalid initialize response: {line.strip()}")

            pids = [str(p.pid) for p in procs]
            fp_totals_mib: list[float] = []
            cpu_means: list[float] = []
            for tick in range(ticks):
                time.sleep(5.0)
                exited = [(p.pid, p.poll()) for p in procs if p.poll() is not None]
                if exited:
                    raise RuntimeError(f"S5 MCP process(es) exited early at tick {tick}: {exited}")
                fp_json = tmp / f"fp_{tick}.json"
                fp_cmd = ["footprint", "-j", str(fp_json)]
                for pid in pids:
                    fp_cmd.extend(["-p", pid])
                fp_res = subprocess.run(fp_cmd, capture_output=True, text=True, check=False)
                if fp_res.returncode != 0 or not fp_json.exists():
                    raise RuntimeError(f"footprint failed at tick {tick} rc={fp_res.returncode}: {fp_res.stderr}")
                data = json.loads(fp_json.read_text(encoding="utf-8"))
                proc_list = data.get("processes", [])
                if len(proc_list) != len(clients):
                    raise RuntimeError(f"footprint returned {len(proc_list)} processes at tick {tick}, expected {len(clients)}")
                footprints = [int(proc_info.get("footprint", 0)) for proc_info in proc_list]
                if any(fp <= 0 for fp in footprints):
                    raise RuntimeError(f"footprint returned zero/invalid bytes at tick {tick}: {footprints}")
                fp_totals_mib.append(sum(footprints) / (1024.0 * 1024.0))

                ps_res = subprocess.run(
                    ["ps", "-o", "pid=,pcpu=", "-p", ",".join(pids)],
                    capture_output=True, text=True, check=False,
                )
                if ps_res.returncode != 0:
                    raise RuntimeError(f"ps failed at tick {tick} rc={ps_res.returncode}: {ps_res.stderr}")
                tick_cpu = 0.0
                seen_ps = 0
                for line in ps_res.stdout.splitlines():
                    parts = line.split()
                    if len(parts) == 2:
                        tick_cpu += float(parts[1])
                        seen_ps += 1
                if seen_ps != len(clients):
                    raise RuntimeError(f"ps returned {seen_ps} rows at tick {tick}, expected {len(clients)}")
                cpu_means.append(tick_cpu)
        finally:
            for p in procs:
                p.terminate()
            for p in procs:
                try:
                    p.wait(timeout=3.0)
                except subprocess.TimeoutExpired:
                    p.kill()

        if len(fp_totals_mib) != ticks or len(cpu_means) != ticks:
            raise RuntimeError(f"Incomplete S5 ticks: fp={len(fp_totals_mib)}, cpu={len(cpu_means)}, expected={ticks}")

        return {
            "instances": len(clients),
            "steady_window_sec": ticks * 5,
            "combined_footprint_mib_max": round(max(fp_totals_mib), 2),
            "idle_poll_cpu_pct_mean": round(sum(cpu_means) / len(cpu_means), 3),
        }


def run_s1_s3_private(
    *,
    private_root: Path,
    official_bin: str,
    proj_a: str,
    proj_b: str,
    runs: int,
) -> tuple[list[dict[str, float]], list[dict[str, float]], list[dict[str, float]], list[dict[str, float]]]:
    s1: list[dict[str, float]] = []
    s2c: list[dict[str, float]] = []
    s2w: list[dict[str, float]] = []
    s3: list[dict[str, float]] = []

    with tempfile.TemporaryDirectory(prefix="rsvu_s123_", ignore_cleanup_errors=True) as td:
        tmp = Path(td)
        home_d = tmp / "home"
        home_d.mkdir()
        (tmp / "ws_a" / proj_a).mkdir(parents=True, exist_ok=True)
        (tmp / "ws_b" / proj_b).mkdir(parents=True, exist_ok=True)
        idx_dir = clone_private_index(private_root, tmp / "idx", keep_experience=True)
        env = build_isolated_env(tmp, idx_dir, home_dir=home_d, no_auto_index=True)

        # S1_search: warmup + N formal runs
        queries = ["sqlite", "wal mode", "cargo test", "error timeout", "tokenizer"]
        for i in range(runs + 1):
            q = queries[i % len(queries)]
            rc, _, m, to = run_timed([official_bin, "--json", q], env=env, timeout=20.0)
            assert_ok_sample(f"S1_search iter={i}", rc, to, m)
            if i > 0:
                s1.append(m)

        def clean_caches() -> None:
            for p in idx_dir.parent.glob("index-v114.db.hookcache*"):
                p.unlink(missing_ok=True)
            for p in idx_dir.parent.glob("index-v114.db.seen*"):
                p.unlink(missing_ok=True)
            for p in idx_dir.glob("*seen*"):
                p.unlink(missing_ok=True)

        # S2_hook_cold / warm + S3_cross_project_after_touch
        for i in range(runs + 1):
            clean_caches()
            p_cold = json.dumps({"prompt": "check sqlite busy_timeout and wal configuration", "session_id": f"s2-{i}", "cwd": str(tmp / "ws_a" / proj_a), "harness": "codex"})
            rcc, _, mc, toc = run_timed([official_bin, "hook-prompt"], env=env, stdin_text=p_cold, timeout=20.0)
            assert_ok_sample(f"S2_hook_cold iter={i}", rcc, toc, mc)
            p_warm = json.dumps({"prompt": "verify retry timeout and transaction rollback behavior", "session_id": f"s2-{i}", "cwd": str(tmp / "ws_a" / proj_a), "harness": "codex"})
            rcw, _, mw, tow = run_timed([official_bin, "hook-prompt"], env=env, stdin_text=p_warm, timeout=20.0)
            assert_ok_sample(f"S2_hook_warm iter={i}", rcw, tow, mw)

            clean_caches()
            p_b1 = json.dumps({"prompt": "check project schema rules and error handling", "session_id": f"s3b-{i}", "cwd": str(tmp / "ws_b" / proj_b), "harness": "codex"})
            rcb1, _, mb1, tob1 = run_timed([official_bin, "hook-prompt"], env=env, stdin_text=p_b1, timeout=20.0)
            assert_ok_sample(f"S3_pre iter={i}", rcb1, tob1, mb1)
            man_path = idx_dir / "manifest.gob"
            st = man_path.stat()
            os.utime(man_path, ns=(st.st_atime_ns, st.st_mtime_ns + 2_000_000_000))
            p_b2 = json.dumps({"prompt": "what migration constraint applies to this project", "session_id": f"s3b-{i}", "cwd": str(tmp / "ws_b" / proj_b), "harness": "codex"})
            rcs3, _, ms3, tos3 = run_timed([official_bin, "hook-prompt"], env=env, stdin_text=p_b2, timeout=20.0)
            assert_ok_sample(f"S3_touch iter={i}", rcs3, tos3, ms3)
            if i > 0:
                s2c.append(mc)
                s2w.append(mw)
                s3.append(ms3)

    return s1, s2c, s2w, s3


def run_s4_abba(
    *,
    private_root: Path,
    official_bin: str,
    probe_bin: str,
    runs: int,
) -> tuple[list[dict[str, float]], list[dict[str, float]], list[dict[str, Any]], list[dict[str, Any]]]:
    """Execute ABBA interleaved S4 runs for official & probe binaries on disposable CoW clones."""
    off_with: list[dict[str, float]] = []
    off_noexp: list[dict[str, float]] = []
    prb_with: list[dict[str, Any]] = []
    prb_noexp: list[dict[str, Any]] = []

    def one_official(keep_exp: bool) -> dict[str, float]:
        with tempfile.TemporaryDirectory(prefix="rsvu_s4_off_", ignore_cleanup_errors=True) as td:
            tmp = Path(td)
            home_d = tmp / "home"
            home_d.mkdir()
            codex_d = prepare_frozen_codex_inputs(private_root, tmp / "codex_root")
            idx_dir = clone_private_index(private_root, tmp / "idx", keep_experience=keep_exp)
            env = build_isolated_env(tmp, idx_dir, home_dir=home_d, no_auto_index=False, codex_root=codex_d)
            rc, _, m, to = run_timed([official_bin, "index", "--quiet"], env=env, timeout=60.0)
            assert_ok_sample(f"S4 official keep_exp={keep_exp}", rc, to, m, allowed_rcs=(0, 3))
            return m

    def one_probe(keep_exp: bool) -> dict[str, Any]:
        with tempfile.TemporaryDirectory(prefix="rsvu_s4_prb_", ignore_cleanup_errors=True) as td:
            tmp = Path(td)
            home_d = tmp / "home"
            home_d.mkdir()
            codex_d = prepare_frozen_codex_inputs(private_root, tmp / "codex_root")
            idx_dir = clone_private_index(private_root, tmp / "idx", keep_experience=keep_exp)
            trace_f = tmp / "trace.jsonl"
            env = build_isolated_env(tmp, idx_dir, home_dir=home_d, no_auto_index=False, codex_root=codex_d, trace_jsonl=trace_f)
            res = subprocess.run([probe_bin, "index", "--quiet"], env=env, capture_output=True, text=True, timeout=60.0, check=False)
            if res.returncode not in (0, 3):
                raise RuntimeError(f"Probe S4 failed rc={res.returncode}: {res.stderr}")
            if not trace_f.is_file():
                raise RuntimeError("Probe S4 completed without emitting RSVU_TRACE_JSONL output")
            return json.loads(trace_f.read_text(encoding="utf-8").splitlines()[-1])

    # Warmup run_0
    _ = one_official(True)
    _ = one_official(False)
    _ = one_probe(True)
    _ = one_probe(False)

    # ABBA order per pair (A=with, B=noexp)
    for _ in range(runs // 2):
        for keep in (True, False, False, True):
            m = one_official(keep)
            (off_with if keep else off_noexp).append(m)

        for keep in (True, False, False, True):
            t = one_probe(keep)
            (prb_with if keep else prb_noexp).append(t)

    if runs % 2 == 1:
        off_with.append(one_official(True))
        off_noexp.append(one_official(False))
        prb_with.append(one_probe(True))
        prb_noexp.append(one_probe(False))

    rd_w_mib = round(percentile([sum(float(v) for v in t["bytes_read_phase"].values()) for t in prb_with], 50.0) / (1024.0 * 1024.0), 2)
    wr_w_mib = round(percentile([sum(float(v) for v in t["bytes_written_phase"].values()) for t in prb_with], 50.0) / (1024.0 * 1024.0), 2)
    rd_n_mib = round(percentile([sum(float(v) for v in t["bytes_read_phase"].values()) for t in prb_noexp], 50.0) / (1024.0 * 1024.0), 2)
    wr_n_mib = round(percentile([sum(float(v) for v in t["bytes_written_phase"].values()) for t in prb_noexp], 50.0) / (1024.0 * 1024.0), 2)
    for m in off_with:
        m["disk_read_mib"] = rd_w_mib
        m["disk_write_mib"] = wr_w_mib
    for m in off_noexp:
        m["disk_read_mib"] = rd_n_mib
        m["disk_write_mib"] = wr_n_mib

    return off_with, off_noexp, prb_with, prb_noexp


def main() -> int:
    default_deja = shutil.which("deja") or os.path.expanduser("~/.local/bin/deja")
    ap = argparse.ArgumentParser()
    ap.add_argument("--repo-root", default=".")
    ap.add_argument("--private-root", default=os.path.expanduser("~/.local/share/rsvu-bench/private-v1"))
    ap.add_argument("--official-bin", default=default_deja)
    ap.add_argument("--probe-bin", required=True)
    ap.add_argument("--bench-bin", default="./target/release/rsvu-bench-m0")
    ap.add_argument("--output-dir", default="baselines/v0.25.5")
    ap.add_argument("--runs", type=int, default=20)
    ap.add_argument("--s5-ticks", type=int, default=12)
    ap.add_argument("--redact-json", default="")
    ap.add_argument("--window-json", default="")
    args = ap.parse_args()

    repo_root = Path(args.repo_root).resolve()
    private_root = Path(args.private_root).resolve()
    out_dir = (repo_root / args.output_dir).resolve()
    out_dir.mkdir(parents=True, exist_ok=True)

    pre_ok, tree_root = verify_frozen_corpora(repo_root, private_root)
    print(f"[1/6] Pre-run SHA256SUMS PASS (tree_root={tree_root[:12]}...)", flush=True)

    oracle_stats = collect_public_oracles(repo_root=repo_root, official_bin=args.official_bin, out_dir=out_dir)
    print(f"[2/6] Public frozen oracles captured: {oracle_stats}", flush=True)

    proj_a, proj_b = discover_private_projects(private_root, args.official_bin)
    s1, s2c, s2w, s3 = run_s1_s3_private(
        private_root=private_root, official_bin=args.official_bin, proj_a=proj_a, proj_b=proj_b, runs=args.runs
    )
    print(f"[3/6] Private S1/S2/S3 (N={args.runs}) completed", flush=True)

    s4_with, s4_noexp, prb_with, prb_noexp = run_s4_abba(
        private_root=private_root, official_bin=args.official_bin, probe_bin=args.probe_bin, runs=args.runs
    )
    xctrace_pkgs = collect_xctrace_profile(private_root, args.probe_bin)
    print(f"[4/6] Private S4 ABBA & probe calibration (N={args.runs}) + xctrace completed", flush=True)

    s5_metrics = collect_s5_17way_idle(private_root, args.official_bin, ticks=args.s5_ticks)
    print(f"[5/6] S5 17-way MCP idle baseline: {s5_metrics}", flush=True)

    if args.redact_json:
        redact_report = json.loads(Path(args.redact_json).read_text(encoding="utf-8"))
    else:
        r_res = subprocess.run(
            [str((repo_root / args.bench_bin).resolve()), "redact-bench", "--frozen-root", str(repo_root / "fixtures/frozen/v1"), "--runs", str(args.runs)],
            capture_output=True, text=True, check=True,
        )
        redact_report = json.loads(r_res.stdout)

    if args.window_json:
        window_report = json.loads(Path(args.window_json).read_text(encoding="utf-8"))
    else:
        w_res = subprocess.run(
            [str((repo_root / args.bench_bin).resolve()), "window-calib", "--frozen-root", str(repo_root / "fixtures/frozen/v1")],
            capture_output=True, text=True, check=True,
        )
        window_report = json.loads(w_res.stdout)

    post_ok, _ = verify_frozen_corpora(repo_root, private_root)
    mac_ver = subprocess.run(["sw_vers", "-productVersion"], capture_output=True, text=True, check=True).stdout.strip()
    chip = subprocess.run(["sysctl", "-n", "machdep.cpu.brand_string"], capture_output=True, text=True, check=True).stdout.strip()
    ram_bytes = int(subprocess.run(["sysctl", "-n", "hw.memsize"], capture_output=True, text=True, check=True).stdout.strip())

    ver_proc = subprocess.run([args.official_bin, "--version"], capture_output=True, text=True, check=True)
    ver_text = (ver_proc.stdout + "\n" + ver_proc.stderr).strip()
    m_ver = re.search(r"v?0\.25\.5", ver_text)
    if not m_ver:
        raise RuntimeError(f"Unexpected official binary version from `{args.official_bin} --version`: {ver_text!r}")

    host_env = {
        "os": f"macOS {mac_ver}",
        "arch": platform.machine(),
        "chip": chip,
        "ram_gib": ram_bytes // (1024**3),
        "dejavu_version": "v0.25.5",
        "dejavu_version_output": ver_text.splitlines()[0] if ver_text else "v0.25.5",
        "dejavu_commit": "d3d33af",
        "dejavu_sha256": sha256_file(Path(args.official_bin)),
    }

    summary, report_md = build_summary_and_report(
        measured_at=datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        host_env=host_env,
        pre_sha_ok=pre_ok,
        post_sha_ok=post_ok,
        tree_root_sha256=tree_root,
        runs=args.runs,
        s1_samples=s1,
        s2_cold_samples=s2c,
        s2_warm_samples=s2w,
        s3_touch_samples=s3,
        s4_with_samples=s4_with,
        s4_noexp_samples=s4_noexp,
        s5_metrics=s5_metrics,
        probe_with_traces=prb_with,
        probe_noexp_traces=prb_noexp,
        redact_report=redact_report,
        window_report=window_report,
        oracle_stats=oracle_stats,
        xctrace_packages=xctrace_pkgs,
    )

    summary_path = out_dir / "telemetry_summary.json"
    report_path = out_dir / "report.md"
    summary_path.write_text(json.dumps(summary, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    report_path.write_text(report_md, encoding="utf-8")

    if not summary["attribution_919s"]["calibration_gates_passed"]:
        raise RuntimeError(
            f"DRS-195 probe calibration gates FAILED: {summary['attribution_919s']['calibration_gates']} "
            f"(with_exp={summary['attribution_919s']['probe_vs_official_with_exp_pct']}%, "
            f"noexp={summary['attribution_919s']['probe_vs_official_no_exp_pct']}%, "
            f"uncovered={summary['attribution_919s']['uncovered_pct']}%)"
        )

    generated_files = [
        summary_path,
        report_path,
        out_dir / "search_outputs.jsonl",
        out_dir / "hook_prompt_outputs.jsonl",
        out_dir / "misjudgment_observations.jsonl",
        out_dir / "negative_task_observations.jsonl",
        repo_root / "scripts/bench/run_drs195_baselines.py",
        repo_root / "scripts/bench/drs195_report.py",
    ]
    assert_clean_outputs(generated_files, [str(Path.home()), proj_a, proj_b])
    print("[6/6] Post-run SHA256SUMS + privacy scan PASS", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
