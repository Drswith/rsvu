"""Multi-host structural (G1) & distributional fidelity evaluator (`DRS-223`)."""

from __future__ import annotations

import json
import sqlite3
import urllib.parse
from collections import Counter
from pathlib import Path
from typing import Any


HOSTS_DIR = Path(__file__).resolve().parent


def _rel_closeness(obs: float, ref: float, tol: float = 0.65) -> float:
    if ref <= 0 and obs <= 0:
        return 1.0
    den = max(abs(ref), 1e-6)
    err = abs(obs - ref) / den
    return round(max(0.0, 1.0 - err / max(tol, 1e-6)), 4)


def eval_claude_fidelity(out_root: Path, sample_files: int = 80) -> dict[str, Any]:
    prof = json.loads((HOSTS_DIR / "claude_calibration_profile.json").read_text(encoding="utf-8"))
    skel = json.loads((HOSTS_DIR / "claude_schema_skeleton.json").read_text(encoding="utf-8"))
    rec_types = skel["record_types"]
    files = sorted((out_root / "projects").rglob("*.jsonl"))
    unknown_types: set[str] = set()
    missing_keys: list[str] = []
    obs_roles: Counter[str] = Counter()
    obs_bytes: Counter[str] = Counter()
    tot_bytes = 0
    seen_calls_by_session: dict[str, set[str]] = {}
    seen_calls_all: set[str] = set()
    sampled_results: list[tuple[str, str]] = []

    for fp in files[:sample_files]:
        for raw in fp.read_bytes().splitlines():
            if not raw.strip():
                continue
            try:
                obj = json.loads(raw)
            except Exception:
                missing_keys.append("invalid_json")
                continue
            if not isinstance(obj, dict):
                continue
            rt = str(obj.get("type") or "")
            spec = rec_types.get(rt)
            if spec is None:
                unknown_types.add(rt)
                continue
            for req in spec.get("required_keys", []):
                if req not in obj:
                    missing_keys.append(f"{rt}:{req}")
            sess_id = str(obj.get("sessionId") or "")
            content = (obj.get("message") or {}).get("content") if isinstance(obj.get("message"), dict) else None
            if isinstance(content, list):
                for blk in content:
                    if not isinstance(blk, dict):
                        continue
                    bt = blk.get("type")
                    if rt == "assistant" and bt == "tool_use" and isinstance(blk.get("id"), str):
                        cid = blk["id"]
                        seen_calls_all.add(cid)
                        seen_calls_by_session.setdefault(sess_id, set()).add(cid)
                    elif rt == "user" and bt == "tool_result":
                        sampled_results.append((sess_id, str(blk.get("tool_use_id") or "")))
            k = rt if rt in ("user", "assistant", "system", "file-history-snapshot", "summary") else "other"
            obs_roles[k] += 1
            obs_bytes[k] += len(raw)
            tot_bytes += len(raw)

    def _is_matched(sess_id: str, tid: str) -> bool:
        if not tid:
            return False
        if sess_id:
            return tid in seen_calls_by_session.get(sess_id, ())
        return tid in seen_calls_all

    if len(files) > sample_files and any(not _is_matched(s, t) for s, t in sampled_results):
        for fp in files[sample_files:]:
            for raw in fp.read_bytes().splitlines():
                if not raw.strip():
                    continue
                try:
                    obj = json.loads(raw)
                except Exception:
                    continue
                if not isinstance(obj, dict) or obj.get("type") != "assistant":
                    continue
                sess_id = str(obj.get("sessionId") or "")
                content = (obj.get("message") or {}).get("content") if isinstance(obj.get("message"), dict) else None
                if isinstance(content, list):
                    for blk in content:
                        if isinstance(blk, dict) and blk.get("type") == "tool_use" and isinstance(blk.get("id"), str):
                            cid = blk["id"]
                            seen_calls_all.add(cid)
                            seen_calls_by_session.setdefault(sess_id, set()).add(cid)

    tool_results_total = len(sampled_results)
    tool_results_matched = sum(1 for s, t in sampled_results if _is_matched(s, t))

    if tool_results_total == 0 or tool_results_matched < tool_results_total:
        missing_keys.append(f"unlinked_tool_result:{tool_results_matched}/{tool_results_total}")

    g1_pass = bool(files) and not unknown_types and not missing_keys
    ref_by = prof["record_composition"]["by_type"]
    u_share = obs_bytes["user"] / max(1, tot_bytes)
    a_share = obs_bytes["assistant"] / max(1, tot_bytes)
    soft = round(
        0.5 * _rel_closeness(u_share, ref_by["user"]["byte_share"], 0.85)
        + 0.5 * _rel_closeness(a_share, ref_by["assistant"]["byte_share"], 0.85),
        4,
    )
    return {
        "host": "claude-code",
        "g1_pass": g1_pass,
        "files_checked": min(len(files), sample_files),
        "unknown_types": sorted(unknown_types),
        "missing_keys_count": len(missing_keys),
        "tool_results_total": tool_results_total,
        "tool_results_matched": tool_results_matched,
        "tool_result_link_rate": round(tool_results_matched / max(1, tool_results_total), 4),
        "soft_mean": soft,
    }


def eval_cursor_fidelity(out_root: Path) -> dict[str, Any]:
    prof = json.loads((HOSTS_DIR / "cursor_calibration_profile.json").read_text(encoding="utf-8"))
    global_db = out_root / "User" / "globalStorage" / "state.vscdb"
    ws_dir = out_root / "User" / "workspaceStorage"
    violations: list[str] = []
    if not global_db.is_file():
        return {"host": "cursor", "g1_pass": False, "violations": ["missing globalStorage/state.vscdb"], "soft_mean": 0.0}

    uri = f"file:{urllib.parse.quote(str(global_db))}?mode=ro"
    conn = sqlite3.connect(uri, uri=True)
    comp_cnt = 0
    bub_rows: list[tuple[Any, ...]] = []
    tf_share = 0.0
    try:
        tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
        for req_t in ("ItemTable", "cursorDiskKV"):
            if req_t not in tables:
                violations.append(f"missing table {req_t}")
        if "cursorDiskKV" in tables:
            comp_cnt = conn.execute("SELECT count(*) FROM cursorDiskKV WHERE key >= 'composerData:' AND key < 'composerData;'").fetchone()[0]
            bub_rows = conn.execute("SELECT value FROM cursorDiskKV WHERE key >= 'bubbleId:' AND key < 'bubbleId;' LIMIT 2000").fetchall()
            tf_cnt = 0
            for (v,) in bub_rows:
                bo = json.loads(v)
                for req in ("type", "createdAt", "timestamp", "workspaceProjectDir"):
                    if req not in bo:
                        violations.append(f"bubble missing {req}")
                        break
                if isinstance(bo.get("toolFormerData"), dict):
                    tf_cnt += 1
            tf_share = tf_cnt / max(1, len(bub_rows))
    finally:
        conn.close()

    ws_files = list(ws_dir.glob("*/workspace.json")) if ws_dir.is_dir() else []
    g1_pass = (not violations) and comp_cnt > 0 and len(bub_rows) > 0 and len(ws_files) > 0
    soft = _rel_closeness(tf_share, float(prof["actions"]["has_tool_former_share"]), 0.70) if bub_rows else 0.0
    return {
        "host": "cursor",
        "g1_pass": g1_pass,
        "composers": comp_cnt,
        "workspace_dirs": len(ws_files),
        "violations": violations[:10],
        "soft_mean": soft,
    }


def eval_opencode_fidelity(out_root: Path) -> dict[str, Any]:
    prof = json.loads((HOSTS_DIR / "opencode_calibration_profile.json").read_text(encoding="utf-8"))
    db_path = out_root / "opencode.db"
    violations: list[str] = []
    if not db_path.is_file():
        return {"host": "opencode", "g1_pass": False, "violations": ["missing opencode.db"], "soft_mean": 0.0}

    uri = f"file:{urllib.parse.quote(str(db_path))}?mode=ro"
    conn = sqlite3.connect(uri, uri=True)
    parts: list[tuple[Any, ...]] = []
    tool_share = 0.0
    try:
        tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
        for req_t in ("project", "session", "message", "part"):
            if req_t not in tables:
                violations.append(f"missing table {req_t}")
        if "part" in tables:
            parts = conn.execute("SELECT data FROM part LIMIT 2000").fetchall()
            pt_counts: Counter[str] = Counter()
            for (raw,) in parts:
                if not (raw.startswith('{"type":"') or raw.startswith("{'type'")):
                    violations.append("part.data missing leading compact type key")
                    break
                po = json.loads(raw)
                pt_counts[str(po.get("type") or "other")] += 1
            tool_share = pt_counts["tool"] / max(1, len(parts))
    finally:
        conn.close()

    g1_pass = (not violations) and len(parts) > 0
    ref_tool = float(prof["message_composition"]["part_type_shares"].get("tool", 0.5))
    soft = _rel_closeness(tool_share, ref_tool, 0.75) if parts else 0.0
    return {
        "host": "opencode",
        "g1_pass": g1_pass,
        "parts_sampled": len(parts),
        "violations": violations[:10],
        "soft_mean": soft,
    }
