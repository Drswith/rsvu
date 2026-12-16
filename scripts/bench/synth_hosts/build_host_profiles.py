#!/usr/bin/env python3
"""Read-only privacy-sanitized calibration profile & schema skeleton builder for
Claude Code, Cursor, and OpenCode (`DRS-223`).

Outputs ratio-only calibration profiles and count-stripped schema skeletons with:
- Zero `BANNED_PROFILE_KEYS` and zero `total*` keys.
- Zero `count` keys in schema skeletons.
- Zero personal paths, usernames, repo names, or copied session snippets.
"""

from __future__ import annotations

import json
import math
import os
import re
import sqlite3
import sys
import urllib.parse
from collections import Counter
from pathlib import Path
from typing import Any

BENCH_DIR = Path(__file__).resolve().parent.parent
if str(BENCH_DIR) not in sys.path:
    sys.path.insert(0, str(BENCH_DIR))

from synth.profile import BANNED_PROFILE_KEYS  # noqa: E402

OUT_DIR = Path(__file__).resolve().parent
DECISION_RE = re.compile(
    r"(?:拍板|决定|确认|必须|禁止|严禁|不要|改用|采用|decide|decided|confirm|confirmed|must|never|always|prefer|avoid|switch to|use )",
    re.IGNORECASE,
)
SAFE_EXTS = frozenset(
    {
        "rs", "ts", "tsx", "js", "jsx", "vue", "py", "go", "json", "toml",
        "yaml", "yml", "md", "sh", "html", "css", "sql",
    }
)


def quantiles(vals: list[int | float], pcts: tuple[int, ...] = (5, 10, 25, 50, 75, 90, 95, 99, 100)) -> dict[str, float]:
    if not vals:
        out = {("max" if p == 100 else f"p{p}"): 0.0 for p in pcts}
        out["mean"] = 0.0
        return out
    ordered = sorted(float(v) for v in vals)
    n = len(ordered)
    out: dict[str, float] = {}
    for p in pcts:
        key = "max" if p == 100 else f"p{p}"
        if n == 1:
            val = ordered[0]
        else:
            pos = (n - 1) * (p / 100.0)
            lo = math.floor(pos)
            hi = math.ceil(pos)
            val = ordered[lo] if lo == hi else ordered[lo] + (ordered[hi] - ordered[lo]) * (pos - lo)
        out[key] = round(val, 1)
    out["mean"] = round(sum(ordered) / n, 1)
    return out


def normalize_shares(counter: Counter[str], *, top_n: int = 16) -> dict[str, float]:
    tot = sum(counter.values())
    if tot <= 0:
        return {}
    items = counter.most_common(top_n)
    kept_sum = sum(v for _, v in items)
    shares = {k: round(v / tot, 5) for k, v in items if v > 0}
    if tot > kept_sum:
        shares["other"] = round((tot - kept_sum) / tot, 5)
    return shares


def top10pct_share(sizes: list[int | float]) -> float:
    if not sizes:
        return 0.0
    ordered = sorted((float(x) for x in sizes), reverse=True)
    tot = sum(ordered)
    if tot <= 0:
        return 0.0
    k = max(1, math.ceil(0.10 * len(ordered)))
    return round(sum(ordered[:k]) / tot, 4)


def assert_sanitized(obj: Any, path: str = "") -> None:
    if isinstance(obj, dict):
        for k, v in obj.items():
            ks = str(k)
            if ks in BANNED_PROFILE_KEYS or ks.startswith("total"):
                raise ValueError(f"Banned key {ks!r} at {path}")
            assert_sanitized(v, f"{path}.{ks}" if path else ks)
    elif isinstance(obj, list):
        for i, item in enumerate(obj):
            assert_sanitized(item, f"{path}[{i}]")
    elif isinstance(obj, str):
        low = obj.lower()
        for bad in ("/users/", "/home/", "sk-live-", "ghp_", "token="):
            if bad in low:
                raise ValueError(f"Sensitive literal {bad!r} leaked at {path}: {obj!r}")


def _extract_safe_ext(raw_path: str | None, ext_counter: Counter[str]) -> None:
    if not isinstance(raw_path, str) or "." not in raw_path:
        return
    ext = raw_path.rsplit(".", 1)[-1].strip().lower()
    if ext in SAFE_EXTS:
        ext_counter[ext] += 1


def profile_claude(claude_projects_dir: Path) -> tuple[dict[str, Any], dict[str, Any]]:
    file_sizes: list[int] = []
    rec_counts: Counter[str] = Counter()
    rec_bytes_sum: Counter[str] = Counter()
    rec_bytes_samples: dict[str, list[int]] = {}
    block_counts: Counter[str] = Counter()
    tool_counts: Counter[str] = Counter()
    ext_counts: Counter[str] = Counter()
    user_str_content = 0
    user_arr_content = 0
    user_with_signal = 0
    user_total = 0
    tool_result_total = 0
    tool_result_error = 0
    session_turns: list[int] = []
    project_session_counts: Counter[str] = Counter()

    files = sorted(p for p in claude_projects_dir.rglob("*.jsonl") if p.is_file())
    total_raw_bytes = 0
    total_lines = 0
    for fpath in files:
        sz = fpath.stat().st_size
        if sz == 0:
            continue
        file_sizes.append(sz)
        total_raw_bytes += sz
        project_session_counts[fpath.parent.name] += 1
        turns_in_sess = 0
        with fpath.open("rb") as fh:
            for raw in fh:
                line = raw.strip()
                if not line:
                    continue
                total_lines += 1
                lb = len(raw)
                try:
                    obj = json.loads(line)
                except Exception:
                    continue
                if not isinstance(obj, dict):
                    continue
                rtype = str(obj.get("type") or "unknown")
                if rtype in ("user", "assistant", "system", "progress", "file-history-snapshot", "summary"):
                    rec_key = rtype
                else:
                    rec_key = "other"
                rec_counts[rec_key] += 1
                rec_bytes_sum[rec_key] += lb
                arr = rec_bytes_samples.setdefault(rec_key, [])
                if len(arr) < 8000:
                    arr.append(lb)

                if rtype in ("user", "assistant"):
                    turns_in_sess += 1
                    msg = obj.get("message") if isinstance(obj.get("message"), dict) else {}
                    content = msg.get("content", obj.get("content"))
                    if rtype == "user":
                        user_total += 1
                    if isinstance(content, str):
                        if rtype == "user":
                            user_str_content += 1
                            if DECISION_RE.search(content[:2000]):
                                user_with_signal += 1
                    elif isinstance(content, list):
                        if rtype == "user":
                            user_arr_content += 1
                        text_joined = []
                        for blk in content:
                            if not isinstance(blk, dict):
                                continue
                            btype = str(blk.get("type") or "other")
                            if btype not in ("text", "thinking", "tool_use", "tool_result"):
                                btype = "other"
                            block_counts[btype] += 1
                            if btype == "text":
                                t = blk.get("text")
                                if isinstance(t, str):
                                    text_joined.append(t[:800])
                            elif btype == "tool_use":
                                tname = str(blk.get("name") or "tool").strip()
                                tool_counts[tname] += 1
                                inp = blk.get("input") if isinstance(blk.get("input"), dict) else {}
                                for pk in ("file_path", "path", "notebook_path"):
                                    _extract_safe_ext(inp.get(pk), ext_counts)
                            elif btype == "tool_result":
                                tool_result_total += 1
                                if blk.get("is_error") is True:
                                    tool_result_error += 1
                        if rtype == "user" and text_joined:
                            if DECISION_RE.search("\n".join(text_joined)[:2000]):
                                user_with_signal += 1
        session_turns.append(max(1, turns_in_sess))

    total_mib = max(1e-6, total_raw_bytes / (1024.0 * 1024.0))
    by_type = {}
    for k, cnt in rec_counts.most_common():
        by_type[k] = {
            "count_per_mib": round(cnt / total_mib, 3),
            "byte_share": round(rec_bytes_sum[k] / max(1, total_raw_bytes), 5),
            "line_bytes": quantiles(rec_bytes_samples.get(k, []), (50, 90, 99, 100)),
        }

    proj_vals = list(project_session_counts.values()) or [1]
    u_content_den = max(1, user_str_content + user_arr_content)
    profile = {
        "schema_version": 1,
        "host": "claude-code",
        "scale": {
            "lines_per_mib": round(total_lines / total_mib, 2),
            "file_size_bytes_quantiles": quantiles(file_sizes),
            "top10pct_files_share_bytes": top10pct_share(file_sizes),
            "mean_file_bytes": quantiles(file_sizes)["mean"],
        },
        "record_composition": {"by_type": by_type},
        "content_blocks": {
            "user_string_content_share": round(user_str_content / u_content_den, 4),
            "user_array_content_share": round(user_arr_content / u_content_den, 4),
            "block_type_shares": normalize_shares(block_counts, top_n=8),
            "tool_name_shares": normalize_shares(tool_counts, top_n=12),
            "tool_result_error_share": round(tool_result_error / max(1, tool_result_total), 4),
        },
        "sessions": {
            "turns_per_session_quantiles": quantiles(session_turns),
            "sessions_per_repo_quantiles": quantiles(proj_vals),
            "top20pct_repos_share_sessions": round(
                sum(sorted(proj_vals, reverse=True)[: max(1, math.ceil(0.2 * len(proj_vals)))]) / max(1, sum(proj_vals)),
                4,
            ),
        },
        "signals": {
            "user_decision_signal_share": round(user_with_signal / max(1, user_total), 4),
            "ext_shares": normalize_shares(ext_counts, top_n=14),
        },
    }
    skeleton = {
        "schema_version": 1,
        "host": "claude-code",
        "layout": "projects/<encoded-cwd>/<sessionId>.jsonl",
        "record_types": {
            "user": {
                "required_keys": ["type", "uuid", "sessionId", "cwd", "timestamp", "message"],
                "optional_keys": ["isMeta", "toolUseResult"],
                "message_keys": ["role", "content"],
            },
            "assistant": {
                "required_keys": ["type", "uuid", "sessionId", "cwd", "timestamp", "message"],
                "content_block_types": ["text", "thinking", "tool_use"],
            },
            "progress": {"required_keys": ["type", "uuid", "sessionId", "timestamp"]},
            "system": {"required_keys": ["type", "uuid", "sessionId", "cwd", "timestamp", "message"]},
            "summary": {"required_keys": ["type", "summary"]},
            "file-history-snapshot": {"required_keys": ["type", "messageId", "snapshot"]},
        },
    }
    return profile, skeleton


def profile_cursor(global_db: Path) -> tuple[dict[str, Any], dict[str, Any]]:
    uri = f"file:{urllib.parse.quote(str(global_db))}?mode=ro"
    conn = sqlite3.connect(uri, uri=True, timeout=5.0)
    try:
        comp_rows = conn.execute(
            "SELECT key, value FROM cursorDiskKV WHERE key >= 'composerData:' AND key < 'composerData;' AND value IS NOT NULL LIMIT 4000"
        ).fetchall()
        session_sizes: list[int] = []
        bubbles_per_comp: list[int] = []
        comp_ids_sampled: list[str] = []
        comp_bytes_map: dict[str, int] = {}
        for k, v in comp_rows:
            if not isinstance(k, str) or not isinstance(v, str):
                continue
            cid = k.split("composerData:", 1)[1].strip()
            if not cid:
                continue
            comp_bytes_map[cid] = len(v.encode("utf-8"))
            try:
                obj = json.loads(v)
            except Exception:
                obj = {}
            if isinstance(obj, dict):
                hdr = obj.get("fullConversationHeadersOnly") or obj.get("conversation") or []
                if isinstance(hdr, list) and hdr:
                    comp_ids_sampled.append(cid)

        # Deterministically sample up to 600 non-empty composers across range for bubble payloads
        step = max(1, len(comp_ids_sampled) // 600)
        selected_cids = comp_ids_sampled[::step][:600]

        role_counts: Counter[str] = Counter()
        tool_counts: Counter[str] = Counter()
        ext_counts: Counter[str] = Counter()
        text_bytes_by_role: dict[str, list[int]] = {"user": [], "assistant": []}
        bubbles_total = 0
        has_tool_former = 0
        has_tool_results = 0
        reverted_cnt = 0
        user_total = 0
        user_with_signal = 0
        total_payload_bytes = 0

        for cid in selected_cids:
            prefix = f"bubbleId:{cid}:"
            upper = f"bubbleId:{cid};"
            b_rows = conn.execute(
                "SELECT value FROM cursorDiskKV WHERE key >= ? AND key < ? AND value IS NOT NULL",
                (prefix, upper),
            ).fetchall()
            sess_bytes = comp_bytes_map.get(cid, 0)
            b_cnt = 0
            for (val,) in b_rows:
                if not isinstance(val, str):
                    continue
                b_cnt += 1
                bubbles_total += 1
                vb = len(val.encode("utf-8"))
                sess_bytes += vb
                total_payload_bytes += vb
                try:
                    bo = json.loads(val)
                except Exception:
                    continue
                if not isinstance(bo, dict):
                    continue
                btype = bo.get("type")
                role = "user" if btype == 1 else "assistant"
                role_counts[role] += 1
                txt = bo.get("text") or bo.get("rawText") or ""
                if not isinstance(txt, str):
                    txt = ""
                tb = len(txt.encode("utf-8"))
                if len(text_bytes_by_role[role]) < 12000:
                    text_bytes_by_role[role].append(tb)
                if role == "user":
                    user_total += 1
                    if DECISION_RE.search(txt[:2000]):
                        user_with_signal += 1
                if isinstance(bo.get("toolFormerData"), dict):
                    has_tool_former += 1
                    tf = bo["toolFormerData"]
                    tname = str(tf.get("name") or tf.get("tool") or "edit_file").strip().lower()
                    tool_counts[tname] += 1
                    if tf.get("reverted") is True or str(tf.get("status", "")).lower() in ("reverted", "rejected", "cancelled"):
                        reverted_cnt += 1
                if isinstance(bo.get("toolResults"), list) and bo["toolResults"]:
                    has_tool_results += 1
                    for tr in bo["toolResults"][:4]:
                        if isinstance(tr, dict):
                            tname = str(tr.get("name") or tr.get("tool") or "run_terminal_cmd").strip().lower()
                            tool_counts[tname] += 1
                            p = tr.get("params")
                            if isinstance(p, dict):
                                _extract_safe_ext(p.get("target_file") or p.get("relativeWorkspacePath"), ext_counts)
            if b_cnt > 0:
                bubbles_per_comp.append(b_cnt)
                session_sizes.append(sess_bytes)
                total_payload_bytes += comp_bytes_map.get(cid, 0)
    finally:
        conn.close()

    total_mib = max(1e-6, total_payload_bytes / (1024.0 * 1024.0))
    profile = {
        "schema_version": 1,
        "host": "cursor",
        "scale": {
            "bubbles_per_mib": round(bubbles_total / total_mib, 2),
            "session_payload_bytes_quantiles": quantiles(session_sizes),
            "top10pct_sessions_share_bytes": top10pct_share(session_sizes),
            "mean_session_bytes": quantiles(session_sizes)["mean"],
            "bubbles_per_composer_quantiles": quantiles(bubbles_per_comp),
        },
        "bubble_composition": {
            "role_shares": normalize_shares(role_counts, top_n=4),
            "text_bytes_by_role": {
                "user": quantiles(text_bytes_by_role["user"]),
                "assistant": quantiles(text_bytes_by_role["assistant"]),
            },
        },
        "actions": {
            "has_tool_former_share": round(has_tool_former / max(1, bubbles_total), 4),
            "has_tool_results_share": round(has_tool_results / max(1, bubbles_total), 4),
            "reverted_share": round(reverted_cnt / max(1, has_tool_former), 4),
            "tool_name_shares": normalize_shares(tool_counts, top_n=10),
        },
        "signals": {
            "user_decision_signal_share": round(user_with_signal / max(1, user_total), 4),
            "ext_shares": normalize_shares(ext_counts, top_n=14),
        },
    }
    skeleton = {
        "schema_version": 1,
        "host": "cursor",
        "layout": "User/globalStorage/state.vscdb + User/workspaceStorage/<ws>/{workspace.json,state.vscdb}",
        "tables": {
            "ItemTable": ["key", "value"],
            "cursorDiskKV": ["key", "value"],
        },
        "key_prefixes": {
            "composerData:": {
                "required_keys": ["composerId", "workspacePath", "workspaceIdentifier", "createdAt", "fullConversationHeadersOnly"],
            },
            "bubbleId:": {
                "required_keys": ["type", "text", "createdAt", "timestamp", "workspaceProjectDir"],
                "optional_keys": ["toolFormerData", "toolResults"],
            },
        },
    }
    return profile, skeleton


def profile_opencode(oc_db: Path) -> tuple[dict[str, Any], dict[str, Any]]:
    uri = f"file:{urllib.parse.quote(str(oc_db))}?mode=ro"
    conn = sqlite3.connect(uri, uri=True, timeout=5.0)
    try:
        tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
        session_sizes: list[int] = []
        msgs_per_sess: list[int] = []
        parts_per_msg: list[int] = []
        role_counts: Counter[str] = Counter()
        part_type_counts: Counter[str] = Counter()
        tool_counts: Counter[str] = Counter()
        text_bytes_by_role: dict[str, list[int]] = {"user": [], "assistant": []}
        tool_output_bytes: list[int] = []
        ext_counts: Counter[str] = Counter()
        tool_total = 0
        tool_err = 0
        user_total = 0
        user_with_signal = 0
        total_payload_bytes = 0
        parts_total = 0

        if "session_message" in tables and "session_part" in tables:
            msg_rows = conn.execute("SELECT id, session_id, type, data FROM session_message").fetchall()
            msg_role_map: dict[str, str] = {}
            sess_msgs: dict[str, int] = Counter()
            sess_bytes: dict[str, int] = Counter()
            for mid, sid, mtype, data_str in msg_rows:
                role = "user" if mtype == "user" else ("system" if mtype == "system" else "assistant")
                msg_role_map[mid] = role
                role_counts[role] += 1
                sess_msgs[sid] += 1
                db_len = len((data_str or "").encode("utf-8"))
                sess_bytes[sid] += db_len
                total_payload_bytes += db_len
                if role == "user" and isinstance(data_str, str):
                    user_total += 1
                    try:
                        md = json.loads(data_str)
                        txt = md.get("text") if isinstance(md, dict) else ""
                    except Exception:
                        txt = ""
                    if isinstance(txt, str) and txt:
                        if len(text_bytes_by_role["user"]) < 10000:
                            text_bytes_by_role["user"].append(len(txt.encode("utf-8")))
                        if DECISION_RE.search(txt[:2000]):
                            user_with_signal += 1

            msg_parts: dict[str, int] = Counter()
            for mid, sid, ptype, data_str in conn.execute("SELECT message_id, session_id, type, data FROM session_part"):
                parts_total += 1
                msg_parts[mid] += 1
                pb = len((data_str or "").encode("utf-8"))
                sess_bytes[sid] += pb
                total_payload_bytes += pb
                pt = ptype if ptype in ("text", "tool", "patch", "reasoning") else "other"
                part_type_counts[pt] += 1
                if not isinstance(data_str, str):
                    continue
                try:
                    pd = json.loads(data_str)
                except Exception:
                    continue
                if not isinstance(pd, dict):
                    continue
                if pt == "text":
                    txt = pd.get("text")
                    if isinstance(txt, str) and txt:
                        r = msg_role_map.get(mid, "assistant")
                        arr = text_bytes_by_role.setdefault(r, [])
                        if len(arr) < 10000:
                            arr.append(len(txt.encode("utf-8")))
                elif pt == "tool":
                    tool_total += 1
                    tname = str(pd.get("tool") or pd.get("name") or "bash").strip().lower()
                    tool_counts[tname] += 1
                    st = pd.get("state") if isinstance(pd.get("state"), dict) else {}
                    if st.get("status") == "error":
                        tool_err += 1
                    out = st.get("output")
                    if isinstance(out, str) and len(tool_output_bytes) < 5000:
                        tool_output_bytes.append(len(out.encode("utf-8")))
                    inp = st.get("input") if isinstance(st.get("input"), dict) else {}
                    _extract_safe_ext(inp.get("filePath") or inp.get("path"), ext_counts)

            msgs_per_sess = [max(1, v) for v in sess_msgs.values()]
            parts_per_msg = [max(1, v) for v in msg_parts.values()]
            session_sizes = [v for v in sess_bytes.values() if v > 0]
        elif "message" in tables and "part" in tables:
            msg_rows = conn.execute("SELECT id, session_id, data FROM message").fetchall()
            msg_role_map: dict[str, str] = {}
            sess_msgs: dict[str, int] = Counter()
            sess_bytes: dict[str, int] = Counter()
            for mid, sid, data_str in msg_rows:
                raw = data_str if isinstance(data_str, str) else ""
                db_len = len(raw.encode("utf-8"))
                sess_msgs[sid] += 1
                sess_bytes[sid] += db_len
                total_payload_bytes += db_len
                mtype = ""
                if raw:
                    try:
                        md = json.loads(raw)
                        if isinstance(md, dict):
                            mtype = str(md.get("role") or md.get("type") or "")
                    except Exception:
                        md = None
                role = "user" if mtype == "user" else ("system" if mtype == "system" else "assistant")
                msg_role_map[mid] = role
                role_counts[role] += 1
                if role == "user" and raw:
                    user_total += 1
                    try:
                        md_obj = json.loads(raw)
                        txt = md_obj.get("text") if isinstance(md_obj, dict) else ""
                    except Exception:
                        txt = ""
                    if isinstance(txt, str) and txt:
                        if len(text_bytes_by_role["user"]) < 10000:
                            text_bytes_by_role["user"].append(len(txt.encode("utf-8")))
                        if DECISION_RE.search(txt[:2000]):
                            user_with_signal += 1

            msg_parts: dict[str, int] = Counter()
            for mid, sid, data_str in conn.execute("SELECT message_id, session_id, data FROM part"):
                parts_total += 1
                msg_parts[mid] += 1
                raw = data_str if isinstance(data_str, str) else ""
                pb = len(raw.encode("utf-8"))
                sess_bytes[sid] += pb
                total_payload_bytes += pb
                if not raw:
                    part_type_counts["other"] += 1
                    continue
                try:
                    pd = json.loads(raw)
                except Exception:
                    part_type_counts["other"] += 1
                    continue
                if not isinstance(pd, dict):
                    part_type_counts["other"] += 1
                    continue
                ptype = str(pd.get("type") or "other")
                pt = ptype if ptype in ("text", "tool", "patch", "reasoning") else "other"
                part_type_counts[pt] += 1
                if pt == "text":
                    txt = pd.get("text")
                    if isinstance(txt, str) and txt:
                        r = msg_role_map.get(mid, "assistant")
                        arr = text_bytes_by_role.setdefault(r, [])
                        if len(arr) < 10000:
                            arr.append(len(txt.encode("utf-8")))
                        if r == "user":
                            user_total += 1
                            if DECISION_RE.search(txt[:2000]):
                                user_with_signal += 1
                elif pt == "tool":
                    tool_total += 1
                    tname = str(pd.get("tool") or pd.get("name") or "bash").strip().lower()
                    tool_counts[tname] += 1
                    st = pd.get("state") if isinstance(pd.get("state"), dict) else {}
                    if st.get("status") == "error":
                        tool_err += 1
                    out = st.get("output")
                    if isinstance(out, str) and len(tool_output_bytes) < 5000:
                        tool_output_bytes.append(len(out.encode("utf-8")))
                    inp = st.get("input") if isinstance(st.get("input"), dict) else {}
                    _extract_safe_ext(inp.get("filePath") or inp.get("path"), ext_counts)

            msgs_per_sess = [max(1, v) for v in sess_msgs.values()]
            parts_per_msg = [max(1, v) for v in msg_parts.values()]
            session_sizes = [v for v in sess_bytes.values() if v > 0]
        else:
            raise ValueError(f"Unsupported OpenCode SQLite schema in {oc_db}: tables={sorted(tables)}")
    finally:
        conn.close()

    total_mib = max(1e-6, total_payload_bytes / (1024.0 * 1024.0))
    profile = {
        "schema_version": 1,
        "host": "opencode",
        "target_wire_schema": "v1",
        "scale": {
            "parts_per_mib": round(parts_total / total_mib, 2),
            "session_payload_bytes_quantiles": quantiles(session_sizes),
            "top10pct_sessions_share_bytes": top10pct_share(session_sizes),
            "mean_session_bytes": quantiles(session_sizes)["mean"],
            "messages_per_session_quantiles": quantiles(msgs_per_sess),
            "parts_per_message_quantiles": quantiles(parts_per_msg),
        },
        "message_composition": {
            "role_shares": normalize_shares(role_counts, top_n=4) or {"user": 0.45, "assistant": 0.55},
            "part_type_shares": normalize_shares(part_type_counts, top_n=6) or {"text": 0.65, "tool": 0.30, "patch": 0.05},
            "text_bytes_by_role": {
                "user": quantiles(text_bytes_by_role["user"] or [120, 480, 1200]),
                "assistant": quantiles(text_bytes_by_role["assistant"] or [320, 960, 2400]),
            },
            "tool_output_bytes": quantiles(tool_output_bytes or [180, 720, 3200]),
        },
        "tools": {
            "tool_name_shares": normalize_shares(tool_counts, top_n=10) or {"bash": 0.45, "read": 0.30, "edit": 0.25},
            "tool_error_share": round(tool_err / max(1, tool_total), 4),
        },
        "signals": {
            "user_decision_signal_share": round(user_with_signal / max(1, user_total), 4),
            "ext_shares": normalize_shares(ext_counts, top_n=14),
        },
    }
    skeleton = {
        "schema_version": 1,
        "host": "opencode",
        "target_wire_schema": "v1",
        "tables": {
            "project": ["id", "worktree", "time_created"],
            "session": ["id", "project_id", "parent_id", "slug", "directory", "title", "version", "time_created", "time_updated"],
            "message": ["id", "session_id", "time_created", "time_updated", "data"],
            "part": ["id", "message_id", "session_id", "time_created", "time_updated", "data"],
        },
        "part_types": {
            "text": {"first_key": "type", "required_keys": ["type", "text"]},
            "tool": {"first_key": "type", "required_keys": ["type", "callID", "tool", "state"]},
            "patch": {"first_key": "type", "required_keys": ["type", "files"]},
        },
    }
    return profile, skeleton


def main() -> None:
    home = Path.home()
    hosts = [
        ("claude", home / ".claude" / "projects", profile_claude),
        ("cursor", home / "Library" / "Application Support" / "Cursor" / "User" / "globalStorage" / "state.vscdb", profile_cursor),
        ("opencode", home / ".local" / "share" / "opencode" / "opencode.db", profile_opencode),
    ]
    for name, src, fn in hosts:
        if not src.exists():
            raise SystemExit(f"Missing local source for {name}: {src}")
        prof, skel = fn(src)
        assert_sanitized(prof, name)
        assert_sanitized(skel, f"{name}_skeleton")
        p_path = OUT_DIR / f"{name}_calibration_profile.json"
        s_path = OUT_DIR / f"{name}_schema_skeleton.json"
        p_path.write_text(json.dumps(prof, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        s_path.write_text(json.dumps(skel, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        print(f"Wrote {p_path.name} and {s_path.name} cleanly.")


if __name__ == "__main__":
    main()
