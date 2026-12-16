#!/usr/bin/env python3
"""Shared statistical profiler for Codex rollout JSONL datasets.

Computes distribution, schema-type breakdown, tool-output taxonomy, lexical/CJK
metrics, session structure, and decision-signal rates without storing raw text,
paths, or identifiers. Used identically on real and synthetic datasets.
"""

from __future__ import annotations

import collections
import hashlib
import json
import math
import re
from datetime import datetime
from pathlib import Path
from typing import Any

TOKEN_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]{2,}")
PATH_TOKEN_RE = re.compile(r"(?:[A-Za-z0-9_.-]+/)+[A-Za-z0-9_.-]+\.[A-Za-z0-9]{1,8}")
CJK_RE = re.compile(r"[\u4e00-\u9fff]")

BENCH_TERMS = (
    "error",
    "cargo",
    "failed",
    "crates",
    "test",
    "src",
    "process_batch",
    "sqlite",
    "wal",
)
BENCH_TERM_PATTERNS = {t: re.compile(rf"\b{re.escape(t)}\b", re.IGNORECASE) for t in BENCH_TERMS}

TRACKED_EXTS = (
    "rs",
    "ts",
    "tsx",
    "js",
    "py",
    "go",
    "md",
    "json",
    "toml",
    "yaml",
    "swift",
    "kt",
    "java",
    "vue",
    "css",
    "html",
    "sh",
)
EXT_RE = re.compile(
    r"(?<![A-Za-z0-9_])\.(" + "|".join(TRACKED_EXTS) + r")(?![A-Za-z0-9_])",
    re.IGNORECASE,
)

EXIT_CODE_RES = (
    re.compile(r"Process exited with code\s+(-?\d+)", re.IGNORECASE),
    re.compile(r"Exit code:\s*(-?\d+)", re.IGNORECASE),
)

DECISION_ZH_RE = re.compile(r"确认|决定|统一|改用|不要|禁止|必须|以后|别再|保持|回退|放弃")
DECISION_EN_RE = re.compile(
    r"\b(always|never|don't|do not|must|instead|switch to|revert|stop using|from now on|let's use)\b",
    re.IGNORECASE,
)

RE_DIFF_PATCH = re.compile(
    r"(^|\n)(\*\*\* Begin Patch|\*\*\* Update File:|diff --git |@@ -\d+,\d+ \+\d+,\d+ @@)"
)
RE_TEST_SUMMARY = re.compile(
    r"(test result:|passed;\s*\d+\s*failed|Test Files\s+\d+|Ran \d+ tests? in|PASS\s+\S+|FAIL\s+\S+)",
    re.IGNORECASE,
)
RE_LANG_ERROR = re.compile(
    r"(error\[E\d+\]:|TypeError:|SyntaxError:|ReferenceError:|Traceback \(most recent call last\):|"
    r"TS\d{4}:|npm ERR!|Cargo failed|AssertionError:|panicked at )"
)
RE_STACK_TRACE = re.compile(r"(stack backtrace:|^\s+\d+:\s+0x[0-9a-f]+|\bat\s+\S+:\d+:\d+)", re.MULTILINE)
RE_FILE_LIST = re.compile(r"^([^\s\n]+/[^\s\n]+\n){3,}", re.MULTILINE)


def percentile_from_sorted(ordered: list[float | int], q: float) -> float:
    if not ordered:
        return 0.0
    if len(ordered) == 1:
        return float(ordered[0])
    pos = (len(ordered) - 1) * q
    lo = math.floor(pos)
    hi = math.ceil(pos)
    if lo == hi:
        return float(ordered[lo])
    return float(ordered[lo]) + (float(ordered[hi]) - float(ordered[lo])) * (pos - lo)


def quantiles(values: list[float | int], probs: tuple[float, ...], digits: int = 1) -> dict[str, float]:
    if not values:
        return {f"p{int(round(p * 100))}": 0.0 for p in probs} | {"max": 0.0, "mean": 0.0}
    ordered = sorted(values)
    out: dict[str, float] = {}
    for p in probs:
        label = f"p{int(round(p * 100))}"
        out[label] = round(percentile_from_sorted(ordered, p), digits)
    out["max"] = round(float(ordered[-1]), digits)
    out["mean"] = round(sum(ordered) / len(ordered), digits)
    return out


def parse_iso_ts(val: Any) -> float | None:
    if isinstance(val, (int, float)):
        if val > 1e12:
            return float(val) / 1000.0
        if val > 1e8:
            return float(val)
        return None
    if not isinstance(val, str) or not val:
        return None
    s = val.strip()
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    try:
        return datetime.fromisoformat(s).timestamp()
    except ValueError:
        return None


def classify_record(obj: dict[str, Any]) -> str:
    t = str(obj.get("type") or "unknown")
    if t != "response_item":
        return t
    pl = obj.get("payload")
    if not isinstance(pl, dict):
        return "response_item:unknown"
    pt = str(pl.get("type") or "unknown")
    if pt == "message":
        role = str(pl.get("role") or "unknown")
        return f"response_item:message:{role}"
    return f"response_item:{pt}"


def extract_message_text(pl: dict[str, Any]) -> str:
    content = pl.get("content")
    if isinstance(content, str):
        return content
    if not isinstance(content, list):
        return ""
    parts: list[str] = []
    for item in content:
        if isinstance(item, dict):
            txt = item.get("text")
            if isinstance(txt, str) and txt:
                parts.append(txt)
        elif isinstance(item, str):
            parts.append(item)
    return "".join(parts)


def extract_output_text(pl: dict[str, Any]) -> tuple[str, int | None]:
    out = pl.get("output")
    exit_code: int | None = None
    if isinstance(pl.get("exit_code"), int):
        exit_code = int(pl["exit_code"])
    if isinstance(out, str):
        stripped = out.strip()
        if exit_code is None and stripped.startswith("{") and stripped.endswith("}"):
            try:
                parsed = json.loads(stripped)
                if isinstance(parsed, dict) and isinstance(parsed.get("metadata"), dict):
                    ec = parsed["metadata"].get("exit_code")
                    if isinstance(ec, int):
                        exit_code = ec
                elif isinstance(parsed, dict) and isinstance(parsed.get("exit_code"), int):
                    exit_code = parsed["exit_code"]
            except Exception:
                pass
        txt = out
    elif out is None:
        txt = ""
    else:
        txt = json.dumps(out, ensure_ascii=False)
    if exit_code is None:
        for pat in EXIT_CODE_RES:
            m = pat.search(txt)
            if m:
                try:
                    exit_code = int(m.group(1))
                    break
                except ValueError:
                    pass
    return txt, exit_code


def classify_output_content(txt: str) -> str:
    s = txt.strip()
    if not s:
        return "empty"
    if RE_DIFF_PATCH.search(txt):
        return "diff_patch"
    if RE_TEST_SUMMARY.search(txt):
        return "test_summary"
    if RE_LANG_ERROR.search(txt):
        return "rust_ts_py_error"
    if RE_STACK_TRACE.search(txt):
        return "stack_trace"
    if (s.startswith("{") and s.endswith("}")) or (s.startswith("[") and s.endswith("]")):
        try:
            json.loads(s)
            return "json"
        except Exception:
            pass
    if RE_FILE_LIST.search(txt):
        return "file_list"
    return "other"


def bucket_exit_code(code: int | None) -> str:
    if code is None:
        return "unmatched"
    if code == 0:
        return "0"
    if code == 1:
        return "1"
    if code == 2:
        return "2"
    return "nonzero_other"


def safe_tool_name(raw_name: Any) -> str:
    if not isinstance(raw_name, str) or not raw_name:
        return "_unknown"
    cleaned = raw_name.strip()
    if re.fullmatch(r"[A-Za-z0-9_.:-]{1,40}", cleaned):
        return cleaned
    return "_other"


def safe_subtype_name(raw: Any) -> str:
    if not isinstance(raw, str) or not raw:
        return "_unknown"
    cleaned = raw.strip()
    if re.fullmatch(r"[A-Za-z0-9_.:-]{1,40}", cleaned):
        return cleaned
    return "_other"


def profile_dir(sessions_root: str | Path) -> dict[str, Any]:
    root = Path(sessions_root).expanduser()
    files = sorted(p for p in root.rglob("*.jsonl") if p.is_file())
    if not files:
        raise RuntimeError(f"No .jsonl files found under {root}")

    file_sizes: list[int] = []
    total_lines = 0
    bad_lines = 0

    type_counts: collections.Counter[str] = collections.Counter()
    type_bytes: collections.Counter[str] = collections.Counter()
    type_line_sizes: dict[str, list[int]] = collections.defaultdict(list)

    event_subtype_counts: collections.Counter[str] = collections.Counter()
    event_subtype_bytes: collections.Counter[str] = collections.Counter()

    custom_tool_names: collections.Counter[str] = collections.Counter()
    func_tool_names: collections.Counter[str] = collections.Counter()
    cu_containers: collections.Counter[str] = collections.Counter()
    fn_containers: collections.Counter[str] = collections.Counter()
    cu_list_item_types: collections.Counter[str] = collections.Counter()
    fn_list_item_types: collections.Counter[str] = collections.Counter()
    custom_out_sizes: list[int] = []
    func_out_sizes: list[int] = []
    msg_sizes_by_role: dict[str, list[int]] = collections.defaultdict(list)

    exit_buckets: collections.Counter[str] = collections.Counter()
    output_cats: collections.Counter[str] = collections.Counter()

    # Sample every 5th file deterministically for lexical/CJK/token distribution
    sample_tokens: collections.Counter[str] = collections.Counter()
    sample_total_tokens = 0
    sample_bytes = 0
    sample_path_tokens = 0
    bench_term_counts: collections.Counter[str] = collections.Counter()
    ext_counts: collections.Counter[str] = collections.Counter()

    user_total_chars = 0
    user_cjk_chars = 0
    asst_total_chars = 0
    asst_cjk_chars = 0

    user_turns_per_file: list[int] = []
    cwd_session_counts: collections.Counter[bytes] = collections.Counter()
    sessions_without_cwd = 0
    subagent_files = 0

    session_durations: list[float] = []
    record_intervals: list[float] = []

    dev_total_bytes = 0
    dev_unique_bytes = 0
    seen_dev_hashes: set[bytes] = set()

    user_msg_total = 0
    user_decision_hits = 0
    decision_signal_total = 0

    for f_idx, fpath in enumerate(files):
        sz = fpath.stat().st_size
        file_sizes.append(sz)
        is_text_sample = (f_idx % 5 == 0)
        if is_text_sample:
            sample_bytes += sz

        file_user_turns = 0
        file_cwd_hash: bytes | None = None
        has_subagent = False
        first_ts: float | None = None
        last_ts: float | None = None
        prev_ts: float | None = None

        with fpath.open("rb") as fh:
            for raw_line in fh:
                total_lines += 1
                line_len = len(raw_line)
                try:
                    obj = json.loads(raw_line)
                except Exception:
                    bad_lines += 1
                    continue
                if not isinstance(obj, dict):
                    bad_lines += 1
                    continue

                ts = parse_iso_ts(obj.get("timestamp"))
                if ts is not None:
                    if first_ts is None or ts < first_ts:
                        first_ts = ts
                    if last_ts is None or ts > last_ts:
                        last_ts = ts
                    if prev_ts is not None and ts >= prev_ts:
                        delta = ts - prev_ts
                        if delta <= 86400.0:
                            record_intervals.append(delta)
                    prev_ts = ts

                rec_class = classify_record(obj)
                type_counts[rec_class] += 1
                type_bytes[rec_class] += line_len
                type_line_sizes[rec_class].append(line_len)

                top_t = obj.get("type")
                pl = obj.get("payload") if isinstance(obj.get("payload"), dict) else {}

                if "inter_agent" in str(top_t or "") or (
                    top_t == "response_item" and "inter_agent" in str(pl.get("type") or "")
                ):
                    has_subagent = True

                if top_t == "session_meta" and file_cwd_hash is None:
                    cwd_val = pl.get("cwd")
                    if isinstance(cwd_val, str) and cwd_val:
                        file_cwd_hash = hashlib.blake2b(cwd_val.encode("utf-8"), digest_size=8).digest()
                elif top_t == "event_msg":
                    ev_sub = safe_subtype_name(pl.get("type"))
                    event_subtype_counts[ev_sub] += 1
                    event_subtype_bytes[ev_sub] += line_len
                elif top_t == "response_item":
                    pt = pl.get("type")
                    if pt == "message":
                        role = str(pl.get("role") or "unknown")
                        txt = extract_message_text(pl)
                        txt_bytes = len(txt.encode("utf-8"))
                        msg_sizes_by_role[role].append(txt_bytes)

                        if role == "user":
                            file_user_turns += 1
                            user_msg_total += 1
                            user_total_chars += len(txt)
                            user_cjk_chars += len(CJK_RE.findall(txt))
                            zh_hits = len(DECISION_ZH_RE.findall(txt))
                            en_hits = len(DECISION_EN_RE.findall(txt))
                            if zh_hits + en_hits > 0:
                                user_decision_hits += 1
                                decision_signal_total += zh_hits + en_hits
                        elif role == "assistant":
                            asst_total_chars += len(txt)
                            asst_cjk_chars += len(CJK_RE.findall(txt))
                        elif role == "developer":
                            dev_total_bytes += txt_bytes
                            dh = hashlib.blake2b(txt.encode("utf-8"), digest_size=16).digest()
                            if dh not in seen_dev_hashes:
                                seen_dev_hashes.add(dh)
                                dev_unique_bytes += txt_bytes

                        if is_text_sample and txt:
                            toks = TOKEN_RE.findall(txt.lower())
                            sample_total_tokens += len(toks)
                            sample_tokens.update(toks)
                            sample_path_tokens += len(PATH_TOKEN_RE.findall(txt))
                            for term, pat in BENCH_TERM_PATTERNS.items():
                                bench_term_counts[term] += len(pat.findall(txt))
                            for ext in EXT_RE.findall(txt):
                                ext_counts[ext.lower()] += 1

                    elif pt in ("custom_tool_call", "function_call"):
                        tname = safe_tool_name(pl.get("name"))
                        if pt == "custom_tool_call":
                            custom_tool_names[tname] += 1
                        else:
                            func_tool_names[tname] += 1
                        if is_text_sample:
                            arg_raw = pl.get("input") if pt == "custom_tool_call" else pl.get("arguments")
                            arg_s = arg_raw if isinstance(arg_raw, str) else json.dumps(arg_raw or "", ensure_ascii=False)
                            for ext in EXT_RE.findall(arg_s):
                                ext_counts[ext.lower()] += 1
                            sample_path_tokens += len(PATH_TOKEN_RE.findall(arg_s))
                            toks = TOKEN_RE.findall(arg_s.lower())
                            sample_total_tokens += len(toks)
                            sample_tokens.update(toks)
                            for term, pat in BENCH_TERM_PATTERNS.items():
                                bench_term_counts[term] += len(pat.findall(arg_s))

                    elif pt in ("custom_tool_call_output", "function_call_output"):
                        raw_out = pl.get("output")
                        c_counter = cu_containers if pt == "custom_tool_call_output" else fn_containers
                        lt_counter = cu_list_item_types if pt == "custom_tool_call_output" else fn_list_item_types
                        if isinstance(raw_out, list):
                            c_counter["list"] += 1
                            for it in raw_out:
                                it_t = safe_subtype_name(it.get("type")) if isinstance(it, dict) else "_scalar"
                                lt_counter[it_t] += 1
                        elif isinstance(raw_out, str):
                            s_out = raw_out.strip()
                            is_json_str = False
                            if s_out.startswith(("{", "[")):
                                try:
                                    json.loads(s_out)
                                    is_json_str = True
                                except Exception:
                                    pass
                            c_counter["str_json" if is_json_str else "str_text"] += 1
                        else:
                            c_counter["str_text"] += 1
                        out_txt, exit_code = extract_output_text(pl)
                        out_len = len(out_txt.encode("utf-8"))
                        if pt == "custom_tool_call_output":
                            custom_out_sizes.append(out_len)
                        else:
                            func_out_sizes.append(out_len)
                        exit_buckets[bucket_exit_code(exit_code)] += 1
                        output_cats[classify_output_content(out_txt)] += 1
                        if is_text_sample and out_txt:
                            toks = TOKEN_RE.findall(out_txt.lower())
                            sample_total_tokens += len(toks)
                            sample_tokens.update(toks)
                            sample_path_tokens += len(PATH_TOKEN_RE.findall(out_txt))
                            for term, pat in BENCH_TERM_PATTERNS.items():
                                bench_term_counts[term] += len(pat.findall(out_txt))
                            for ext in EXT_RE.findall(out_txt):
                                ext_counts[ext.lower()] += 1

        user_turns_per_file.append(file_user_turns)
        if file_cwd_hash is not None:
            cwd_session_counts[file_cwd_hash] += 1
        else:
            sessions_without_cwd += 1
        if has_subagent:
            subagent_files += 1
        if first_ts is not None and last_ts is not None and last_ts >= first_ts:
            session_durations.append(last_ts - first_ts)

    total_bytes = sum(file_sizes)
    total_mib = total_bytes / (1024.0 * 1024.0)
    sample_mib = sample_bytes / (1024.0 * 1024.0) if sample_bytes > 0 else total_mib

    sorted_sizes = sorted(file_sizes)
    top10_n = max(1, len(sorted_sizes) // 10)
    top10_share = sum(sorted_sizes[-top10_n:]) / total_bytes if total_bytes > 0 else 0.0

    file_probs = tuple(i / 20.0 for i in range(1, 20)) + (0.99,)

    record_types_out: dict[str, Any] = {}
    for rc, cnt in type_counts.most_common():
        if len(record_types_out) >= 30 and type_bytes[rc] / max(1, total_bytes) < 0.001:
            continue
        record_types_out[rc] = {
            "count": cnt,
            "count_per_mib": round(cnt / total_mib, 3),
            "bytes": type_bytes[rc],
            "byte_share": round(type_bytes[rc] / max(1, total_bytes), 5),
            "line_bytes": quantiles(type_line_sizes[rc], (0.5, 0.9, 0.99)),
        }

    total_event_cnt = sum(event_subtype_counts.values())
    total_event_bytes = sum(event_subtype_bytes.values())
    event_subtypes_out = {}
    for sub, cnt in event_subtype_counts.most_common(25):
        event_subtypes_out[sub] = {
            "count": cnt,
            "count_per_mib": round(cnt / total_mib, 3),
            "count_share": round(cnt / max(1, total_event_cnt), 5),
            "byte_share": round(event_subtype_bytes[sub] / max(1, total_event_bytes), 5),
        }

    def _dist(counter: collections.Counter[str], top_k: int = 20) -> dict[str, Any]:
        tot = sum(counter.values())
        items = counter.most_common(top_k)
        shares = {k: round(v / max(1, tot), 5) for k, v in items}
        rem = tot - sum(v for _, v in items)
        if rem > 0:
            shares["_other"] = round(shares.get("_other", 0.0) + rem / max(1, tot), 5)
        return {"total": tot, "shares": shares}

    top20_token_count = sum(c for _, c in sample_tokens.most_common(20))

    return {
        "schema_version": 1,
        "scale": {
            "files": len(files),
            "total_bytes": total_bytes,
            "total_mib": round(total_mib, 2),
            "total_lines": total_lines,
            "bad_lines": bad_lines,
            "lines_per_mib": round(total_lines / total_mib, 2),
            "file_size_bytes_quantiles": quantiles(sorted_sizes, file_probs, digits=1),
            "top10pct_files_share_bytes": round(top10_share, 4),
        },
        "record_composition": {
            "by_type": record_types_out,
            "event_msg_subtypes": event_subtypes_out,
            "compacted": {
                "count": type_counts.get("compacted", 0),
                "count_per_mib": round(type_counts.get("compacted", 0) / total_mib, 4),
                "byte_share": round(type_bytes.get("compacted", 0) / max(1, total_bytes), 5),
                "line_bytes": quantiles(type_line_sizes.get("compacted", []), (0.5, 0.9, 0.99)),
            },
            "reasoning": {
                "count": type_counts.get("response_item:reasoning", 0),
                "count_per_mib": round(type_counts.get("response_item:reasoning", 0) / total_mib, 4),
                "byte_share": round(type_bytes.get("response_item:reasoning", 0) / max(1, total_bytes), 5),
                "line_bytes": quantiles(type_line_sizes.get("response_item:reasoning", []), (0.5, 0.9, 0.99)),
            },
        },
        "tools": {
            "custom_tool_names": _dist(custom_tool_names),
            "function_tool_names": _dist(func_tool_names),
            "custom_to_function_call_ratio": round(
                sum(custom_tool_names.values()) / max(1, sum(func_tool_names.values())), 4
            ),
            "custom_output_bytes": quantiles(custom_out_sizes, (0.1, 0.25, 0.5, 0.75, 0.9, 0.95, 0.99)),
            "function_output_bytes": quantiles(func_out_sizes, (0.1, 0.25, 0.5, 0.75, 0.9, 0.95, 0.99)),
            "message_text_bytes_by_role": {
                role: quantiles(vals, (0.1, 0.25, 0.5, 0.75, 0.9, 0.95, 0.99))
                for role, vals in sorted(msg_sizes_by_role.items())
            },
            "exit_codes": _dist(exit_buckets),
            "output_categories": _dist(output_cats),
            "output_container_shares": {
                "custom_tool_call_output": _dist(cu_containers)["shares"],
                "custom_list_item_types": _dist(cu_list_item_types)["shares"],
                "function_call_output": _dist(fn_containers)["shares"],
                "function_list_item_types": _dist(fn_list_item_types)["shares"],
            },
        },
        "text_sample_every_5": {
            "sample_files": sum(1 for i in range(len(files)) if i % 5 == 0),
            "sample_mib": round(sample_mib, 2),
            "total_tokens": sample_total_tokens,
            "distinct_tokens": len(sample_tokens),
            "tokens_per_mib": round(sample_total_tokens / sample_mib, 2),
            "distinct_per_1k_tokens": round(1000.0 * len(sample_tokens) / max(1, sample_total_tokens), 2),
            "top20_token_share": round(top20_token_count / max(1, sample_total_tokens), 5),
            "path_tokens_per_mib": round(sample_path_tokens / sample_mib, 2),
            "user_cjk_char_ratio": round(user_cjk_chars / max(1, user_total_chars), 5),
            "assistant_cjk_char_ratio": round(asst_cjk_chars / max(1, asst_total_chars), 5),
            "bench_terms_per_mib": {
                t: round(bench_term_counts[t] / sample_mib, 3) for t in BENCH_TERMS
            },
            "tool_input_extensions": _dist(ext_counts, top_k=20),
        },
        "session_structure": {
            "user_turns_per_file": quantiles(user_turns_per_file, (0.1, 0.25, 0.5, 0.75, 0.9, 0.95, 0.99)),
            "distinct_cwds": len(cwd_session_counts),
            "sessions_without_cwd": sessions_without_cwd,
            "sessions_per_cwd": quantiles(list(cwd_session_counts.values()), (0.25, 0.5, 0.75, 0.9, 0.95, 0.99)),
            "subagent_file_ratio": round(subagent_files / len(files), 5),
            "session_duration_sec": quantiles(session_durations, (0.25, 0.5, 0.75, 0.9, 0.95, 0.99)),
            "record_interval_sec": quantiles(record_intervals, (0.25, 0.5, 0.75, 0.9, 0.95, 0.99)),
            "developer_msg_total_bytes": dev_total_bytes,
            "developer_msg_unique_bytes": dev_unique_bytes,
            "developer_msg_dup_ratio": round(
                (dev_total_bytes - dev_unique_bytes) / max(1, dev_total_bytes), 5
            ),
        },
        "decision_signals": {
            "user_msgs_total": user_msg_total,
            "user_msgs_with_signal": user_decision_hits,
            "user_decision_msg_ratio": round(user_decision_hits / max(1, user_msg_total), 5),
            "decision_signals_total": decision_signal_total,
            "decision_signals_per_mib": round(decision_signal_total / total_mib, 3),
        },
    }
