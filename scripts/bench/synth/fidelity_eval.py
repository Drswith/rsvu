#!/usr/bin/env python3
"""Public fidelity evaluator comparing a synthetic Codex rollout corpus against real_profile.json."""

from __future__ import annotations

import argparse
import json
import math
from pathlib import Path
from typing import Any

try:
    from .profile_lib import profile_dir
except ImportError:
    from profile_lib import profile_dir

SOFT_SCORE_MAP = {"pass": 1.0, "warn": 0.5, "fail": 0.0}


def _interp_cdf(qmap: dict[str, float], x: float) -> float:
    pts: list[tuple[float, float]] = []
    for k, v in qmap.items():
        if k.startswith("p") and k[1:].isdigit():
            pts.append((float(v), int(k[1:]) / 100.0))
    if not pts:
        return 0.0
    pts.sort(key=lambda t: (t[0], t[1]))
    if x < pts[0][0]:
        return 0.0
    if x >= pts[-1][0]:
        return pts[-1][1]
    # Handle duplicate quantile values gracefully
    exact_probs = [p for val, p in pts if val == x]
    if exact_probs:
        return max(exact_probs)
    for i in range(len(pts) - 1):
        v0, p0 = pts[i]
        v1, p1 = pts[i + 1]
        if v0 <= x <= v1:
            if v1 == v0:
                return p1
            return p0 + (p1 - p0) * (x - v0) / (v1 - v0)
    return 1.0


def quantile_ks(q_real: dict[str, float], q_synth: dict[str, float]) -> float:
    grid = set()
    for qm in (q_real, q_synth):
        for k, v in qm.items():
            if k.startswith("p") and k[1:].isdigit():
                grid.add(float(v))
    if not grid:
        return 1.0
    return round(max(abs(_interp_cdf(q_real, x) - _interp_cdf(q_synth, x)) for x in grid), 4)


def jsd(p_map: dict[str, float], q_map: dict[str, float]) -> float:
    keys = set(p_map.keys()) | set(q_map.keys())
    if not keys:
        return 0.0
    p_tot = sum(max(0.0, float(p_map.get(k, 0.0))) for k in keys) or 1.0
    q_tot = sum(max(0.0, float(q_map.get(k, 0.0))) for k in keys) or 1.0
    div = 0.0
    for k in keys:
        p = max(0.0, float(p_map.get(k, 0.0))) / p_tot
        q = max(0.0, float(q_map.get(k, 0.0))) / q_tot
        m = 0.5 * (p + q)
        if p > 0 and m > 0:
            div += 0.5 * p * math.log(p / m)
        if q > 0 and m > 0:
            div += 0.5 * q * math.log(q / m)
    return round(div, 5)


def _extract_dict_keys(node: dict[str, Any], obj: dict[str, Any], sig: str, path: str, violations: list[str]) -> None:
    if len(violations) >= 30:
        return
    allowed = node.get("keys")
    if not isinstance(allowed, dict):
        return
    if "_dynamic_key" in allowed:
        sub = allowed["_dynamic_key"]
        for _, v in obj.items():
            if isinstance(v, dict) and isinstance(sub, dict):
                _extract_dict_keys(sub, v, sig, f"{path}.*", violations)
        return
    for k, v in obj.items():
        ks = str(k)
        if ks not in allowed:
            # Top-level optional envelope fields observed across records
            if path == "" and ks in ("timestamp", "type", "payload", "ordinal"):
                continue
            violations.append(f"{sig}:{path}.{ks}")
            if len(violations) >= 30:
                return
            continue
        child_node = allowed[ks]
        if isinstance(v, dict):
            _extract_dict_keys(child_node, v, sig, f"{path}.{ks}" if path else ks, violations)
        elif isinstance(v, list) and isinstance(child_node.get("items"), dict):
            item_node = child_node["items"]
            for item in v[:8]:
                if isinstance(item, dict):
                    _extract_dict_keys(item_node, item, sig, f"{path}.{ks}[]", violations)


def check_schema_conformance(sessions_root: Path, skeleton: dict[str, Any]) -> dict[str, Any]:
    sigs = skeleton.get("record_signatures") or {}
    unknown_sigs: set[str] = set()
    key_violations: list[str] = []
    checked = 0
    for fpath in sorted(sessions_root.rglob("*.jsonl")):
        with fpath.open("rb") as fh:
            for raw in fh:
                checked += 1
                try:
                    obj = json.loads(raw)
                except Exception:
                    continue
                if not isinstance(obj, dict):
                    continue
                t = str(obj.get("type") or "unknown")
                if t in ("response_item", "event_msg") and isinstance(obj.get("payload"), dict):
                    pt = str(obj["payload"].get("type") or "unknown")
                    sig = f"{t}:{pt}"
                else:
                    sig = t
                if sig not in sigs:
                    unknown_sigs.add(sig)
                    continue
                _extract_dict_keys(sigs[sig], obj, sig, "", key_violations)
    return {
        "lines_checked": checked,
        "unknown_signatures": sorted(unknown_sigs)[:20],
        "key_violation_samples": key_violations[:20],
        "conforms": (len(unknown_sigs) == 0 and len(key_violations) == 0),
    }


def resolve_sessions_dir(data_path: Path) -> Path:
    if (data_path / "sessions").is_dir():
        return data_path / "sessions"
    return data_path


def evaluate(
    data_dir: Path,
    real_prof: dict[str, Any],
    skeleton: dict[str, Any],
    *,
    expect_mib: float = 1024.0,
) -> dict[str, Any]:
    sessions_root = resolve_sessions_dir(data_dir)
    synth_prof = profile_dir(sessions_root)
    schema_check = check_schema_conformance(sessions_root, skeleton)

    r_scale, s_scale = real_prof["scale"], synth_prof["scale"]
    r_rec, s_rec = real_prof["record_composition"], synth_prof["record_composition"]
    r_tools, s_tools = real_prof["tools"], synth_prof["tools"]
    r_txt, s_txt = real_prof["text_sample_every_5"], synth_prof["text_sample_every_5"]
    r_sess, s_sess = real_prof["session_structure"], synth_prof["session_structure"]
    r_dec, s_dec = real_prof["decision_signals"], synth_prof["decision_signals"]

    # Hard Gate G1: Format & coverage
    required_types = [
        k for k, v in r_rec["by_type"].items() if float(v.get("byte_share", 0.0)) >= 0.005
    ]
    missing_types = [k for k in required_types if s_rec["by_type"].get(k, {}).get("count", 0) == 0]
    g1_pass = (
        s_scale["bad_lines"] == 0
        and schema_check["conforms"]
        and len(missing_types) == 0
    )

    # Hard Gate G4: Scale within +-10% of expect_mib and derived expected file count
    mean_file_bytes = float(
        r_scale.get("mean_file_bytes") or r_scale["file_size_bytes_quantiles"]["mean"]
    )
    expected_files = max(1, round(expect_mib * (1024.0 * 1024.0) / max(1.0, mean_file_bytes)))
    files_ratio = s_scale["files"] / expected_files
    mib_ratio = s_scale["total_mib"] / max(0.01, expect_mib)
    g4_pass = (0.90 <= files_ratio <= 1.10) and (0.90 <= mib_ratio <= 1.10)

    metrics: list[dict[str, Any]] = []

    def add_metric(name: str, real_v: Any, synth_v: Any, status: str, detail: str) -> None:
        metrics.append(
            {
                "name": name,
                "status": status,
                "score": SOFT_SCORE_MAP[status],
                "real": real_v,
                "synth": synth_v,
                "detail": detail,
            }
        )

    # 1. File size KS
    fs_ks = quantile_ks(r_scale["file_size_bytes_quantiles"], s_scale["file_size_bytes_quantiles"])
    add_metric(
        "file_size_ks",
        r_scale["file_size_bytes_quantiles"]["p50"],
        s_scale["file_size_bytes_quantiles"]["p50"],
        "pass" if fs_ks <= 0.10 else ("warn" if fs_ks <= 0.20 else "fail"),
        f"KS={fs_ks} (pass <= 0.10)",
    )

    # 2. Top-10% files share
    top10_diff = abs(s_scale["top10pct_files_share_bytes"] - r_scale["top10pct_files_share_bytes"])
    add_metric(
        "file_top10_share",
        r_scale["top10pct_files_share_bytes"],
        s_scale["top10pct_files_share_bytes"],
        "pass" if top10_diff <= 0.05 else ("warn" if top10_diff <= 0.10 else "fail"),
        f"diff={round(top10_diff, 4)} (pass <= 0.05)",
    )

    # 3. File p99 and max
    p99_r = s_scale["file_size_bytes_quantiles"]["p99"] / max(1.0, r_scale["file_size_bytes_quantiles"]["p99"])
    max_r = s_scale["file_size_bytes_quantiles"]["max"] / max(1.0, r_scale["file_size_bytes_quantiles"]["max"])
    p99_ok = 0.5 <= p99_r <= 2.0 and 0.5 <= max_r <= 2.0
    p99_warn = 0.33 <= p99_r <= 3.0 and 0.33 <= max_r <= 3.0
    add_metric(
        "file_p99_max_ratio",
        {"p99": r_scale["file_size_bytes_quantiles"]["p99"], "max": r_scale["file_size_bytes_quantiles"]["max"]},
        {"p99": s_scale["file_size_bytes_quantiles"]["p99"], "max": s_scale["file_size_bytes_quantiles"]["max"]},
        "pass" if p99_ok else ("warn" if p99_warn else "fail"),
        f"p99_x={round(p99_r, 2)}, max_x={round(max_r, 2)} (pass 0.5-2.0x)",
    )

    # 4. Record type byte composition JSD
    r_bshares = {k: v["byte_share"] for k, v in r_rec["by_type"].items()}
    s_bshares = {k: v["byte_share"] for k, v in s_rec["by_type"].items()}
    rec_jsd = jsd(r_bshares, s_bshares)
    add_metric(
        "record_type_jsd",
        len(r_bshares),
        len(s_bshares),
        "pass" if rec_jsd <= 0.02 else ("warn" if rec_jsd <= 0.05 else "fail"),
        f"JSD={rec_jsd} (pass <= 0.02)",
    )

    # 5. Major type rates per MiB
    major_types = [k for k, v in r_rec["by_type"].items() if v["byte_share"] >= 0.01]
    rate_ratios = {}
    in_tight = 0
    in_wide = 0
    for k in major_types:
        rr = r_rec["by_type"][k]["count_per_mib"]
        sr = s_rec["by_type"].get(k, {}).get("count_per_mib", 0.0)
        ratio = round(sr / rr, 3) if rr > 0 else 0.0
        rate_ratios[k] = ratio
        if 0.67 <= ratio <= 1.50:
            in_tight += 1
        if 0.50 <= ratio <= 2.00:
            in_wide += 1
    st_rates = "pass" if in_tight == len(major_types) else ("warn" if in_wide >= max(1, len(major_types) - 1) and in_tight >= len(major_types) * 0.7 else "fail")
    add_metric(
        "major_type_rates_per_mib",
        len(major_types),
        in_tight,
        st_rates,
        f"{in_tight}/{len(major_types)} within 0.67-1.5x (worst: {min(rate_ratios.values()) if rate_ratios else 0}..{max(rate_ratios.values()) if rate_ratios else 0})",
    )

    # 6. Tool names JSD
    fn_jsd = jsd(r_tools["function_tool_names"]["shares"], s_tools["function_tool_names"]["shares"])
    cu_jsd = jsd(r_tools["custom_tool_names"]["shares"], s_tools["custom_tool_names"]["shares"])
    worst_tjsd = max(fn_jsd, cu_jsd)
    add_metric(
        "tool_names_jsd",
        {"fn": len(r_tools["function_tool_names"]["shares"]), "cu": len(r_tools["custom_tool_names"]["shares"])},
        {"fn_jsd": fn_jsd, "cu_jsd": cu_jsd},
        "pass" if worst_tjsd <= 0.03 else ("warn" if worst_tjsd <= 0.08 else "fail"),
        f"max_JSD={worst_tjsd} (fn={fn_jsd}, cu={cu_jsd})",
    )

    # 7. custom / function call ratio
    cf_x = s_tools["custom_to_function_call_ratio"] / max(0.01, r_tools["custom_to_function_call_ratio"])
    add_metric(
        "custom_to_function_ratio",
        r_tools["custom_to_function_call_ratio"],
        s_tools["custom_to_function_call_ratio"],
        "pass" if 0.67 <= cf_x <= 1.50 else ("warn" if 0.50 <= cf_x <= 2.00 else "fail"),
        f"ratio={round(cf_x, 3)}x (pass 0.67-1.5x)",
    )

    # 8. Output size KS
    ks_cu = quantile_ks(r_tools["custom_output_bytes"], s_tools["custom_output_bytes"])
    ks_fn = quantile_ks(r_tools["function_output_bytes"], s_tools["function_output_bytes"])
    worst_oks = max(ks_cu, ks_fn)
    add_metric(
        "output_size_ks",
        {"cu_p50": r_tools["custom_output_bytes"]["p50"], "fn_p50": r_tools["function_output_bytes"]["p50"]},
        {"cu_p50": s_tools["custom_output_bytes"]["p50"], "fn_p50": s_tools["function_output_bytes"]["p50"]},
        "pass" if worst_oks <= 0.15 else ("warn" if worst_oks <= 0.25 else "fail"),
        f"worst_KS={worst_oks} (cu={ks_cu}, fn={ks_fn})",
    )

    # 9. Message size KS by role
    role_kss = {}
    for role in ("user", "assistant", "developer"):
        rq = r_tools["message_text_bytes_by_role"].get(role, {})
        sq = s_tools["message_text_bytes_by_role"].get(role, {})
        role_kss[role] = quantile_ks(rq, sq) if rq and sq else 1.0
    worst_mks = max(role_kss.values())
    add_metric(
        "message_size_ks",
        {r: r_tools["message_text_bytes_by_role"].get(r, {}).get("p50", 0) for r in ("user", "assistant", "developer")},
        {r: s_tools["message_text_bytes_by_role"].get(r, {}).get("p50", 0) for r in ("user", "assistant", "developer")},
        "pass" if worst_mks <= 0.15 else ("warn" if worst_mks <= 0.25 else "fail"),
        f"worst_KS={worst_mks} {role_kss}",
    )

    # 10. Nonzero exit ratio
    def _nz_exit(shares: dict[str, float]) -> float:
        return sum(v for k, v in shares.items() if k not in ("0", "unmatched"))
    r_nz = _nz_exit(r_tools["exit_codes"]["shares"])
    s_nz = _nz_exit(s_tools["exit_codes"]["shares"])
    nz_rel = abs(s_nz - r_nz) / max(1e-6, r_nz)
    add_metric(
        "nonzero_exit_ratio",
        round(r_nz, 5),
        round(s_nz, 5),
        "pass" if nz_rel <= 0.50 else ("warn" if nz_rel <= 0.80 else "fail"),
        f"rel_err={round(nz_rel, 3)} (pass <= 0.50)",
    )

    # 11. Output categories JSD
    ocat_jsd = jsd(r_tools["output_categories"]["shares"], s_tools["output_categories"]["shares"])
    add_metric(
        "output_categories_jsd",
        r_tools["output_categories"]["shares"],
        s_tools["output_categories"]["shares"],
        "pass" if ocat_jsd <= 0.03 else ("warn" if ocat_jsd <= 0.08 else "fail"),
        f"JSD={ocat_jsd} (pass <= 0.03)",
    )

    # 12. Distinct per 1k tokens
    dist_x = s_txt["distinct_per_1k_tokens"] / max(0.01, r_txt["distinct_per_1k_tokens"])
    add_metric(
        "distinct_per_1k_tokens",
        r_txt["distinct_per_1k_tokens"],
        s_txt["distinct_per_1k_tokens"],
        "pass" if 0.67 <= dist_x <= 1.50 else ("warn" if 0.50 <= dist_x <= 2.00 else "fail"),
        f"ratio={round(dist_x, 3)}x (pass 0.67-1.5x)",
    )

    # 13. Top-20 token share
    t20_rel = abs(s_txt["top20_token_share"] - r_txt["top20_token_share"]) / max(1e-6, r_txt["top20_token_share"])
    add_metric(
        "top20_token_share",
        r_txt["top20_token_share"],
        s_txt["top20_token_share"],
        "pass" if t20_rel <= 0.50 else ("warn" if t20_rel <= 0.80 else "fail"),
        f"rel_err={round(t20_rel, 3)} (pass <= 0.50)",
    )

    # 14. CJK ratios
    u_cjk_x = s_txt["user_cjk_char_ratio"] / max(1e-6, r_txt["user_cjk_char_ratio"])
    a_cjk_x = s_txt["assistant_cjk_char_ratio"] / max(1e-6, r_txt["assistant_cjk_char_ratio"])
    cjk_pass = 0.50 <= u_cjk_x <= 2.00 and 0.50 <= a_cjk_x <= 2.00
    cjk_warn = 0.33 <= u_cjk_x <= 3.00 and 0.33 <= a_cjk_x <= 3.00
    add_metric(
        "cjk_ratios",
        {"user": r_txt["user_cjk_char_ratio"], "assistant": r_txt["assistant_cjk_char_ratio"]},
        {"user": s_txt["user_cjk_char_ratio"], "assistant": s_txt["assistant_cjk_char_ratio"]},
        "pass" if cjk_pass else ("warn" if cjk_warn else "fail"),
        f"user_x={round(u_cjk_x, 2)}, asst_x={round(a_cjk_x, 2)}",
    )

    # 15. Bench terms density
    bt_ratios = {}
    bt_ok = 0
    tracked_bt = [t for t, v in r_txt["bench_terms_per_mib"].items() if v >= 0.5]
    for t in tracked_bt:
        r_val = r_txt["bench_terms_per_mib"][t]
        s_val = s_txt["bench_terms_per_mib"].get(t, 0.0)
        x = round(s_val / r_val, 3)
        bt_ratios[t] = x
        if 0.33 <= x <= 3.00:
            bt_ok += 1
    pb_synth = s_txt["bench_terms_per_mib"].get("process_batch", 0.0)
    st_bt = "pass" if (bt_ok == len(tracked_bt) and pb_synth <= 0.5) else ("warn" if bt_ok >= len(tracked_bt) - 2 and pb_synth <= 2.0 else "fail")
    add_metric(
        "bench_terms_per_mib",
        r_txt["bench_terms_per_mib"],
        s_txt["bench_terms_per_mib"],
        st_bt,
        f"{bt_ok}/{len(tracked_bt)} within 0.33-3.0x, process_batch={pb_synth}/MiB",
    )

    # 16. User turns per file
    ut_ks = quantile_ks(r_sess["user_turns_per_file"], s_sess["user_turns_per_file"])
    ut_p90_x = s_sess["user_turns_per_file"]["p90"] / max(1.0, r_sess["user_turns_per_file"]["p90"])
    add_metric(
        "user_turns_per_file",
        {"p50": r_sess["user_turns_per_file"]["p50"], "p90": r_sess["user_turns_per_file"]["p90"]},
        {"p50": s_sess["user_turns_per_file"]["p50"], "p90": s_sess["user_turns_per_file"]["p90"]},
        "pass" if ut_ks <= 0.15 and 0.5 <= ut_p90_x <= 2.0 else ("warn" if ut_ks <= 0.25 else "fail"),
        f"KS={ut_ks}, p90_x={round(ut_p90_x, 2)}",
    )

    # 17. CWD count & sessions per cwd (derived via cwds_per_session ratio)
    cwds_per_session = float(
        r_sess.get("cwds_per_session") or (r_sess["distinct_cwds"] / max(1, r_scale.get("files", expected_files)))
    )
    expected_cwds = max(1, round(s_scale["files"] * cwds_per_session))
    cwd_x = s_sess["distinct_cwds"] / expected_cwds
    spc_p90_x = s_sess["sessions_per_cwd"]["p90"] / max(1.0, r_sess["sessions_per_cwd"]["p90"])
    spc_max_x = s_sess["sessions_per_cwd"]["max"] / max(1.0, r_sess["sessions_per_cwd"]["max"])
    cwd_ok = (0.67 <= cwd_x <= 1.50) and (0.50 <= spc_p90_x <= 2.00) and (0.40 <= spc_max_x <= 2.50) and s_sess["sessions_without_cwd"] == 0
    cwd_warn = (0.50 <= cwd_x <= 2.00) and s_sess["sessions_without_cwd"] == 0
    add_metric(
        "cwd_distribution",
        {"expected_cwds": expected_cwds, "cwds_per_session": round(cwds_per_session, 4), "spc": r_sess["sessions_per_cwd"]},
        {"cwds": s_sess["distinct_cwds"], "spc": s_sess["sessions_per_cwd"]},
        "pass" if cwd_ok else ("warn" if cwd_warn else "fail"),
        f"cwd_x={round(cwd_x, 2)}, spc_p90_x={round(spc_p90_x, 2)}, no_cwd={s_sess['sessions_without_cwd']}",
    )

    # 18. Decision signal density
    dm_x = s_dec["decision_signals_per_mib"] / max(0.01, r_dec["decision_signals_per_mib"])
    dr_x = s_dec["user_decision_msg_ratio"] / max(0.01, r_dec["user_decision_msg_ratio"])
    dec_ok = 0.50 <= dm_x <= 2.00 and 0.50 <= dr_x <= 2.00
    dec_warn = 0.33 <= dm_x <= 3.00 and 0.33 <= dr_x <= 3.00
    add_metric(
        "decision_signal_density",
        {"per_mib": r_dec["decision_signals_per_mib"], "msg_ratio": r_dec["user_decision_msg_ratio"]},
        {"per_mib": s_dec["decision_signals_per_mib"], "msg_ratio": s_dec["user_decision_msg_ratio"]},
        "pass" if dec_ok else ("warn" if dec_warn else "fail"),
        f"per_mib_x={round(dm_x, 2)}, msg_ratio_x={round(dr_x, 2)}",
    )

    # 19. Developer message duplicate byte ratio
    dev_diff = abs(s_sess["developer_msg_dup_ratio"] - r_sess["developer_msg_dup_ratio"])
    add_metric(
        "developer_dup_ratio",
        r_sess["developer_msg_dup_ratio"],
        s_sess["developer_msg_dup_ratio"],
        "pass" if dev_diff <= 0.15 else ("warn" if dev_diff <= 0.30 else "fail"),
        f"diff={round(dev_diff, 4)} (pass <= 0.15)",
    )

    # 20. Output container shares JSD (custom_tool_call_output & function_call_output)
    rc_cont = r_tools.get("output_container_shares") or {}
    sc_cont = s_tools.get("output_container_shares") or {}
    cjsd_cu = jsd(rc_cont.get("custom_tool_call_output", {}), sc_cont.get("custom_tool_call_output", {}))
    cjsd_fn = jsd(rc_cont.get("function_call_output", {}), sc_cont.get("function_call_output", {}))
    worst_cjsd = max(cjsd_cu, cjsd_fn)
    add_metric(
        "output_container_jsd",
        {
            "cu": rc_cont.get("custom_tool_call_output", {}),
            "fn": rc_cont.get("function_call_output", {}),
        },
        {
            "cu": sc_cont.get("custom_tool_call_output", {}),
            "fn": sc_cont.get("function_call_output", {}),
        },
        "pass" if worst_cjsd <= 0.03 else ("warn" if worst_cjsd <= 0.08 else "fail"),
        f"max_JSD={worst_cjsd} (cu={cjsd_cu}, fn={cjsd_fn}, pass <= 0.03)",
    )

    mean_score = round(sum(m["score"] for m in metrics) / len(metrics), 4)
    return {
        "data_dir": str(data_dir),
        "hard_gates": {
            "G1_format_and_coverage": {
                "passed": g1_pass,
                "bad_lines": s_scale["bad_lines"],
                "schema_conforms": schema_check["conforms"],
                "unknown_signatures": schema_check["unknown_signatures"],
                "key_violation_samples": schema_check["key_violation_samples"],
                "missing_required_types": missing_types,
            },
            "G4_scale_within_10pct": {
                "passed": g4_pass,
                "expected_files": expected_files,
                "synth_files": s_scale["files"],
                "files_ratio": round(files_ratio, 4),
                "expected_mib": round(expect_mib, 2),
                "synth_mib": s_scale["total_mib"],
                "mib_ratio": round(mib_ratio, 4),
            },
        },
        "soft_score_mean": mean_score,
        "soft_counts": {
            "pass": sum(1 for m in metrics if m["status"] == "pass"),
            "warn": sum(1 for m in metrics if m["status"] == "warn"),
            "fail": sum(1 for m in metrics if m["status"] == "fail"),
            "total": len(metrics),
        },
        "soft_metrics": metrics,
        "synth_profile": synth_prof,
    }


def render_md(rep: dict[str, Any]) -> str:
    hg = rep["hard_gates"]
    g1, g4 = hg["G1_format_and_coverage"], hg["G4_scale_within_10pct"]
    sc = rep["soft_counts"]
    lines = [
        "# Fidelity Scorecard",
        "",
        f"- **Data**: `{rep['data_dir']}`",
        f"- **G1 Format & Coverage**: `{'PASS' if g1['passed'] else 'FAIL'}` (bad_lines={g1['bad_lines']}, schema_conforms={g1['schema_conforms']}, missing={g1['missing_required_types']}, unknown_sigs={g1['unknown_signatures']})",
        f"- **G4 Scale (±10%)**: `{'PASS' if g4['passed'] else 'FAIL'}` (files={g4['synth_files']}/{g4['expected_files']} [{g4['files_ratio']}x], MiB={g4['synth_mib']}/{g4['expected_mib']} [{g4['mib_ratio']}x])",
        f"- **Soft Score Mean**: **{rep['soft_score_mean']}** (pass={sc['pass']}, warn={sc['warn']}, fail={sc['fail']} / {sc['total']})",
        "",
        "| Metric | Status | Detail |",
        "| --- | --- | --- |",
    ]
    for m in rep["soft_metrics"]:
        lines.append(f"| `{m['name']}` | `{m['status'].upper()}` | {m['detail']} |")
    return "\n".join(lines) + "\n"


def _default_input_path(name: str) -> Path:
    here = Path(__file__).resolve().parent
    for cand in (here / name, here / "real_profile" / name, here / "inputs" / name):
        if cand.exists():
            return cand
    return here / name


def main() -> int:
    ap = argparse.ArgumentParser(description="Evaluate synthetic Codex dataset fidelity against calibration_profile.json")
    ap.add_argument("--data", required=True, help="Synthetic output root (containing sessions/ or .jsonl directly)")
    ap.add_argument("--real", default=str(_default_input_path("calibration_profile.json")))
    ap.add_argument("--skeleton", default=str(_default_input_path("schema_skeleton.json")))
    ap.add_argument("--expect-mib", type=float, default=1024.0, help="Expected total corpus MiB for G4 scale check")
    ap.add_argument("--report", required=True, help="Output JSON report path (also writes sibling .md)")
    args = ap.parse_args()

    real_prof = json.loads(Path(args.real).read_text(encoding="utf-8"))
    skeleton = json.loads(Path(args.skeleton).read_text(encoding="utf-8"))
    rep = evaluate(Path(args.data), real_prof, skeleton, expect_mib=args.expect_mib)

    out_json = Path(args.report)
    out_json.parent.mkdir(parents=True, exist_ok=True)
    out_json.write_text(json.dumps(rep, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    out_md = out_json.with_suffix(".md")
    out_md.write_text(render_md(rep), encoding="utf-8")

    g1_ok = rep["hard_gates"]["G1_format_and_coverage"]["passed"]
    g4_ok = rep["hard_gates"]["G4_scale_within_10pct"]["passed"]
    print(
        f"G1={'PASS' if g1_ok else 'FAIL'} G4={'PASS' if g4_ok else 'FAIL'} "
        f"soft_mean={rep['soft_score_mean']} pass={rep['soft_counts']['pass']} "
        f"warn={rep['soft_counts']['warn']} fail={rep['soft_counts']['fail']}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
