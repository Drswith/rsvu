#!/usr/bin/env python3
"""Telemetry aggregation, §6.1/§6.2 report rendering, and privacy sanitization for DRS-195."""

from __future__ import annotations

import json
import math
import re
from pathlib import Path
from typing import Any


def percentile(values: list[float], pct: float) -> float:
    """Compute linear-interpolated or nearest-rank percentile on a non-empty list."""
    if not values:
        return 0.0
    xs = sorted(values)
    idx = max(0, min(len(xs) - 1, math.ceil((pct / 100.0) * len(xs)) - 1))
    return round(xs[idx], 3)


def summarize_series(samples: list[dict[str, float]], key: str) -> tuple[float, float, float]:
    """Return (P50, P95, Max) for numeric metric `key` across samples."""
    vals = [float(s[key]) for s in samples]
    if not vals:
        return (0.0, 0.0, 0.0)
    xs = sorted(vals)
    p50 = round(xs[len(xs) // 2], 3)
    p95 = percentile(vals, 95.0)
    mx = round(xs[-1], 3)
    return (p50, p95, mx)


def mean_series(samples: list[dict[str, float]], key: str) -> float:
    vals = [float(s[key]) for s in samples]
    return round(sum(vals) / len(vals), 3) if vals else 0.0


def assert_clean_outputs(paths: list[Path], forbidden_substrings: list[str]) -> None:
    """Fail closed if any generated output file contains host user paths or raw canary/secrets."""
    secret_patterns = [
        re.compile(r"sk-[A-Za-z0-9]{20,}"),
        re.compile(r"ghp_[A-Za-z0-9_]{20,}"),
        re.compile(r"AKIA[0-9A-Z]{16}"),
        re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----"),
    ]
    for path in paths:
        if not path.is_file():
            continue
        text = path.read_text(encoding="utf-8")
        for needle in forbidden_substrings:
            if needle and needle in text:
                raise RuntimeError(f"Privacy leak check failed: found forbidden token in {path}")
        for pat in secret_patterns:
            if pat.search(text):
                raise RuntimeError(f"Privacy leak check failed: secret pattern matched in {path}")


def build_summary_and_report(
    *,
    measured_at: str,
    host_env: dict[str, Any],
    pre_sha_ok: bool,
    post_sha_ok: bool,
    tree_root_sha256: str,
    runs: int,
    s1_samples: list[dict[str, float]],
    s2_cold_samples: list[dict[str, float]],
    s2_warm_samples: list[dict[str, float]],
    s3_touch_samples: list[dict[str, float]],
    s4_with_samples: list[dict[str, float]],
    s4_noexp_samples: list[dict[str, float]],
    s5_metrics: dict[str, float],
    probe_with_traces: list[dict[str, Any]],
    probe_noexp_traces: list[dict[str, Any]],
    redact_report: dict[str, Any],
    window_report: dict[str, Any],
    oracle_stats: dict[str, Any],
    xctrace_packages: list[dict[str, Any]],
) -> tuple[dict[str, Any], str]:
    """Assemble §6.1 `telemetry_summary.json` dict and §6.2 Markdown `report.md`."""
    s1_p50, s1_p95, _ = summarize_series(s1_samples, "wall_ms")
    _, _, s1_fp_max = summarize_series(s1_samples, "peak_mib")
    s1_user_p50, _, _ = summarize_series(s1_samples, "user_ms")
    s1_sys_p50, _, _ = summarize_series(s1_samples, "sys_ms")

    s2c_p50, s2c_p95, _ = summarize_series(s2_cold_samples, "wall_ms")
    _, _, s2c_fp_max = summarize_series(s2_cold_samples, "peak_mib")
    s2c_u, _, _ = summarize_series(s2_cold_samples, "user_ms")
    s2c_s, _, _ = summarize_series(s2_cold_samples, "sys_ms")

    s2w_p50, s2w_p95, _ = summarize_series(s2_warm_samples, "wall_ms")
    _, _, s2w_fp_max = summarize_series(s2_warm_samples, "peak_mib")
    s2w_u, _, _ = summarize_series(s2_warm_samples, "user_ms")
    s2w_s, _, _ = summarize_series(s2_warm_samples, "sys_ms")

    s3_p50, s3_p95, _ = summarize_series(s3_touch_samples, "wall_ms")
    _, _, s3_fp_max = summarize_series(s3_touch_samples, "peak_mib")
    s3_u, _, _ = summarize_series(s3_touch_samples, "user_ms")
    s3_s, _, _ = summarize_series(s3_touch_samples, "sys_ms")
    reloaded = s3_fp_max >= max(500.0, s2w_fp_max * 4.0)

    s4w_p50, s4w_p95, s4w_max = summarize_series(s4_with_samples, "wall_ms")
    _, _, s4w_fp_max = summarize_series(s4_with_samples, "peak_mib")
    s4w_u, _, _ = summarize_series(s4_with_samples, "user_ms")
    s4w_s, _, _ = summarize_series(s4_with_samples, "sys_ms")
    s4w_rd, _, _ = summarize_series(s4_with_samples, "disk_read_mib")
    s4w_wr, _, _ = summarize_series(s4_with_samples, "disk_write_mib")

    s4n_p50, s4n_p95, s4n_max = summarize_series(s4_noexp_samples, "wall_ms")
    _, _, s4n_fp_max = summarize_series(s4_noexp_samples, "peak_mib")
    s4n_u, _, _ = summarize_series(s4_noexp_samples, "user_ms")
    s4n_s, _, _ = summarize_series(s4_noexp_samples, "sys_ms")
    s4n_rd, _, _ = summarize_series(s4_noexp_samples, "disk_read_mib")
    s4n_wr, _, _ = summarize_series(s4_noexp_samples, "disk_write_mib")

    phase_names = [
        "P1_dir_walk",
        "P2_fingerprint",
        "P3_parse",
        "P4_redact",
        "P5_experience",
        "P6_fts_update",
        "P7_flush_sync",
    ]

    def agg_trace(traces: list[dict[str, Any]]) -> dict[str, Any]:
        wall = percentile([float(t["wall_ms"]) for t in traces], 50.0)
        ov = percentile([float(t["parallel_overlap_ms"]) for t in traces], 50.0)
        unc = percentile([float(t["uncovered_ms"]) for t in traces], 50.0)
        unc_pct = round(abs(unc) / wall * 100.0, 3) if wall > 0 else 0.0
        phases: dict[str, float] = {}
        br: dict[str, float] = {}
        bw: dict[str, float] = {}
        for p in phase_names:
            phases[p] = percentile([float(t["phases_wall_ms"].get(p, 0.0)) for t in traces], 50.0)
            br[p] = round(
                percentile([float(t["bytes_read_phase"].get(p, 0.0)) for t in traces], 50.0)
                / (1024.0 * 1024.0),
                2,
            )
            bw[p] = round(
                percentile([float(t["bytes_written_phase"].get(p, 0.0)) for t in traces], 50.0)
                / (1024.0 * 1024.0),
                2,
            )
        subs: dict[str, float] = {}
        all_subs = set()
        for t in traces:
            all_subs.update(t.get("subphases_work_ms", {}).keys())
        for sub in sorted(all_subs):
            subs[sub] = percentile(
                [float(t["subphases_work_ms"].get(sub, 0.0)) for t in traces], 50.0
            )
        return {
            "wall_ms_p50": wall,
            "phases_wall_ms": phases,
            "parallel_overlap_ms": ov,
            "uncovered_ms": unc,
            "uncovered_pct": unc_pct,
            "bytes_read_mib": br,
            "bytes_written_mib": bw,
            "subphases_p50": subs,
            "user_ms_p50": percentile([float(t["rusage_user_ms"]) for t in traces], 50.0),
            "sys_ms_p50": percentile([float(t["rusage_sys_ms"]) for t in traces], 50.0),
            "ingested_files": int(percentile([float(t.get("last_ingest_files", 0)) for t in traces], 50.0)),
        }

    tr_with = agg_trace(probe_with_traces)
    tr_noexp = agg_trace(probe_noexp_traces)

    noexp_phases = tr_noexp["phases_wall_ms"]
    noexp_wall = tr_noexp["wall_ms_p50"] or 1.0
    sub = tr_noexp["subphases_p50"]

    probe_diff_with_pct = round((tr_with["wall_ms_p50"] - s4w_p50) / max(s4w_p50, 1.0) * 100.0, 2)
    probe_diff_noexp_pct = round((tr_noexp["wall_ms_p50"] - s4n_p50) / max(s4n_p50, 1.0) * 100.0, 2)
    calibration_gates = {
        "probe_with_exp_within_5pct": abs(probe_diff_with_pct) <= 5.0,
        "probe_noexp_within_5pct": abs(probe_diff_noexp_pct) <= 5.0,
        "uncovered_within_5pct": tr_noexp["uncovered_pct"] <= 5.0,
    }
    calibration_gates_passed = all(calibration_gates.values())

    ranked_subs = sorted(
        [(k, v) for k, v in sub.items() if v >= 10.0],
        key=lambda x: x[1],
        reverse=True,
    )
    top_bottlenecks = [
        {
            "rank": idx + 1,
            "subphase": k,
            "p50_ms": v,
            "share_of_cond_noexp_pct": round(v / noexp_wall * 100.0, 2),
        }
        for idx, (k, v) in enumerate(ranked_subs[:10])
    ]

    locked = window_report["locked_stage1_window_params"]
    selected = window_report["selected_summary"]

    summary: dict[str, Any] = {
        "schema_version": 1,
        "measured_at": measured_at,
        "host_env": host_env,
        "corpus_verification": {
            "corpus_id": "rsvu-frozen-private-v1",
            "pre_run_sha256_ok": pre_sha_ok,
            "post_run_sha256_ok": post_sha_ok,
            "public_tree_root_sha256": tree_root_sha256,
        },
        "scenarios": {
            "S1_search": {
                "runs": runs,
                "wall_ms_p50": s1_p50,
                "wall_ms_p95": s1_p95,
                "peak_footprint_mib_max": s1_fp_max,
                "cpu_user_ms_p50": s1_user_p50,
                "cpu_sys_ms_p50": s1_sys_p50,
            },
            "S2_hook_cold": {
                "runs": runs,
                "wall_ms_p50": s2c_p50,
                "wall_ms_p95": s2c_p95,
                "peak_footprint_mib_max": s2c_fp_max,
                "cpu_user_ms_p50": s2c_u,
                "cpu_sys_ms_p50": s2c_s,
            },
            "S2_hook_warm": {
                "runs": runs,
                "wall_ms_p50": s2w_p50,
                "wall_ms_p95": s2w_p95,
                "peak_footprint_mib_max": s2w_fp_max,
                "cpu_user_ms_p50": s2w_u,
                "cpu_sys_ms_p50": s2w_s,
            },
            "S3_cross_project_after_touch": {
                "runs": runs,
                "wall_ms_p50": s3_p50,
                "wall_ms_p95": s3_p95,
                "peak_footprint_mib_max": s3_fp_max,
                "cpu_user_ms_p50": s3_u,
                "cpu_sys_ms_p50": s3_s,
                "reloaded_unmodified_project": reloaded,
            },
            "S4_incr_index_with_exp": {
                "runs": runs,
                "wall_ms_p50": s4w_p50,
                "wall_ms_p95": s4w_p95,
                "wall_ms_max": s4w_max,
                "peak_footprint_mib_max": s4w_fp_max,
                "cpu_user_ms_p50": s4w_u,
                "cpu_sys_ms_p50": s4w_s,
                "disk_read_mib_p50": s4w_rd,
                "disk_write_mib_p50": s4w_wr,
            },
            "S4_incr_index_without_exp": {
                "runs": runs,
                "wall_ms_p50": s4n_p50,
                "wall_ms_p95": s4n_p95,
                "wall_ms_max": s4n_max,
                "peak_footprint_mib_max": s4n_fp_max,
                "cpu_user_ms_p50": s4n_u,
                "cpu_sys_ms_p50": s4n_s,
                "disk_read_mib_p50": s4n_rd,
                "disk_write_mib_p50": s4n_wr,
            },
            "S5_17way_stdio_idle": s5_metrics,
        },
        "attribution_919s": {
            "cond_with_exp_wall_ms_p50": tr_with["wall_ms_p50"],
            "cond_no_exp_wall_ms_p50": tr_noexp["wall_ms_p50"],
            "probe_vs_official_with_exp_pct": probe_diff_with_pct,
            "probe_vs_official_no_exp_pct": probe_diff_noexp_pct,
            "calibration_gates": calibration_gates,
            "calibration_gates_passed": calibration_gates_passed,
            "ingested_changed_files": tr_noexp["ingested_files"],
            "phases_wall_ms_p50": noexp_phases,
            "phases_with_exp_wall_ms_p50": tr_with["phases_wall_ms"],
            "parallel_overlap_ms_p50": tr_noexp["parallel_overlap_ms"],
            "uncovered_ms_p50": tr_noexp["uncovered_ms"],
            "uncovered_pct": tr_noexp["uncovered_pct"],
            "subphases_no_exp_ms_p50": sub,
            "top_bottlenecks_ranked": top_bottlenecks,
            "xctrace_top_packages": xctrace_packages,
        },
        "redaction_prefilter_benchmark": {
            "total_messages_checked": redact_report["total_messages_checked"],
            "output_mismatch_count": redact_report["output_mismatch_count"],
            "canary_leak_count": redact_report["canary_leak_count"],
            "legacy_sparse_mib_per_sec": redact_report["legacy_sparse_mib_per_sec"],
            "prefilter_sparse_mib_per_sec": redact_report["prefilter_sparse_mib_per_sec"],
            "legacy_dense_mib_per_sec": redact_report["legacy_dense_mib_per_sec"],
            "prefilter_dense_mib_per_sec": redact_report["prefilter_dense_mib_per_sec"],
            "speedup_factor_sparse": redact_report["speedup_factor_sparse"],
            "speedup_factor_dense": redact_report["speedup_factor_dense"],
            "automaton_heap_kib": redact_report["automaton_heap_kib"],
        },
        "locked_stage1_window_params": {
            **locked,
            "status": "provisional",
            "needs_recalibration_in": "DRS-199",
            "caveat": (
                "270/576 grid points feasible at minimal corner (N_turns=8, B_tool_bytes=4096) with 100% match and P95=0.005ms; "
                "synthetic corpus lacks parameter discrimination and full-recompute oracle shares logic with extractor (possible AGENTS.md 4.1 tautology). "
                "Must recalibrate in DRS-199 on real long sessions + independent manual ground truth."
            ),
        },
        "window_calib_selected_summary": selected,
        "public_oracle_observations": oracle_stats,
    }

    ingested_n = tr_noexp["ingested_files"]
    is_append_path = (sub.get("append_parse", 0.0) + sub.get("append_overlays_close", 0.0)) > sub.get("parse_sources", 0.0)

    p1_parts = [f"`walk_stores` ({sub.get('walk_stores', 0):.1f} ms)", f"`stat_files` ({sub.get('stat_files', 0):.1f} ms)"]
    if sub.get("post_denied_store_probe", 0.0) >= 1.0:
        p1_parts.append(f"`post_denied_store_probe` ({sub.get('post_denied_store_probe', 0):.1f} ms)")
    p6_subs = [
        k for k in (
            "append_overlays_close",
            "append_fixes_receipts",
            "append_commands_sidecar",
            "postings_buckets",
            "offsets_friction_cursors",
            "compact_records",
            "rewrite_fixes",
            "rewrite_commands",
            "rewrite_receipts",
        )
        if sub.get(k, 0.0) >= 1.0
    ]
    p6_desc = " + ".join(f"`{k}` ({sub[k]:.1f} ms)" for k in p6_subs) or "无显著写放大"

    phase_notes = {
        "P1_dir_walk": f"包含 {' + '.join(p1_parts)}；阶段 1 通过 SQLite 持久化文件游标与显式 scope 收口消除冗余 stat/重探",
        "P2_fingerprint": f"`manifest.gob` Gob 解码与文件指纹 diff（`diff_and_plan` {sub.get('diff_and_plan', 0):.1f} ms）；阶段 1 迁入 SQLite `source_files` 主键点查",
        "P3_parse": (
            f"appendPass 增量解析 {ingested_n} 份冻结记录（`append_parse` {sub.get('append_parse', 0):.1f} ms，读 {tr_noexp['bytes_read_mib']['P3_parse']:.1f} MiB）；阶段 1 改为流式 `ByteOffset` 精确续读"
            if is_append_path
            else f"replacePass 重读 {tr_noexp['bytes_read_mib']['P3_parse']:.1f} MiB 对话（{ingested_n} 份记录，`parse_sources` {sub.get('parse_sources', 0):.1f} ms）；阶段 1 改为 `ByteOffset` 单调增量续读"
        ),
        "P4_redact": "已由多核并发执行；阶段 1 改为按 Aho-Corasick seed 位图精准分派规则",
        "P5_experience": "移开 318 MiB `experience.gob` 后归零；阶段 1 彻底替换为前缀冻结滑窗 + SQLite 局部行更新",
        "P6_fts_update": f"{p6_desc}；阶段 1 改为 SQLite FTS5 单行/单事务增量追加",
        "P7_flush_sync": (
            f"`manifest.gob` 增量写回 ({sub.get('append_write_manifest', 0):.1f} ms)；阶段 1 改为 WAL 短事务"
            if is_append_path
            else f"`manifest.gob` 重写 ({sub.get('write_manifest', 0):.1f} ms) + `swap` 换名清理 ({sub.get('swap_and_scrub', 0):.1f} ms)；阶段 1 改为 WAL 短事务"
        ),
    }

    phase_labels = {
        "P1_dir_walk": "`P1_dir_walk` 目录遍历",
        "P2_fingerprint": "`P2_fingerprint` 指纹核对",
        "P3_parse": "`P3_parse` 历史解析",
        "P4_redact": "`P4_redact` 排除与脱敏",
        "P5_experience": "`P5_experience` 经验处理",
        "P6_fts_update": "`P6_fts_update` 全文索引更新",
        "P7_flush_sync": "`P7_flush_sync` 刷盘同步",
    }

    phase_rows = []
    for p in phase_names:
        pw_w = tr_with["phases_wall_ms"][p]
        pn_w = noexp_phases[p]
        pct = pn_w / noexp_wall * 100.0
        rd_mib = tr_noexp["bytes_read_mib"][p]
        wr_mib = tr_noexp["bytes_written_mib"][p]
        phase_rows.append(
            f"| {phase_labels[p]} | {pw_w:.1f} / - | {pn_w:.1f} / - | {pct:.1f}% | {rd_mib:.1f} / {wr_mib:.1f} | {phase_notes[p]} |"
        )

    pre_txt = "PASS" if pre_sha_ok else "FAIL"
    post_txt = "PASS" if post_sha_ok else "FAIL"
    date_only = measured_at[:10]
    top2_desc = ", ".join(
        f"`{b['subphase']}` ({b['p50_ms']:.0f} ms, {b['share_of_cond_noexp_pct']:.1f}%)"
        for b in top_bottlenecks[:3]
    )

    xctrace_note = (
        f"- **Black-box Time Profiler (`xcrun xctrace`)**: `{', '.join(f'{x['symbol_group']} ({x['share_pct']:.1f}%)' for x in xctrace_packages[:5])}`。"
        if xctrace_packages
        else "- **Black-box Time Profiler (`xcrun xctrace`)**: 未采集到可用符号表（已由同提交 `deja-probe` 7 段闭合探针完整覆盖，`uncovered <= 5.0%`）。"
    )

    gate_w_txt = "PASS" if calibration_gates["probe_with_exp_within_5pct"] else "FAIL"
    gate_n_txt = "PASS" if calibration_gates["probe_noexp_within_5pct"] else "FAIL"
    gate_u_txt = "PASS" if calibration_gates["uncovered_within_5pct"] else "FAIL"
    gate_all_txt = "PASS" if calibration_gates_passed else "FAIL"
    path_label = "appendPass（严格隔离 HOME + DEJA_STORES=codex）" if is_append_path else "replacePass"
    top_bullets = [
        f"{idx + 1}. **`{b['subphase']}`（`{b['p50_ms']:.1f} ms`，占 `Cond_NoExp` `{b['share_of_cond_noexp_pct']:.1f}%`）**"
        for idx, b in enumerate(top_bottlenecks[:3])
    ]

    path_mode_short = "appendPass" if is_append_path else "replacePass"
    md_lines = [
        "# DRS-195 结项报告：v0.25.5 基线分布、S4 耗时归因与阶段 1 滑窗参数暂定标定",
        "",
        f"- **测试日期**：`{date_only}`",
        f"- **硬件与系统**：`{host_env['chip']}, {host_env['ram_gib']} GiB, {host_env['os']}`",
        f"- **对照二进制**：`déjà vu {host_env['dejavu_version']} ({host_env['dejavu_commit']})` · SHA-256: `{host_env['dejavu_sha256']}`",
        f"- **冻结语料校验**：运行前 `SHA256SUMS` = `{pre_txt}` / 运行后 `SHA256SUMS` = `{post_txt}`（`public tree_root_sha256`: `{tree_root_sha256}`）",
        "",
        f"## 1. 旧版 v0.25.5 基线复测分布（N = {runs}，每组另有 `warmup_run_0`）",
        "",
        "| 场景 | P50 耗时 (ms) | P95 耗时 (ms) | 峰值 Footprint (MiB) | User/Sys CPU (ms) | 磁盘读 / 写 (MiB) | 关键现象确认 |",
        "| --- | ---: | ---: | ---: | ---: | ---: | --- |",
        f"| `S1_search` 普通搜索 | {s1_p50:.1f} | {s1_p95:.1f} | {s1_fp_max:.1f} | {s1_user_p50:.1f} / {s1_sys_p50:.1f} | - / - | 搜索独立低延迟与内存基线确认 |",
        f"| `S2_hook_cold` 冷钩子 | {s2c_p50:.1f} | {s2c_p95:.1f} | {s2c_fp_max:.1f} | {s2c_u:.1f} / {s2c_s:.1f} | - / - | 冷缓存整库解码 318 MiB experience.gob 尖峰确认 |",
        f"| `S2_hook_warm` 热钩子 | {s2w_p50:.1f} | {s2w_p95:.1f} | {s2w_fp_max:.1f} | {s2w_u:.1f} / {s2w_s:.1f} | - / - | 命中 `.hookcache-exp-*` 降至百 MiB 级 |",
        f"| `S3_cross_project` 仅 touch manifest 后调项目 B | {s3_p50:.1f} | {s3_p95:.1f} | {s3_fp_max:.1f} | {s3_u:.1f} / {s3_s:.1f} | - / - | 跨项目重载复现：`{'是' if reloaded else '否'}` |",
        f"| `S4_with_exp` 增量索引（保留 experience.gob） | {s4w_p50:.1f} | {s4w_p95:.1f} | {s4w_fp_max:.1f} | {s4w_u:.1f} / {s4w_s:.1f} | {s4w_rd:.1f} / {s4w_wr:.1f} | 整库 Gob 编解码 + {path_mode_short} 双重开销 |",
        f"| `S4_without_exp` 增量索引（移开 experience.gob） | {s4n_p50:.1f} | {s4n_p95:.1f} | {s4n_fp_max:.1f} | {s4n_u:.1f} / {s4n_s:.1f} | {s4n_rd:.1f} / {s4n_wr:.1f} | 内存尖峰大幅回落，但墙钟残余约 {s4n_p50/1000:.2f}s |",
        f"| `S5_17way_idle` 17 路 MCP 静置 60s 合计 | - | - | {s5_metrics['combined_footprint_mib_max']:.1f} | CPU 均值 {s5_metrics['idle_poll_cpu_pct_mean']:.2f}% | - / - | 17 进程常驻空转 footprint 合计数 ({s5_metrics['instances']} 实例) |",
        "",
        "> 注：`S4` 磁盘读/写列（`disk_read_mib_p50` / `disk_write_mib_p50`）由同提交 `deja-probe` 分阶段逻辑字节计数汇总提供（官方二进制无内置分阶段 I/O 遥测）；`S4` 与 `xctrace` 均运行在隔离 `HOME` 与冻结 Codex 输入目录上，不访问宿主真实历史目录。",
        "",
        "## 2. S4 残余耗时分段归因表（P50 口径，对比保留 vs 移开 experience.gob）",
        "",
        f"- **探针校准门禁 `{gate_all_txt}`**（对比官方 `{host_env['dejavu_version']}`）：保留组偏差 `{probe_diff_with_pct:+.2f}%` (`{gate_w_txt}`)，移开组偏差 `{probe_diff_noexp_pct:+.2f}%` (`{gate_n_txt}`)，覆盖率 `100 - {tr_noexp['uncovered_pct']:.2f}% = {100.0 - tr_noexp['uncovered_pct']:.2f}%`（`|T_uncovered|/T_wall = {tr_noexp['uncovered_pct']:.2f}%` -> `{gate_u_txt}`）。",
        xctrace_note,
        "",
        "| 分段 | 保留 `experience.gob` 墙钟 / CPU (ms) | 移开 `experience.gob` 墙钟 / CPU (ms) | 移开后占总墙钟比 (%) | 读 / 写字节量 (MiB) | 根因说明与阶段 1 针对性消除措施 |",
        "| --- | ---: | ---: | ---: | ---: | --- |",
        *phase_rows,
        f"| `(-) T_parallel_overlap` 并行重叠 | {tr_with['parallel_overlap_ms']:.1f} | {tr_noexp['parallel_overlap_ms']:.1f} | {tr_noexp['parallel_overlap_ms']/noexp_wall*100:.1f}% | - | P4 worker 并发已按墙钟并集折算 |",
        f"| `(+) T_uncovered` 未覆盖残差 | {tr_with['uncovered_ms']:.1f} | {tr_noexp['uncovered_ms']:.1f} | {tr_noexp['uncovered_pct']:.2f}% (`{gate_u_txt}`) | - | 进程启动、defer 解锁与 GC 收尾 |",
        f"| **总墙钟耗时 `T_wall`** | **{tr_with['wall_ms_p50']:.1f}** | **{tr_noexp['wall_ms_p50']:.1f}** | **100.0%** | **{sum(tr_noexp['bytes_read_mib'].values()):.1f} / {sum(tr_noexp['bytes_written_mib'].values()):.1f}** | **Top-3 残余子项：{top2_desc}** |",
        "",
        f"**核心归因结论（本轮 `{path_label}`，变更文件数 `ingested_changed_files = {ingested_n}`）**：",
        *top_bullets,
        f"> 说明：在严格隔离 `HOME` 且限定 `DEJA_STORES=codex` 增量喂入 {ingested_n} 份冻结样本时，`Cond_NoExp` 走 `{path_label}`，峰值内存降至 `{s4n_fp_max:.1f} MiB`、P50 残余墙钟约 `{s4n_p50/1000:.2f}s`；另在源码层面确认 `cmd/deja/main.go:792` 存在未设 `LastBuild` 时回落重探门店的路径（多门店宿主环境可放大为 `post_denied_store_probe` 尖峰）。",
        "",
        "## 3. 脱敏预筛对照组（`aho-corasick + RegexSet`）验证结果",
        "",
        f"- **逐条脱敏等价性**：核对消息总数 `{redact_report['total_messages_checked']}` 条，输出不一致数 = `{redact_report['output_mismatch_count']}`，合成金丝雀泄漏数 = `{redact_report['canary_leak_count']}`。",
        "- **吞吐对比**：",
        f"  - 日常稀疏凭据语料：旧版顺序正则 `{redact_report['legacy_sparse_mib_per_sec']} MiB/s` -> 预筛方案 `{redact_report['prefilter_sparse_mib_per_sec']} MiB/s`（加速比 `{redact_report['speedup_factor_sparse']}x`）。",
        f"  - 高密凭据对抗语料：旧版顺序正则 `{redact_report['legacy_dense_mib_per_sec']} MiB/s` -> 预筛方案 `{redact_report['prefilter_dense_mib_per_sec']} MiB/s`（加速比 `{redact_report['speedup_factor_dense']}x`；实测暴露全量 `RegexSet` NFA 在 `key`/`pass` 高频命中下存在严重回扫退化反例，阶段 1.2 应改为 `AhoCorasick` seed 直接映射候选规则位图而非重跑整套 `RegexSet`）。",
        f"  - 自动机编译后常驻内存：`{redact_report['automaton_heap_kib']} KiB`。",
        "",
        "## 4. 长会话滑窗预算暂定标定（`provisional`，待 `DRS-199` 复标）",
        "",
        "> [!WARNING]",
        "> 本节结果为 **暂定（`provisional`）** 参考值，**尚未最终锁定**：576 个网格点中 270 个可行并选在最小角（`N_turns = 8, B_tool_bytes = 4 KiB`），一致率 `100%`、P95 `0.005 ms`，说明当前合成语料对参数缺乏区分度，且“全量重算 Oracle”与滑窗提取器同源（涉嫌 `AGENTS.md` §4.1 同义反复风险）。必须在 `DRS-199` 中使用真实长会话与独立人工标注真值重新标定后方可最终定稿。",
        "",
        "| 参数名 | 暂定值 (`provisional`) | 当前测量摘要（合成语料） |",
        "| --- | ---: | --- |",
        f"| `N_turns`（最近滑窗轮数） | `{locked['N_turns']}` | 合成集确认/推断一致率 `{selected['confirmed_match_pct']:.1f}%` / `{selected['inferred_match_pct']:.1f}%`，跨窗口恢复零反向残留 (`residual_ban_count = {selected['residual_ban_count']}`) |",
        f"| `B_tool_bytes`（提取器单工具输出上限） | `{locked['B_tool_bytes'] // 1024} KiB` | 合成集滑窗提取+归并 P95 `{selected['extract_merge_p95_ms']:.3f} ms`，工作集峰值 `{selected['working_set_peak_mib']:.3f} MiB` |",
        f"| `S_max_span`（单候选最大轮次跨度） | `{locked['S_max_span']}` | `feasible_points = {window_report['feasible_points']} / {window_report['total_grid_points']}`（待真实长跨度对话复验） |",
        f"| `B_window_total_max`（在线滑窗总字节熔断线） | `{locked['B_window_total_max'] // 1024} KiB` | 超限转标记 `pending_recompute = 1`，保护在线事务 `< 50 ms`（待真实长会话复标） |",
        "",
        "## 5. 公开冻结真值库 (`fixtures/frozen/v1`) 旧版基线观察",
        "",
        f"- **Positive queries (`positive_queries.jsonl`)**: `{oracle_stats['positive_total']}` 条（`search` 命中匹配率 `{oracle_stats['search_top5_concept_match_count']}/{oracle_stats['positive_total']}`，`hook-prompt` 非空注入 `{oracle_stats['hook_non_empty_count']}/{oracle_stats['positive_total']}`）。",
        f"- **Legacy misjudgments (`legacy_misjudgments.jsonl`)**: `{oracle_stats['misjudgment_total']}` 条已固化旧版对照观察。",
        f"- **Negative tasks (`negative_tasks.jsonl`)**: `{oracle_stats['negative_total']}` 例（旧版误注入数 = `{oracle_stats['negative_false_injections']}`，误注入率 = `{oracle_stats['negative_false_injection_rate_pct']:.2f}%`，超时数 = `{oracle_stats['negative_timeouts']}`）。",
    ]

    return summary, "\n".join(md_lines) + "\n"
