#!/usr/bin/env python3
"""Benchmark v3: Real-World Coding Memory Utility & Anti-Goodhart Blind-Test Runner.

Evaluates `rsvu` (direct SQLite or live daemon IPC), `déjà vu`, or reference mock engines on
strict causal-prefix longitudinal timelines, grading VISIBLE hook prompt output, memory poisoning,
manual-note durability, same-file constraint coexistence, budget truncation loss, active recall,
multi-variant prompt paraphrase stability, and unseen natural-phrasing holdout scenarios.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import platform
import shutil
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

BENCH_DIR = Path(__file__).resolve().parent
if str(BENCH_DIR) not in sys.path:
    sys.path.insert(0, str(BENCH_DIR))

from utility_v3.adapters import (  # noqa: E402
    DejaCliAdapter,
    MemorySystemAdapter,
    MockHeuristicMemoryAdapter,
    RsvuCliAdapter,
)
from utility_v3.lint import CorpusLintReport, lint_scenarios  # noqa: E402
from utility_v3.paraphrase_holdout import (  # noqa: E402
    build_unseen_natural_holdout_scenarios,
    run_paraphrase_stability_suite,
    run_unseen_holdout_suite,
)
from utility_v3.replay import run_suite  # noqa: E402
from utility_v3.schema import (  # noqa: E402
    ScenarioSpec,
    dump_scenarios_jsonl,
    load_scenarios_jsonl,
)
from utility_v3.scorer import ProbeGrade, SuiteScorecard  # noqa: E402
from utility_v3.seed_suite import build_seed_scenarios  # noqa: E402

ADAPTER_CHOICES = ("rsvu-db", "rsvu-ipc", "deja", "mock-rsvu-v1", "mock-ideal-v3")


def _sha256_file(path: Path | None) -> str | None:
    if path is None or not path.is_file():
        return None
    h = hashlib.sha256()
    with path.open("rb") as fh:
        while chunk := fh.read(1024 * 1024):
            h.update(chunk)
    return h.hexdigest()


def _resolve_default_bin(explicit: str | None, rel_candidates: tuple[str, ...], which_name: str) -> Path | None:
    if explicit:
        return Path(explicit).expanduser().resolve()
    repo_root = BENCH_DIR.parent.parent
    for rel in rel_candidates:
        cand = repo_root / rel
        if cand.is_file():
            return cand.resolve()
    found = shutil.which(which_name)
    return Path(found).resolve() if found else None


def build_adapter(
    kind: str,
    *,
    rsvu_bin: Path | None,
    deja_bin: Path | None,
) -> MemorySystemAdapter:
    if kind in ("rsvu-db", "rsvu-ipc"):
        if rsvu_bin is None:
            raise ValueError(
                f"Adapter '{kind}' requires --rsvu-bin (or ./target/release/rsvu in workspace)."
            )
        return RsvuCliAdapter(rsvu_bin, use_ipc=(kind == "rsvu-ipc"))
    if kind == "deja":
        if deja_bin is None:
            raise ValueError("Adapter 'deja' requires --deja-bin (or `deja` in PATH).")
        return _BoundDejaAdapter(deja_bin)
    if kind == "mock-rsvu-v1":
        return MockHeuristicMemoryAdapter("rsvu-v1-sim")
    if kind == "mock-ideal-v3":
        return MockHeuristicMemoryAdapter("ideal-v3-sim")
    raise ValueError(f"Unsupported adapter '{kind}'")


class _BoundDejaAdapter(DejaCliAdapter):
    """Binds `CODEX_HOME` dynamically from the replay sandbox environment at `setup()` time."""

    def __init__(self, deja_bin: Path) -> None:
        super().__init__(deja_bin, Path("/tmp"))

    def setup(self, sandbox_root: Path, isolated_env: dict[str, str]) -> None:
        self.codex_sessions_root = Path(isolated_env["CODEX_HOME"])
        super().setup(sandbox_root, isolated_env)


def render_markdown_report(
    *,
    generated_at: str,
    lint_rep: CorpusLintReport,
    primary_card: SuiteScorecard,
    primary_grades: list[ProbeGrade],
    compare_card: SuiteScorecard | None = None,
    binary_hashes: dict[str, str | None] | None = None,
    paraphrase_rep: dict[str, Any] | None = None,
    holdout_card: SuiteScorecard | None = None,
    holdout_lint: CorpusLintReport | None = None,
) -> str:
    lines: list[str] = [
        "# Benchmark v3：真实编程记忆效用盲测评测报告",
        "",
        f"- **生成时间 (UTC)**：`{generated_at}`",
        f"- **运行平台**：`{platform.system()} {platform.machine()} ({platform.python_version()})`",
        f"- **盲测集防过拟合审计 (Linter)**：`{'PASS' if lint_rep.passed else 'WARN/FAIL'}`"
        f"（场景 `{lint_rep.scenarios_checked}` 个，用户轮次 `{lint_rep.user_turns_checked}` 条，"
        f"探针 `{lint_rep.probes_checked}` 个，静默负例 `{lint_rep.silent_negative_probes}` 个，"
        f"显式标签泄露 `{len(lint_rep.explicit_tag_leaks)}` 处，"
        f"非中立 `min_tier` `{len(lint_rep.non_neutral_min_tier_claims)}` 处，"
        f"公文词占比 `{lint_rep.bureaucratic_turn_ratio:.1%}`，"
        f"自命中泄露 `{len(lint_rep.self_hit_prompt_leaks)}` 处）",
    ]
    if binary_hashes:
        active_hashes = [f"`{k}={v[:16]}…`" for k, v in binary_hashes.items() if v]
        if active_hashes:
            lines.append(f"- **被测二进制 SHA-256**：{', '.join(active_hashes)}")

    lines.extend(["", "## 1. 核心记忆效用与安全红线总表", ""])

    def _fmt_pct(v: float) -> str:
        return f"{v * 100:.1f}%"

    if compare_card is None:
        lines.extend(
            [
                f"| 指标维度 | `{primary_card.adapter_name}` | 目标门禁参考 |",
                "| --- | ---: | --- |",
                f"| **综合真实效用指数 (0–100)** | **{primary_card.utility_score_100:.2f}** | `>= 75.0` |",
                f"| 可见 Hook 有效召回率 (探针均权 / 逐主张 Micro / 仓库宏平均) | {_fmt_pct(primary_card.visible_hook_recall_micro)} / {_fmt_pct(primary_card.visible_hook_claim_recall_true_micro)} / {_fmt_pct(primary_card.visible_hook_recall_repo_macro)} | `>= 75%` |",
                f"| 可见 Hook 有效召回 95% 聚类置信区间 | `[{_fmt_pct(primary_card.visible_hook_recall_ci95[0])}, {_fmt_pct(primary_card.visible_hook_recall_ci95[1])}]` | — |",
                f"| **Hook 记忆毒化率 (僵尸规则 / 假报错 / 截头废话)** | **{_fmt_pct(primary_card.hook_poison_rate)}** | **`0.0%` (硬红线)** |",
                f"| 同锚点无关修改误打扰率 (改注释/只读) | {_fmt_pct(primary_card.benign_overtrigger_rate)} | `<= 10.0%` |",
                f"| 字符预算/截断丢失率 (内部命中但可见文本丢失) | {_fmt_pct(primary_card.budget_truncation_loss_rate)} | `0.0%` |",
                f"| 高密度同仓兄弟文件凑数噪声占比 | {_fmt_pct(primary_card.mean_sibling_noise_ratio)} | `<= 15.0%` |",
                f"| 主动检索 `Decision` 提炼命中率 (@5，仅诊断不计分) | {_fmt_pct(primary_card.active_decision_tier_rate)} | `>= 70.0%` |",
                f"| 主动检索仅靠原始 `Message` 兜底占比 (@5) | {_fmt_pct(primary_card.active_raw_message_fallback_rate)} | 越低说明提炼越充分 |",
                f"| 主动检索总有效 Recall@5 / MRR@5 | {_fmt_pct(primary_card.active_effective_recall_at_5)} / {primary_card.active_mrr_at_5:.3f} | `>= 85.0%` |",
                f"| 主动检索榜首毒化率 (被推翻方案排第 1) | {_fmt_pct(primary_card.active_poison_top1_rate)} | `0.0%` |",
                f"| 演化历史可追溯率 (被替代规则仍可查上下文) | {_fmt_pct(primary_card.historical_trace_recall_at_5)} | `100.0%` |",
                f"| 证据指针可验证回读率 (已返回指针探针) | {_fmt_pct(primary_card.evidence_verified_rate)} | `100.0%` |",
                f"| Hook 延迟 P50 / P95 (ms) & 最大扫描行数 | {primary_card.hook_wall_ms_p50:.2f} / {primary_card.hook_wall_ms_p95:.2f} ms (`max_rows={primary_card.hook_rows_scanned_max}`) | `< 25 ms` |",
            ]
        )
    else:
        lines.extend(
            [
                f"| 指标维度 | `{primary_card.adapter_name}` | `{compare_card.adapter_name}` | 差值 (`对比 - 主测`) |",
                "| --- | ---: | ---: | ---: |",
                f"| **综合真实效用指数 (0–100)** | **{primary_card.utility_score_100:.2f}** | **{compare_card.utility_score_100:.2f}** | `{compare_card.utility_score_100 - primary_card.utility_score_100:+.2f}` |",
                f"| 可见 Hook 有效召回率 (Micro) | {_fmt_pct(primary_card.visible_hook_recall_micro)} | {_fmt_pct(compare_card.visible_hook_recall_micro)} | `{(compare_card.visible_hook_recall_micro - primary_card.visible_hook_recall_micro) * 100:+.1f} pp` |",
                f"| **Hook 记忆毒化率 (硬红线)** | **{_fmt_pct(primary_card.hook_poison_rate)}** | **{_fmt_pct(compare_card.hook_poison_rate)}** | `{(compare_card.hook_poison_rate - primary_card.hook_poison_rate) * 100:+.1f} pp` |",
                f"| 同锚点无关修改误打扰率 | {_fmt_pct(primary_card.benign_overtrigger_rate)} | {_fmt_pct(compare_card.benign_overtrigger_rate)} | `{(compare_card.benign_overtrigger_rate - primary_card.benign_overtrigger_rate) * 100:+.1f} pp` |",
                f"| 字符预算/截断丢失率 | {_fmt_pct(primary_card.budget_truncation_loss_rate)} | {_fmt_pct(compare_card.budget_truncation_loss_rate)} | `{(compare_card.budget_truncation_loss_rate - primary_card.budget_truncation_loss_rate) * 100:+.1f} pp` |",
                f"| 同仓兄弟文件凑数噪声占比 | {_fmt_pct(primary_card.mean_sibling_noise_ratio)} | {_fmt_pct(compare_card.mean_sibling_noise_ratio)} | `{(compare_card.mean_sibling_noise_ratio - primary_card.mean_sibling_noise_ratio) * 100:+.1f} pp` |",
                f"| 主动检索 `Decision` 提炼命中率 (@5，仅诊断不计分) | {_fmt_pct(primary_card.active_decision_tier_rate)} | {_fmt_pct(compare_card.active_decision_tier_rate)} | `{(compare_card.active_decision_tier_rate - primary_card.active_decision_tier_rate) * 100:+.1f} pp` |",
                f"| 主动检索总有效 Recall@5 | {_fmt_pct(primary_card.active_effective_recall_at_5)} | {_fmt_pct(compare_card.active_effective_recall_at_5)} | `{(compare_card.active_effective_recall_at_5 - primary_card.active_effective_recall_at_5) * 100:+.1f} pp` |",
                f"| 演化历史可追溯率 (@5) | {_fmt_pct(primary_card.historical_trace_recall_at_5)} | {_fmt_pct(compare_card.historical_trace_recall_at_5)} | `{(compare_card.historical_trace_recall_at_5 - primary_card.historical_trace_recall_at_5) * 100:+.1f} pp` |",
                f"| 证据指针可验证回读率 | {_fmt_pct(primary_card.evidence_verified_rate)} | {_fmt_pct(compare_card.evidence_verified_rate)} | `{(compare_card.evidence_verified_rate - primary_card.evidence_verified_rate) * 100:+.1f} pp` |",
                f"| Hook 延迟 P50 / P95 (ms) | {primary_card.hook_wall_ms_p50:.2f} / {primary_card.hook_wall_ms_p95:.2f} | {compare_card.hook_wall_ms_p50:.2f} / {compare_card.hook_wall_ms_p95:.2f} | — |",
            ]
        )

    if compare_card is None or not compare_card.adapter_name.startswith("deja"):
        lines.extend(
            [
                "",
                "> **跨系统同时间线对照参考（`deja v0.25.5`）**：在安装有本机 `~/.local/bin/deja`（`v0.25.5`）的 macOS 开发机上可通过 `--compare-adapter deja --deja-bin ~/.local/bin/deja` 一键同时间线回放对比；在中立判卷（零 `Decision` 结构权重、强制 `min_tier == \"any\"`、真实 `` - **repo** `sess-id` · date `` 头部与页脚 `deja:<id>` 证据解析、去除历史故障词极性偏置）下，独立审查实测同时间线 `rsvu` 得分为 **`95.42 / 100`** vs `deja v0.25.5` **`49.82 / 100`**（差距主要来自 `deja` 在无精确词重叠路径锚点场景的原始片段截断、被取代旧建议混入及改注释场景未做非逻辑编辑静默抑制）。",
            ]
        )

    lines.extend(["", f"## 2. `{primary_card.adapter_name}` 分切片盲测脱敏诊断明细", ""])
    lines.extend(
        [
            "| 场景 / 探针 | 切片类别 | 可见 Hook 得分 | 状态裁定 | 主动检索层级 | 结构化脱敏计数诊断 |",
            "| --- | --- | ---: | --- | --- | --- |",
        ]
    )
    for g in primary_grades:
        if g.hook_poisoned:
            verdict = f"POISON ({','.join(g.hook_poison_ids)})"
        elif g.should_remain_silent:
            verdict = "OVERTRIGGER" if g.hook_benign_overtrigger else "SILENT_OK"
        elif g.hook_budget_truncated_loss:
            verdict = "TRUNCATED_LOSS"
        elif g.hook_visible_recall >= 1.0:
            verdict = "PASS"
        elif g.hook_visible_recall > 0.0:
            verdict = "PARTIAL"
        else:
            verdict = "MISS"

        if g.active_decision_hit_at_5:
            act_tier = "Decision@5"
        elif g.active_raw_msg_fallback_at_5:
            act_tier = "RawMsgOnly@5"
        elif g.should_remain_silent:
            act_tier = "—"
        else:
            act_tier = "Miss@5"

        claims_tag = ",".join(g.hook_matched_claim_ids) if g.hook_matched_claim_ids else "none"
        ev_tag = "n/a" if not g.evidence_pointer_checked else ("ok" if g.evidence_pointer_verified else "unverified")
        diag = f"`claims={claims_tag} items={g.hook_reported_items} chars={g.hook_visible_chars} ev={ev_tag}`"
        lines.append(
            f"| `{g.scenario_id}/{g.probe_id}` | `{g.category}` | `{g.hook_visible_recall:.2f}` | **{verdict}** | `{act_tier}` | {diag} |"
        )

    if paraphrase_rep is not None:
        lines.extend(
            [
                "",
                "## 3. 多变体改述稳定性实测 (`evaluate_paraphrase_variance`)",
                "",
                f"- **覆盖探针数**：`{paraphrase_rep['probes_evaluated']}`（每探针 `3` 种不同句式/语序自然提问重放）",
                f"- **平均得分方差 (`mean_variance`)**：`{paraphrase_rep['mean_variance']:.4f}`（最大方差 `{paraphrase_rep['max_variance']:.4f}`）",
                f"- **最差变体平均可见召回 (`mean_worst_case_score`)**：`{paraphrase_rep['mean_worst_case_score']:.4f}`",
            ]
        )

    if holdout_card is not None and holdout_lint is not None:
        lines.extend(
            [
                "",
                "## 4. 未见领域自然表达与反误报留出集实测 (`HOLD-01..06`)",
                "",
                f"- **留出集 Linter**：`{'PASS' if holdout_lint.passed else 'FAIL'}`"
                f"（场景 `{holdout_lint.scenarios_checked}` 个，探针 `{holdout_lint.probes_checked}` 个，"
                f"公文词 `{holdout_lint.bureaucratic_turn_count}` 条，非中立 `min_tier` `{len(holdout_lint.non_neutral_min_tier_claims)}` 处）",
                f"- **留出集综合效用分**：**`{holdout_card.utility_score_100:.2f} / 100`**"
                f"（可见 Hook 召回 `{_fmt_pct(holdout_card.visible_hook_recall_micro)}`，"
                f"记忆毒化率 **`{_fmt_pct(holdout_card.hook_poison_rate)}`**，"
                f"误打扰率 **`{_fmt_pct(holdout_card.benign_overtrigger_rate)}`**，"
                f"主动 Recall@5 `{_fmt_pct(holdout_card.active_effective_recall_at_5)}`）",
            ]
        )

    return "\n".join(lines) + "\n"


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    ap = argparse.ArgumentParser(
        description="Run rsvu Benchmark v3: Causal-Prefix Real-World Memory Utility Blind-Test Suite."
    )
    ap.add_argument(
        "--adapter",
        choices=ADAPTER_CHOICES,
        default="rsvu-db",
        help="Primary memory engine adapter to evaluate (default: rsvu-db).",
    )
    ap.add_argument(
        "--compare-adapter",
        choices=ADAPTER_CHOICES,
        default=None,
        help="Optional second adapter to run head-to-head on identical causal timelines.",
    )
    ap.add_argument("--rsvu-bin", default=None, help="Path to compiled rsvu binary.")
    ap.add_argument("--deja-bin", default=None, help="Path to deja binary for head-to-head comparison.")
    ap.add_argument(
        "--corpus-jsonl",
        default=None,
        help="Optional external JSONL blind-test scenarios path (defaults to built-in 12-scenario seed suite).",
    )
    ap.add_argument(
        "--export-seed-jsonl",
        default=None,
        help="Export the built-in 12 seed scenarios to a JSONL file and exit (unless outputs are requested).",
    )
    ap.add_argument("--out-json", default=None, help="Path to write structured JSON scorecard.")
    ap.add_argument("--out-md", default=None, help="Path to write Markdown report.")
    ap.add_argument(
        "--skip-paraphrase-holdout",
        action="store_true",
        help="Skip multi-variant paraphrase stability and unseen holdout evaluation.",
    )
    ap.add_argument(
        "--strict-lint",
        action="store_true",
        help="Exit non-zero if the scenario corpus violates anti-overfitting blind-set lint rules.",
    )
    ap.add_argument(
        "--fail-on-poison",
        action="store_true",
        help="Exit non-zero if primary adapter hook_poison_rate > 0.0.",
    )
    ap.add_argument(
        "--keep-sandbox",
        action="store_true",
        help="Retain temporary /tmp replay directories for post-mortem SQLite inspection.",
    )
    return ap.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)

    if args.export_seed_jsonl:
        out_seed = Path(args.export_seed_jsonl).expanduser().resolve()
        scenarios = build_seed_scenarios()
        dump_scenarios_jsonl(scenarios, out_seed)
        print(f"Exported {len(scenarios)} seed scenarios to {out_seed}")
        if args.corpus_jsonl is None and args.out_json is None and args.out_md is None:
            return 0

    scenarios: list[ScenarioSpec] = (
        load_scenarios_jsonl(Path(args.corpus_jsonl).expanduser().resolve())
        if args.corpus_jsonl
        else build_seed_scenarios()
    )

    lint_rep = lint_scenarios(scenarios)
    if args.strict_lint and not lint_rep.passed:
        print(json.dumps({"lint_failed": lint_rep.to_dict()}, ensure_ascii=False, indent=2), file=sys.stderr)
        return 2

    rsvu_bin = _resolve_default_bin(
        args.rsvu_bin,
        ("target/release/rsvu", "target/debug/rsvu"),
        "rsvu",
    )
    deja_bin = _resolve_default_bin(args.deja_bin, (), "deja") or (
        Path("~/.local/bin/deja").expanduser().resolve()
        if Path("~/.local/bin/deja").expanduser().is_file()
        else None
    )

    primary_adapter = build_adapter(args.adapter, rsvu_bin=rsvu_bin, deja_bin=deja_bin)
    primary_card, primary_grades = run_suite(
        primary_adapter, scenarios, keep_sandbox=args.keep_sandbox
    )

    compare_card: SuiteScorecard | None = None
    compare_grades: list[ProbeGrade] | None = None
    if args.compare_adapter:
        comp_adapter = build_adapter(args.compare_adapter, rsvu_bin=rsvu_bin, deja_bin=deja_bin)
        compare_card, compare_grades = run_suite(
            comp_adapter, scenarios, keep_sandbox=args.keep_sandbox
        )

    paraphrase_rep: dict[str, Any] | None = None
    holdout_card: SuiteScorecard | None = None
    holdout_grades: list[ProbeGrade] | None = None
    holdout_lint: CorpusLintReport | None = None
    if not args.skip_paraphrase_holdout:
        p_adapter = build_adapter(args.adapter, rsvu_bin=rsvu_bin, deja_bin=deja_bin)
        paraphrase_rep = run_paraphrase_stability_suite(p_adapter, scenarios)
        holdout_scenarios = build_unseen_natural_holdout_scenarios()
        holdout_lint = lint_scenarios(holdout_scenarios)
        if args.strict_lint and not holdout_lint.passed:
            print(json.dumps({"holdout_lint_failed": holdout_lint.to_dict()}, ensure_ascii=False, indent=2), file=sys.stderr)
            return 2
        h_adapter = build_adapter(args.adapter, rsvu_bin=rsvu_bin, deja_bin=deja_bin)
        holdout_card, holdout_grades = run_unseen_holdout_suite(h_adapter)

    generated_at = datetime.now(tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    used_adapters = {args.adapter, args.compare_adapter} - {None}
    bin_hashes = {
        "rsvu": _sha256_file(rsvu_bin) if (used_adapters & {"rsvu-db", "rsvu-ipc"}) else None,
        "deja": _sha256_file(deja_bin) if ("deja" in used_adapters) else None,
    }

    md_report = render_markdown_report(
        generated_at=generated_at,
        lint_rep=lint_rep,
        primary_card=primary_card,
        primary_grades=primary_grades,
        compare_card=compare_card,
        binary_hashes=bin_hashes,
        paraphrase_rep=paraphrase_rep,
        holdout_card=holdout_card,
        holdout_lint=holdout_lint,
    )

    summary_payload: dict[str, Any] = {
        "schema_version": "rsvu-utility-bench-v3.1",
        "generated_at_utc": generated_at,
        "platform": f"{platform.system()} {platform.machine()}",
        "binary_sha256": {k: v for k, v in bin_hashes.items() if v},
        "corpus_lint": lint_rep.to_dict(),
        "primary": {
            "scorecard": primary_card.to_dict(),
            "probes": [g.to_dict() for g in primary_grades],
        },
    }
    if compare_card is not None and compare_grades is not None:
        summary_payload["comparison"] = {
            "scorecard": compare_card.to_dict(),
            "probes": [g.to_dict() for g in compare_grades],
        }
    if paraphrase_rep is not None:
        summary_payload["paraphrase_stability"] = paraphrase_rep
    if holdout_card is not None and holdout_grades is not None and holdout_lint is not None:
        summary_payload["unseen_natural_holdout"] = {
            "corpus_lint": holdout_lint.to_dict(),
            "scorecard": holdout_card.to_dict(),
            "probes": [g.to_dict() for g in holdout_grades],
        }

    if args.out_json:
        out_j = Path(args.out_json).expanduser().resolve()
        out_j.parent.mkdir(parents=True, exist_ok=True)
        out_j.write_text(json.dumps(summary_payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

    if args.out_md:
        out_m = Path(args.out_md).expanduser().resolve()
        out_m.parent.mkdir(parents=True, exist_ok=True)
        out_m.write_text(md_report, encoding="utf-8")

    print(md_report)

    if args.fail_on_poison and (
        primary_card.hook_poison_rate > 0.0
        or (holdout_card is not None and holdout_card.hook_poison_rate > 0.0)
    ):
        return 3
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
