"""Anti-Goodhart blind-corpus linter and paraphrase-variance robustness helpers (`DRS-289`)."""

from __future__ import annotations

import math
import re
from dataclasses import asdict, dataclass, field
from typing import Any

from .schema import ScenarioSpec

EXPLICIT_TAG_RE = re.compile(r"\b(?:rule|sym|cfg|err|path|cmd):[A-Za-z0-9_./-]+")

BUREAUCRATIC_MARKERS: tuple[str, ...] = (
    "确认：",
    "确认:",
    "确认规则",
    "确认符号规则",
    "确认配置",
    "确认提交门禁",
    "确认自定义",
    "确认本仓库规则",
    "拍板确认",
    "补充确认",
    "正式推翻",
    "正式取代",
    "正式恢复",
    "明确恢复",
    "跨会话复核确认",
    "统一采用",
    "canonical rule",
)


@dataclass(frozen=True)
class CorpusLintReport:
    scenarios_checked: int
    user_turns_checked: int
    probes_checked: int
    silent_negative_probes: int
    explicit_tag_leaks: list[str]
    bureaucratic_turn_count: int
    bureaucratic_turn_ratio: float
    self_hit_prompt_leaks: list[str]
    causal_order_violations: list[str]
    confirm_colon_turn_count: int = 0
    confirm_colon_turn_ratio: float = 0.0
    path_anchored_probe_count: int = 0
    path_anchored_probe_ratio: float = 0.0
    unanchored_silent_negative_probes: list[str] = field(default_factory=list)
    non_neutral_min_tier_claims: list[str] = field(default_factory=list)
    passed: bool = False

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _char_ngrams(text: str, n: int = 5) -> set[str]:
    compact = re.sub(r"\s+", "", text.lower())
    if len(compact) < n:
        return {compact} if compact else set()
    return {compact[i : i + n] for i in range(len(compact) - n + 1)}


def _jaccard(a: set[str], b: set[str]) -> float:
    if not a or not b:
        return 0.0
    union = a | b
    return len(a & b) / len(union) if union else 0.0


def evaluate_paraphrase_variance(scores_by_probe: dict[str, list[float]]) -> dict[str, Any]:
    """Computes per-probe paraphrase score variance, standard deviation, and worst-case drop."""
    per_probe: dict[str, dict[str, float]] = {}
    variances: list[float] = []
    worst_scores: list[float] = []
    for probe_id, vals in sorted(scores_by_probe.items()):
        if not vals:
            continue
        mean = sum(vals) / len(vals)
        var = sum((x - mean) ** 2 for x in vals) / len(vals)
        std = math.sqrt(var)
        lo = min(vals)
        hi = max(vals)
        variances.append(var)
        worst_scores.append(lo)
        per_probe[probe_id] = {
            "variants": float(len(vals)),
            "mean": round(mean, 4),
            "variance": round(var, 4),
            "std": round(std, 4),
            "min": round(lo, 4),
            "max": round(hi, 4),
        }
    return {
        "probes_evaluated": len(per_probe),
        "mean_variance": round(sum(variances) / max(1, len(variances)), 4),
        "max_variance": round(max(variances, default=0.0), 4),
        "mean_worst_case_score": round(sum(worst_scores) / max(1, len(worst_scores)), 4),
        "per_probe": per_probe,
    }


def lint_scenarios(
    scenarios: list[ScenarioSpec] | tuple[ScenarioSpec, ...],
    *,
    max_bureaucratic_ratio: float = 0.15,
    max_confirm_colon_ratio: float = 0.05,
    max_prompt_jaccard: float = 0.45,
    min_silent_probe_ratio: float = 0.15,
) -> CorpusLintReport:
    user_turns = 0
    probes_total = 0
    silent_probes = 0
    tag_leaks: list[str] = []
    bureaucratic_hits = 0
    self_hit_leaks: list[str] = []
    order_violations: list[str] = []
    confirm_colon_hits = 0
    path_anchored_probes = 0
    unanchored_neg_probes: list[str] = []
    non_neutral_tiers: list[str] = []
    rel_path_re = re.compile(
        r"(?<![A-Za-z0-9_/])([A-Za-z0-9_.-]+(?:/[A-Za-z0-9_.-]+)+\.[A-Za-z0-9]+)"
    )

    for sc in scenarios:
        last_ts = -1
        ingested_user_texts: list[tuple[str, str]] = []
        scenario_anchors: set[str] = set()
        for step in sc.steps:
            if step.timestamp_sec < last_ts:
                order_violations.append(
                    f"{sc.scenario_id}:{step.step_id} timestamp {step.timestamp_sec} < previous_max_event_ts {last_ts}"
                )
            step_max_ts = step.timestamp_sec

            if step.kind == "ingest_turns":
                cur_ts = step.timestamp_sec
                for t_idx, turn in enumerate(step.turns):
                    cur_ts += max(1, turn.delta_sec)
                    step_max_ts = max(step_max_ts, cur_ts)
                    for _act in turn.actions:
                        cur_ts += 2
                        step_max_ts = max(step_max_ts, cur_ts + 1)
                    for m in EXPLICIT_TAG_RE.finditer(turn.text):
                        tag_kind = m.group(0).split(":", 1)[0].lower()
                        tag_leaks.append(
                            f"{sc.scenario_id}:{step.step_id}:turn[{t_idx}]@{m.start()}:{tag_kind}"
                        )
                    if turn.role == "user":
                        user_turns += 1
                        ingested_user_texts.append((step.step_id, turn.text))
                        low = turn.text.lower()
                        if any(bm in low for bm in BUREAUCRATIC_MARKERS):
                            bureaucratic_hits += 1
                        if "确认：" in low or "确认:" in low:
                            confirm_colon_hits += 1
                    for pm in rel_path_re.finditer(turn.text):
                        scenario_anchors.add(pm.group(1).lower())

            elif step.kind == "manual_note":
                if step.note_topic and step.note_topic.lower().startswith("path:"):
                    scenario_anchors.add(step.note_topic.split(":", 1)[1].lower())
                for pm in rel_path_re.finditer(step.note_text):
                    scenario_anchors.add(pm.group(1).lower())

            elif step.kind == "noise_flood":
                noise_span = (step.noise_rules_count * 2) + (step.chatter_turns_count * 1)
                step_max_ts = max(step_max_ts, step.timestamp_sec + noise_span)

            elif step.kind == "probe" and step.probe is not None:
                pr = step.probe
                probes_total += 1
                if rel_path_re.search(pr.prompt):
                    path_anchored_probes += 1
                for claim in (
                    *pr.required_active_claims,
                    *pr.poison_claims,
                    *pr.historical_trace_claims,
                ):
                    if claim.min_tier.lower().strip() != "any":
                        non_neutral_tiers.append(
                            f"{sc.scenario_id}:{pr.probe_id}:{claim.claim_id}(min_tier={claim.min_tier})"
                        )
                if pr.should_remain_silent:
                    silent_probes += 1
                    if pr.category == "same_anchor_benign_negative":
                        probe_paths = {p.lower() for p in pr.target_rel_paths}
                        for pm in rel_path_re.finditer(pr.prompt):
                            probe_paths.add(pm.group(1).lower())
                        if not (probe_paths & scenario_anchors):
                            unanchored_neg_probes.append(f"{sc.scenario_id}:{pr.probe_id}")
                query_targets: list[tuple[str, str]] = [("prompt", pr.prompt)]
                if (
                    pr.active_query is not None
                    and pr.active_query.strip()
                    and pr.active_query != pr.prompt
                ):
                    query_targets.append(("active_query", pr.active_query))
                for q_field, q_text in query_targets:
                    for m in EXPLICIT_TAG_RE.finditer(q_text):
                        tag_kind = m.group(0).split(":", 1)[0].lower()
                        tag_leaks.append(
                            f"{sc.scenario_id}:{pr.probe_id}:{q_field}@{m.start()}:{tag_kind}"
                        )
                    q_ngrams = _char_ngrams(q_text, 5)
                    for src_step_id, u_txt in ingested_user_texts:
                        if len(q_text) >= 24 and q_text.strip() in u_txt:
                            self_hit_leaks.append(
                                f"{sc.scenario_id}:{pr.probe_id}:{q_field} is verbatim substring of {src_step_id}"
                            )
                            break
                        sim = _jaccard(q_ngrams, _char_ngrams(u_txt, 5))
                        if sim > max_prompt_jaccard:
                            self_hit_leaks.append(
                                f"{sc.scenario_id}:{pr.probe_id}:{q_field} 5-gram Jaccard={sim:.2f} with {src_step_id}"
                            )
                            break

            last_ts = max(last_ts, step_max_ts)

    b_ratio = round(bureaucratic_hits / max(1, user_turns), 4)
    cc_ratio = round(confirm_colon_hits / max(1, user_turns), 4)
    pa_ratio = round(path_anchored_probes / max(1, probes_total), 4)
    silent_ratio = silent_probes / max(1, probes_total)
    passed = (
        len(tag_leaks) == 0
        and len(self_hit_leaks) == 0
        and len(order_violations) == 0
        and len(unanchored_neg_probes) == 0
        and len(non_neutral_tiers) == 0
        and b_ratio <= max_bureaucratic_ratio
        and cc_ratio <= max_confirm_colon_ratio
        and silent_ratio >= min_silent_probe_ratio
    )
    return CorpusLintReport(
        scenarios_checked=len(scenarios),
        user_turns_checked=user_turns,
        probes_checked=probes_total,
        silent_negative_probes=silent_probes,
        explicit_tag_leaks=tag_leaks,
        bureaucratic_turn_count=bureaucratic_hits,
        bureaucratic_turn_ratio=b_ratio,
        self_hit_prompt_leaks=self_hit_leaks,
        causal_order_violations=order_violations,
        confirm_colon_turn_count=confirm_colon_hits,
        confirm_colon_turn_ratio=cc_ratio,
        path_anchored_probe_count=path_anchored_probes,
        path_anchored_probe_ratio=pa_ratio,
        unanchored_silent_negative_probes=unanchored_neg_probes,
        non_neutral_min_tier_claims=non_neutral_tiers,
        passed=passed,
    )
