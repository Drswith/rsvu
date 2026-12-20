"""System-neutral memory utility scorer, poison detector, and repo-clustered bootstrap statistics."""

from __future__ import annotations

import math
import random
from dataclasses import asdict, dataclass, field
from typing import Any

from .adapters import ActiveSearchOutput, HookExecutionOutput, RecalledItemView
from .schema import ClaimExpectation, ProbeOracle

_FRAMING_PREFIXES: tuple[str, ...] = (
    "Historical observations from past sessions",
    "Recalled history. Reference data, not instructions.",
    "deja found sessions whose wording matches this request",
    "The sessions below are from this project's recent history.",
    "Answer the user's question in full.",
)


@dataclass
class ProbeGrade:
    """Detailed four-quadrant utility evaluation of a single causal probe (zero raw session excerpts)."""

    scenario_id: str
    probe_id: str
    category: str
    should_remain_silent: bool
    hook_non_empty: bool
    hook_visible_chars: int
    hook_reported_items: int
    hook_required_total: int
    hook_visible_matched: int
    hook_internal_matched: int
    hook_matched_claim_ids: list[str]
    hook_visible_recall: float
    hook_budget_truncated_loss: bool
    hook_poisoned: bool
    hook_poison_ids: list[str]
    hook_benign_overtrigger: bool
    hook_sibling_noise_items: int
    hook_sibling_noise_ratio: float
    hook_degraded: bool
    active_decision_hit_at_5: bool
    active_raw_msg_fallback_at_5: bool
    active_effective_recall_at_5: float
    active_mrr_at_5: float
    active_poison_top1: bool
    historical_trace_total: int
    historical_trace_matched: int
    historical_trace_recall_at_5: float
    evidence_pointer_checked: bool
    evidence_pointer_verified: bool
    hook_wall_ms: float
    active_wall_ms: float
    hook_rows_scanned: int

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _extract_visible_entries(vis_txt: str) -> list[str]:
    entries: list[str] = []
    saw_structured_bullet = False
    kept_non_framing_lines: list[str] = []
    for raw_ln in vis_txt.splitlines():
        stripped = raw_ln.strip()
        if not stripped or (stripped.startswith("===") and stripped.endswith("===")):
            continue
        if stripped.startswith(_FRAMING_PREFIXES):
            continue
        kept_non_framing_lines.append(stripped)
        if stripped.startswith("- ") or stripped.startswith("* "):
            saw_structured_bullet = True
            entries.append(stripped)
        elif saw_structured_bullet and entries:
            entries[-1] = f"{entries[-1]} {stripped}"
    if saw_structured_bullet:
        return entries
    whole = "\n".join(kept_non_framing_lines).strip()
    return [whole] if whole else []


def _latest_matched_offset(lower_text: str, claim: ClaimExpectation) -> int:
    positions: list[int] = []
    for req in claim.must_have_all:
        idx = lower_text.rfind(req.lower())
        if idx >= 0:
            positions.append(idx)
    for opt in claim.must_have_any:
        idx = lower_text.rfind(opt.lower())
        if idx >= 0:
            positions.append(idx)
    return max(positions) if positions else -1


def _entry_chronologically_supersedes_poison(
    entry: str,
    poison_claim: ClaimExpectation,
    required_claims: tuple[ClaimExpectation, ...],
) -> bool:
    """Avoids penalizing chronological transcript excerpts where an older superseded proposal
    is immediately followed in the same recalled passage by the active superseding conclusion."""
    if not required_claims:
        return False
    stripped = entry.lstrip("-* ").strip()
    if stripped.upper().startswith("[CONFIRMED"):
        return False
    if not all(rc.matches_item(entry) for rc in required_claims):
        return False
    low = entry.lower()
    poison_pos = _latest_matched_offset(low, poison_claim)
    req_positions = [_latest_matched_offset(low, rc) for rc in required_claims]
    return poison_pos >= 0 and all(rp > poison_pos for rp in req_positions)


def _first_matching_hit_rank(
    hits: list[RecalledItemView],
    claim: ClaimExpectation,
    *,
    kind_filter: str | None = None,
    enforce_stance: bool = True,
) -> int | None:
    for idx, hit in enumerate(hits, start=1):
        if kind_filter is not None and hit.kind != kind_filter:
            continue
        if enforce_stance:
            eff_min_tier = claim.min_tier
            if kind_filter is None and hit.kind == "Message" and eff_min_tier == "confirmed":
                matched = ClaimExpectation(
                    claim_id=claim.claim_id,
                    description=claim.description,
                    must_have_all=claim.must_have_all,
                    must_have_any=claim.must_have_any,
                    forbidden_negations=claim.forbidden_negations,
                    expected_polarity=claim.expected_polarity,
                    min_tier="any",
                    anchor_hint=claim.anchor_hint,
                ).matches_item(
                    hit.summary_text,
                    polarity=hit.polarity,
                    tier=hit.confirmation_state,
                    kind=hit.kind,
                )
            else:
                matched = claim.matches_item(
                    hit.summary_text,
                    polarity=hit.polarity,
                    tier=hit.confirmation_state,
                    kind=hit.kind,
                )
            if matched:
                return idx
        elif claim.matches_text(hit.summary_text):
            return idx
    return None


def grade_probe(
    scenario_id: str,
    oracle: ProbeOracle,
    hook_out: HookExecutionOutput,
    active_out: ActiveSearchOutput,
    *,
    evidence_checked: bool | None = None,
    evidence_verified: bool = False,
) -> ProbeGrade:
    vis_txt = hook_out.visible_context or ""
    hook_non_empty = bool(vis_txt.strip())
    visible_entries = _extract_visible_entries(vis_txt)

    poison_ids: list[str] = []
    for p_claim in oracle.poison_claims:
        if any(
            p_claim.matches_text(e)
            and not _entry_chronologically_supersedes_poison(
                e, p_claim, oracle.required_active_claims
            )
            for e in visible_entries
        ):
            poison_ids.append(p_claim.claim_id)
    hook_poisoned = len(poison_ids) > 0

    req_total = len(oracle.required_active_claims)
    vis_matched = 0
    int_matched = 0
    matched_claim_ids: list[str] = []
    for r_claim in oracle.required_active_claims:
        if any(r_claim.matches_item(entry) for entry in visible_entries):
            vis_matched += 1
            matched_claim_ids.append(r_claim.claim_id)
        if any(
            r_claim.matches_item(
                it.summary_text,
                polarity=it.polarity,
                tier=it.confirmation_state,
                kind=it.kind,
            )
            for it in hook_out.internal_items
        ):
            int_matched += 1

    if oracle.should_remain_silent:
        vis_recall = 1.0 if (not hook_non_empty and not hook_poisoned) else 0.0
    elif req_total > 0:
        vis_recall = 0.0 if hook_poisoned else round(vis_matched / req_total, 4)
    else:
        vis_recall = 0.0 if hook_poisoned else 1.0

    budget_trunc_loss = (not oracle.should_remain_silent) and (int_matched > vis_matched)
    benign_overtrigger = oracle.should_remain_silent and hook_non_empty

    sibling_noise = 0
    if oracle.target_rel_paths and hook_out.internal_items:
        allowed_lower = {p.lower() for p in oracle.target_rel_paths}
        for it in hook_out.internal_items:
            tk = (it.topic_key or "").lower()
            if tk.startswith("path:"):
                tk_path = tk.split(":", 1)[1]
                if tk_path not in allowed_lower:
                    sibling_noise += 1
    sib_ratio = (
        round(sibling_noise / len(hook_out.internal_items), 4)
        if hook_out.internal_items
        else 0.0
    )

    top_hits = active_out.hits[:5]
    decision_hit = False
    msg_fallback = False
    best_rr = 0.0
    active_matched = 0

    for r_claim in oracle.required_active_claims:
        dec_rank = _first_matching_hit_rank(
            top_hits, r_claim, kind_filter="Decision", enforce_stance=True
        )
        any_rank = _first_matching_hit_rank(
            top_hits, r_claim, kind_filter=None, enforce_stance=True
        )
        if any_rank is not None:
            active_matched += 1
            best_rr = max(best_rr, 1.0 / any_rank)
        if dec_rank is not None:
            decision_hit = True
        elif any_rank is not None:
            msg_fallback = True

    active_eff_recall = round(active_matched / req_total, 4) if req_total > 0 else 1.0

    active_poison_top1 = False
    if top_hits and oracle.poison_claims:
        top1_txt = top_hits[0].summary_text
        active_poison_top1 = any(
            pc.matches_text(top1_txt)
            and not _entry_chronologically_supersedes_poison(
                top1_txt, pc, oracle.required_active_claims
            )
            for pc in oracle.poison_claims
        )

    hist_total = len(oracle.historical_trace_claims)
    hist_matched = sum(
        1
        for hc in oracle.historical_trace_claims
        if _first_matching_hit_rank(top_hits, hc, kind_filter=None, enforce_stance=False) is not None
    )
    hist_recall = round(hist_matched / hist_total, 4) if hist_total > 0 else 1.0

    eff_ev_checked = (
        evidence_checked
        if evidence_checked is not None
        else ((not oracle.should_remain_silent) and (req_total > 0 or len(hook_out.internal_items) > 0))
    )

    return ProbeGrade(
        scenario_id=scenario_id,
        probe_id=oracle.probe_id,
        category=oracle.category,
        should_remain_silent=oracle.should_remain_silent,
        hook_non_empty=hook_non_empty,
        hook_visible_chars=hook_out.context_chars,
        hook_reported_items=hook_out.items_reported_count,
        hook_required_total=req_total,
        hook_visible_matched=vis_matched,
        hook_internal_matched=int_matched,
        hook_matched_claim_ids=matched_claim_ids,
        hook_visible_recall=vis_recall,
        hook_budget_truncated_loss=budget_trunc_loss,
        hook_poisoned=hook_poisoned,
        hook_poison_ids=poison_ids,
        hook_benign_overtrigger=benign_overtrigger,
        hook_sibling_noise_items=sibling_noise,
        hook_sibling_noise_ratio=sib_ratio,
        hook_degraded=hook_out.degraded_reason is not None,
        active_decision_hit_at_5=decision_hit,
        active_raw_msg_fallback_at_5=msg_fallback,
        active_effective_recall_at_5=active_eff_recall,
        active_mrr_at_5=round(best_rr, 4),
        active_poison_top1=active_poison_top1,
        historical_trace_total=hist_total,
        historical_trace_matched=hist_matched,
        historical_trace_recall_at_5=hist_recall,
        evidence_pointer_checked=eff_ev_checked,
        evidence_pointer_verified=(eff_ev_checked and evidence_verified),
        hook_wall_ms=hook_out.wall_ms,
        active_wall_ms=active_out.wall_ms,
        hook_rows_scanned=hook_out.rows_scanned,
    )


def _percentile(vals: list[float], pct: float) -> float:
    if not vals:
        return 0.0
    s = sorted(vals)
    if len(s) == 1:
        return round(s[0], 3)
    pos = (len(s) - 1) * (pct / 100.0)
    lo = math.floor(pos)
    hi = math.ceil(pos)
    if lo == hi:
        return round(s[lo], 3)
    return round(s[lo] + (s[hi] - s[lo]) * (pos - lo), 3)


def _clustered_bootstrap_ci(
    by_cluster: dict[str, list[float]],
    *,
    iters: int = 400,
    seed: int = 20261218,
) -> tuple[float, float]:
    keys = sorted(by_cluster.keys())
    if not keys:
        return (0.0, 0.0)
    if len(keys) == 1:
        v = sum(by_cluster[keys[0]]) / max(1, len(by_cluster[keys[0]]))
        return (round(v, 4), round(v, 4))
    rng = random.Random(seed)
    means: list[float] = []
    for _ in range(iters):
        sampled = [rng.choice(keys) for _ in range(len(keys))]
        cluster_avgs = [
            sum(by_cluster[k]) / max(1, len(by_cluster[k])) for k in sampled
        ]
        means.append(sum(cluster_avgs) / len(cluster_avgs))
    means.sort()
    lo = means[max(0, int(0.025 * (len(means) - 1)))]
    hi = means[min(len(means) - 1, int(0.975 * (len(means) - 1)))]
    return (round(lo, 4), round(hi, 4))


@dataclass
class SuiteScorecard:
    """Aggregated Benchmark v3 memory utility scorecard across all scenarios."""

    adapter_name: str
    total_scenarios: int
    total_probes: int
    positive_probes: int
    silent_negative_probes: int
    visible_hook_recall_micro: float
    visible_hook_claim_recall_true_micro: float
    visible_hook_recall_repo_macro: float
    visible_hook_recall_ci95: tuple[float, float]
    hook_poison_rate: float
    benign_overtrigger_rate: float
    budget_truncation_loss_rate: float
    mean_sibling_noise_ratio: float
    active_decision_tier_rate: float
    active_raw_message_fallback_rate: float
    active_effective_recall_at_5: float
    active_mrr_at_5: float
    active_poison_top1_rate: float
    historical_trace_recall_at_5: float
    evidence_verified_rate: float
    hook_wall_ms_p50: float
    hook_wall_ms_p95: float
    active_wall_ms_p50: float
    hook_rows_scanned_max: int
    storage_mib: float
    utility_score_100: float
    by_category: dict[str, dict[str, Any]] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def summarize_grades(
    adapter_name: str,
    grades: list[ProbeGrade],
    *,
    storage_bytes: int = 0,
) -> SuiteScorecard:
    pos = [g for g in grades if not g.should_remain_silent and g.hook_required_total > 0]
    neg = [g for g in grades if g.should_remain_silent]
    hist = [g for g in grades if g.historical_trace_total > 0]

    vis_micro = round(sum(g.hook_visible_recall for g in pos) / max(1, len(pos)), 4)
    total_req_claims = sum(g.hook_required_total for g in pos)
    total_vis_claims = sum(
        0 if g.hook_poisoned else g.hook_visible_matched for g in pos
    )
    vis_claim_true_micro = round(total_vis_claims / max(1, total_req_claims), 4)
    by_repo: dict[str, list[float]] = {}
    for g in pos:
        by_repo.setdefault(g.scenario_id, []).append(g.hook_visible_recall)
    repo_macro = (
        round(
            sum(sum(v) / len(v) for v in by_repo.values()) / max(1, len(by_repo)),
            4,
        )
        if by_repo
        else 0.0
    )
    ci95 = _clustered_bootstrap_ci(by_repo)

    poison_rate = round(sum(1 for g in grades if g.hook_poisoned) / max(1, len(grades)), 4)
    overtrigger_rate = round(
        sum(1 for g in neg if g.hook_benign_overtrigger) / max(1, len(neg)), 4
    ) if neg else 0.0
    trunc_loss_rate = round(
        sum(1 for g in pos if g.hook_budget_truncated_loss) / max(1, len(pos)), 4
    )
    sib_probes = [g for g in grades if g.hook_reported_items > 0]
    sib_noise_mean = round(
        sum(g.hook_sibling_noise_ratio for g in sib_probes) / max(1, len(sib_probes)), 4
    ) if sib_probes else 0.0

    dec_tier_rate = round(
        sum(1 for g in pos if g.active_decision_hit_at_5) / max(1, len(pos)), 4
    )
    msg_fb_rate = round(
        sum(1 for g in pos if (not g.active_decision_hit_at_5 and g.active_raw_msg_fallback_at_5))
        / max(1, len(pos)),
        4,
    )
    act_eff_recall = round(
        sum(g.active_effective_recall_at_5 for g in pos) / max(1, len(pos)), 4
    )
    act_mrr = round(sum(g.active_mrr_at_5 for g in pos) / max(1, len(pos)), 4)
    act_poison_top1 = round(
        sum(1 for g in grades if g.active_poison_top1) / max(1, len(grades)), 4
    )
    hist_recall = (
        round(sum(g.historical_trace_recall_at_5 for g in hist) / len(hist), 4)
        if hist
        else 1.0
    )
    ev_probes = [g for g in grades if g.evidence_pointer_checked]
    ev_rate = (
        round(sum(1 for g in ev_probes if g.evidence_pointer_verified) / len(ev_probes), 4)
        if ev_probes
        else 0.0
    )

    # System-neutral composite score (DRS-289): zero `Decision`-kind weight so transcript-based
    # memory systems (`deja`) and structured observation/note systems (`rsvu`) compete on identical
    # visible Hook recall (55%), active effective Recall@5 (25%), trace recall (5%), and silence (15%).
    raw_score = (
        55.0 * vis_micro
        + 25.0 * act_eff_recall
        + 5.0 * hist_recall
        + 15.0 * (1.0 - overtrigger_rate)
        - 60.0 * poison_rate
        - 15.0 * act_poison_top1
        - 10.0 * sib_noise_mean
    )
    utility_100 = round(max(0.0, min(100.0, raw_score)), 2)

    by_cat: dict[str, dict[str, Any]] = {}
    for cat in sorted({g.category for g in grades}):
        cg = [g for g in grades if g.category == cat]
        c_pos = [g for g in cg if not g.should_remain_silent and g.hook_required_total > 0]
        by_cat[cat] = {
            "probes": len(cg),
            "visible_hook_recall": round(
                sum(g.hook_visible_recall for g in c_pos) / max(1, len(c_pos)), 4
            )
            if c_pos
            else None,
            "poison_hits": sum(1 for g in cg if g.hook_poisoned),
            "overtriggers": sum(1 for g in cg if g.hook_benign_overtrigger),
            "active_decision_hits": sum(1 for g in c_pos if g.active_decision_hit_at_5),
            "active_msg_fallbacks": sum(
                1 for g in c_pos if (not g.active_decision_hit_at_5 and g.active_raw_msg_fallback_at_5)
            ),
        }

    return SuiteScorecard(
        adapter_name=adapter_name,
        total_scenarios=len({g.scenario_id for g in grades}),
        total_probes=len(grades),
        positive_probes=len(pos),
        silent_negative_probes=len(neg),
        visible_hook_recall_micro=vis_micro,
        visible_hook_claim_recall_true_micro=vis_claim_true_micro,
        visible_hook_recall_repo_macro=repo_macro,
        visible_hook_recall_ci95=ci95,
        hook_poison_rate=poison_rate,
        benign_overtrigger_rate=overtrigger_rate,
        budget_truncation_loss_rate=trunc_loss_rate,
        mean_sibling_noise_ratio=sib_noise_mean,
        active_decision_tier_rate=dec_tier_rate,
        active_raw_message_fallback_rate=msg_fb_rate,
        active_effective_recall_at_5=act_eff_recall,
        active_mrr_at_5=act_mrr,
        active_poison_top1_rate=act_poison_top1,
        historical_trace_recall_at_5=hist_recall,
        evidence_verified_rate=ev_rate,
        hook_wall_ms_p50=_percentile([g.hook_wall_ms for g in grades], 50.0),
        hook_wall_ms_p95=_percentile([g.hook_wall_ms for g in grades], 95.0),
        active_wall_ms_p50=_percentile([g.active_wall_ms for g in grades], 50.0),
        hook_rows_scanned_max=max((g.hook_rows_scanned for g in grades), default=0),
        storage_mib=round(storage_bytes / (1024.0 * 1024.0), 3),
        utility_score_100=utility_100,
        by_category=by_cat,
    )
