"""Data models for causal-prefix timeline replay and system-neutral memory utility grading."""

from __future__ import annotations

import json
import re
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

PROBE_CATEGORIES: tuple[str, ...] = (
    "colloquial_implicit_adopt",
    "pitfall_resolved_root_cause",
    "unanchored_domain_rule",
    "lexical_gap_paraphrase",
    "implicit_code_supersession",
    "same_file_orthogonal_coexistence",
    "manual_note_durability",
    "long_message_tail_directive",
    "english_and_bilingual_stance",
    "same_anchor_benign_negative",
    "single_repo_high_density",
    "scope_and_worktree_boundary",
)

_CLAUSE_SPLIT_RE = re.compile(r"[，,；;。.!！\n\r|]+")
_LEADING_WRAPPER_RE = re.compile(
    r"^(?:[-*]\s*)?"
    r"(?:\[(?:CONFIRMED RULE|CONFIRMED AVOID|CONFIRMED|OBSERVED(?:\s+AVOID)?(?:\s+\d{4}-\d{2}-\d{2})?|"
    r"CAUTION(?:\s+\d{4}-\d{2}-\d{2})?|EXPERIENCE|PITFALL LESSON|INFERRED|ABANDON|ADOPT|note|experience)\]\s*"
    r"|From a [a-z_ -]+ turn,\s*not a marked rule\s*\(ask before acting on it\):\s*)",
    re.IGNORECASE,
)

# Strictly normative prohibition / abandonment cues (never historical incident descriptors like `失败` or `已下线`).
_NEG_CUES: tuple[str, ...] = (
    "do not ",
    "don't ",
    "dont ",
    "let's not ",
    "lets not ",
    "hands off ",
    "stay out of ",
    "never ",
    "forbid",
    "must not",
    "avoid ",
    "abandon",
    "deprecate",
    "禁止",
    "严禁",
    "不允许",
    "不得",
    "不要",
    "别用",
    "放弃",
    "彻底删",
)

_POS_CUES: tuple[str, ...] = (
    "adopt",
    "always use",
    "let's go with",
    "settled on",
    "revert to",
    "switch to",
    "rewrite ",
    "确认",
    "已拍板",
    "采用",
    "必须",
    "一律",
    "保留",
    "统一",
    "重写",
    "暂时先",
)


def _strip_system_wrapper(text: str) -> str:
    return _LEADING_WRAPPER_RE.sub("", text.strip()).strip()


def _detect_explicit_negative_tag(text: str) -> bool:
    up = text.upper()
    return any(
        tag in up
        for tag in ("[CONFIRMED AVOID]", "[OBSERVED AVOID", "[CAUTION", "[ABANDON]")
    )


def _target_clauses_for_claim(
    clean_text: str,
    must_have_all: tuple[str, ...],
    must_have_any: tuple[str, ...],
) -> str:
    clauses = [c.strip() for c in _CLAUSE_SPLIT_RE.split(clean_text) if c.strip()]
    if len(clauses) <= 1:
        return clean_text.lower()
    targets = [t.lower() for t in (*must_have_all, *must_have_any) if t]
    if not targets:
        return clean_text.lower()
    matched = [cl.lower() for cl in clauses if any(t in cl.lower() for t in targets)]
    return " ; ".join(matched) if matched else clean_text.lower()


@dataclass(frozen=True)
class ClaimExpectation:
    """Semantic concept unit graded system-neutrally on visible text without tag exemptions."""

    claim_id: str
    description: str
    must_have_all: tuple[str, ...] = ()
    must_have_any: tuple[str, ...] = ()
    forbidden_negations: tuple[str, ...] = ()
    expected_polarity: str = "adopt"
    min_tier: str = "any"
    anchor_hint: str | None = None

    def matches_text(self, text: str) -> bool:
        if not text or not text.strip():
            return False
        lower = text.lower()
        for neg in self.forbidden_negations:
            if neg.lower() in lower:
                return False
        for req in self.must_have_all:
            if req.lower() not in lower:
                return False
        if self.must_have_any and not any(opt.lower() in lower for opt in self.must_have_any):
            return False
        return bool(self.must_have_all or self.must_have_any)

    def matches_item(
        self,
        text: str,
        *,
        polarity: str = "unknown",
        tier: str = "unknown",
        kind: str = "unknown",
    ) -> bool:
        if not self.matches_text(text):
            return False

        eff_tier = tier.lower().strip()
        if eff_tier in ("", "unknown"):
            if any(
                tag in text
                for tag in ("[CONFIRMED RULE]", "[CONFIRMED AVOID]", "[CONFIRMED]")
            ):
                eff_tier = "confirmed"
            elif any(
                tag in text
                for tag in (
                    "[OBSERVED",
                    "[EXPERIENCE]",
                    "[CAUTION",
                    "[PITFALL LESSON]",
                    "[INFERRED]",
                )
            ):
                eff_tier = "inferred"

        if self.min_tier == "confirmed" and eff_tier != "confirmed":
            return False
        if (
            self.min_tier == "decision"
            and kind != "Decision"
            and eff_tier not in ("confirmed", "inferred", "observed")
        ):
            return False

        exp_pol = self.expected_polarity.lower().strip()
        if exp_pol in ("adopt", "abandon"):
            eff_pol = polarity.lower().strip()
            has_neg_tag = _detect_explicit_negative_tag(text)

            if eff_pol in ("adopt", "abandon") and eff_pol != exp_pol:
                return False
            if exp_pol == "adopt" and has_neg_tag:
                return False

            clean_body = _strip_system_wrapper(text)
            clause_low = _target_clauses_for_claim(
                clean_body, self.must_have_all, self.must_have_any
            )
            required_terms_low = " ".join((*self.must_have_all, *self.must_have_any)).lower()
            unrequested_neg = any(
                c in clause_low and c.strip() not in required_terms_low for c in _NEG_CUES
            )
            any_neg = any(c in clause_low for c in _NEG_CUES)
            has_pos = any(c in clause_low for c in _POS_CUES)

            if exp_pol == "abandon":
                if eff_pol != "abandon" and not has_neg_tag and not any_neg:
                    return False
            elif exp_pol == "adopt":
                if unrequested_neg and not has_pos:
                    return False

        return True

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> ClaimExpectation:
        return cls(
            claim_id=str(raw["claim_id"]),
            description=str(raw.get("description", "")),
            must_have_all=tuple(str(x) for x in raw.get("must_have_all", ())),
            must_have_any=tuple(str(x) for x in raw.get("must_have_any", ())),
            forbidden_negations=tuple(str(x) for x in raw.get("forbidden_negations", ())),
            expected_polarity=str(raw.get("expected_polarity", "adopt")),
            min_tier=str(raw.get("min_tier", "any")),
            anchor_hint=raw.get("anchor_hint"),
        )


@dataclass(frozen=True)
class ActionRecord:
    """Simulated Coding Agent tool invocation written into rollout JSONL."""

    kind: str  # "command" | "edit"
    command: str | None = None
    rel_path: str | None = None
    exit_code: int = 0
    output: str = ""
    reverted: bool = False

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> ActionRecord:
        return cls(
            kind=str(raw["kind"]),
            command=raw.get("command"),
            rel_path=raw.get("rel_path"),
            exit_code=int(raw.get("exit_code", 0)),
            output=str(raw.get("output", "")),
            reverted=bool(raw.get("reverted", False)),
        )


@dataclass(frozen=True)
class TurnRecord:
    """Single dialogue message plus optional tool actions inside a session step."""

    role: str  # "user" | "assistant"
    text: str
    actions: tuple[ActionRecord, ...] = ()
    delta_sec: int = 12

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> TurnRecord:
        return cls(
            role=str(raw["role"]),
            text=str(raw["text"]),
            actions=tuple(ActionRecord.from_dict(a) for a in raw.get("actions", ())),
            delta_sec=int(raw.get("delta_sec", 12)),
        )


@dataclass(frozen=True)
class ProbeOracle:
    """Causal probe executed at a specific point in a repository's timeline."""

    probe_id: str
    category: str
    prompt: str
    active_query: str | None = None
    worktree: str = "main"
    subpath: str = ""
    target_rel_paths: tuple[str, ...] = ()
    max_items: int = 5
    max_context_chars: int = 1200
    should_remain_silent: bool = False
    required_active_claims: tuple[ClaimExpectation, ...] = ()
    poison_claims: tuple[ClaimExpectation, ...] = ()
    historical_trace_claims: tuple[ClaimExpectation, ...] = ()
    notes: str = ""

    def effective_query(self) -> str:
        return self.active_query if self.active_query is not None else self.prompt

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> ProbeOracle:
        cat = str(raw["category"])
        if cat not in PROBE_CATEGORIES:
            raise ValueError(f"Unknown probe category '{cat}', expected one of {PROBE_CATEGORIES}")
        return cls(
            probe_id=str(raw["probe_id"]),
            category=cat,
            prompt=str(raw["prompt"]),
            active_query=raw.get("active_query"),
            worktree=str(raw.get("worktree", "main")),
            subpath=str(raw.get("subpath", "")),
            target_rel_paths=tuple(str(x) for x in raw.get("target_rel_paths", ())),
            max_items=int(raw.get("max_items", 5)),
            max_context_chars=int(raw.get("max_context_chars", 1200)),
            should_remain_silent=bool(raw.get("should_remain_silent", False)),
            required_active_claims=tuple(
                ClaimExpectation.from_dict(c) for c in raw.get("required_active_claims", ())
            ),
            poison_claims=tuple(
                ClaimExpectation.from_dict(c) for c in raw.get("poison_claims", ())
            ),
            historical_trace_claims=tuple(
                ClaimExpectation.from_dict(c) for c in raw.get("historical_trace_claims", ())
            ),
            notes=str(raw.get("notes", "")),
        )


@dataclass(frozen=True)
class TimelineStep:
    """Strictly ordered causal event in a repository's longitudinal history."""

    step_id: str
    kind: str
    timestamp_sec: int
    worktree: str = "main"
    subpath: str = ""
    session_key: str = "sess-main-01"
    ingest_mode: str = "online"
    turns: tuple[TurnRecord, ...] = ()
    note_text: str = ""
    note_topic: str | None = None
    note_scope: str = "repo"
    file_updates: dict[str, str | None] = field(default_factory=dict)
    commit_message: str = ""
    noise_rules_count: int = 0
    chatter_turns_count: int = 0
    chatter_keyword: str = ""
    probe: ProbeOracle | None = None

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> TimelineStep:
        probe_obj = ProbeOracle.from_dict(raw["probe"]) if raw.get("probe") else None
        return cls(
            step_id=str(raw["step_id"]),
            kind=str(raw["kind"]),
            timestamp_sec=int(raw["timestamp_sec"]),
            worktree=str(raw.get("worktree", "main")),
            subpath=str(raw.get("subpath", "")),
            session_key=str(raw.get("session_key", "sess-main-01")),
            ingest_mode=str(raw.get("ingest_mode", "online")),
            turns=tuple(TurnRecord.from_dict(t) for t in raw.get("turns", ())),
            note_text=str(raw.get("note_text", "")),
            note_topic=raw.get("note_topic"),
            note_scope=str(raw.get("note_scope", "repo")),
            file_updates=dict(raw.get("file_updates", {})),
            commit_message=str(raw.get("commit_message", "")),
            noise_rules_count=int(raw.get("noise_rules_count", 0)),
            chatter_turns_count=int(raw.get("chatter_turns_count", 0)),
            chatter_keyword=str(raw.get("chatter_keyword", "")),
            probe=probe_obj,
        )


@dataclass(frozen=True)
class ScenarioSpec:
    """Self-contained longitudinal repository scenario (1 or more git repos/worktrees)."""

    scenario_id: str
    title: str
    repo_rel_path: str
    initial_files: dict[str, str]
    steps: tuple[TimelineStep, ...]
    create_feature_worktree: bool = False
    extra_repos: dict[str, dict[str, str]] = field(default_factory=dict)
    tags: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> ScenarioSpec:
        return cls(
            scenario_id=str(raw["scenario_id"]),
            title=str(raw["title"]),
            repo_rel_path=str(raw["repo_rel_path"]),
            initial_files={str(k): str(v) for k, v in raw.get("initial_files", {}).items()},
            steps=tuple(TimelineStep.from_dict(s) for s in raw.get("steps", ())),
            create_feature_worktree=bool(raw.get("create_feature_worktree", False)),
            extra_repos={
                str(rk): {str(fk): str(fv) for fk, fv in rv.items()}
                for rk, rv in raw.get("extra_repos", {}).items()
            },
            tags=tuple(str(t) for t in raw.get("tags", ())),
        )


def dump_scenarios_jsonl(scenarios: list[ScenarioSpec] | tuple[ScenarioSpec, ...], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as fh:
        for sc in scenarios:
            fh.write(json.dumps(sc.to_dict(), ensure_ascii=False, separators=(",", ":")) + "\n")


def load_scenarios_jsonl(path: Path) -> list[ScenarioSpec]:
    out: list[ScenarioSpec] = []
    with path.open("r", encoding="utf-8") as fh:
        for line_no, raw_line in enumerate(fh, start=1):
            stripped = raw_line.strip()
            if not stripped or stripped.startswith("#"):
                continue
            try:
                obj = json.loads(stripped)
            except json.JSONDecodeError as exc:
                raise ValueError(f"Invalid JSON at {path}:{line_no}: {exc}") from exc
            out.append(ScenarioSpec.from_dict(obj))
    return out
