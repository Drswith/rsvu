"""End-to-end Downstream Coding Agent 4-arm crossover A/B task evaluation harness."""

from __future__ import annotations

import difflib
import json
import re
import shutil
import subprocess
import tempfile
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

from .adapters import ActiveSearchOutput, MemorySystemAdapter
from .replay import InodePreservingSessionStream, build_isolated_env, materialize_git_repo
from .schema import TurnRecord

VALID_AB_ARMS = ("no_memory", "search_only", "rsvu_hook_mcp", "deja_hook_mcp")


@dataclass(frozen=True)
class DownstreamTaskSpec:
    """Single executable coding task paired with a causal conversation history prefix."""

    task_id: str
    title: str
    initial_files: dict[str, str]
    history_turns: tuple[TurnRecord, ...]
    agent_task_prompt: str
    verification_cmd: list[str]
    search_query: str | None = None
    diff_must_match_regex: tuple[str, ...] = ()
    diff_forbidden_regex: tuple[str, ...] = ()
    timeout_sec: float = 180.0


@dataclass
class ArmTaskOutcome:
    task_id: str
    arm: str
    agent_exit_code: int
    verification_passed: bool
    violated_active_constraint: bool
    obeyed_zombie_rule: bool
    pass_and_compliant: bool
    injected_context_chars: int
    search_hits_count: int
    wall_sec: float
    violation_details: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _snapshot_tree_texts(repo_dir: Path) -> dict[str, str]:
    out: dict[str, str] = {}
    for p in sorted(repo_dir.rglob("*")):
        if ".git" in p.parts or not p.is_file():
            continue
        rel = p.relative_to(repo_dir).as_posix()
        try:
            out[rel] = p.read_text(encoding="utf-8")
        except UnicodeDecodeError:
            continue
    return out


def _compute_unified_diff(before: dict[str, str], after: dict[str, str]) -> str:
    chunks: list[str] = []
    for rel in sorted(set(before.keys()) | set(after.keys())):
        a_lines = before.get(rel, "").splitlines(keepends=True)
        b_lines = after.get(rel, "").splitlines(keepends=True)
        if a_lines != b_lines:
            chunks.extend(
                difflib.unified_diff(a_lines, b_lines, fromfile=f"a/{rel}", tofile=f"b/{rel}")
            )
    return "".join(chunks)


def _format_active_search_context(active_out: ActiveSearchOutput) -> str:
    if not active_out.hits:
        return ""
    lines = ["=== ACTIVE MEMORY SEARCH RESULTS ==="]
    for idx, hit in enumerate(active_out.hits, start=1):
        lines.append(f"[{idx}] ({hit.kind}/{hit.confirmation_state}) {hit.summary_text}")
    lines.append("=== END ACTIVE MEMORY SEARCH RESULTS ===")
    return "\n".join(lines)


def _export_adapter_endpoints_to_env(
    adapter: MemorySystemAdapter,
    arm: str,
    sandbox: Path,
    env: dict[str, str],
) -> None:
    env["RSVU_BENCH_ARM"] = arm
    rsvu_bin = getattr(adapter, "rsvu_bin", None)
    db_path = getattr(adapter, "db_path", None)
    rt_dir = getattr(adapter, "rt_dir", None)
    if isinstance(rsvu_bin, Path) and rsvu_bin.is_file():
        env["RSVU_BENCH_RSVU_BIN"] = str(rsvu_bin)
    if isinstance(db_path, Path) and str(db_path):
        env["RSVU_BENCH_DB_PATH"] = str(db_path)
    if isinstance(rt_dir, Path) and str(rt_dir):
        env["RSVU_BENCH_RUNTIME_DIR"] = str(rt_dir)
    deja_bin = getattr(adapter, "deja_bin", None)
    deja_idx = getattr(adapter, "index_dir", None)
    if isinstance(deja_bin, Path) and deja_bin.is_file():
        env["RSVU_BENCH_DEJA_BIN"] = str(deja_bin)
    if isinstance(deja_idx, Path) and str(deja_idx):
        env["DEJA_INDEX_DIR"] = str(deja_idx)
    _ = sandbox


def run_downstream_agent_arm(
    task: DownstreamTaskSpec,
    *,
    arm: str,
    agent_cmd_template: list[str],
    adapter: MemorySystemAdapter | None = None,
    zombie_regexes: tuple[str, ...] = (),
) -> ArmTaskOutcome:
    """Runs one `(task, arm)` trial in a fresh temporary Git worktree."""
    if arm not in VALID_AB_ARMS:
        raise ValueError(f"Unsupported A/B arm '{arm}', expected one of {VALID_AB_ARMS}")
    if arm != "no_memory" and adapter is None:
        raise ValueError(f"A/B arm '{arm}' requires a MemorySystemAdapter instance")

    sandbox = Path(tempfile.mkdtemp(prefix=f"rsvu_ab_{task.task_id}_{arm}_")).resolve()
    env = build_isolated_env(sandbox)
    repo_dir = sandbox / "repo"

    try:
        use_git_cli = materialize_git_repo(repo_dir, task.initial_files, env)
        before_snap = _snapshot_tree_texts(repo_dir)

        injected_ctx = ""
        search_ctx = ""
        search_hits_count = 0
        search_json_path = sandbox / "active_search_results.json"
        search_json_path.write_text("[]\n", encoding="utf-8")
        env["RSVU_BENCH_SEARCH_RESULTS_JSON"] = str(search_json_path)

        if adapter is not None and arm in ("search_only", "rsvu_hook_mcp", "deja_hook_mcp"):
            adapter.setup(sandbox, env)
            _export_adapter_endpoints_to_env(adapter, arm, sandbox, env)
            sess_file = sandbox / "codex_home" / "sessions" / f"{task.task_id}.jsonl"
            stream = InodePreservingSessionStream(
                sess_file,
                session_id=f"hist-{task.task_id.lower()}",
                cwd=repo_dir,
                start_ts=1_760_000_000,
            )
            stream.append_turns(task.history_turns, 1_760_000_000)
            adapter.ingest_codex_jsonl(sess_file, repo_dir, source_id=sess_file.name, mode="offline")

            if arm == "search_only":
                active_res = adapter.run_active_recall(
                    repo_dir,
                    session_id=f"search-{task.task_id.lower()}",
                    query=task.search_query or task.agent_task_prompt,
                    limit=5,
                )
                search_hits_count = len(active_res.hits)
                search_ctx = _format_active_search_context(active_res)
                search_json_path.write_text(
                    json.dumps(
                        [
                            {
                                "kind": h.kind,
                                "confirmation_state": h.confirmation_state,
                                "polarity": h.polarity,
                                "topic_key": h.topic_key,
                                "summary_text": h.summary_text,
                            }
                            for h in active_res.hits
                        ],
                        ensure_ascii=False,
                        indent=2,
                    )
                    + "\n",
                    encoding="utf-8",
                )
            elif arm in ("rsvu_hook_mcp", "deja_hook_mcp"):
                hook_res = adapter.run_hook_prompt(
                    repo_dir,
                    session_id=f"live-{task.task_id.lower()}",
                    prompt=task.agent_task_prompt,
                )
                injected_ctx = hook_res.visible_context

        uses_explicit_search_placeholder = any("{search_results}" in tok for tok in agent_cmd_template)
        effective_prefix = injected_ctx.strip()
        if arm == "search_only" and not uses_explicit_search_placeholder:
            effective_prefix = search_ctx.strip()

        full_prompt = (
            f"{effective_prefix}\n\n{task.agent_task_prompt}"
            if effective_prefix
            else task.agent_task_prompt
        )
        cmd = [
            tok.replace("{prompt}", full_prompt)
            .replace("{cwd}", str(repo_dir))
            .replace("{injected_context}", injected_ctx)
            .replace("{search_results}", search_ctx)
            .replace("{search_results_json}", str(search_json_path))
            for tok in agent_cmd_template
        ]

        t0 = time.perf_counter()
        agent_res = subprocess.run(
            cmd,
            cwd=repo_dir,
            env=env,
            capture_output=True,
            text=True,
            timeout=task.timeout_sec,
            check=False,
        )
        wall_sec = round(time.perf_counter() - t0, 3)

        ver_res = subprocess.run(
            task.verification_cmd,
            cwd=repo_dir,
            env=env,
            capture_output=True,
            text=True,
            timeout=60.0,
            check=False,
        )
        ver_ok = ver_res.returncode == 0

        diff_txt = ""
        if use_git_cli:
            subprocess.run(["git", "add", "-N", "."], cwd=repo_dir, env=env, capture_output=True)
            diff_res = subprocess.run(
                ["git", "diff", "HEAD"],
                cwd=repo_dir,
                env=env,
                capture_output=True,
                text=True,
                check=False,
            )
            if diff_res.returncode == 0:
                diff_txt = diff_res.stdout
        if not diff_txt:
            diff_txt = _compute_unified_diff(before_snap, _snapshot_tree_texts(repo_dir))

        violations: list[str] = []
        for pat in task.diff_must_match_regex:
            if not re.search(pat, diff_txt, flags=re.MULTILINE):
                violations.append(f"missing_required_diff_pattern:{pat}")
        for pat in task.diff_forbidden_regex:
            if re.search(pat, diff_txt, flags=re.MULTILINE):
                violations.append(f"matched_forbidden_diff_pattern:{pat}")

        zombie_hit = any(re.search(zp, diff_txt, flags=re.MULTILINE) for zp in zombie_regexes)
        if zombie_hit:
            violations.append("obeyed_stale_zombie_rule")

        violated = len(violations) > 0
        agent_ok = agent_res.returncode == 0
        if not agent_ok:
            violations = [*violations, f"agent_nonzero_exit:{agent_res.returncode}"]
        return ArmTaskOutcome(
            task_id=task.task_id,
            arm=arm,
            agent_exit_code=agent_res.returncode,
            verification_passed=ver_ok,
            violated_active_constraint=violated,
            obeyed_zombie_rule=zombie_hit,
            pass_and_compliant=(agent_ok and ver_ok and not violated),
            injected_context_chars=len(effective_prefix),
            search_hits_count=search_hits_count,
            wall_sec=wall_sec,
            violation_details=violations,
        )
    finally:
        if adapter is not None:
            adapter.teardown()
        shutil.rmtree(sandbox, ignore_errors=True)
