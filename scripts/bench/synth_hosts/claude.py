"""Statistically calibrated Claude Code JSONL corpus generator (`DRS-223`)."""

from __future__ import annotations

import json
import random
import shutil
from collections import Counter
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from synth.profile import load_calibration_profile, pick_weighted, quant
from synth.repos import RepoInfo, build_repo_pool
from synth.text import PARTS, WORDS, build_user_or_assistant_message, make_symbol, make_trace


DEFAULT_CLAUDE_PROFILE = Path(__file__).resolve().parent / "claude_calibration_profile.json"
BASE_TS = datetime(2026, 6, 1, 9, 0, 0, tzinfo=timezone.utc)


@dataclass(frozen=True)
class ClaudeSessionMeta:
    session_id: str
    repo_idx: int
    repo_name: str
    repo_path: Path
    file_path: Path
    bytes_written: int
    turns: int


@dataclass(frozen=True)
class ClaudeCorpusInfo:
    root_dir: Path
    projects_dir: Path
    workspaces_dir: Path
    repos: tuple[RepoInfo, ...]
    sessions: tuple[ClaudeSessionMeta, ...]
    active_session: ClaudeSessionMeta
    total_bytes: int


def _compact(obj: dict[str, Any]) -> str:
    return json.dumps(obj, separators=(",", ":"), ensure_ascii=False)


def _encode_claude_project(repo_path: Path) -> str:
    return str(repo_path).replace("/", "-").replace("_", "-")


def _make_turn_pair(
    rng: random.Random,
    sess_id: str,
    repo: RepoInfo,
    focus_files: tuple[str, ...],
    topic: tuple[str, str, str],
    prof: dict[str, Any],
    turn_idx: int,
    t_sec: int,
    pending_call_id: str | None = None,
) -> tuple[list[str], int, str]:
    cb = prof["content_blocks"]
    rec_by = prof["record_composition"]["by_type"]
    sig_share = float(prof["signals"].get("user_decision_signal_share", 0.02))
    err_share = float(cb.get("tool_result_error_share", 0.03))
    u_str_share = float(cb.get("user_string_content_share", 0.06))
    tool_shares = cb.get("tool_name_shares", {"Bash": 0.65, "Read": 0.15, "Edit": 0.12, "Write": 0.08})

    u_bytes = rec_by.get("user", {}).get("line_bytes", {"p50": 1800, "p90": 14000, "p99": 90000, "max": 350000})
    a_bytes = rec_by.get("assistant", {}).get("line_bytes", {"p50": 1400, "p90": 4500, "p99": 18000, "max": 80000})

    lines: list[str] = []
    ts_u = (BASE_TS + timedelta(seconds=t_sec)).strftime("%Y-%m-%dT%H:%M:%SZ")
    with_sig = rng.random() < max(0.02, sig_share)
    with_life = with_sig and (rng.random() < 0.35)
    msg_q = {"p5": 40, "p10": 60, "p25": 110, "p50": 320, "p75": 900, "p90": 2600, "p95": 5400, "p99": 18000, "max": 60000}
    u_text = build_user_or_assistant_message(
        rng, "user", msg_q, repo, topic, focus_files,
        with_decision_signal=with_sig, with_decision_lifecycle=with_life,
    )
    if pending_call_id is None or rng.random() < u_str_share or turn_idx == 0:
        u_obj = {
            "type": "user",
            "uuid": f"cc-u-{sess_id}-{turn_idx}",
            "sessionId": sess_id,
            "cwd": str(repo.path),
            "timestamp": ts_u,
            "message": {"role": "user", "content": u_text},
        }
    else:
        out_target = int(max(120, min(120_000, quant(u_bytes, rng.random(), low=80, power=1.8))))
        is_err = rng.random() < err_share
        out_body = ("Exit code: 1\n" if is_err else "") + make_trace(rng, out_target, repo, focus_files)
        u_obj = {
            "type": "user",
            "uuid": f"cc-u-{sess_id}-{turn_idx}",
            "sessionId": sess_id,
            "cwd": str(repo.path),
            "timestamp": ts_u,
            "toolUseResult": {"exitCode": 1 if is_err else 0},
            "message": {
                "role": "user",
                "content": [
                    {"type": "tool_result", "tool_use_id": pending_call_id, "is_error": is_err, "content": out_body},
                    {"type": "text", "text": u_text},
                ],
            },
        }
    lines.append(_compact(u_obj) + "\n")

    ts_a = (BASE_TS + timedelta(seconds=t_sec + 4)).strftime("%Y-%m-%dT%H:%M:%SZ")
    a_text = build_user_or_assistant_message(
        rng, "assistant", msg_q, repo, topic, focus_files,
        phase="final_answer" if rng.random() < 0.15 else None,
    )
    tool_name = pick_weighted(rng, tool_shares)
    if tool_name == "other":
        tool_name = "Grep"
    fpath = str(repo.path / rng.choice(focus_files or repo.files))
    sym = make_symbol(rng, repo)
    if tool_name in ("Bash", "bash"):
        tool_input: dict[str, Any] = {"command": f"cargo test -p {repo.mod} -- {sym}"}
    elif tool_name in ("Edit", "Write"):
        tool_input = {"file_path": fpath, "old_string": f"// {WORDS[0]}", "new_string": f"// {sym}"}
    elif tool_name in ("Read", "Grep", "Glob"):
        tool_input = {"file_path": fpath}
    else:
        tool_input = {"query": f"{repo.mod} {sym}"}

    call_id = f"toolu_{sess_id}_{turn_idx}"
    blocks: list[dict[str, Any]] = []
    if rng.random() < 0.55:
        think_len = int(max(120, min(6000, quant(a_bytes, rng.random(), low=100, power=1.3) * 0.45)))
        blocks.append({"type": "thinking", "thinking": f"Inspect {repo.mod} state for {sym}. " + ("." * max(10, think_len // 12))})
    blocks.append({"type": "text", "text": a_text})
    blocks.append({
        "type": "tool_use",
        "id": call_id,
        "name": tool_name,
        "input": tool_input,
    })
    a_obj = {
        "type": "assistant",
        "uuid": f"cc-a-{sess_id}-{turn_idx}",
        "sessionId": sess_id,
        "cwd": str(repo.path),
        "timestamp": ts_a,
        "message": {"role": "assistant", "content": blocks},
    }
    lines.append(_compact(a_obj) + "\n")

    # Optional progress/other noise lines matching Claude Code's ~34% byte share
    other_bytes_q = rec_by.get("other", {}).get("line_bytes", {"p50": 680.0, "p90": 4000.0, "p99": 32000.0, "max": 80000.0})
    prog_n = rng.choices((0, 1, 2, 3), weights=(0.15, 0.45, 0.28, 0.12), k=1)[0]
    for pi in range(prog_n):
        ts_p = (BASE_TS + timedelta(seconds=t_sec + 5 + pi)).strftime("%Y-%m-%dT%H:%M:%SZ")
        p_sz = int(max(120, min(32_000, quant(other_bytes_q, rng.random(), low=120, power=1.4))))
        lines.append(_compact({
            "type": "progress",
            "uuid": f"cc-p-{sess_id}-{turn_idx}-{pi}",
            "sessionId": sess_id,
            "timestamp": ts_p,
            "data": {"type": "hook_progress", "status": "ok", "step": PARTS[pi % len(PARTS)], "trace": make_trace(rng, max(64, p_sz - 120), repo, focus_files)},
        }) + "\n")

    written = sum(len(ln.encode("utf-8")) for ln in lines)
    return lines, written, call_id


def generate_claude_corpus(
    out_root: Path,
    target_mib: float,
    seed: int,
    profile_path: str | Path | None = None,
) -> ClaudeCorpusInfo:
    prof = load_calibration_profile(profile_path or DEFAULT_CLAUDE_PROFILE)
    rng = random.Random(seed)
    out_root.mkdir(parents=True, exist_ok=True)
    projects_dir = out_root / "projects"
    ws_dir = out_root / "workspaces"
    if projects_dir.exists():
        shutil.rmtree(projects_dir)
    if ws_dir.exists():
        shutil.rmtree(ws_dir)
    projects_dir.mkdir(parents=True, exist_ok=True)
    ws_dir.mkdir(parents=True, exist_ok=True)

    target_bytes = int(target_mib * 1024 * 1024)
    n_repos = max(3, min(48, int(round(max(3.0, target_mib / 8.0)))))
    ext_shares = prof["signals"].get("ext_shares", {"ts": 0.35, "rs": 0.25, "py": 0.2, "md": 0.2})
    repos = build_repo_pool(ws_dir, n_repos, rng, ext_shares)

    # Skew repo selection so top 20% repos receive ~76% of sessions
    repo_weights = [1.0 / ((i + 1.0) ** 1.35) for i in range(len(repos))]
    size_q = prof["scale"]["file_size_bytes_quantiles"]
    # Scale cap softly if target_mib itself is small (e.g., 12 MiB dry-run smoke)
    max_single_sess = max(256 * 1024, int(target_bytes * 0.28))

    from synth.text import TOPICS

    sessions: list[ClaudeSessionMeta] = []
    total_bytes = 0
    s_idx = 0
    while total_bytes < target_bytes:
        repo = rng.choices(repos, weights=repo_weights, k=1)[0]
        raw_sz = int(quant(size_q, rng.random(), low=48 * 1024, power=1.8))
        sess_target = min(max_single_sess, max(32 * 1024, raw_sz))
        if total_bytes + sess_target > target_bytes and len(sessions) >= 4:
            sess_target = max(24 * 1024, target_bytes - total_bytes)

        sess_id = f"cc-sess-{seed}-{s_idx:04d}"
        proj_enc = _encode_claude_project(repo.path)
        fpath = projects_dir / proj_enc / f"{sess_id}.jsonl"
        fpath.parent.mkdir(parents=True, exist_ok=True)

        focus_files = tuple(rng.sample(repo.files, min(4, len(repo.files))))
        topic = rng.choice(TOPICS)
        written = 0
        turn_idx = 0
        pending_call_id: str | None = None
        buf: list[str] = []
        while written < sess_target:
            turn_lines, tb, pending_call_id = _make_turn_pair(
                rng, sess_id, repo, focus_files, topic, prof, turn_idx, s_idx * 400 + turn_idx * 15,
                pending_call_id=pending_call_id,
            )
            buf.extend(turn_lines)
            written += tb
            turn_idx += 1
        buf.append(_compact({"type": "summary", "summary": f"{topic[0]}: {topic[2]} in {repo.name}"}) + "\n")
        raw_out = "".join(buf)
        fpath.write_text(raw_out, encoding="utf-8")
        actual_sz = len(raw_out.encode("utf-8"))
        sessions.append(
            ClaudeSessionMeta(
                session_id=sess_id,
                repo_idx=repo.idx,
                repo_name=repo.name,
                repo_path=repo.path,
                file_path=fpath,
                bytes_written=actual_sz,
                turns=turn_idx,
            )
        )
        total_bytes += actual_sz
        s_idx += 1

    repo_counts = Counter(s.repo_idx for s in sessions)
    top_repo_idx = sorted(repo_counts.keys(), key=lambda i: (-repo_counts[i], str(repos[i].path)))[0]
    top_sessions = [s for s in sessions if s.repo_idx == top_repo_idx]
    active_sess = max(top_sessions, key=lambda s: s.bytes_written)
    return ClaudeCorpusInfo(
        root_dir=out_root,
        projects_dir=projects_dir,
        workspaces_dir=ws_dir,
        repos=tuple(repos),
        sessions=tuple(sessions),
        active_session=active_sess,
        total_bytes=total_bytes,
    )


def append_claude_turns(
    jsonl_path: Path,
    repo: RepoInfo,
    session_id: str,
    n_turns: int,
    start_turn: int,
    seed: int,
    profile_path: str | Path | None = None,
) -> int:
    """Append `n_turns` to an existing Claude JSONL preserving inode."""
    prof = load_calibration_profile(profile_path or DEFAULT_CLAUDE_PROFILE)
    rng = random.Random(seed)
    from synth.text import TOPICS

    topic = rng.choice(TOPICS)
    focus_files = tuple(repo.files[:4])
    added = 0
    pending_call_id = f"toolu_{session_id}_{start_turn - 1}" if start_turn > 0 else None
    with jsonl_path.open("a", encoding="utf-8") as fh:
        for k in range(n_turns):
            turn_lines, tb, pending_call_id = _make_turn_pair(
                rng, session_id, repo, focus_files, topic, prof, start_turn + k, 900_000 + k * 20,
                pending_call_id=pending_call_id,
            )
            fh.writelines(turn_lines)
            added += tb
    return added
