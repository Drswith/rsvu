"""Streaming Codex rollout session state machine and inode-preserving append helper."""

from __future__ import annotations

import base64
import json
import random
import uuid
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .profile import quant
from .repos import PARTS, RepoInfo
from .text import TOPICS, DeveloperPool, build_user_or_assistant_message, make_guide, make_trace
from .tools import AGENT_NAMES, generate_operation, make_png_image_item

TOKENS_ZERO = {
    "input_tokens": 0,
    "output_tokens": 0,
    "total_tokens": 0,
    "reasoning_output_tokens": 0,
    "cached_input_tokens": 0,
    "cache_write_input_tokens": 0,
}


@dataclass
class SessionState:
    session_id: str
    repo_idx: int
    cwd: str
    topic_idx: int
    focus_files: tuple[str, ...]
    peer: str
    is_team: bool
    last_ts_ms: int
    ordinal: int
    turn_count: int
    window_id: str
    first_window_id: str
    window_count: int
    totals: dict[str, int] = field(default_factory=lambda: dict(TOKENS_ZERO))
    spawned: bool = False


def _uuid(rng: random.Random) -> str:
    return str(uuid.UUID(int=rng.getrandbits(128), version=4))


def _dump(obj: Any) -> str:
    return json.dumps(obj, ensure_ascii=False, separators=(",", ":"))


def _stamp(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000.0, tz=timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _cipher(rng: random.Random, n_chars: int) -> str:
    raw = max(3, (int(n_chars) * 3) // 4)
    return base64.b64encode(rng.randbytes(raw)).decode("ascii")[: max(4, int(n_chars))]


def _make_emit(fh: Any, state: SessionState, history: deque[tuple[dict[str, Any], int]], retained_ref: list[int], rng: random.Random):
    def _emit(kind: str, **payload: Any) -> None:
        t, _, sub = kind.partition(":")
        if sub:
            payload["type"] = sub
        if t == "response_item":
            if sub not in ("magpie_reasoning", "configuration_update"):
                payload.setdefault("id", "item_" + rng.randbytes(18).hex())
            if sub == "agent_message" or (sub == "message" and payload.get("role") != "assistant"):
                snap = {k: v for k, v in payload.items() if k != "status"}
                sz = len(_dump(snap).encode("utf-8"))
                history.append((snap, sz))
                retained_ref[0] += sz
                while retained_ref[0] > 2_100_000 and history:
                    retained_ref[0] -= history.popleft()[1]
        line = _dump({"timestamp": _stamp(state.last_ts_ms), "ordinal": state.ordinal, "type": t, "payload": payload}) + "\n"
        fh.write(line.encode("utf-8"))
        state.ordinal += 1

    return _emit


def _turn_header(
    emit: Any, state: SessionState, turn_id: str, model: str
) -> None:
    emit("event_msg:thread_settings_applied", thread_id=state.session_id, thread_settings={"cwd": state.cwd, "model": model, "approval_policy": "never", "runtime_workspace_roots": [state.cwd], "reasoning_effort": "medium"})
    emit("event_msg:task_started", turn_id=turn_id, root_turn_id=turn_id, started_at=state.last_ts_ms // 1000, model_context_window=128000, collaboration_mode_kind="default", turn_attribution={"turn_id": turn_id, "root_turn_id": turn_id, "parent_turn_id": None, "initiating_agent_path": None, "turn_trigger": "user"})
    emit("turn_context", turn_id=turn_id, root_turn_id=turn_id, current_date=_stamp(state.last_ts_ms)[:10], cwd=state.cwd, model=model, approval_policy="never", timezone="Asia/Shanghai", workspace_roots=[state.cwd], sandbox_policy={"type": "workspace-write", "network_access": False, "writable_roots": [state.cwd]}, effort="medium", summary="auto")


def _run_turn(
    fh: Any,
    state: SessionState,
    *,
    turn_budget: int,
    target_end_bytes: int,
    step_end_ms: int,
    prof: dict[str, Any],
    repo: RepoInfo,
    dev_pool: DeveloperPool,
    rng: random.Random,
    history: deque[tuple[dict[str, Any], int]],
    retained_ref: list[int],
    next_compact_ref: list[int],
    allow_decision_lifecycle: bool,
) -> None:
    emit = _make_emit(fh, state, history, retained_ref, rng)
    r_tools = prof["tools"]
    topic = TOPICS[state.topic_idx]
    model = "codex-local"
    turn_id = _uuid(rng)
    started_ms = state.last_ts_ms
    step_ms = state.last_ts_ms
    turn_totals = dict.fromkeys(TOKENS_ZERO, 0)

    def _completed(item: dict[str, Any]) -> None:
        emit("event_msg:item_completed", thread_id=state.session_id, turn_id=turn_id, started_at_ms=step_ms, completed_at_ms=state.last_ts_ms, item=item, content_token_count=len(_dump(item)) // 4)

    def _msg(role: str, phase: str | None = None, dec_sig: bool = False, dec_life: bool = False) -> str:
        txt = (
            dev_pool.sample(rng, repo, state.focus_files)
            if role == "developer"
            else build_user_or_assistant_message(
                rng,
                role,
                r_tools["message_text_bytes_by_role"][role],
                repo,
                topic,
                state.focus_files,
                phase=phase,
                with_decision_signal=dec_sig,
                with_decision_lifecycle=dec_life,
            )
        )
        content: list[dict[str, Any]] = [{"type": "output_text" if role == "assistant" else "input_text", "text": txt}]
        if role == "user" and target_end_bytes > 2_000_000 and rng.random() < 0.023:
            content.append(make_png_image_item(rng, rng.randrange(90_000, 520_000)))
        extra: dict[str, Any] = {"phase": phase, "encrypted_content": _cipher(rng, 640)} if phase else {}
        emit("response_item:message", role=role, content=content, status="completed", **extra)
        if role != "developer":
            _completed({"type": "UserMessage" if role == "user" else "AgentMessage", "id": _uuid(rng), "content": [{"type": "text", "text": txt}]})
        return txt

    _turn_header(emit, state, turn_id, model)

    n_dev = rng.randint(2, 5) if target_end_bytes > 180_000 else 1
    for _ in range(n_dev):
        _msg("developer")

    dec_ratio = float(prof["decision_signals"]["user_decision_msg_ratio"])
    use_life = allow_decision_lifecycle
    use_sig = use_life or (rng.random() < dec_ratio)
    _msg("user", dec_sig=use_sig, dec_life=use_life)
    state.turn_count += 1

    if rng.random() < 0.025:
        emit("response_item:configuration_update", reasoning={"effort": rng.choice(("low", "medium", "high"))})

    calls = 0
    while turn_budget - fh.tell() > 12_500:
        step_ms = state.last_ts_ms
        calls += 1
        if rng.random() < 0.114:
            emit("world_state", full=False, state={"model": model, "apps_instructions": False})
        if rng.random() < 0.029 and turn_budget - fh.tell() > 60_000:
            emit("world_state", full=True, state={"model": model, "base_instructions": make_guide(rng, rng.randrange(22_000, 52_000), repo, state.focus_files)})

        if rng.random() < 0.80:
            delta_ms = int(rng.expovariate(0.072) * 1000)
            state.last_ts_ms += min(max(0, (step_end_ms - state.last_ts_ms) // 2), delta_ms)
            summary_txt = f"Checking {repo.mod} {rng.choice(PARTS)} on {state.focus_files[0]}"
            reas_q = prof["record_composition"]["reasoning"]["line_bytes"]
            enc_len = int(quant(reas_q, rng.random(), low=2200, power=5.0))
            emit("response_item:reasoning", content=None, summary=[{"type": "summary_text", "text": summary_txt}], encrypted_content=_cipher(rng, enc_len))
            _completed({"type": "Reasoning", "id": _uuid(rng), "summary_text": [summary_txt], "raw_content": []})
        if rng.random() < 0.085:
            emit("response_item:magpie_reasoning", summary=[], content=[{"type": "summary_text", "text": make_trace(rng, 450, repo, state.focus_files)}])

        if rng.random() < 0.15:
            _msg("assistant", "commentary")

        custom, tname, arg_s, out_val, cmd_s, stdout_s, exit_c = generate_operation(
            rng,
            prof,
            repo,
            topic,
            state.focus_files,
            is_team=state.is_team,
            remaining_bytes=max(20_000, target_end_bytes - fh.tell()),
            peer=state.peer,
            spawned=state.spawned,
        )
        call_id = "call_" + rng.randbytes(16).hex()
        rec_kind = "response_item:" + ("custom_tool_call" if custom else "function_call")
        call_fields: dict[str, Any] = {"input": arg_s} if custom else {"arguments": arg_s}
        if rng.random() < 0.42:
            call_fields["encrypted_content"] = _cipher(rng, min(10_000, rng.expovariate(1 / 2100)))
        state.last_ts_ms += min(max(0, (step_end_ms - state.last_ts_ms) // 2), int(rng.expovariate(0.75) * 1000))
        emit(rec_kind, name=tname, call_id=call_id, status="completed", **call_fields)
        state.last_ts_ms += min(max(0, (step_end_ms - state.last_ts_ms) // 2), int(rng.expovariate(0.23) * 1000))
        emit(rec_kind + "_output", call_id=call_id, output=out_val)

        if tname in AGENT_NAMES:
            state.spawned = True
            if tname != "list_agents" and (tname != "wait_agent" or stdout_s):
                emit("inter_agent_communication_metadata", trigger_turn=(tname != "wait_agent"))
            emit(
                "response_item:agent_message",
                author=state.peer,
                recipient="/root",
                content=[
                    {"type": "input_text", "text": f"{topic[0]}复查（`{state.focus_files[0]}`）\n" + make_trace(rng, rng.randrange(80, 560), repo, state.focus_files)},
                    {"type": "encrypted_content", "encrypted_content": _cipher(rng, 970)},
                ],
            )
            _completed({"type": "CollabAgentToolCall", "id": call_id, "status": "completed", "tool": tname, "agent_path": state.peer, "sender_thread_id": state.session_id})
        else:
            _completed({"type": "CommandExecution", "id": call_id, "status": "failed" if exit_c else "completed", "command": ["sh", "-c", cmd_s], "cwd": state.cwd, "exit_code": exit_c, "stdout": stdout_s[:32000], "stderr": "", "aggregated_output": stdout_s[:32000], "durationMs": max(1, state.last_ts_ms - step_ms)})

        inp_tok = rng.randint(3500, 99000)
        out_tok = rng.randint(120, 1800)
        usage = {
            "input_tokens": inp_tok,
            "output_tokens": out_tok,
            "total_tokens": inp_tok + out_tok,
            "reasoning_output_tokens": out_tok // 2,
            "cached_input_tokens": (inp_tok * 3) // 4,
            "cache_write_input_tokens": 0,
        }
        state.totals = {uk: state.totals[uk] + uv for uk, uv in usage.items()}
        turn_totals = {uk: turn_totals[uk] + uv for uk, uv in usage.items()}
        resp_id = "resp_" + rng.randbytes(24).hex()
        emit("token_usage_record", model=model, response_id=resp_id, session_id=state.session_id, thread_id=state.session_id, turn_id=turn_id, root_turn_id=turn_id, usage=usage, thread_token_usage=dict(state.totals), turn_token_usage=dict(turn_totals))
        emit("event_msg:token_count", info={"last_token_usage": usage, "total_token_usage": dict(state.totals), "model_context_window": 128000, "last_usage_includes_reasoning": True}, rate_limits={"limit_id": "local", "primary": {"used_percent": float(calls % 100), "window_minutes": 300, "resets_at": state.last_ts_ms // 1000 + 18000}, "secondary": None, "credits": None, "plan_type": None})

        if fh.tell() > next_compact_ref[0] and target_end_bytes - fh.tell() > 350_000:
            cap = int(quant(prof["record_composition"]["compacted"]["line_bytes"], rng.random(), low=95_000))
            cap = min(cap, 2_100_000)
            recent: list[dict[str, Any]] = []
            for snap, sz in reversed(history):
                if sz > cap * 0.45:
                    break
                recent.append(snap)
                cap -= sz
            while cap > 0:
                chunk = min(cap, rng.randrange(20_000, 51_000))
                recent.insert(0, {"type": "compaction", "id": _uuid(rng), "encrypted_content": _cipher(rng, chunk)})
                cap -= chunk
            state.window_count += 1
            prev_w = state.window_id
            state.window_id = _uuid(rng)
            emit("compacted", window_id=state.window_id, first_window_id=state.first_window_id, previous_window_id=prev_w, window_number=state.window_count, compaction_response_id=_uuid(rng), message=f"{repo.mod} {topic[0]}：{topic[2]}。", replacement_history=list(reversed(recent)))
            if rng.random() < 0.08:
                emit("response_item:compaction", id="cmp_" + rng.randbytes(16).hex(), encrypted_content=_cipher(rng, 78_000))
            next_compact_ref[0] = fh.tell() + rng.randrange(1_800_000, 4_800_000)

    state.last_ts_ms = max(state.last_ts_ms, step_end_ms)
    if rng.random() < 0.038:
        emit("event_msg:turn_aborted", turn_id=turn_id, root_turn_id=turn_id, started_at=started_ms // 1000, completed_at=state.last_ts_ms // 1000, duration_ms=max(1, state.last_ts_ms - started_ms), reason="interrupted")
    else:
        last_msg = _msg("assistant", "final_answer")
        emit("event_msg:task_complete", turn_id=turn_id, root_turn_id=turn_id, started_at=started_ms // 1000, completed_at=state.last_ts_ms // 1000, duration_ms=max(1, state.last_ts_ms - started_ms), last_agent_message=last_msg)


def write_session(
    sessions_root: Path,
    *,
    repo: RepoInfo,
    prof: dict[str, Any],
    dev_pool: DeveloperPool,
    rng: random.Random,
    target_bytes: int,
    turns: int,
    duration_sec: float,
    is_team: bool,
    force_decision_lifecycle: bool = False,
) -> tuple[Path, SessionState]:
    sid = _uuid(rng)
    topic_idx = rng.randrange(len(TOPICS))
    k_focus = min(len(repo.files), rng.randint(2, 4))
    focus_files = tuple(rng.sample(repo.files, k=k_focus))
    peer = "review_" + rng.randbytes(4).hex()
    begin_ms = rng.randrange(1_735_776_000_000, 1_767_225_600_000)
    win_id = _uuid(rng)
    state = SessionState(
        session_id=sid,
        repo_idx=repo.idx,
        cwd=str(repo.path),
        topic_idx=topic_idx,
        focus_files=focus_files,
        peer=peer,
        is_team=is_team,
        last_ts_ms=begin_ms,
        ordinal=0,
        turn_count=0,
        window_id=win_id,
        first_window_id=win_id,
        window_count=0,
    )

    out_dir = sessions_root / _stamp(begin_ms)[:10].replace("-", "/")
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / f"rollout-{_stamp(begin_ms)[:19].replace(':', '-')}-{sid}.jsonl"

    history: deque[tuple[dict[str, Any], int]] = deque()
    retained_ref = [0]
    next_compact_ref = [rng.randrange(2_000_000, 7_000_000)]

    with out_path.open("xb") as fh:
        emit = _make_emit(fh, state, history, retained_ref, rng)
        emit(
            "session_meta",
            id=sid,
            session_id=sid,
            timestamp=_stamp(begin_ms),
            cwd=state.cwd,
            source="cli",
            originator="codex_cli_rs",
            cli_version="0.120.0",
            model_provider="openai",
            git={"branch": "main", "commit_hash": repo.sha},
            base_instructions={"text": make_guide(rng, rng.randrange(20_500, 25_500), repo, focus_files)},
        )
        if target_bytes > 130_000:
            fn_names = list(prof["tools"]["function_tool_names"]["shares"].keys())
            tools_decl = [
                {"type": "custom" if k == "exec" else "function", "name": k, "description": f"Usage of {k}\n" + make_guide(rng, rng.randrange(600, 2500), repo, focus_files)}
                for k in ("exec", *fn_names)
            ]
            emit("response_item:additional_tools", role="developer", tools=[{"type": "namespace", "name": "functions", "tools": tools_decl}])

        start_pos = fh.tell()
        active_s = min(duration_sec, max(5.0, target_bytes / 1900.0))
        idle_ms = max(0.0, (duration_sec - active_s) * 1000.0)
        for t_i in range(turns):
            if t_i > 0 and turns > 1:
                state.last_ts_ms += round(idle_ms / (turns - 1))
            end_ms = begin_ms + round(active_s * 1000.0 * (t_i + 1) / turns + idle_ms * t_i / max(1, turns - 1))
            turn_budget = start_pos + int((target_bytes - start_pos) * (t_i + 1) / turns)
            _run_turn(
                fh,
                state,
                turn_budget=turn_budget,
                target_end_bytes=target_bytes,
                step_end_ms=end_ms,
                prof=prof,
                repo=repo,
                dev_pool=dev_pool,
                rng=rng,
                history=history,
                retained_ref=retained_ref,
                next_compact_ref=next_compact_ref,
                allow_decision_lifecycle=(force_decision_lifecycle and t_i == turns - 1),
            )

    return out_path, state


def append_turns(
    path: Path,
    state: SessionState,
    *,
    n_turns: int,
    prof: dict[str, Any],
    repo: RepoInfo,
    rng: random.Random,
    bytes_per_turn: int = 38_000,
) -> SessionState:
    """Append `n_turns` to an existing session file in-place (preserving inode for S4a)."""
    dev_pool = DeveloperPool(prof["tools"]["message_text_bytes_by_role"]["developer"])
    history: deque[tuple[dict[str, Any], int]] = deque()
    retained_ref = [0]
    next_compact_ref = [10**12]

    with path.open("ab") as fh:
        for _ in range(n_turns):
            state.last_ts_ms += rng.randrange(2000, 12000)
            cur_end = fh.tell() + bytes_per_turn
            _run_turn(
                fh,
                state,
                turn_budget=cur_end,
                target_end_bytes=cur_end + 16_000,
                step_end_ms=state.last_ts_ms + 8000,
                prof=prof,
                repo=repo,
                dev_pool=dev_pool,
                rng=rng,
                history=history,
                retained_ref=retained_ref,
                next_compact_ref=next_compact_ref,
                allow_decision_lifecycle=True,
            )
    return state
