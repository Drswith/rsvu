"""Tool call and output simulation matching container shapes, categories, and exit codes."""

from __future__ import annotations

import base64
import json
import math
import random
import struct
import zlib
from typing import Any

from .profile import pick_weighted, quant
from .repos import PARTS, WORDS, RepoInfo
from .text import VERBS, STATES, focus_path, make_guide, make_symbol, make_trace

AGENT_NAMES = frozenset({
    "spawn_agent",
    "send_message",
    "wait_agent",
    "followup_task",
    "interrupt_agent",
    "list_agents",
})


def make_png_image_item(rng: random.Random, target_len: int) -> dict[str, Any]:
    """Synthesize a valid PNG raster attachment (restricted strictly to input_image data URIs)."""
    w = max(8, int(math.sqrt(max(256, target_len) / 4.0)))
    h = max(4, int(max(256, target_len) / (4.0 * w)))

    def _chunk(tag: bytes, data: bytes) -> bytes:
        return struct.pack(">I", len(data)) + tag + data + struct.pack(">I", zlib.crc32(tag + data))

    raw_rgb = b"".join(b"\x00" + rng.randbytes(3 * w) for _ in range(h))
    png = (
        b"\x89PNG\r\n\x1a\n"
        + _chunk(b"IHDR", struct.pack(">IIBBBBB", w, h, 8, 2, 0, 0, 0))
        + _chunk(b"IDAT", zlib.compress(raw_rgb, 0))
        + _chunk(b"IEND", b"")
    )
    return {
        "type": "input_image",
        "image_url": "data:image/png;base64," + base64.b64encode(png).decode("ascii"),
        "detail": "original",
    }


def _pack_output(
    rng: random.Random,
    stdout: str,
    code: int,
    include_exit: bool,
    container_kind: str,
    list_item_shares: dict[str, float],
    target_bytes: int,
) -> Any:
    if container_kind == "list":
        use_img = rng.random() < float(list_item_shares.get("input_image", 0.0)) and target_bytes > 20000
        if use_img:
            return [make_png_image_item(rng, target_bytes)]
        if not stdout:
            return [{"type": "input_text", "text": ""}]
        return [{"type": "input_text", "text": stdout[i : i + 16000]} for i in range(0, len(stdout), 16000)]

    if container_kind == "str_json":
        payload: dict[str, Any] = {"output": stdout}
        if include_exit:
            payload["metadata"] = {"exit_code": code, "duration_seconds": round(rng.uniform(0.01, 2.5), 3)}
        else:
            payload["metadata"] = {"duration_seconds": round(rng.uniform(0.01, 2.5), 3)}
        return json.dumps(payload, ensure_ascii=False)

    # str_text
    return stdout


def generate_operation(
    rng: random.Random,
    prof: dict[str, Any],
    repo: RepoInfo,
    topic: tuple[str, str, str],
    focus_files: tuple[str, ...],
    *,
    is_team: bool,
    remaining_bytes: int,
    peer: str,
    spawned: bool,
) -> tuple[bool, str, str, Any, str, str, int]:
    tools_prof = prof["tools"]
    cf_ratio = float(tools_prof.get("custom_to_function_call_ratio", 1.8338))
    custom = rng.random() < (cf_ratio / (1.0 + cf_ratio))

    fn_shares = tools_prof["function_tool_names"]["shares"]
    if custom:
        name = "exec"
    elif is_team and rng.random() < 0.59:
        name = pick_weighted(rng, {k: v for k, v in fn_shares.items() if k in AGENT_NAMES})
    else:
        name = pick_weighted(rng, {k: v for k, v in fn_shares.items() if k not in AGENT_NAMES})

    if name in AGENT_NAMES and not spawned:
        name = "spawn_agent"

    u = rng.random()
    kind = "custom" if custom else "function"
    if not custom:
        if name in AGENT_NAMES or name in ("wait", "sleep"):
            u *= 0.55
        else:
            u = 0.47 + u * 0.53

    out_q = tools_prof[f"{kind}_output_bytes"]
    target_len = int(min(remaining_bytes * 0.58, quant(out_q, u, low=0.0, power=1.55)))
    if custom and u > 0.99:
        tail_val = out_q["p99"] + (out_q["max"] - out_q["p99"]) * (((u - 0.99) * 100.0) ** 14)
        target_len = int(min(remaining_bytes * 0.75, 1_600_000, tail_val))

    fp_main = focus_path(rng, repo, focus_files)
    fp_alt = focus_path(rng, repo, focus_files)
    ext_shares = prof["text_sample_every_5"]["tool_input_extensions"]["shares"]

    cont_root = tools_prof["output_container_shares"]
    cont_shares = cont_root["custom_tool_call_output" if custom else "function_call_output"]
    list_item_shares = cont_root["custom_list_item_types" if custom else "function_list_item_types"]
    container_kind = pick_weighted(rng, cont_shares)

    cmd = f"cargo check -p {repo.name}" if repo.stack == "rust_sys" else f"python3 -m {repo.mod}.inspect --file {fp_main}"
    code = 0
    include_exit = False
    stdout = ""

    if name in AGENT_NAMES or name in ("wait", "sleep"):
        if container_kind == "str_text":
            stdout = "" if target_len < 23 else (f"Waiting for {peer}" if target_len < 115 else f"status=completed agent={peer}\n" + make_trace(rng, max(20, target_len - 45), repo, focus_files))
        elif target_len < 23:
            stdout = ""
        elif target_len < 115:
            stdout = json.dumps({"status": "running", "agent_id": peer, "elapsed_ms": rng.randrange(5000)})
        else:
            stdout = json.dumps({
                "status": "completed",
                "agent_id": peer,
                "result": make_trace(rng, max(20, target_len - 65), repo, focus_files),
            })
        out_val = _pack_output(rng, stdout, 0, False, container_kind, list_item_shares, target_len)
    else:
        r = rng.random()
        prefix = ""
        is_test_run = False
        if r < 0.088:
            is_test_run = True
            if repo.stack == "rust_sys":
                cmd = f"cargo test -p {repo.name} -- --nocapture"
            elif repo.stack == "python_svc":
                cmd = f"pytest -q {fp_main}"
            elif repo.stack == "go_svc":
                cmd = "go test ./..."
            else:
                cmd = f"npm test -- {fp_main}"
            passed = rng.randrange(4, 150)
            prefix = f"test result: ok. {passed} passed; 0 failed; 0 ignored\n"
            if repo.stack == "ts_web" or repo.stack == "node_tool":
                prefix = f"Test Files  {rng.randrange(1, 18)} passed\nTests       {passed} passed; 0 failed\n"
            elif repo.stack == "rust_sys":
                prefix = f"Running cargo test ({repo.name})\ntest result: ok. {passed} passed; 0 failed; 0 ignored\n"
            include_exit = rng.random() < 0.35
        elif r < 0.096:
            code = 1
            include_exit = True
            cmd = f"node {fp_main}"
            prefix = f"TypeError: cannot read {rng.choice(PARTS)} of undefined\n    at {fp_main}:{rng.randint(10, 220)}:7\n"
        elif r < 0.099:
            code = 101
            include_exit = True
            prefix = f"stack backtrace:\n    at {fp_main}:{rng.randint(15, 300)}:13\n"
        elif r < 0.104:
            cmd = f"git diff -- {fp_main}"
            prefix = (
                f"diff --git a/{fp_main} b/{fp_main}\n"
                f"@@ -3,1 +3,1 @@\n-const limit = 5\n+const limit = 8\n"
            )
        elif r < 0.109:
            cmd = "git ls-files"
            prefix = "\n".join(repo.files[:8]) + "\n"
        elif r < 0.115:
            code = rng.choice((1, 1, 1, 2, 127))
            include_exit = True
            prefix = f"{repo.mod}: check code {code} on {fp_main}\n"
        elif r < 0.36 and target_len < 12000:
            ext = pick_weighted(rng, ext_shares)
            cmd = f"find . -name '*.{ext}' -exec wc -c {{}} +"
            prefix = "".join(
                f"{rng.randrange(200000):8} {rng.choice(WORDS)}-{rng.choice(PARTS)}.{ext}\n"
                for _ in range(max(1, target_len // 26))
            )
        elif r < 0.48 and target_len < 14000:
            cmd = f"git log --oneline -- {fp_main}"
            prefix = "".join(
                f"{rng.randbytes(4).hex()} {rng.choice(VERBS)} {rng.choice(STATES)} {fp_main}\n"
                for _ in range(max(1, target_len // 42))
            )
        elif r < 0.62:
            if repo.stack == "rust_sys":
                cmd = f"cargo check -p {repo.name}"
                prefix = f"Checking {repo.name} via cargo (`{fp_main}`)\n"
            else:
                cmd = f"python3 -m {repo.mod}.inspect --path {fp_main}"
                prefix = f"[{rng.choice(('notice', 'audit', 'trace'))}] {fp_main}: {make_symbol(rng, repo)}\n"
            include_exit = rng.random() < 0.12

        if is_test_run:
            cases = "".join(
                f"test {repo.mod}::{make_symbol(rng, repo)} ({rng.choice(STATES)}) ... ok\n"
                for _ in range(max(1, (target_len - len(prefix) - 80) // 51))
            )
            extra_summary = f"test result: ok. {rng.randrange(2, 40)} passed; 0 failed\n" if target_len > 600 else ""
            stdout = cases + extra_summary + prefix
        elif cmd.startswith(("find ", "git log")):
            stdout = prefix
        elif cmd == "git ls-files":
            stdout = prefix + "\n".join(focus_path(rng, repo, focus_files) for _ in range(max(0, (target_len - len(prefix)) // 28)))
        elif cmd.startswith("git diff"):
            stdout = prefix + "".join(
                f"+export const {make_symbol(rng, repo)} = {rng.randrange(100)};\n"
                for _ in range(max(0, (target_len - len(prefix)) // 44))
            )
        else:
            stdout = prefix + make_trace(rng, max(0, target_len - len(prefix) - 40), repo, focus_files)

        if include_exit and container_kind != "str_json" and (name == "exec_command" or (custom and code)):
            stdout = f"Process exited with code {code}\n{stdout}"
        out_val = _pack_output(rng, stdout, code, include_exit, container_kind, list_item_shares, target_len)

    if custom:
        arg_str = f"text(await tools.exec_command({json.dumps({'cmd': cmd, 'max_output_tokens': max(500, target_len // 3)})}))"
        if rng.random() < 0.35:
            g_lines = make_guide(rng, int(min(5000, rng.expovariate(1 / 950))), repo, focus_files, policy=False).splitlines()
            arg_str = f"// Inspect {fp_main}\n" + "".join(f"// {ln}\n" for ln in g_lines) + arg_str
    else:
        args_obj: dict[str, Any] = {"cmd": cmd, "path": fp_main}
        if name == "js":
            args_obj = {"code": f'await nodeRepl.write(await inspect("{fp_main}"))'}
        elif name == "wait_agent":
            args_obj = {"timeout_ms": 30000}
        elif name == "list_agents":
            args_obj = {}
        elif name == "sleep":
            args_obj = {"duration_ms": 1000}
        elif name == "wait":
            args_obj = {"cell_id": str(rng.randrange(100))}
        elif name == "write_stdin":
            args_obj = {"session_id": rng.randrange(10000), "chars": ""}
        elif name == "interrupt_agent":
            args_obj = {"target": peer}
        elif name in AGENT_NAMES or name == "send_message_to_user_async":
            args_obj = {
                "message": f"请核对 `{fp_main}` 与 `{fp_alt}` 的{topic[0]}，重点检查{topic[1]}。\n"
                + make_trace(rng, int(min(3000, rng.expovariate(1 / 850))), repo, focus_files)
            }
            if name == "spawn_agent":
                args_obj["task_name"] = peer
            elif name in AGENT_NAMES:
                args_obj["target"] = peer
        elif name == "request_user_input_async":
            args_obj = {"questions": [{"title": f"是否{topic[2]}？"}]}
        arg_str = json.dumps(args_obj, ensure_ascii=False)

    return custom, name, arg_str, out_val, cmd, stdout, code
