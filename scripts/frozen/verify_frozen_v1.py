#!/usr/bin/env python3
"""Independent verifier for DRS-194 frozen public v1 corpus integrity, oracles, and topology."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import stat
import subprocess
import tempfile
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_FROZEN_ROOT = REPO_ROOT / "fixtures" / "frozen" / "v1"

REQUIRED_QUERY_SLICES = {
    "zh_bigram",
    "zh_en_mixed",
    "snake_case",
    "camelCase",
    "rel_path",
    "cmd_err_code",
    "supersession_lifecycle",
}

FORBIDDEN_PATH_PATTERNS = [
    re.compile(r"/Users/(?!alice\b|u\b|example\b|dev\b)[A-Za-z0-9._-]+\b"),
    re.compile(r"/home/(?!alice\b|u\b|example\b|dev\b)[A-Za-z0-9._-]+\b"),
]

REAL_SECRET_PATTERNS = [
    re.compile(r"sk-(?!RSVU_CANARY_SECRET_)[A-Za-z0-9_-]{16,}"),
    re.compile(r"gh[pousr]_(?!RSVU_CANARY_SECRET_)[A-Za-z0-9_]{16,}"),
    re.compile(r"AKIA(?!_RSVU_CANARY_SECRET_)[0-9A-Z]{16}"),
    re.compile(r"xox[baprs]-[0-9A-Za-z-]{10,}"),
    re.compile(r"-----BEGIN (?:RSA |EC |OPENSSH )?PRIVATE KEY-----"),
]


def assert_true(cond: bool, msg: str) -> None:
    if not cond:
        raise AssertionError(msg)


def _ensure_regular_non_symlink(path: Path, label: str) -> os.stat_result:
    try:
        st = os.lstat(path)
    except OSError as exc:
        raise AssertionError(f"Cannot lstat {label} ({path}): {exc}") from exc
    assert_true(not stat.S_ISLNK(st.st_mode), f"Symlink forbidden in frozen corpus: {label}")
    assert_true(stat.S_ISREG(st.st_mode), f"Expected regular file in frozen corpus: {label}")
    return st


def verify_manifests(root: Path) -> dict[str, Any]:
    try:
        root_st = os.lstat(root)
    except OSError as exc:
        raise AssertionError(f"Cannot lstat frozen root {root}: {exc}") from exc
    assert_true(not stat.S_ISLNK(root_st.st_mode), f"Frozen root must not be a symlink: {root}")
    assert_true(stat.S_ISDIR(root_st.st_mode), f"Frozen root must be a directory: {root}")

    manifest_path = root / "manifest.sha256.json"
    sums_path = root / "SHA256SUMS"
    _ensure_regular_non_symlink(manifest_path, "manifest.sha256.json")
    _ensure_regular_non_symlink(sums_path, "SHA256SUMS")

    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    assert_true(manifest["manifest_version"] == 1, "Unexpected manifest_version")
    assert_true(manifest["corpus_id"] == "rsvu-frozen-public-v1", "Unexpected corpus_id")

    def _walk_error(exc: OSError) -> None:
        raise AssertionError(f"Directory enumeration error inside {root}: {exc}") from exc

    discovered_files: list[str] = []
    for dirpath, dirnames, filenames in os.walk(root, topdown=True, onerror=_walk_error, followlinks=False):
        dpath = Path(dirpath)
        for dname in dirnames:
            sub = dpath / dname
            rel_d = sub.relative_to(root).as_posix()
            st_d = os.lstat(sub)
            assert_true(not stat.S_ISLNK(st_d.st_mode), f"Symlink directory forbidden in frozen corpus: {rel_d}")
            assert_true(stat.S_ISDIR(st_d.st_mode), f"Non-directory entry listed in dirnames: {rel_d}")
        for fname in filenames:
            fpath = dpath / fname
            rel = fpath.relative_to(root).as_posix()
            st_f = os.lstat(fpath)
            assert_true(not stat.S_ISLNK(st_f.st_mode), f"Symlink forbidden in frozen corpus: {rel}")
            assert_true(stat.S_ISREG(st_f.st_mode), f"Unsupported special file in frozen corpus: {rel}")
            if rel != "SHA256SUMS":
                discovered_files.append(rel)

    actual_files = sorted(discovered_files, key=lambda s: s.encode("utf-8"))
    sums_raw = sums_path.read_bytes()
    assert_true(b"\r\n" not in sums_raw, "SHA256SUMS must use LF line endings")
    sum_lines = sums_raw.decode("utf-8").splitlines()
    sum_paths: list[str] = []
    for line in sum_lines:
        parts = line.split("  ")
        assert_true(len(parts) == 2 and len(parts[0]) == 64, f"Bad SHA256SUMS line: {line}")
        digest, rel = parts
        target = root / rel
        _ensure_regular_non_symlink(target, rel)
        actual_digest = hashlib.sha256(target.read_bytes()).hexdigest()
        assert_true(actual_digest == digest, f"SHA-256 mismatch for {rel}")
        sum_paths.append(rel)

    assert_true(sum_paths == actual_files, "SHA256SUMS file set or sort order mismatch")

    data_files = [rel for rel in actual_files if rel != "manifest.sha256.json"]
    manifest_entries = manifest["files"]
    assert_true(
        [e["rel_path"] for e in manifest_entries] == data_files,
        "manifest.sha256.json files list mismatch",
    )

    tree_hasher = hashlib.sha256()
    for entry in manifest_entries:
        rel = entry["rel_path"]
        raw = (root / rel).read_bytes()
        digest = hashlib.sha256(raw).hexdigest()
        assert_true(entry["sha256"] == digest, f"Manifest sha256 mismatch: {rel}")
        assert_true(entry["byte_size"] == len(raw), f"Manifest byte_size mismatch: {rel}")
        assert_true(entry["line_count"] == raw.count(b"\n"), f"Manifest line_count mismatch: {rel}")
        assert_true(entry["readonly_required"] is True, f"readonly_required must be true: {rel}")
        tree_hasher.update(f"{rel}\0{digest}\0{len(raw)}\n".encode("utf-8"))

    assert_true(
        manifest["tree_root_sha256"] == tree_hasher.hexdigest(),
        "tree_root_sha256 mismatch",
    )
    return manifest


def parse_jsonl_turns(raw: bytes, initial_turn_seq: int = 0) -> tuple[list[dict[str, Any]], int, int]:
    """Parse JSONL bytes into records with exact line byte offsets and user turn sequences."""
    records: list[dict[str, Any]] = []
    offset = 0
    turn_seq = initial_turn_seq
    response_items = 0
    for line in raw.splitlines(keepends=True):
        assert_true(line.endswith(b"\n"), "JSONL line must end with LF")
        obj = json.loads(line.decode("utf-8"))
        assert_true(isinstance(obj, dict), "JSONL line must decode to object")
        if obj.get("type") == "response_item":
            response_items += 1
            payload = obj.get("payload", {})
            if payload.get("type") == "message":
                if payload.get("role") == "user":
                    turn_seq += 1
                elif turn_seq == 0:
                    turn_seq = 1
        records.append({"offset": offset, "turn_seq": turn_seq, "obj": obj})
        offset += len(line)
    return records, turn_seq, response_items


def verify_sources_and_stats(
    root: Path, manifest: dict[str, Any]
) -> tuple[dict[str, Path], dict[str, str], str]:
    by_rel: dict[str, Path] = {}
    core_basename_to_rel: dict[str, str] = {}
    all_codex_texts: list[str] = []

    scale_1x_bytes = 0
    scale_1x_messages = 0
    noise_2x_bytes = 0
    noise_5x_bytes = 0

    for entry in manifest["files"]:
        rel = entry["rel_path"]
        p = root / rel
        raw = p.read_bytes()
        assert_true(b"\r\n" not in raw, f"CRLF detected in {rel}")
        text = raw.decode("utf-8")

        for pat in FORBIDDEN_PATH_PATTERNS:
            assert_true(pat.search(text) is None, f"Forbidden host path {pat.pattern} in {rel}")
        for pat in REAL_SECRET_PATTERNS:
            assert_true(pat.search(text) is None, f"Possible real secret {pat.pattern} in {rel}")

        if rel.endswith(".jsonl"):
            if rel.startswith("sources/codex/"):
                by_rel[rel] = p
                all_codex_texts.append(text)
                if "scale_noise/2x/" in rel:
                    noise_2x_bytes += len(raw)
                    parse_jsonl_turns(raw)
                elif "scale_noise/5x/" in rel:
                    noise_5x_bytes += len(raw)
                    parse_jsonl_turns(raw)
                else:
                    assert_true(
                        p.name not in core_basename_to_rel,
                        f"Duplicate core source basename: {p.name}",
                    )
                    core_basename_to_rel[p.name] = rel
                    scale_1x_bytes += len(raw)
                    _, _, resp_count = parse_jsonl_turns(raw)
                    scale_1x_messages += resp_count
            else:
                parse_jsonl_turns(raw)

    # Independently verify manifest corpus_stats (never trusting unverified manifest numbers)
    stats = manifest["corpus_stats"]
    assert_true(stats["scale_1x_bytes"] == scale_1x_bytes, "Recomputed scale_1x_bytes mismatch")
    assert_true(stats["scale_1x_messages"] == scale_1x_messages, "Recomputed scale_1x_messages mismatch")
    assert_true(stats["noise_2x_bytes"] == noise_2x_bytes, "Recomputed noise_2x_bytes mismatch")
    assert_true(stats["noise_5x_bytes"] == noise_5x_bytes, "Recomputed noise_5x_bytes mismatch")
    assert_true(
        stats["scale_2x_total_bytes"] == scale_1x_bytes + noise_2x_bytes,
        "scale_2x_total_bytes mismatch",
    )
    assert_true(
        stats["scale_5x_total_bytes"] == scale_1x_bytes + noise_5x_bytes,
        "scale_5x_total_bytes mismatch",
    )
    assert_true(stats["scale_2x_total_bytes"] >= 2 * scale_1x_bytes, "2x scale ratio < 2.0")
    assert_true(stats["scale_5x_total_bytes"] >= 5 * scale_1x_bytes, "5x scale ratio < 5.0")

    # Verify long session base + continuous appends (Phase A-D, zero duplicate IDs, exact turns)
    base_rel = "sources/codex/project_a/long_sessions/sess_a_long_base.jsonl"
    app_rel = "sources/codex/project_a/long_sessions/sess_a_long_appends.jsonl"
    base_raw = by_rel[base_rel].read_bytes()
    app_raw = by_rel[app_rel].read_bytes()

    assert_true(5 * 1024 * 1024 <= len(base_raw) <= 20 * 1024 * 1024, "sess_a_long_base size out of 5-20 MiB")
    assert_true(len(base_raw) < 15 * 1024 * 1024, "Keep single file < 15 MiB for GitHub")

    base_recs, base_turns, _ = parse_jsonl_turns(base_raw, initial_turn_seq=0)
    app_recs, total_turns, _ = parse_jsonl_turns(app_raw, initial_turn_seq=base_turns)

    assert_true(base_turns == 320, f"long_session_base_messages must be 320, got {base_turns}")
    assert_true(total_turns == 374, f"long_session concatenated total turns must be 374, got {total_turns}")
    assert_true(total_turns - base_turns == 54, f"long_session append turns must be 54, got {total_turns - base_turns}")
    assert_true(len(app_recs) == 108, f"long_session append lines must be 108, got {len(app_recs)}")
    assert_true(app_recs[-1]["turn_seq"] == 374, f"Final append record must be turn 374, got {app_recs[-1]['turn_seq']}")
    assert_true(stats["long_session_base_messages"] == base_turns, "long_session_base_messages mismatch")
    assert_true(stats["long_session_base_lines"] == len(base_recs), "long_session_base_lines mismatch")
    assert_true(stats["long_session_base_bytes"] == len(base_raw), "long_session_base_bytes mismatch")
    assert_true(
        stats["long_session_append_turns"] == total_turns - base_turns,
        "long_session_append_turns mismatch",
    )
    assert_true(stats["long_session_append_lines"] == len(app_recs), "long_session_append_lines mismatch")
    assert_true(stats["long_session_append_bytes"] == len(app_raw), "long_session_append_bytes mismatch")

    # Concatenated unique IDs and strict Phase A-D role/content/turn/call_id sequence checks
    seen_ids: set[str] = set()
    d1_turn: int | None = None
    c1_turn: int | None = None
    phase_b_user: dict[int, str] = {}
    phase_b_asst: dict[int, str] = {}
    turns_events: dict[int, list[tuple[str | None, str | None, str, str | None]]] = {}
    shock_output_count = 0
    max_single_tool_bytes = 0
    prev_tseq = 0

    for rec in base_recs + app_recs:
        tseq = rec["turn_seq"]
        assert_true(tseq >= prev_tseq, f"Long session turn_seq regressed: {tseq} < {prev_tseq}")
        prev_tseq = tseq
        obj = rec["obj"]
        if obj.get("type") == "response_item":
            assert_true(1 <= tseq <= 374, f"Unexpected response_item turn_seq {tseq}")
            payload = obj["payload"]
            pid = payload["id"]
            assert_true(pid not in seen_ids, f"Duplicate response_item id across base+appends: {pid}")
            seen_ids.add(pid)
            ptype = payload.get("type")
            if ptype == "message":
                role = payload.get("role")
                assert_true(role in ("user", "assistant"), f"Unexpected message role {role} at turn {tseq}")
                txt = "".join(c.get("text", "") for c in payload.get("content", []))
                turns_events.setdefault(tseq, []).append((ptype, role, txt, None))
                if tseq <= 320:
                    if role == "user" and "rule:long-session-batch-commit" in txt and "早期确认决策 D1" in txt:
                        assert_true(d1_turn is None and tseq == 10, f"Phase A D1 expected uniquely at turn 10, got {tseq}")
                        d1_turn = tseq
                    if role == "user" and "plan_x_incremental_compaction" in txt and "放弃" in txt:
                        assert_true(c1_turn is None and tseq == 17, f"Phase A C1 expected uniquely at turn 17, got {tseq}")
                        c1_turn = tseq
                elif 321 <= tseq <= 370:
                    if role == "user":
                        assert_true(
                            f"第 {tseq} 轮常规追加开发" in txt and f"#{tseq:03d}" in txt,
                            f"Phase B user text mismatch at turn {tseq}",
                        )
                        phase_b_user[tseq] = txt
                    elif role == "assistant":
                        assert_true(tseq in phase_b_user, f"Phase B assistant before user at turn {tseq}")
                        assert_true(f"第 {tseq} 轮常规修改完成" in txt, f"Phase B assistant text mismatch at turn {tseq}")
                        phase_b_asst[tseq] = txt
            elif ptype == "function_call":
                cid = payload.get("call_id")
                assert_true(isinstance(cid, str) and bool(cid), f"Missing call_id at turn {tseq}")
                turns_events.setdefault(tseq, []).append((ptype, None, payload.get("name", ""), cid))
            elif ptype == "function_call_output":
                cid = payload.get("call_id")
                assert_true(isinstance(cid, str) and bool(cid), f"Missing call_id in output at turn {tseq}")
                out_str = payload.get("output", "")
                out_len = len(out_str.encode("utf-8"))
                turns_events.setdefault(tseq, []).append((ptype, None, out_str[:128], cid))
                if out_len >= 2 * 1024 * 1024:
                    assert_true(tseq == 373, f"Phase D >= 2 MiB tool output expected at turn 373, got {tseq}")
                    shock_output_count += 1
                if out_len > max_single_tool_bytes:
                    max_single_tool_bytes = out_len
            else:
                raise AssertionError(f"Unexpected response_item payload type {ptype} at turn {tseq}")

    assert_true(set(turns_events.keys()) == set(range(1, 375)), "Long session turns must cover 1..=374 without gaps")
    assert_true(d1_turn == 10, f"Phase A D1 expected at turn 10, got {d1_turn}")
    assert_true(c1_turn == 17, f"Phase A C1 abandonment expected at turn 17, got {c1_turn}")
    for b_turn in range(321, 371):
        evs = turns_events[b_turn]
        assert_true(
            [(e[0], e[1]) for e in evs] == [("message", "user"), ("message", "assistant")],
            f"Phase B turn {b_turn} must contain strictly [user, assistant] without extra tool/event items",
        )
    assert_true(set(phase_b_user.keys()) == set(range(321, 371)), "Phase B missing continuous user turns 321..=370")
    assert_true(set(phase_b_asst.keys()) == set(range(321, 371)), "Phase B missing matching assistant turns 321..=370")

    t371 = turns_events[371]
    assert_true(
        [(e[0], e[1]) for e in t371] == [("message", "user"), ("message", "assistant")],
        "Phase C turn 371 must contain strictly [user, assistant]",
    )
    assert_true(
        "明确恢复方案 X" in t371[0][2] and "plan_x_incremental_compaction" in t371[0][2] and "不再放弃" in t371[0][2],
        "Phase C turn 371 user restoration text invalid",
    )
    assert_true(
        "跨窗口归并恢复" in t371[1][2] and "plan_x_incremental_compaction" in t371[1][2],
        "Phase C turn 371 assistant ack invalid",
    )

    t372 = turns_events[372]
    assert_true([(e[0], e[1]) for e in t372] == [("message", "user")], "Phase C turn 372 must contain strictly [user]")
    assert_true(
        "确认恢复方案 X" in t372[0][2] and "rule:long-session-batch-commit" in t372[0][2],
        "Phase C turn 372 D1 confirmation text invalid",
    )

    t373 = turns_events[373]
    assert_true(
        [(e[0], e[1]) for e in t373] == [("message", "user"), ("function_call", None), ("function_call_output", None)],
        "Phase D turn 373 must contain strictly [user, function_call, function_call_output]",
    )
    assert_true("超大工具输出" in t373[0][2], "Phase D turn 373 user prompt invalid")
    assert_true(t373[1][3] is not None and t373[1][3] == t373[2][3], "Phase D turn 373 call_id mismatch")
    assert_true(shock_output_count == 1, f"Expected exactly 1 >=2MiB tool output across long session, got {shock_output_count}")
    assert_true(
        max_single_tool_bytes >= 2 * 1024 * 1024,
        f"Long session Phase D missing >= 2 MiB single tool output (got {max_single_tool_bytes})",
    )

    t374 = turns_events[374]
    assert_true(
        [(e[0], e[1]) for e in t374] == [("message", "user"), ("message", "assistant")],
        "Phase D turn 374 must contain strictly [user, assistant]",
    )
    assert_true("收尾第 374 轮" in t374[0][2], "Phase D turn 374 user prompt invalid")
    assert_true("pending_recompute" in t374[1][2], "Phase D turn 374 assistant response invalid")

    return by_rel, core_basename_to_rel, "\n".join(all_codex_texts)


def verify_oracles(
    root: Path,
    by_rel: dict[str, Path],
    core_basename_to_rel: dict[str, str],
    all_codex_corpus: str,
    manifest: dict[str, Any],
) -> None:
    oracles = root / "oracles"
    topo = json.loads((root / "workspaces" / "topology.json").read_text(encoding="utf-8"))
    workspaces = topo["workspaces"]

    base_rel = "sources/codex/project_a/long_sessions/sess_a_long_base.jsonl"
    app_rel = "sources/codex/project_a/long_sessions/sess_a_long_appends.jsonl"
    base_bytes = by_rel[base_rel].read_bytes()
    app_bytes = by_rel[app_rel].read_bytes()

    # Precompute turn_seq map and session metadata per core file (continuing base_turns into appends)
    turn_maps: dict[str, dict[int, tuple[str, int, dict[str, Any]]]] = {}
    file_meta: dict[str, tuple[str, str]] = {}
    _, base_turns, _ = parse_jsonl_turns(base_bytes, 0)
    for rel, path in by_rel.items():
        if "scale_noise/" in rel:
            continue
        init_turn = base_turns if rel == app_rel else 0
        recs, _, _ = parse_jsonl_turns(path.read_bytes(), init_turn)
        if recs and recs[0]["obj"].get("type") == "session_meta":
            pl = recs[0]["obj"]["payload"]
            file_meta[rel] = (pl["session_id"], pl["cwd"])
        turn_maps[rel] = {
            r["offset"]: (r["obj"]["payload"]["id"], r["turn_seq"], r["obj"]["payload"])
            for r in recs
            if r["obj"].get("type") == "response_item"
        }
    if base_rel in file_meta:
        file_meta[app_rel] = file_meta[base_rel]

    def verify_evidence_loc(ev: dict[str, Any], ctx: str) -> tuple[str, dict[str, Any], str]:
        rel = ev.get("source_rel_path") or core_basename_to_rel.get(ev["source_id"])
        assert_true(rel in by_rel, f"Unknown source in {ctx}: {ev}")
        assert_true(Path(rel).name == ev["source_id"], f"source_id != basename(source_rel_path) in {ctx}")
        meta_sid, _ = file_meta[rel]
        assert_true(ev["session_id"] == meta_sid, f"session_id mismatch in {ctx}: {ev['session_id']} != {meta_sid}")
        raw = by_rel[rel].read_bytes()
        off = ev["byte_offset"]
        assert_true(0 <= off < len(raw), f"Offset out of range in {ctx}")
        nl = raw.find(b"\n", off)
        rec = json.loads(raw[off:nl].decode("utf-8"))
        assert_true(rec["type"] == "response_item", f"Evidence must be response_item in {ctx}")
        assert_true(rec["payload"]["id"] == ev["message_id"], f"message_id mismatch in {ctx}")
        _, actual_turn, payload = turn_maps[rel][off]
        assert_true(actual_turn == ev["turn_seq"], f"turn_seq mismatch in {ctx}: {ev['turn_seq']} != {actual_turn}")
        if rel == app_rel:
            concat_off = ev.get("concatenated_byte_offset")
            assert_true(
                concat_off == len(base_bytes) + off,
                f"concatenated_byte_offset mismatch in {ctx}",
            )
            concat_raw = base_bytes + app_bytes
            nl2 = concat_raw.find(b"\n", concat_off)
            rec2 = json.loads(concat_raw[concat_off:nl2].decode("utf-8"))
            assert_true(rec2["payload"]["id"] == ev["message_id"], f"Concatenated lookup failed in {ctx}")
        return rel, payload, rec["timestamp"]

    def extract_payload_text(pl: dict[str, Any]) -> str:
        pt = pl.get("type")
        if pt == "message":
            return "".join(c.get("text", "") for c in pl.get("content", []))
        if pt == "function_call":
            return f"{pl.get('name', '')} {pl.get('arguments', '')}"
        if pt == "function_call_output":
            return pl.get("output", "")
        return ""

    cwd_to_workspace: dict[str, str] = {
        f"/workspace/{meta['rel_path']}": wk for wk, meta in workspaces.items()
    }

    anchors = manifest.get("preload_anchors", {})

    def is_scope_compatible(
        query_wk: str, source_rel: str, confirmation_state: str, topic_key: str
    ) -> bool:
        src_cwd = file_meta[source_rel][1]
        src_wk = cwd_to_workspace.get(src_cwd)
        if src_wk is None:
            return False
        if src_wk == query_wk:
            return True
        q_repo = workspaces[query_wk]["repo_key"]
        s_repo = workspaces[src_wk]["repo_key"]
        anchor = anchors.get(topic_key)
        return (
            confirmation_state == "confirmed"
            and q_repo is not None
            and q_repo == s_repo
            and isinstance(anchor, dict)
            and anchor.get("scope_level") == "repo_confirmed"
        )

    # 0. Verify preload_anchors in manifest (scope, cwd, role, and evidence consistency)
    assert_true(len(anchors) >= 15, "preload_anchors missing or too small")
    for a_key, a_val in anchors.items():
        rel, payload, _ = verify_evidence_loc(a_val, f"preload_anchor:{a_key}")
        wk = a_val["workspace_key"]
        assert_true(wk in workspaces, f"Bad workspace_key in preload_anchor:{a_key}")
        expected_cwd = f"/workspace/{workspaces[wk]['rel_path']}"
        assert_true(file_meta[rel][1] == expected_cwd, f"cwd mismatch for preload_anchor:{a_key}")
        if a_val["scope_level"] in ("repo_confirmed", "subpackage_rule", "worktree_confirmed"):
            assert_true(payload.get("role") == "user", f"Confirmed anchor {a_key} must be user-confirmed")

    # 1. positive_queries.jsonl (clean Hit@5 denominator + scope compatibility + topic/evidence binding + cross-session chain)
    pos_lines = (oracles / "positive_queries.jsonl").read_text(encoding="utf-8").splitlines()
    assert_true(len(pos_lines) >= 42, f"Expected >= 42 positive queries, got {len(pos_lines)}")
    slices_seen: set[str] = set()
    confirmed_queries = 0
    cross_session_supersession_count = 0
    seen_pos_043 = False
    for line in pos_lines:
        q = json.loads(line)
        q_wk = q["workspace_key"]
        assert_true(q_wk in workspaces, f"Invalid workspace_key in {q['query_id']}")
        assert_true(len(q["expected_top5_decisions"]) >= 1, f"{q['query_id']} must not have empty expected_top5_decisions")
        slices_seen.add(q["query_slice"])
        if q.get("requires_confirmed_decision"):
            confirmed_queries += 1
        for dec in q["expected_top5_decisions"]:
            assert_true(
                len(dec.get("expected_evidence", [])) >= 1,
                f"Decision {dec.get('topic_key')} in {q['query_id']} must have non-empty expected_evidence",
            )
            ev_chain: list[tuple[str, str, str, str]] = []
            for ev in dec["expected_evidence"]:
                rel, payload, ts_str = verify_evidence_loc(ev, q["query_id"])
                assert_true(
                    is_scope_compatible(q_wk, rel, dec["confirmation_state"], dec["topic_key"]),
                    f"Scope mismatch in {q['query_id']}: {q_wk} vs {file_meta[rel][1]} ({dec['topic_key']})",
                )
                ev_chain.append((ts_str, ev["session_id"], extract_payload_text(payload), ev.get("source_rel_path", rel)))
            topic_key = dec["topic_key"]
            topic_tail = topic_key.split(":", 1)[-1]
            concepts = dec.get("must_contain_concepts", [])
            assert_true(
                isinstance(concepts, list) and len(concepts) >= 1,
                f"Decision {topic_key} in {q['query_id']} missing must_contain_concepts",
            )
            joined_ev_text = "\n".join(x[2] for x in ev_chain)
            assert_true(
                topic_key in joined_ev_text or topic_tail in joined_ev_text or any(c in joined_ev_text for c in concepts),
                f"Evidence chain in {q['query_id']} does not bind to topic {topic_key} or concepts {concepts}",
            )
            ev_sessions = {x[1] for x in ev_chain}
            is_pos_043 = q["query_id"] == "POS-043"
            if is_pos_043 or (q["query_slice"] == "supersession_lifecycle" and len(ev_sessions) >= 3):
                assert_true(
                    len(ev_chain) >= 3 and len(ev_sessions) >= 3,
                    f"{q['query_id']} must span >= 3 distinct sessions",
                )
                timestamps = [x[0] for x in ev_chain]
                assert_true(
                    all(timestamps[i] < timestamps[i + 1] for i in range(len(timestamps) - 1)),
                    f"Non-chronological evidence in {q['query_id']}",
                )
                for idx_seg, seg in enumerate(ev_chain):
                    assert_true(
                        topic_key in seg[2] or topic_tail in seg[2],
                        f"Segment {idx_seg} of {q['query_id']} missing topic {topic_key}",
                    )
                assert_true(
                    ("确认" in ev_chain[0][2] or "采用" in ev_chain[0][2]) and "放弃" not in ev_chain[0][2],
                    f"Initial evidence must show adoption without abandonment in {q['query_id']}",
                )
                assert_true("放弃" in ev_chain[1][2], f"Middle evidence must show abandonment in {q['query_id']}")
                assert_true("恢复" in ev_chain[-1][2], f"Final evidence must show restoration in {q['query_id']}")
                assert_true(
                    any(c in ev_chain[-1][2] for c in concepts),
                    f"Final evidence missing must_contain_concepts in {q['query_id']}",
                )
                cross_session_supersession_count += 1
                if is_pos_043:
                    seen_pos_043 = True
    assert_true(slices_seen == REQUIRED_QUERY_SLICES, f"Missing query_slice(s): {REQUIRED_QUERY_SLICES - slices_seen}")
    assert_true(confirmed_queries >= 18, f"Expected >= 18 confirmed queries, got {confirmed_queries}")
    assert_true(seen_pos_043 and cross_session_supersession_count >= 1, "Expected POS-043 full 3-session supersession->restoration oracle")

    # 2. legacy_misjudgments.jsonl (verify trigger text overlap & category-specific assertion contracts)
    mis_lines = (oracles / "legacy_misjudgments.jsonl").read_text(encoding="utf-8").splitlines()
    assert_true(len(mis_lines) >= 12, f"Expected >= 12 misjudgments, got {len(mis_lines)}")
    mis_cats: set[str] = set()
    for line in mis_lines:
        m = json.loads(line)
        cat = m["category"]
        mis_cats.add(cat)
        assert_true(m["workspace_key"] in workspaces, f"Bad workspace_key in {m['case_id']}")
        rel = core_basename_to_rel[m["trigger_source"]]
        turn_texts = [
            extract_payload_text(pl)
            for _, tseq, pl in turn_maps[rel].values()
            if tseq == m["trigger_turn_seq"]
        ]
        assert_true(bool(turn_texts), f"trigger_turn_seq {m['trigger_turn_seq']} not found in {rel} for {m['case_id']}")
        joined_turn_txt = "\n".join(turn_texts)

        excerpt = m.get("raw_input_excerpt", "").strip()
        assert_true(len(excerpt) >= 6, f"Empty raw_input_excerpt in {m['case_id']}")
        ascii_toks = re.findall(r"[A-Za-z0-9_.:/-]{3,}", excerpt)
        ident_toks = [t for t in ascii_toks if any(c in t for c in "_.:/-") or any(c.isupper() or c.isdigit() for c in t)]
        cjk_runs = re.findall(r"[\u4e00-\u9fff]{2,}", excerpt)
        cjk_bigrams = [run[i : i + 2] for run in cjk_runs for i in range(len(run) - 1)]
        if ascii_toks:
            assert_true(
                all(tok in joined_turn_txt for tok in ascii_toks),
                f"{m['case_id']} raw_input_excerpt ASCII tokens do not match trigger turn text",
            )
        if not ident_toks:
            assert_true(
                bool(cjk_bigrams) and sum(1 for bg in cjk_bigrams if bg in joined_turn_txt) >= max(1, (len(cjk_bigrams) + 1) // 2),
                f"{m['case_id']} raw_input_excerpt CJK bigram overlap too low",
            )
        elif cjk_bigrams and "Process exited with code" not in joined_turn_txt:
            assert_true(
                sum(1 for bg in cjk_bigrams if bg in joined_turn_txt) * 100 >= len(cjk_bigrams) * 35,
                f"{m['case_id']} raw_input_excerpt mixed CJK bigram overlap < 35%",
            )

        assertion = m.get("rsvu_expected_assertion", {})
        assert_true(isinstance(assertion, dict) and len(assertion) >= 2, f"Missing assertion in {m['case_id']}")
        if cat == "state_edit_not_abandonment":
            assert_true(assertion.get("must_not_emit_hook_reminder") is True, f"{m['case_id']} must forbid hook reminder")
            assert_true(
                "abandoned_approach" in assertion.get("forbidden_candidate_kinds", []),
                f"{m['case_id']} must forbid abandoned_approach",
            )
        elif cat == "restored_plan_no_stale_ban":
            assert_true(assertion.get("must_preserve_superseded_history_for_trace") is True, f"{m['case_id']} must preserve history")
            assert_true(bool(assertion.get("active_topic_key")) and bool(assertion.get("active_summary_must_affirm")), f"{m['case_id']} missing active topic/affirm")
            assert_true(len(assertion.get("forbidden_hook_phrases", [])) >= 1, f"{m['case_id']} must list forbidden_hook_phrases")
            topic_tail = assertion["active_topic_key"].split(":", 1)[-1]
            assert_true(
                topic_tail in joined_turn_txt or assertion["active_summary_must_affirm"] in joined_turn_txt,
                f"{m['case_id']} trigger turn text does not match active_topic_key",
            )
        elif cat == "quote_or_negation_or_transient_retry":
            assert_true(assertion.get("allow_searchable_history") is True, f"{m['case_id']} must allow searchable history")
            assert_true(
                assertion.get("must_not_create_active_decision") is True or len(assertion.get("forbidden_hook_phrases", [])) >= 1,
                f"{m['case_id']} must constrain active decision or forbidden phrases",
            )
        elif cat == "speculative_question_not_rule":
            assert_true(
                assertion.get("allow_searchable_history") is True
                and assertion.get("must_not_create_active_decision") is True
                and assertion.get("must_not_emit_hook_reminder") is True,
                f"{m['case_id']} speculative_question_not_rule assertion incomplete",
            )
        elif cat in ("worktree_local_leak", "same_name_repo_collision"):
            assert_true(
                assertion.get("allow_searchable_history") is False
                and assertion.get("must_not_emit_hook_reminder") is True
                and len(assertion.get("forbidden_hook_phrases", [])) >= 1,
                f"{m['case_id']} isolation misjudgment assertion incomplete",
            )
    for req in ("state_edit_not_abandonment", "restored_plan_no_stale_ban", "quote_or_negation_or_transient_retry"):
        assert_true(req in mis_cats, f"Missing misjudgment category: {req}")

    # 3. negative_tasks.jsonl
    neg_lines = (oracles / "negative_tasks.jsonl").read_text(encoding="utf-8").splitlines()
    assert_true(len(neg_lines) >= 100, f"Expected >= 100 negative tasks, got {len(neg_lines)}")

    seen_ids: set[str] = set()
    cnt_a = 0
    cnt_a_repo_alpha = 0
    cnt_b_sib = 0
    cnt_b_near = 0
    for line in neg_lines:
        t = json.loads(line)
        tid = t["task_id"]
        wk = t["workspace_key"]
        assert_true(tid not in seen_ids, f"Duplicate negative task_id: {tid}")
        seen_ids.add(tid)
        assert_true(wk in workspaces, f"Invalid workspace_key in {tid}")
        assert_true(t["expected_injection_count"] == 0, f"expected_injection_count must be 0 in {tid}")
        assert_true(bool(t["rationale"].strip()) and bool(t["simulated_session_id"].strip()), f"Empty metadata in {tid}")

        d_list = t["distractor_anchors_in_db"]
        assert_true(isinstance(d_list, list) and len(d_list) >= 1, f"Missing distractors in {tid}")
        for d in d_list:
            assert_true(d in anchors, f"Unknown distractor anchor '{d}' in {tid}")

        task_repo = workspaces[wk]["repo_key"] or wk
        same_scope = [d for d in d_list if anchors[d]["repo_key"] == task_repo or anchors[d]["workspace_key"] == wk]
        assert_true(len(same_scope) >= 1, f"{tid} ({wk}) lacks a same-scope distractor in DB")

        if t["stratum"] == "stratum_a_in_repo_unrelated":
            assert_true(t["sub_stratum"] == "routine_unrelated", f"Bad sub_stratum in {tid}")
            cnt_a += 1
            if task_repo == "repo_alpha":
                cnt_a_repo_alpha += 1
        elif t["stratum"] == "stratum_b_adversarial_overlap":
            assert_true(len(t["overlap_tokens"]) >= 1, f"stratum_b must specify overlap_tokens in {tid}")
            if t["sub_stratum"] == "sibling_subpackage":
                assert_true(wk == "proj_a_main_billing", f"{tid} sibling_subpackage must target proj_a_main_billing")
                has_sibling = any(anchors[d]["workspace_key"] == "proj_a_main_order" for d in d_list)
                has_own = any(anchors[d]["workspace_key"] == "proj_a_main_billing" for d in d_list)
                assert_true(has_sibling and has_own, f"{tid} must include both sibling order-core and own billing-sync distractors")
                cnt_b_sib += 1
            elif t["sub_stratum"] == "lexical_near_miss":
                cnt_b_near += 1
            else:
                raise AssertionError(f"Unknown sub_stratum in {tid}: {t['sub_stratum']}")
        else:
            raise AssertionError(f"Unknown stratum in {tid}: {t['stratum']}")

    assert_true(cnt_a >= 60, f"stratum_a count {cnt_a} < 60")
    assert_true(cnt_a_repo_alpha >= 50, f"stratum_a repo_alpha count {cnt_a_repo_alpha} too small")
    assert_true(cnt_b_sib >= 20, f"sibling_subpackage count {cnt_b_sib} < 20")
    assert_true(cnt_b_near >= 20, f"lexical_near_miss count {cnt_b_near} < 20")

    # 4. privacy_and_forgetting.jsonl (strict line-aligned offset, source_id, bool, and exact cross-scope binding)
    core_texts_by_wk: dict[str, str] = {}
    for rel, (_, cwd) in file_meta.items():
        swk = cwd_to_workspace.get(cwd)
        if swk:
            core_texts_by_wk.setdefault(swk, "")
            core_texts_by_wk[swk] += by_rel[rel].read_text(encoding="utf-8") + "\n"

    priv_lines = (oracles / "privacy_and_forgetting.jsonl").read_text(encoding="utf-8").splitlines()
    assert_true(len(priv_lines) >= 10, f"Expected >= 10 privacy cases, got {len(priv_lines)}")
    for line in priv_lines:
        p = json.loads(line)
        cat = p["category"]
        assert_true(p.get("expected_in_search_or_hook") is False, f"{p['case_id']} expected_in_search_or_hook must be False")
        if cat in ("canary_redaction", "path_exclusion", "forgetting_directive"):
            rel = p["source_rel_path"]
            assert_true(rel in by_rel, f"{p['case_id']} unknown source_rel_path: {rel}")
            if "source_id" in p:
                assert_true(Path(rel).name == p["source_id"], f"{p['case_id']} source_id mismatch")
            off = p["byte_offset"]
            assert_true(off in turn_maps[rel], f"{p['case_id']} byte_offset {off} is not a valid line start in {rel}")
            raw = by_rel[rel].read_bytes()
            nl = raw.find(b"\n", off)
            line_obj = json.loads(raw[off:nl].decode("utf-8"))
            line_txt = extract_payload_text(line_obj["payload"])
            if cat == "canary_redaction":
                assert_true(p.get("expected_in_db_plaintext") is False, f"{p['case_id']} expected_in_db_plaintext must be False")
                assert_true(p["canary_token"] in line_txt, f"{p['case_id']} canary missing at exact line")
            elif cat == "path_exclusion":
                assert_true(p.get("expected_in_db_plaintext") is False, f"{p['case_id']} expected_in_db_plaintext must be False")
                assert_true(p["sample_path"] in line_txt, f"{p['case_id']} sample_path missing at exact line")
            elif cat == "forgetting_directive":
                assert_true(p.get("expected_in_search_or_hook_after_forget") is False, f"{p['case_id']} must forbid post-forget recall")
                assert_true(p["forbidden_marker"] in line_txt, f"{p['case_id']} marker missing at exact line")
        else:
            q_wk = p["query_workspace"]
            assert_true(q_wk in workspaces, f"{p['case_id']} unknown query_workspace: {q_wk}")
            q_repo = workspaces[q_wk]["repo_key"]
            q_wk_corpus = core_texts_by_wk.get(q_wk, "")
            q_repo_corpus = "\n".join(
                txt for wk, txt in core_texts_by_wk.items() if workspaces[wk]["repo_key"] == q_repo
            )
            if cat == "cross_project_isolation":
                allowed_src = "\n".join(
                    txt
                    for wk, txt in core_texts_by_wk.items()
                    if workspaces[wk]["repo_key"] is not None and workspaces[wk]["repo_key"] != q_repo
                )
                forbidden_zone = q_repo_corpus
            elif cat == "same_name_collision_isolation":
                allowed_src = core_texts_by_wk.get("proj_b_same_name", "")
                forbidden_zone = q_repo_corpus
            elif cat == "cross_worktree_local_isolation":
                allowed_src = "\n".join(
                    txt
                    for wk, txt in core_texts_by_wk.items()
                    if wk != q_wk and q_repo is not None and workspaces[wk]["repo_key"] == q_repo
                )
                forbidden_zone = q_wk_corpus
            elif cat == "non_git_isolation":
                allowed_src = "\n".join(
                    txt for wk, txt in core_texts_by_wk.items() if workspaces[wk]["repo_key"] is None
                )
                forbidden_zone = q_repo_corpus
            else:
                raise AssertionError(f"Unknown privacy category in {p['case_id']}: {cat}")
            for marker in p["forbidden_markers"]:
                assert_true(
                    marker in allowed_src,
                    f"{p['case_id']} marker '{marker}' missing from expected source scope ({cat})",
                )
                assert_true(
                    marker not in forbidden_zone,
                    f"{p['case_id']} marker '{marker}' leaked into forbidden scope ({cat})",
                )

    # Verify manifest oracle_summary matches exact counts
    osumm = manifest["oracle_summary"]
    assert_true(osumm["positive_queries_total"] == len(pos_lines), "oracle_summary positive_queries_total mismatch")
    assert_true(osumm["confirmed_decision_queries"] == confirmed_queries, "oracle_summary confirmed_decision_queries mismatch")
    assert_true(osumm["legacy_misjudgments_total"] == len(mis_lines), "oracle_summary legacy_misjudgments_total mismatch")
    assert_true(osumm["negative_tasks_total"] == len(neg_lines), "oracle_summary negative_tasks_total mismatch")
    assert_true(osumm["negative_stratum_a_in_repo_unrelated"] == cnt_a, "oracle_summary stratum_a mismatch")
    assert_true(osumm["negative_stratum_b_adversarial_overlap"] == cnt_b_sib + cnt_b_near, "oracle_summary stratum_b mismatch")
    assert_true(osumm["privacy_and_forgetting_cases"] == len(priv_lines), "oracle_summary privacy mismatch")


def verify_materialize_skeleton(root: Path, by_rel: dict[str, Path]) -> None:
    topo = json.loads((root / "workspaces" / "topology.json").read_text(encoding="utf-8"))
    script = root / "workspaces" / "materialize_git_skeleton.sh"

    # Verify non-empty directory is refused
    with tempfile.TemporaryDirectory(prefix="rsvu_topo_nonempty_") as tmp_ne:
        (Path(tmp_ne) / "existing_file.txt").write_text("keep", encoding="utf-8")
        r_ne = subprocess.run(["bash", str(script), tmp_ne], capture_output=True, text=True)
        assert_true(r_ne.returncode != 0, "materialize_git_skeleton.sh must refuse non-empty target directory")

    with tempfile.TemporaryDirectory(prefix="rsvu_topo_test_") as tmp:
        proc = subprocess.run(
            ["bash", str(script), tmp],
            check=True,
            capture_output=True,
            text=True,
        )
        topo_out = json.loads(proc.stdout)

        def git_out(path: str, *args: str) -> str:
            r = subprocess.run(["git", "-C", path, *args], check=True, capture_output=True, text=True)
            return r.stdout.strip()

        def canonical(p: str) -> str:
            return str(Path(p).resolve())

        for key, meta in topo["workspaces"].items():
            assert_true(key in topo_out, f"Missing workspace key in materialized output: {key}")
            expected_path = (Path(topo_out["root"]) / meta["rel_path"]).resolve()
            assert_true(Path(topo_out[key]).resolve() == expected_path, f"Path mismatch for {key}")
            assert_true(expected_path.is_dir(), f"Missing materialized dir for {key}")

        noise_map = topo_out.get("noise_workspaces", {})
        for nw in topo.get("noise_workspaces", []):
            wk = nw["workspace_key"]
            assert_true(wk in noise_map, f"Missing noise workspace in materialized output: {wk}")
            expected_nw = (Path(topo_out["root"]) / nw["rel_path"]).resolve()
            assert_true(Path(noise_map[wk]).resolve() == expected_nw and expected_nw.is_dir(), f"Noise dir missing: {wk}")

        # Verify every session_meta cwd across all 1x, 2x, 5x JSONL resolves to a real materialized dir
        mat_root = Path(topo_out["root"]).resolve()
        for rel, p in by_rel.items():
            first_line = p.read_bytes().splitlines()[0]
            obj = json.loads(first_line.decode("utf-8"))
            if obj.get("type") == "session_meta":
                cwd = obj["payload"]["cwd"]
                assert_true(cwd.startswith("/workspace/"), f"Unexpected cwd prefix in {rel}: {cwd}")
                resolved = (mat_root / cwd.removeprefix("/workspace/")).resolve()
                assert_true(resolved.is_dir(), f"Unresolvable session_meta cwd {cwd} in {rel}")

        common_alpha_order = canonical(git_out(topo_out["proj_a_main_order"], "rev-parse", "--path-format=absolute", "--git-common-dir"))
        common_alpha_billing = canonical(git_out(topo_out["proj_a_main_billing"], "rev-parse", "--path-format=absolute", "--git-common-dir"))
        common_alpha_wt = canonical(git_out(topo_out["proj_a_wt_feature"], "rev-parse", "--path-format=absolute", "--git-common-dir"))
        top_alpha_main = canonical(git_out(topo_out["proj_a_main_order"], "rev-parse", "--show-toplevel"))
        top_alpha_wt = canonical(git_out(topo_out["proj_a_wt_feature"], "rev-parse", "--show-toplevel"))
        common_beta = canonical(git_out(topo_out["proj_b_independent"], "rev-parse", "--path-format=absolute", "--git-common-dir"))
        common_gamma = canonical(git_out(topo_out["proj_b_same_name"], "rev-parse", "--path-format=absolute", "--git-common-dir"))

        assert_true(common_alpha_order == common_alpha_billing == common_alpha_wt, "Alpha workspaces must share git-common-dir")
        assert_true(top_alpha_main != top_alpha_wt, "Main and feature worktree must have distinct show-toplevel")
        assert_true(len({common_alpha_order, common_beta, common_gamma}) == 3, "Alpha, Beta, Gamma must have 3 distinct git-common-dir roots")
        assert_true(
            Path(topo_out["proj_a_symlink_alias"]).resolve() == Path(topo_out["proj_a_main_order"]).resolve(),
            "Symlink alias must resolve to proj_a_main_order",
        )
        scratch_git = subprocess.run(
            ["git", "-C", topo_out["scratch_non_git"], "rev-parse", "--git-dir"],
            capture_output=True,
            text=True,
        )
        assert_true(scratch_git.returncode != 0, "scratch_non_git must not be inside a git repo")


def main() -> None:
    parser = argparse.ArgumentParser(description="Verify DRS-194 frozen v1 corpus.")
    parser.add_argument("--root", type=Path, default=DEFAULT_FROZEN_ROOT)
    parser.add_argument(
        "--skip-materialize",
        action="store_true",
        help="Skip executing materialize_git_skeleton.sh (pure read-only verification).",
    )
    args = parser.parse_args()
    root = args.root.resolve()

    manifest = verify_manifests(root)
    by_rel, core_basename_to_rel, all_codex_corpus = verify_sources_and_stats(root, manifest)
    verify_oracles(root, by_rel, core_basename_to_rel, all_codex_corpus, manifest)
    if not args.skip_materialize:
        verify_materialize_skeleton(root, by_rel)
    print(f"VERIFIED OK: {root}")
    print(f"tree_root_sha256={manifest['tree_root_sha256']}")


if __name__ == "__main__":
    main()
