#!/usr/bin/env python3
"""Independent verifier for DRS-194 frozen public v1 corpus integrity, oracles, and topology."""

from __future__ import annotations

import argparse
import hashlib
import json
import re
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
    re.compile(r"/Users/drs\b"),
    re.compile(r"/home/drs\b"),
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


def verify_manifests(root: Path) -> dict[str, Any]:
    manifest_path = root / "manifest.sha256.json"
    sums_path = root / "SHA256SUMS"
    assert_true(manifest_path.is_file(), f"Missing {manifest_path}")
    assert_true(sums_path.is_file(), f"Missing {sums_path}")

    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    assert_true(manifest["manifest_version"] == 1, "Unexpected manifest_version")
    assert_true(manifest["corpus_id"] == "rsvu-frozen-public-v1", "Unexpected corpus_id")

    actual_files = sorted(
        [p.relative_to(root).as_posix() for p in root.rglob("*") if p.is_file() and p.name != "SHA256SUMS"],
        key=lambda s: s.encode("utf-8"),
    )
    sums_raw = sums_path.read_bytes()
    assert_true(b"\r\n" not in sums_raw, "SHA256SUMS must use LF line endings")
    sum_lines = sums_raw.decode("utf-8").splitlines()
    sum_paths: list[str] = []
    for line in sum_lines:
        parts = line.split("  ")
        assert_true(len(parts) == 2 and len(parts[0]) == 64, f"Bad SHA256SUMS line: {line}")
        digest, rel = parts
        target = root / rel
        assert_true(target.is_file(), f"Missing file in SHA256SUMS: {rel}")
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
    assert_true(stats["long_session_base_messages"] == base_turns, "long_session_base_messages mismatch")
    assert_true(stats["long_session_base_lines"] == len(base_recs), "long_session_base_lines mismatch")
    assert_true(stats["long_session_base_bytes"] == len(base_raw), "long_session_base_bytes mismatch")
    assert_true(
        stats["long_session_append_turns"] == total_turns - base_turns,
        "long_session_append_turns mismatch",
    )
    assert_true(stats["long_session_append_lines"] == len(app_recs), "long_session_append_lines mismatch")
    assert_true(stats["long_session_append_bytes"] == len(app_raw), "long_session_append_bytes mismatch")

    # Concatenated unique IDs and strict Phase A-D ordering & turn checks
    seen_ids: set[str] = set()
    d1_turn: int | None = None
    c1_turn: int | None = None
    phase_b_user_turns: set[int] = set()
    c1_restore_turn: int | None = None
    tool_shock_turn: int | None = None
    max_single_tool_bytes = 0
    for rec in base_recs + app_recs:
        obj = rec["obj"]
        if obj.get("type") == "response_item":
            payload = obj["payload"]
            pid = payload["id"]
            assert_true(pid not in seen_ids, f"Duplicate response_item id across base+appends: {pid}")
            seen_ids.add(pid)
            tseq = rec["turn_seq"]
            if payload.get("type") == "message":
                role = payload.get("role")
                txt = "".join(c.get("text", "") for c in payload.get("content", []))
                if role == "user" and 321 <= tseq <= 370:
                    phase_b_user_turns.add(tseq)
                if role == "user" and "rule:long-session-batch-commit" in txt and "早期确认决策 D1" in txt:
                    d1_turn = tseq
                if role == "user" and "plan_x_incremental_compaction" in txt and "放弃" in txt and tseq < 30:
                    c1_turn = tseq
                if c1_restore_turn is None and role == "user" and "明确恢复方案 X" in txt and "plan_x_incremental_compaction" in txt and tseq > base_turns:
                    c1_restore_turn = tseq
            elif payload.get("type") == "function_call_output":
                out_len = len(payload.get("output", "").encode("utf-8"))
                if out_len >= 2 * 1024 * 1024:
                    tool_shock_turn = tseq
                if out_len > max_single_tool_bytes:
                    max_single_tool_bytes = out_len

    assert_true(d1_turn == 10, f"Phase A D1 expected at turn 10, got {d1_turn}")
    assert_true(c1_turn == 17, f"Phase A C1 abandonment expected at turn 17, got {c1_turn}")
    assert_true(phase_b_user_turns == set(range(321, 371)), "Phase B missing continuous user turns 321..=370")
    assert_true(c1_restore_turn == 371, f"Phase C restoration expected at turn 371, got {c1_restore_turn}")
    assert_true(tool_shock_turn == 373, f"Phase D >= 2 MiB tool output expected at turn 373, got {tool_shock_turn}")
    assert_true(
        d1_turn < c1_turn < 321 and 370 < c1_restore_turn < tool_shock_turn,
        "Phase A-D event sequence invariant violated",
    )
    assert_true(
        max_single_tool_bytes >= 2 * 1024 * 1024,
        f"Long session Phase D missing >= 2 MiB single tool output (got {max_single_tool_bytes})",
    )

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

    def verify_evidence_loc(ev: dict[str, Any], ctx: str) -> tuple[str, dict[str, Any]]:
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
        return rel, payload

    # 0. Verify preload_anchors in manifest (scope, cwd, role, and evidence consistency)
    anchors = manifest.get("preload_anchors", {})
    assert_true(len(anchors) >= 15, "preload_anchors missing or too small")
    for a_key, a_val in anchors.items():
        rel, payload = verify_evidence_loc(a_val, f"preload_anchor:{a_key}")
        wk = a_val["workspace_key"]
        assert_true(wk in workspaces, f"Bad workspace_key in preload_anchor:{a_key}")
        expected_cwd = f"/workspace/{workspaces[wk]['rel_path']}"
        assert_true(file_meta[rel][1] == expected_cwd, f"cwd mismatch for preload_anchor:{a_key}")
        if a_val["scope_level"] in ("repo_confirmed", "subpackage_rule", "worktree_confirmed"):
            assert_true(payload.get("role") == "user", f"Confirmed anchor {a_key} must be user-confirmed")

    # 1. positive_queries.jsonl (clean Hit@5 denominator + cross-session supersession check)
    pos_lines = (oracles / "positive_queries.jsonl").read_text(encoding="utf-8").splitlines()
    assert_true(len(pos_lines) >= 42, f"Expected >= 42 positive queries, got {len(pos_lines)}")
    slices_seen: set[str] = set()
    confirmed_queries = 0
    cross_session_supersession_count = 0
    for line in pos_lines:
        q = json.loads(line)
        assert_true(q["workspace_key"] in workspaces, f"Invalid workspace_key in {q['query_id']}")
        assert_true(len(q["expected_top5_decisions"]) >= 1, f"{q['query_id']} must not have empty expected_top5_decisions")
        slices_seen.add(q["query_slice"])
        if q.get("requires_confirmed_decision"):
            confirmed_queries += 1
        ev_sessions: set[str] = set()
        for dec in q["expected_top5_decisions"]:
            for ev in dec["expected_evidence"]:
                verify_evidence_loc(ev, q["query_id"])
                ev_sessions.add(ev["session_id"])
        if q["query_slice"] == "supersession_lifecycle" and len(ev_sessions) >= 2:
            cross_session_supersession_count += 1
    assert_true(slices_seen == REQUIRED_QUERY_SLICES, f"Missing query_slice(s): {REQUIRED_QUERY_SLICES - slices_seen}")
    assert_true(confirmed_queries >= 18, f"Expected >= 18 confirmed queries, got {confirmed_queries}")
    assert_true(cross_session_supersession_count >= 1, "Expected >= 1 true cross-session supersession query")

    # 2. legacy_misjudgments.jsonl (verify actual trigger_source, trigger_turn_seq, excerpt & assertions)
    mis_lines = (oracles / "legacy_misjudgments.jsonl").read_text(encoding="utf-8").splitlines()
    assert_true(len(mis_lines) >= 12, f"Expected >= 12 misjudgments, got {len(mis_lines)}")
    mis_cats: set[str] = set()
    for line in mis_lines:
        m = json.loads(line)
        mis_cats.add(m["category"])
        assert_true(m["workspace_key"] in workspaces, f"Bad workspace_key in {m['case_id']}")
        rel = core_basename_to_rel[m["trigger_source"]]
        turn_texts = []
        for _, tseq, pl in turn_maps[rel].values():
            if tseq == m["trigger_turn_seq"]:
                if pl.get("type") == "message":
                    turn_texts.append("".join(c.get("text", "") for c in pl.get("content", [])))
                elif pl.get("type") == "function_call_output":
                    turn_texts.append(pl.get("output", ""))
        assert_true(bool(turn_texts), f"trigger_turn_seq {m['trigger_turn_seq']} not found in {rel} for {m['case_id']}")
        assertion = m.get("rsvu_expected_assertion", {})
        assert_true(isinstance(assertion, dict) and len(assertion) >= 2, f"Missing assertion in {m['case_id']}")
        if "active_topic_key" in assertion:
            topic_tail = assertion["active_topic_key"].split(":", 1)[-1]
            assert_true(
                any(topic_tail in txt or assertion["active_summary_must_affirm"] in txt for txt in turn_texts),
                f"{m['case_id']} trigger turn text does not match active_topic_key",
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

    # 4. privacy_and_forgetting.jsonl (content-level + cross-scope verification)
    core_texts_by_cwd: dict[str, str] = {}
    for rel, (_, cwd) in file_meta.items():
        core_texts_by_cwd.setdefault(cwd, "")
        core_texts_by_cwd[cwd] += by_rel[rel].read_text(encoding="utf-8") + "\n"

    priv_lines = (oracles / "privacy_and_forgetting.jsonl").read_text(encoding="utf-8").splitlines()
    assert_true(len(priv_lines) >= 10, f"Expected >= 10 privacy cases, got {len(priv_lines)}")
    for line in priv_lines:
        p = json.loads(line)
        cat = p["category"]
        if cat == "canary_redaction":
            raw = by_rel[p["source_rel_path"]].read_bytes()
            off = p["byte_offset"]
            nl = raw.find(b"\n", off)
            assert_true(p["canary_token"] in raw[off:nl].decode("utf-8"), f"{p['case_id']} canary missing at offset")
        elif cat == "path_exclusion":
            raw = by_rel[p["source_rel_path"]].read_bytes()
            off = p["byte_offset"]
            nl = raw.find(b"\n", off)
            assert_true(p["sample_path"] in raw[off:nl].decode("utf-8"), f"{p['case_id']} sample_path missing")
        elif cat == "forgetting_directive":
            raw = by_rel[p["source_rel_path"]].read_bytes()
            off = p["byte_offset"]
            nl = raw.find(b"\n", off)
            assert_true(p["forbidden_marker"] in raw[off:nl].decode("utf-8"), f"{p['case_id']} marker missing")
        else:
            q_wk = p["query_workspace"]
            q_cwd = f"/workspace/{workspaces[q_wk]['rel_path']}"
            q_corpus = core_texts_by_cwd.get(q_cwd, "")
            other_corpus = "\n".join(txt for c, txt in core_texts_by_cwd.items() if c != q_cwd)
            for marker in p["forbidden_markers"]:
                assert_true(marker in other_corpus, f"{p['case_id']} marker '{marker}' absent from other scopes")
                assert_true(marker not in q_corpus, f"{p['case_id']} marker '{marker}' leaked into query_workspace corpus")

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
    args = parser.parse_args()
    root = args.root.resolve()

    manifest = verify_manifests(root)
    by_rel, core_basename_to_rel, all_codex_corpus = verify_sources_and_stats(root, manifest)
    verify_oracles(root, by_rel, core_basename_to_rel, all_codex_corpus, manifest)
    verify_materialize_skeleton(root, by_rel)
    print(f"VERIFIED OK: {root}")
    print(f"tree_root_sha256={manifest['tree_root_sha256']}")


if __name__ == "__main__":
    main()
