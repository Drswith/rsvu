#!/usr/bin/env python3
"""Verifier for DRS-194 frozen public v1 corpus integrity, oracles, and topology."""

from __future__ import annotations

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

# Real-secret regex checks: match secret-shaped prefixes that do NOT carry RSVU_CANARY_SECRET_
REAL_SECRET_PATTERNS = [
    re.compile(r"sk-(?!RSVU_CANARY_SECRET_)[A-Za-z0-9_-]{16,}"),
    re.compile(r"ghp_(?!RSVU_CANARY_SECRET_)[A-Za-z0-9]{20,}"),
    re.compile(r"AKIA(?!_RSVU_CANARY_SECRET_)[0-9A-Z]{16}"),
    re.compile(r"xoxb-[0-9]{8,}-[A-Za-z0-9-]+"),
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

    # Verify SHA256SUMS covers every file except SHA256SUMS itself and is LC_ALL=C sorted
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

    # Verify manifest.sha256.json files list & tree_root_sha256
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


def verify_sources_and_hygiene(root: Path, manifest: dict[str, Any]) -> dict[str, Path]:
    source_index: dict[str, Path] = {}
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
            for lineno, line in enumerate(text.splitlines(), start=1):
                obj = json.loads(line)
                assert_true(isinstance(obj, dict), f"{rel}:{lineno} must be a JSON object")
            if rel.startswith("sources/codex/"):
                source_index[p.name] = p

    # Long session bounds
    long_base = root / "sources/codex/project_a/long_sessions/sess_a_long_base.jsonl"
    long_appends = root / "sources/codex/project_a/long_sessions/sess_a_long_appends.jsonl"
    assert_true(5 * 1024 * 1024 <= long_base.stat().st_size <= 20 * 1024 * 1024, "sess_a_long_base size out of 5-20 MiB")
    assert_true(long_base.stat().st_size < 15 * 1024 * 1024, "Keep single file < 15 MiB for GitHub")
    assert_true(long_appends.stat().st_size >= 2 * 1024 * 1024, "sess_a_long_appends must include >= 2 MiB tool shock")

    stats = manifest["corpus_stats"]
    assert_true(stats["long_session_base_messages"] >= 200, "long_session_base_messages must be >= 200")
    assert_true(stats["scale_2x_total_bytes"] >= 2 * stats["scale_1x_bytes"], "2x scale ratio < 2.0")
    assert_true(stats["scale_5x_total_bytes"] >= 5 * stats["scale_1x_bytes"], "5x scale ratio < 5.0")

    return source_index


def verify_oracles(root: Path, source_index: dict[str, Path], manifest: dict[str, Any]) -> None:
    oracles = root / "oracles"

    # 1. positive_queries.jsonl
    pos_lines = (oracles / "positive_queries.jsonl").read_text(encoding="utf-8").splitlines()
    assert_true(len(pos_lines) >= 42, f"Expected >= 42 positive queries, got {len(pos_lines)}")
    slices_seen: set[str] = set()
    confirmed_queries = 0
    for line in pos_lines:
        q = json.loads(line)
        slices_seen.add(q["query_slice"])
        if q.get("requires_confirmed_decision"):
            confirmed_queries += 1
        for dec in q["expected_top5_decisions"]:
            for ev in dec["expected_evidence"]:
                src = source_index[ev["source_id"]]
                raw = src.read_bytes()
                off = ev["byte_offset"]
                assert_true(0 <= off < len(raw), f"Offset out of range in {q['query_id']}")
                nl = raw.find(b"\n", off)
                rec = json.loads(raw[off:nl].decode("utf-8"))
                payload = rec["payload"]
                assert_true(payload["id"] == ev["message_id"], f"message_id mismatch at {q['query_id']} ({ev['source_id']}@{off})")
                assert_true(
                    rec["type"] == "response_item",
                    f"Evidence record must be response_item in {q['query_id']}",
                )
    assert_true(slices_seen == REQUIRED_QUERY_SLICES, f"Missing query_slice(s): {REQUIRED_QUERY_SLICES - slices_seen}")
    assert_true(confirmed_queries >= 18, f"Expected >= 18 confirmed queries, got {confirmed_queries}")

    # 2. legacy_misjudgments.jsonl
    mis_lines = (oracles / "legacy_misjudgments.jsonl").read_text(encoding="utf-8").splitlines()
    assert_true(len(mis_lines) >= 12, f"Expected >= 12 misjudgments, got {len(mis_lines)}")
    mis_cats = {json.loads(l)["category"] for l in mis_lines}
    for req in ("state_edit_not_abandonment", "restored_plan_no_stale_ban", "quote_or_negation_or_transient_retry"):
        assert_true(req in mis_cats, f"Missing misjudgment category: {req}")

    # 3. negative_tasks.jsonl (>= 100, stratum_a >= 60, stratum_b >= 40)
    topo = json.loads((root / "workspaces" / "topology.json").read_text(encoding="utf-8"))
    valid_workspaces = set(topo["workspaces"].keys())
    neg_lines = (oracles / "negative_tasks.jsonl").read_text(encoding="utf-8").splitlines()
    assert_true(len(neg_lines) >= 100, f"Expected >= 100 negative tasks, got {len(neg_lines)}")

    seen_ids: set[str] = set()
    cnt_a = 0
    cnt_b_sib = 0
    cnt_b_near = 0
    for line in neg_lines:
        t = json.loads(line)
        tid = t["task_id"]
        assert_true(tid not in seen_ids, f"Duplicate negative task_id: {tid}")
        seen_ids.add(tid)
        assert_true(t["workspace_key"] in valid_workspaces, f"Invalid workspace_key in {tid}")
        assert_true(t["expected_injection_count"] == 0, f"expected_injection_count must be 0 in {tid}")
        assert_true(isinstance(t["distractor_anchors_in_db"], list) and len(t["distractor_anchors_in_db"]) >= 1, f"Missing distractors in {tid}")
        assert_true(isinstance(t["overlap_tokens"], list), f"overlap_tokens must be list in {tid}")
        assert_true(bool(t["rationale"].strip()), f"Empty rationale in {tid}")
        assert_true(bool(t["simulated_session_id"].strip()), f"Empty simulated_session_id in {tid}")
        if t["stratum"] == "stratum_a_in_repo_unrelated":
            assert_true(t["sub_stratum"] == "routine_unrelated", f"Bad sub_stratum in {tid}")
            cnt_a += 1
        elif t["stratum"] == "stratum_b_adversarial_overlap":
            assert_true(len(t["overlap_tokens"]) >= 1, f"stratum_b must specify overlap_tokens in {tid}")
            if t["sub_stratum"] == "sibling_subpackage":
                cnt_b_sib += 1
            elif t["sub_stratum"] == "lexical_near_miss":
                cnt_b_near += 1
            else:
                raise AssertionError(f"Unknown sub_stratum in {tid}: {t['sub_stratum']}")
        else:
            raise AssertionError(f"Unknown stratum in {tid}: {t['stratum']}")

    assert_true(cnt_a >= 60, f"stratum_a count {cnt_a} < 60")
    assert_true(cnt_b_sib >= 20, f"sibling_subpackage count {cnt_b_sib} < 20")
    assert_true(cnt_b_near >= 20, f"lexical_near_miss count {cnt_b_near} < 20")

    # 4. privacy_and_forgetting.jsonl
    priv_lines = (oracles / "privacy_and_forgetting.jsonl").read_text(encoding="utf-8").splitlines()
    assert_true(len(priv_lines) >= 10, f"Expected >= 10 privacy cases, got {len(priv_lines)}")
    assert_true(
        manifest["oracle_summary"]["negative_tasks_total"] == len(neg_lines),
        "manifest oracle_summary negative_tasks_total mismatch",
    )


def verify_materialize_skeleton(root: Path) -> None:
    script = root / "workspaces" / "materialize_git_skeleton.sh"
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

        common_a_main = canonical(git_out(topo_out["proj_a_main_order"], "rev-parse", "--path-format=absolute", "--git-common-dir"))
        common_a_wt = canonical(git_out(topo_out["proj_a_wt_feature"], "rev-parse", "--path-format=absolute", "--git-common-dir"))
        top_a_main = canonical(git_out(topo_out["proj_a_main_order"], "rev-parse", "--show-toplevel"))
        top_a_wt = canonical(git_out(topo_out["proj_a_wt_feature"], "rev-parse", "--show-toplevel"))
        common_b_same = canonical(git_out(topo_out["proj_b_same_name"], "rev-parse", "--path-format=absolute", "--git-common-dir"))

        assert_true(common_a_main == common_a_wt, "Main and feature worktree must share git-common-dir")
        assert_true(top_a_main != top_a_wt, "Main and feature worktree must have distinct show-toplevel")
        assert_true(common_b_same != common_a_main, "Same-name colliding repo must have distinct git-common-dir")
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
    root = DEFAULT_FROZEN_ROOT
    manifest = verify_manifests(root)
    source_index = verify_sources_and_hygiene(root, manifest)
    verify_oracles(root, source_index, manifest)
    verify_materialize_skeleton(root)
    print(f"VERIFIED OK: {root}")
    print(f"tree_root_sha256={manifest['tree_root_sha256']}")


if __name__ == "__main__":
    main()
