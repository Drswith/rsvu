#!/usr/bin/env python3
"""Regression tests for scripts/frozen/* (isolated temp dirs only; zero repo/home mutations)."""

from __future__ import annotations

import contextlib
import hashlib
import io
import json
import os
import shutil
import stat
import subprocess
import sys
import tempfile
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parents[1]
PUBLIC_FROZEN = REPO_ROOT / "fixtures" / "frozen" / "v1"

sys.path.insert(0, str(SCRIPT_DIR))
import generate_public_v1 as generator  # noqa: E402
import verify_frozen_v1 as verifier  # noqa: E402


def assert_raises_assertion(fn: object, desc: str, expected_substr: str = "") -> None:
    try:
        fn()  # type: ignore[operator]
    except AssertionError as exc:
        if expected_substr:
            assert expected_substr in str(exc), f"{desc}: expected '{expected_substr}' in '{exc}'"
        return
    raise AssertionError(f"Expected AssertionError for counterexample: {desc}")


def _rewrite_copy_hashes(root: Path) -> None:
    """Recompute manifest.sha256.json and SHA256SUMS inside a temp copy only."""
    man_path = root / "manifest.sha256.json"
    man = json.loads(man_path.read_text(encoding="utf-8"))
    tree_hasher = hashlib.sha256()
    for entry in man["files"]:
        rel = entry["rel_path"]
        raw = (root / rel).read_bytes()
        digest = hashlib.sha256(raw).hexdigest()
        entry["sha256"] = digest
        entry["byte_size"] = len(raw)
        entry["line_count"] = raw.count(b"\n")
        tree_hasher.update(f"{rel}\0{digest}\0{len(raw)}\n".encode("utf-8"))
    man["tree_root_sha256"] = tree_hasher.hexdigest()
    man_path.write_text(json.dumps(man, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")

    sum_files = sorted(
        [
            p.relative_to(root).as_posix()
            for p in root.rglob("*")
            if p.is_file() and p.relative_to(root).as_posix() != "SHA256SUMS"
        ],
        key=lambda s: s.encode("utf-8"),
    )
    lines = []
    for rel in sum_files:
        d = hashlib.sha256((root / rel).read_bytes()).hexdigest()
        lines.append(f"{d}  {rel}\n")
    (root / "SHA256SUMS").write_bytes("".join(lines).encode("utf-8"))


def test_generate_public_safety(tmp: Path) -> None:
    gen = SCRIPT_DIR / "generate_public_v1.py"

    # 1. Refuses arbitrary non-empty dir even with --force
    arbitrary = tmp / "arbitrary_dir"
    arbitrary.mkdir()
    (arbitrary / "keep.txt").write_text("precious", encoding="utf-8")
    r_arb = subprocess.run(
        ["python3", "-B", str(gen), "--out", str(arbitrary), "--force"],
        capture_output=True,
        text=True,
    )
    assert r_arb.returncode != 0 and "Refusing --force on unverified/unrecognized directory" in r_arb.stderr
    assert (arbitrary / "keep.txt").read_text(encoding="utf-8") == "precious"

    # 2. Refuses symlink --out
    sym = tmp / "sym_out"
    sym.symlink_to(arbitrary)
    r_sym = subprocess.run(
        ["python3", "-B", str(gen), "--out", str(sym), "--force"],
        capture_output=True,
        text=True,
    )
    assert r_sym.returncode != 0 and "Refusing symlink --out path" in r_sym.stderr

    # 3. Refuses --force on a copied v1 corpus containing extra unlisted file
    dirty_v1 = tmp / "dirty_v1"
    shutil.copytree(PUBLIC_FROZEN, dirty_v1)
    (dirty_v1 / "extra_unlisted.txt").write_text("user_note", encoding="utf-8")
    r_dirty = subprocess.run(
        ["python3", "-B", str(gen), "--out", str(dirty_v1), "--force"],
        capture_output=True,
        text=True,
    )
    assert r_dirty.returncode != 0 and "Refusing --force on unverified/unrecognized directory" in r_dirty.stderr
    assert (dirty_v1 / "extra_unlisted.txt").read_text(encoding="utf-8") == "user_note"

    # 4. P0-01: Nested sources/SHA256SUMS MUST be rejected by both verify_manifests and generate_public --force
    nested_sums_v1 = tmp / "nested_sums_v1"
    shutil.copytree(PUBLIC_FROZEN, nested_sums_v1)
    (nested_sums_v1 / "sources/SHA256SUMS").write_text("deadbeef  unlisted\n", encoding="utf-8")
    assert_raises_assertion(
        lambda: verifier.verify_manifests(nested_sums_v1),
        "Nested sources/SHA256SUMS must enter actual_files",
        "SHA256SUMS file set or sort order mismatch",
    )
    r_nested = subprocess.run(
        ["python3", "-B", str(gen), "--out", str(nested_sums_v1), "--force"],
        capture_output=True,
        text=True,
    )
    assert r_nested.returncode != 0 and "Refusing --force on unverified/unrecognized directory" in r_nested.stderr
    assert (nested_sums_v1 / "sources/SHA256SUMS").read_text(encoding="utf-8") == "deadbeef  unlisted\n"

    # 5. P0-01: Multi-hardlinked file (st_nlink > 1) MUST be rejected by --force
    hardlink_v1 = tmp / "hardlink_v1"
    shutil.copytree(PUBLIC_FROZEN, hardlink_v1)
    ext_link = tmp / "external_hardlink_copy.json"
    os.link(hardlink_v1 / "workspaces/topology.json", ext_link)
    r_hl = subprocess.run(
        ["python3", "-B", str(gen), "--out", str(hardlink_v1), "--force"],
        capture_output=True,
        text=True,
    )
    assert r_hl.returncode != 0 and "Refusing --force on unverified/unrecognized directory" in r_hl.stderr
    assert ext_link.stat().st_nlink == 2

    # 6. P0-01: Recognition MUST NOT execute target's workspaces/materialize_git_skeleton.sh
    hooked_v1 = tmp / "hooked_v1"
    shutil.copytree(PUBLIC_FROZEN, hooked_v1)
    sentinel = tmp / "recognition_executed_materialize.txt"
    skel_path = hooked_v1 / "workspaces/materialize_git_skeleton.sh"
    skel_path.write_text(f"#!/usr/bin/env bash\ntouch '{sentinel}'\n", encoding="utf-8")
    os.chmod(skel_path, 0o755)
    _rewrite_copy_hashes(hooked_v1)
    subprocess.run(
        ["python3", "-B", str(gen), "--out", str(hooked_v1), "--force"],
        check=True,
        capture_output=True,
        text=True,
    )
    assert not sentinel.exists(), "is_recognized_frozen_corpus must not execute target materialize_git_skeleton.sh"
    subprocess.run(
        ["python3", "-B", str(SCRIPT_DIR / "verify_frozen_v1.py"), "--root", str(hooked_v1)],
        check=True,
        capture_output=True,
    )

    # 7. P0-01: Backup cleanup failure after successful swap emits WARNING without rolling back new corpus
    bak_fail_v1 = tmp / "bak_fail_v1"
    shutil.copytree(PUBLIC_FROZEN, bak_fail_v1)
    orig_rmtree = generator.shutil.rmtree
    orig_argv = sys.argv[:]

    def fail_bak_rmtree(path: object, *a: object, **kw: object) -> None:
        if ".rsvu_pub_bak_" in str(path):
            raise OSError("simulated backup removal permission failure")
        return orig_rmtree(path, *a, **kw)  # type: ignore[arg-type]

    captured_out = io.StringIO()
    captured_err = io.StringIO()
    try:
        generator.shutil.rmtree = fail_bak_rmtree  # type: ignore[assignment]
        sys.argv = ["generate_public_v1.py", "--out", str(bak_fail_v1), "--force"]
        with contextlib.redirect_stdout(captured_out), contextlib.redirect_stderr(captured_err):
            generator.main()
    finally:
        generator.shutil.rmtree = orig_rmtree  # type: ignore[assignment]
        sys.argv = orig_argv
    # New corpus remains valid on disk, warning emitted cleanly on stderr, and orphan backup holder exists in tmp
    assert "WARNING: New corpus published" in captured_err.getvalue()
    verifier.verify_manifests(bak_fail_v1)
    assert any(p.name.startswith(".rsvu_pub_bak_") for p in tmp.iterdir())


def test_freeze_private_hardening(tmp: Path) -> None:
    freeze = SCRIPT_DIR / "freeze_private_v1.sh"
    parent = tmp / "priv_parent"
    parent.mkdir(mode=0o755)
    os.chmod(parent, 0o755)

    # Synthetic index with nested idx/manifest.sha256.json and idx/SHA256SUMS
    syn_deja = tmp / "syn_deja/index-v114.db"
    (syn_deja / "idx").mkdir(parents=True)
    (syn_deja / "manifest.gob").write_bytes(b"gobdata")
    (syn_deja / "idx/manifest.sha256.json").write_text('{"nested":true}\n', encoding="utf-8")
    (syn_deja / "idx/SHA256SUMS").write_text("deadbeef  dummy\n", encoding="utf-8")
    (tmp / "syn_deja/index-v114.db.coord").write_bytes(b"sidecar")

    # 1. P1-02: 207-byte valid session padded with 5 MiB trailing whitespace MUST fail long-session size gate
    ws_pad = tmp / "codex_ws_pad"
    ws_pad.mkdir()
    short_msg = (
        '{"type":"session_meta","payload":{"session_id":"s-pad","cwd":"/Users/u/p"}}\n'
        '{"type":"response_item","payload":{"type":"message","id":"m1","role":"user","content":[{"type":"input_text","text":"short"}]}}\n'
    )
    (ws_pad / "padded.jsonl").write_text(short_msg + (" " * (5 * 1024 * 1024)), encoding="utf-8")
    r_pad = subprocess.run(
        ["bash", str(freeze)],
        env=dict(os.environ, DEJA_INDEX_SRC=str(syn_deja), CODEX_SESSIONS_SRC=str(ws_pad), RSVU_PRIVATE_BENCH_DIR=str(parent / "out_pad")),
        capture_output=True,
        text=True,
    )
    assert r_pad.returncode != 0 and "No valid published long Codex session" in r_pad.stderr
    assert not (parent / "out_pad").exists()
    assert stat.S_IMODE(parent.stat().st_mode) == 0o755

    # 2. P1-02 independent structure check: >= 5 MiB valid message PLUS one malformed message MUST fail structural validation
    big_text = "ok_payload_" + ("A" * (5 * 1024 * 1024 + 4096))
    bad_struct = tmp / "codex_bad_struct"
    bad_struct.mkdir()
    (bad_struct / "bad_struct.jsonl").write_text(
        '{"type":"session_meta","payload":{"session_id":"s-bad-struct","cwd":"/Users/u/p"}}\n'
        + json.dumps({
            "type": "response_item",
            "payload": {"type": "message", "id": "m_big", "role": "user", "content": [{"type": "input_text", "text": big_text}]},
        }) + "\n"
        + json.dumps({
            "type": "response_item",
            "payload": {"type": "message", "id": "m_bad_block", "role": "user", "content": [{"type": "unknown_block", "text": "x"}]},
        }) + "\n",
        encoding="utf-8",
    )
    r_bad = subprocess.run(
        ["bash", str(freeze)],
        env=dict(os.environ, DEJA_INDEX_SRC=str(syn_deja), CODEX_SESSIONS_SRC=str(bad_struct), RSVU_PRIVATE_BENCH_DIR=str(parent / "out_bad")),
        capture_output=True,
        text=True,
    )
    assert r_bad.returncode != 0 and "passed structural validation" in r_bad.stderr
    assert not (parent / "out_bad").exists()

    # 3. P1-01/P1-02/P1-03/P1-04: 3 short sessions BEFORE 1 long session + camelCase keys + non-str scalars + nested JSON in message + safe telemetry + full mode walk
    rich_codex = tmp / "codex_rich"
    rich_codex.mkdir()
    for i in range(3):
        (rich_codex / f"short_{i}.jsonl").write_text(
            f'{{"type":"session_meta","payload":{{"session_id":"s-short-{i}","cwd":"/Users/u/p"}}}}\n'
            + json.dumps({
                "type": "response_item",
                "payload": {"type": "message", "id": f"ms-{i}", "role": "user", "content": [{"type": "input_text", "text": f"short msg {i}" * 20}]},
            }) + "\n",
            encoding="utf-8",
        )

    args_json = json.dumps({"cmd": "echo", "password": "plain_marker_in_args"})
    nested_msg_json = json.dumps({"dbPassword": "plain_nested_msg_pwd", "authHeader": "plain_auth_hdr", "input_tokens": 99})
    (rich_codex / "long_valid.jsonl").write_text(
        json.dumps({
            "type": "session_meta",
            "payload": {
                "session_id": "s-good",
                "cwd": "/Users/alice/proj",
                "api_key": "plain_key_val",
                "apiKey": "plain_camel_key",
                "clientSecret": "plain_camel_secret",
                "accessToken": "plain_camel_tok",
                "secretPort": 8443,
                "hasToken": True,
                "author": "codex_user",
                "input_tokens": 120,
                "last_token_usage": {"total_tokens": 200},
            },
        }) + "\n"
        + json.dumps({
            "type": "response_item",
            "payload": {
                "type": "message",
                "id": "m1",
                "role": "user",
                "content": [
                    {"type": "input_text", "text": big_text},
                    {"type": "input_text", "text": nested_msg_json},
                ],
                "password": "plain_marker_value",
                "token": "[REDACTED_FAKE] plain_sneaky_val",
            },
        }) + "\n"
        + json.dumps({
            "type": "response_item",
            "payload": {"type": "function_call", "id": "c1", "name": "exec_command", "call_id": "c1", "arguments": args_json},
        }) + "\n"
        + json.dumps({
            "type": "response_item",
            "payload": {
                "type": "function_call_output",
                "id": "fco1",
                "name": "mcp_tool",
                "namespace": "demo",
                "output": [{"type": "input_text", "text": "ok"}],
            },
        }) + "\n"
        + json.dumps({
            "type": "response_item",
            "payload": {
                "type": "custom_tool_call",
                "id": "ctc1",
                "call_id": "ctc1",
                "name": "apply_patch",
                "input": json.dumps({"api_key": "plain_ctc_key"}),
            },
        }) + "\n"
        + json.dumps({
            "type": "response_item",
            "payload": {
                "type": "custom_tool_call_output",
                "id": "ctco1",
                "call_id": "ctco1",
                "output": json.dumps({"secret": "plain_ctco_secret"}),
            },
        }) + "\n"
        + json.dumps({
            "type": "response_item",
            "payload": {
                "type": "reasoning",
                "id": "rs1",
                "summary": [{"type": "summary_text", "text": "reason step"}],
                "encrypted_content": "opaque_blob",
            },
        }) + "\n"
        + json.dumps({
            "type": "response_item",
            "payload": {"type": "agent_message", "id": "am1", "content": [{"type": "input_text", "text": "done"}]},
        }) + "\n",
        encoding="utf-8",
    )

    out_good = parent / "out_good"
    subprocess.run(
        ["bash", str(freeze)],
        env=dict(os.environ, DEJA_INDEX_SRC=str(syn_deja), CODEX_SESSIONS_SRC=str(rich_codex), RSVU_PRIVATE_BENCH_DIR=str(out_good)),
        check=True,
        capture_output=True,
        text=True,
    )
    assert stat.S_IMODE(parent.stat().st_mode) == 0o755
    assert stat.S_IMODE(out_good.stat().st_mode) == 0o500

    # Walk full tree to assert 0500 dirs / 0400 files (0500 for materialize_git_skeleton.sh)
    for dirpath, _, filenames in os.walk(out_good):
        dp = Path(dirpath)
        assert stat.S_IMODE(dp.stat().st_mode) == 0o500, f"Dir {dp} mode != 0500"
        for fn in filenames:
            fp = dp / fn
            expected_mode = 0o500 if fp.relative_to(out_good).as_posix() == "workspaces/materialize_git_skeleton.sh" else 0o400
            assert stat.S_IMODE(fp.stat().st_mode) == expected_mode, f"File {fp} mode mismatch"

    sess_txt = (out_good / "real_codex_sessions/session_01.jsonl").read_text(encoding="utf-8")
    for leaked in (
        "plain_marker_value",
        "plain_sneaky_val",
        "plain_marker_in_args",
        "plain_key_val",
        "plain_camel_key",
        "plain_camel_secret",
        "plain_camel_tok",
        "plain_nested_msg_pwd",
        "plain_auth_hdr",
        "plain_ctc_key",
        "plain_ctco_secret",
        "/Users/alice",
        "8443",
    ):
        assert leaked not in sess_txt, f"Leaked value survived redaction: {leaked}"
    first_meta = json.loads(sess_txt.splitlines()[0])["payload"]
    assert first_meta["hasToken"] == "[REDACTED_FIELD]"
    assert first_meta["secretPort"] == "[REDACTED_FIELD]"
    assert first_meta["input_tokens"] == 120
    assert first_meta["last_token_usage"]["total_tokens"] == 200
    assert first_meta["author"] == "codex_user"

    man = json.loads((out_good / "manifest.sha256.json").read_text(encoding="utf-8"))
    assert man["privacy_status"]["index_v114_copy"]["sanitized"] is False
    assert man["privacy_status"]["codex_replay_corpus"]["sanitized"] is True
    assert man["privacy_status"]["codex_replay_corpus"]["sessions"][0]["published_bytes"] >= 5 * 1024 * 1024
    man_rels = {f["rel_path"] for f in man["files"]}
    assert "index-v114.db/idx/manifest.sha256.json" in man_rels
    assert "index-v114.db/idx/SHA256SUMS" in man_rels
    assert "index-v114.db/idx/SHA256SUMS" in (out_good / "SHA256SUMS").read_text(encoding="utf-8")

    # 4. P1-01: Pre-existing target (even empty dir) MUST be refused non-destructively
    pre_empty = parent / "pre_empty"
    pre_empty.mkdir(mode=0o700)
    r_exists = subprocess.run(
        ["bash", str(freeze)],
        env=dict(os.environ, DEJA_INDEX_SRC=str(syn_deja), CODEX_SESSIONS_SRC=str(rich_codex), RSVU_PRIVATE_BENCH_DIR=str(pre_empty)),
        capture_output=True,
        text=True,
    )
    assert r_exists.returncode != 0 and "Target already exists" in r_exists.stderr
    assert pre_empty.exists() and not any(pre_empty.iterdir())
    assert not any(p.name.startswith(".rsvu-private-stage.") for p in parent.iterdir())

    # 5. P1-04: Symlink inside DEJA_INDEX_SRC must be rejected with clean stderr
    sym_deja = tmp / "sym_deja/index-v114.db"
    sym_deja.mkdir(parents=True)
    (sym_deja / "manifest.gob").write_bytes(b"x")
    (sym_deja / "bad_link").symlink_to(tmp / "nowhere")
    r_symlinks = subprocess.run(
        ["bash", str(freeze)],
        env=dict(os.environ, DEJA_INDEX_SRC=str(sym_deja), CODEX_SESSIONS_SRC=str(rich_codex), RSVU_PRIVATE_BENCH_DIR=str(parent / "out_sym")),
        capture_output=True,
        text=True,
    )
    assert r_symlinks.returncode != 0 and "Unsupported symlink inside DEJA_INDEX_SRC" in r_symlinks.stderr


def test_verifier_counterexamples(tmp: Path) -> None:
    copy_v1 = tmp / "v1_mut"
    shutil.copytree(PUBLIC_FROZEN, copy_v1)

    manifest = verifier.verify_manifests(copy_v1)
    by_rel, core_map, corpus_txt = verifier.verify_sources_and_stats(copy_v1, manifest)
    verifier.verify_oracles(copy_v1, by_rel, core_map, corpus_txt, manifest)

    # Counterexample 1a (P2-01): Equal-byte-length mutation in Phase B assistant text -> must fail sequence/text check (NOT stats)
    app_path = copy_v1 / "sources/codex/project_a/long_sessions/sess_a_long_appends.jsonl"
    orig_app = app_path.read_text(encoding="utf-8")
    mut_same_len = orig_app.replace("第 321 轮常规修改完成", "第 321 轮常规篡改完成", 1)
    assert len(mut_same_len.encode("utf-8")) == len(orig_app.encode("utf-8"))
    app_path.write_text(mut_same_len, encoding="utf-8")
    assert_raises_assertion(
        lambda: verifier.verify_sources_and_stats(copy_v1, manifest),
        "Equal-byte Phase B assistant text mutation",
        "Phase B assistant text mismatch at turn 321",
    )
    app_path.write_text(orig_app, encoding="utf-8")

    # Counterexample 1b (P2-01): Replace turn 321 assistant with equal-byte function_call -> hits strict turn sequence lock
    lines_app = orig_app.splitlines()
    orig_l1_len = len(lines_app[1].encode("utf-8"))
    base_fc_obj = {
        "timestamp": "2026-12-10T12:00:00Z",
        "type": "response_item",
        "payload": {"type": "function_call", "id": "fc-extra-b", "name": "exec_command", "call_id": "call-extra-b", "arguments": ""},
    }
    pad_len = orig_l1_len - len(json.dumps(base_fc_obj, separators=(",", ":")).encode("utf-8"))
    base_fc_obj["payload"]["arguments"] = "x" * pad_len  # type: ignore[index]
    extra_fc = json.dumps(base_fc_obj, separators=(",", ":"))
    assert len(extra_fc.encode("utf-8")) == orig_l1_len
    mut_manifest = json.loads(json.dumps(manifest))
    app_path.write_text("\n".join([lines_app[0], extra_fc] + lines_app[2:]) + "\n", encoding="utf-8")
    assert_raises_assertion(
        lambda: verifier.verify_sources_and_stats(copy_v1, mut_manifest),
        "Extra function_call inside Phase B",
        "Phase B turn 321 must contain strictly [user, assistant]",
    )
    app_path.write_text(orig_app, encoding="utf-8")

    # Counterexample 2a (P2-02): POS-043 missing final restore evidence -> must reject
    pos_path = copy_v1 / "oracles/positive_queries.jsonl"
    orig_pos = pos_path.read_text(encoding="utf-8")
    pos_rows = [json.loads(l) for l in orig_pos.splitlines()]
    pos_rows[-1]["expected_top5_decisions"][0]["expected_evidence"] = pos_rows[-1]["expected_top5_decisions"][0]["expected_evidence"][:2]
    pos_path.write_text("\n".join(json.dumps(r, ensure_ascii=False) for r in pos_rows) + "\n", encoding="utf-8")
    assert_raises_assertion(
        lambda: verifier.verify_oracles(copy_v1, by_rel, core_map, corpus_txt, manifest),
        "POS-043 missing final restore evidence",
        "POS-043 must span >= 3 distinct sessions",
    )
    # POS-043 segment 0 swapped to a different topic -> must reject cross-topic chain
    pos_rows = [json.loads(l) for l in orig_pos.splitlines()]
    pos_rows[-1]["expected_top5_decisions"][0]["expected_evidence"][0] = pos_rows[0]["expected_top5_decisions"][0]["expected_evidence"][0]
    pos_path.write_text("\n".join(json.dumps(r, ensure_ascii=False) for r in pos_rows) + "\n", encoding="utf-8")
    assert_raises_assertion(
        lambda: verifier.verify_oracles(copy_v1, by_rel, core_map, corpus_txt, manifest),
        "POS-043 initial evidence switched to wrong topic",
        "Segment 0 of POS-043 missing topic",
    )
    pos_path.write_text(orig_pos, encoding="utf-8")

    # Counterexample 2b (P2-02): Cross-worktree non-repo-level decision (downgrading anchor from repo_confirmed to worktree_local_inferred)
    mut_man_scope = json.loads(json.dumps(manifest))
    mut_man_scope["preload_anchors"]["rule:no-panic-prod"]["scope_level"] = "worktree_local_inferred"
    assert_raises_assertion(
        lambda: verifier.verify_oracles(copy_v1, by_rel, core_map, corpus_txt, mut_man_scope),
        "Cross-worktree query referencing non-repo_confirmed anchor",
        "Scope mismatch in POS-013",
    )

    # Counterexample 2c (P2-02): POS-001 pointing to unrelated scratch_non_git -> must reject
    pos_rows = [json.loads(l) for l in orig_pos.splitlines()]
    pos_rows[0]["workspace_key"] = "scratch_non_git"
    pos_path.write_text("\n".join(json.dumps(r, ensure_ascii=False) for r in pos_rows) + "\n", encoding="utf-8")
    assert_raises_assertion(
        lambda: verifier.verify_oracles(copy_v1, by_rel, core_map, corpus_txt, manifest),
        "POS-001 scope mismatch",
        "Scope mismatch in POS-001",
    )
    pos_path.write_text(orig_pos, encoding="utf-8")

    # Counterexample 3a & 3b (P2-02): MIS-001 independent mutations (excerpt only vs assertion only)
    mis_path = copy_v1 / "oracles/legacy_misjudgments.jsonl"
    orig_mis = mis_path.read_text(encoding="utf-8")
    mis_rows = [json.loads(l) for l in orig_mis.splitlines()]
    mis_rows[0]["raw_input_excerpt"] = "完全无关的假摘录"
    mis_path.write_text("\n".join(json.dumps(r, ensure_ascii=False) for r in mis_rows) + "\n", encoding="utf-8")
    assert_raises_assertion(
        lambda: verifier.verify_oracles(copy_v1, by_rel, core_map, corpus_txt, manifest),
        "MIS-001 excerpt-only mutation",
        "CJK bigram overlap",
    )
    mis_rows = [json.loads(l) for l in orig_mis.splitlines()]
    mis_rows[0]["rsvu_expected_assertion"]["must_not_emit_hook_reminder"] = False
    mis_path.write_text("\n".join(json.dumps(r, ensure_ascii=False) for r in mis_rows) + "\n", encoding="utf-8")
    assert_raises_assertion(
        lambda: verifier.verify_oracles(copy_v1, by_rel, core_map, corpus_txt, manifest),
        "MIS-001 assertion-only mutation",
        "must forbid hook reminder",
    )
    mis_path.write_text(orig_mis, encoding="utf-8")

    # Counterexample 4a & 4b (P2-02): PRIV-001 off-by-1 offset and PRIV-011 wrong-source cross-worktree isolation
    priv_path = copy_v1 / "oracles/privacy_and_forgetting.jsonl"
    orig_priv = priv_path.read_text(encoding="utf-8")
    priv_rows = [json.loads(l) for l in orig_priv.splitlines()]
    priv_rows[0]["byte_offset"] += 1
    priv_path.write_text("\n".join(json.dumps(r, ensure_ascii=False) for r in priv_rows) + "\n", encoding="utf-8")
    assert_raises_assertion(
        lambda: verifier.verify_oracles(copy_v1, by_rel, core_map, corpus_txt, manifest),
        "PRIV-001 off-by-1 byte_offset",
        "is not a valid line start",
    )
    priv_rows = [json.loads(l) for l in orig_priv.splitlines()]
    for row in priv_rows:
        if row["case_id"] == "PRIV-011":
            row["forbidden_markers"] = ["rule:webhook-hmac-sha256"]  # belongs to repo_beta, NOT sibling worktree of repo_alpha
    priv_path.write_text("\n".join(json.dumps(r, ensure_ascii=False) for r in priv_rows) + "\n", encoding="utf-8")
    assert_raises_assertion(
        lambda: verifier.verify_oracles(copy_v1, by_rel, core_map, corpus_txt, manifest),
        "PRIV-011 cross_worktree_local_isolation sourced from wrong repo",
        "missing from expected source scope (cross_worktree_local_isolation)",
    )
    priv_path.write_text(orig_priv, encoding="utf-8")


def main() -> None:
    with tempfile.TemporaryDirectory(prefix="rsvu_regression_") as tmp:
        t = Path(tmp)
        try:
            test_generate_public_safety(t)
            test_freeze_private_hardening(t)
            test_verifier_counterexamples(t)
        finally:
            subprocess.run(["chmod", "-R", "u+rwx", str(t)], check=False)
    print("ALL ROUND-4 REGRESSION TESTS PASSED")


if __name__ == "__main__":
    main()
