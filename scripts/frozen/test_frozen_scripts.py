#!/usr/bin/env python3
"""Regression tests for scripts/frozen/* (isolated temp dirs only; zero repo/home mutations)."""

from __future__ import annotations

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
import verify_frozen_v1 as verifier  # noqa: E402


def assert_raises_assertion(fn: object, desc: str) -> None:
    try:
        fn()  # type: ignore[operator]
    except AssertionError:
        return
    raise AssertionError(f"Expected AssertionError for counterexample: {desc}")


def test_generate_public_safety(tmp: Path) -> None:
    gen = SCRIPT_DIR / "generate_public_v1.py"

    # 1. Refuses arbitrary non-empty dir even with --force
    arbitrary = tmp / "arbitrary_dir"
    arbitrary.mkdir()
    (arbitrary / "keep.txt").write_text("precious", encoding="utf-8")
    r_arb = subprocess.run(
        ["python3", str(gen), "--out", str(arbitrary), "--force"],
        capture_output=True,
        text=True,
    )
    assert r_arb.returncode != 0, "Must refuse --force on arbitrary non-empty dir"
    assert (arbitrary / "keep.txt").read_text(encoding="utf-8") == "precious"

    # 2. Refuses symlink --out
    sym = tmp / "sym_out"
    sym.symlink_to(arbitrary)
    r_sym = subprocess.run(
        ["python3", str(gen), "--out", str(sym), "--force"],
        capture_output=True,
        text=True,
    )
    assert r_sym.returncode != 0, "Must refuse symlink --out"

    # 3. Refuses --force on a copied v1 corpus containing ONE extra unlisted file (leaving file untouched)
    dirty_v1 = tmp / "dirty_v1"
    shutil.copytree(PUBLIC_FROZEN, dirty_v1)
    (dirty_v1 / "extra_unlisted.txt").write_text("user_note", encoding="utf-8")
    r_dirty = subprocess.run(
        ["python3", str(gen), "--out", str(dirty_v1), "--force"],
        capture_output=True,
        text=True,
    )
    assert r_dirty.returncode != 0, "Must refuse --force when corpus has extra unlisted file"
    assert (dirty_v1 / "extra_unlisted.txt").read_text(encoding="utf-8") == "user_note"

    # 4. Succeeds on intact verified v1 copy with --force
    clean_v1 = tmp / "clean_v1"
    shutil.copytree(PUBLIC_FROZEN, clean_v1)
    subprocess.run(["python3", str(gen), "--out", str(clean_v1), "--force"], check=True, capture_output=True)
    subprocess.run(["python3", str(SCRIPT_DIR / "verify_frozen_v1.py"), "--root", str(clean_v1)], check=True, capture_output=True)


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

    # 1. P1-02: 207-byte valid session padded with 5 MiB trailing whitespace MUST fail default 5 MiB long-session gate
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
    assert r_pad.returncode != 0, "Must reject 207B message padded with 5 MiB whitespace"
    assert not (parent / "out_pad").exists()
    assert stat.S_IMODE(parent.stat().st_mode) == 0o755

    # 2. P1-02: 5 MiB non-message event + malformed message missing role/content MUST fail
    bad_msg = tmp / "codex_bad_msg"
    bad_msg.mkdir()
    big_event = json.dumps({"type": "event_msg", "payload": {"type": "filler", "blob": "x" * (5 * 1024 * 1024)}})
    (bad_msg / "bad.jsonl").write_text(
        '{"type":"session_meta","payload":{"session_id":"s-bad","cwd":"/Users/u/p"}}\n'
        + big_event + "\n"
        + '{"type":"response_item","payload":{"type":"message","id":"m1"}}\n',
        encoding="utf-8",
    )
    r_bad = subprocess.run(
        ["bash", str(freeze)],
        env=dict(os.environ, DEJA_INDEX_SRC=str(syn_deja), CODEX_SESSIONS_SRC=str(bad_msg), RSVU_PRIVATE_BENCH_DIR=str(parent / "out_bad")),
        capture_output=True,
        text=True,
    )
    assert r_bad.returncode != 0, "Must reject malformed message missing role/content"
    assert not (parent / "out_bad").exists()

    # 3. P1-03 + P1-04: Valid 5 MiB response_item with password field + nested JSON args + nested index manifests
    good_codex = tmp / "codex_good"
    good_codex.mkdir()
    big_text = "ok_payload_" + ("A" * (5 * 1024 * 1024 + 4096))
    args_json = json.dumps({"cmd": "echo", "password": "plain_marker_in_args"})
    (good_codex / "good.jsonl").write_text(
        '{"type":"session_meta","payload":{"session_id":"s-good","cwd":"/Users/alice/proj","api_key":"plain_key_val"}}\n'
        + json.dumps({
            "type": "response_item",
            "payload": {
                "type": "message",
                "id": "m1",
                "role": "user",
                "content": [{"type": "input_text", "text": big_text}],
                "password": "plain_marker_value",
                "token": "[REDACTED_FAKE] plain_sneaky_val",
            },
        }) + "\n"
        + json.dumps({
            "type": "response_item",
            "payload": {
                "type": "function_call",
                "id": "c1",
                "name": "exec_command",
                "call_id": "c1",
                "arguments": args_json,
            },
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
                "summary": [],
                "encrypted_content": "opaque_blob",
            },
        }) + "\n"
        + json.dumps({
            "type": "response_item",
            "payload": {
                "type": "agent_message",
                "id": "am1",
                "content": [{"type": "output_text", "text": "done"}],
            },
        }) + "\n",
        encoding="utf-8",
    )
    out_good = parent / "out_good"
    subprocess.run(
        ["bash", str(freeze)],
        env=dict(os.environ, DEJA_INDEX_SRC=str(syn_deja), CODEX_SESSIONS_SRC=str(good_codex), RSVU_PRIVATE_BENCH_DIR=str(out_good)),
        check=True,
        capture_output=True,
        text=True,
    )
    assert stat.S_IMODE(parent.stat().st_mode) == 0o755
    assert stat.S_IMODE(out_good.stat().st_mode) == 0o500
    sess_txt = (out_good / "real_codex_sessions/session_01.jsonl").read_text(encoding="utf-8")
    assert "plain_marker_value" not in sess_txt
    assert "plain_sneaky_val" not in sess_txt
    assert "plain_marker_in_args" not in sess_txt
    assert "plain_key_val" not in sess_txt
    assert "plain_ctc_key" not in sess_txt
    assert "plain_ctco_secret" not in sess_txt
    assert "/Users/alice" not in sess_txt

    man = json.loads((out_good / "manifest.sha256.json").read_text(encoding="utf-8"))
    assert man["privacy_status"]["index_v114_copy"]["sanitized"] is False
    assert man["privacy_status"]["codex_replay_corpus"]["sanitized"] is True
    assert man["privacy_status"]["codex_replay_corpus"]["redaction_rule_version"] == "private-sanitize-v1"
    man_rels = {f["rel_path"] for f in man["files"]}
    assert "index-v114.db/idx/manifest.sha256.json" in man_rels
    assert "index-v114.db/idx/SHA256SUMS" in man_rels
    sums_txt = (out_good / "SHA256SUMS").read_text(encoding="utf-8")
    assert "index-v114.db/idx/SHA256SUMS" in sums_txt

    # 4. P1-04: Symlink inside DEJA_INDEX_SRC must be rejected
    sym_deja = tmp / "sym_deja/index-v114.db"
    sym_deja.mkdir(parents=True)
    (sym_deja / "manifest.gob").write_bytes(b"x")
    (sym_deja / "bad_link").symlink_to(tmp / "nowhere")
    r_symlinks = subprocess.run(
        ["bash", str(freeze)],
        env=dict(os.environ, DEJA_INDEX_SRC=str(sym_deja), CODEX_SESSIONS_SRC=str(good_codex), RSVU_PRIVATE_BENCH_DIR=str(parent / "out_sym")),
        capture_output=True,
        text=True,
    )
    assert r_symlinks.returncode != 0, "Must reject symlink inside DEJA_INDEX_SRC"


def test_verifier_counterexamples(tmp: Path) -> None:
    # Copy frozen v1 into temp dir and test in-memory/temp counterexamples for P2-01 & P2-02
    copy_v1 = tmp / "v1_mut"
    shutil.copytree(PUBLIC_FROZEN, copy_v1)

    manifest = verifier.verify_manifests(copy_v1)
    by_rel, core_map, corpus_txt = verifier.verify_sources_and_stats(copy_v1, manifest)
    verifier.verify_oracles(copy_v1, by_rel, core_map, corpus_txt, manifest)

    # Counterexample 1 (P2-01): Mutate a Phase B assistant message text -> verify_sources_and_stats must reject
    app_path = copy_v1 / "sources/codex/project_a/long_sessions/sess_a_long_appends.jsonl"
    orig_app = app_path.read_text(encoding="utf-8")
    app_path.write_text(orig_app.replace("第 321 轮常规修改完成", "第 321 轮篡改完成", 1), encoding="utf-8")
    assert_raises_assertion(
        lambda: verifier.verify_sources_and_stats(copy_v1, manifest),
        "Mutated Phase B assistant text",
    )
    app_path.write_text(orig_app, encoding="utf-8")

    # Counterexample 2 (P2-02): POS-043 missing final restore evidence -> must reject
    pos_path = copy_v1 / "oracles/positive_queries.jsonl"
    orig_pos = pos_path.read_text(encoding="utf-8")
    pos_rows = [json.loads(l) for l in orig_pos.splitlines()]
    pos_rows[-1]["expected_top5_decisions"][0]["expected_evidence"] = pos_rows[-1]["expected_top5_decisions"][0]["expected_evidence"][:2]
    pos_path.write_text("\n".join(json.dumps(r, ensure_ascii=False) for r in pos_rows) + "\n", encoding="utf-8")
    assert_raises_assertion(
        lambda: verifier.verify_oracles(copy_v1, by_rel, core_map, corpus_txt, manifest),
        "POS-043 missing final restore evidence",
    )
    pos_path.write_text(orig_pos, encoding="utf-8")

    # Counterexample 3 (P2-02): POS-001 pointing to unrelated scratch_non_git -> must reject
    pos_rows = [json.loads(l) for l in orig_pos.splitlines()]
    pos_rows[0]["workspace_key"] = "scratch_non_git"
    pos_path.write_text("\n".join(json.dumps(r, ensure_ascii=False) for r in pos_rows) + "\n", encoding="utf-8")
    assert_raises_assertion(
        lambda: verifier.verify_oracles(copy_v1, by_rel, core_map, corpus_txt, manifest),
        "POS-001 scope mismatch",
    )
    pos_path.write_text(orig_pos, encoding="utf-8")

    # Counterexample 4 (P2-02): MIS-001 unrelated excerpt / inverted assertion -> must reject
    mis_path = copy_v1 / "oracles/legacy_misjudgments.jsonl"
    orig_mis = mis_path.read_text(encoding="utf-8")
    mis_rows = [json.loads(l) for l in orig_mis.splitlines()]
    mis_rows[0]["raw_input_excerpt"] = "无关摘录"
    mis_rows[0]["rsvu_expected_assertion"]["must_not_emit_hook_reminder"] = False
    mis_path.write_text("\n".join(json.dumps(r, ensure_ascii=False) for r in mis_rows) + "\n", encoding="utf-8")
    assert_raises_assertion(
        lambda: verifier.verify_oracles(copy_v1, by_rel, core_map, corpus_txt, manifest),
        "MIS-001 excerpt & assertion inversion",
    )
    mis_path.write_text(orig_mis, encoding="utf-8")

    # Counterexample 5 (P2-02): PRIV-001 off-by-1 offset -> must reject
    priv_path = copy_v1 / "oracles/privacy_and_forgetting.jsonl"
    orig_priv = priv_path.read_text(encoding="utf-8")
    priv_rows = [json.loads(l) for l in orig_priv.splitlines()]
    priv_rows[0]["byte_offset"] += 1
    priv_path.write_text("\n".join(json.dumps(r, ensure_ascii=False) for r in priv_rows) + "\n", encoding="utf-8")
    assert_raises_assertion(
        lambda: verifier.verify_oracles(copy_v1, by_rel, core_map, corpus_txt, manifest),
        "PRIV-001 off-by-1 byte_offset",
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
    print("ALL ROUND-3 REGRESSION TESTS PASSED")


if __name__ == "__main__":
    main()
