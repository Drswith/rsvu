#!/usr/bin/env python3
"""Unit, privacy, anti-overfitting, determinism, and CLI ingest tests for scripts/bench/synth_hosts."""

from __future__ import annotations

import hashlib
import json
import re
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

HOSTS_DIR = Path(__file__).resolve().parent
BENCH_DIR = HOSTS_DIR.parent
REPO_ROOT = BENCH_DIR.parent.parent
if str(BENCH_DIR) not in sys.path:
    sys.path.insert(0, str(BENCH_DIR))

from synth.profile import BANNED_PROFILE_KEYS  # noqa: E402
from synth_hosts.build_host_profiles import profile_opencode  # noqa: E402
from synth_hosts.claude import generate_claude_corpus  # noqa: E402
from synth_hosts.cursor import generate_cursor_corpus  # noqa: E402
from synth_hosts.fidelity_eval import eval_claude_fidelity, eval_cursor_fidelity, eval_opencode_fidelity  # noqa: E402
from synth_hosts.opencode import generate_opencode_corpus  # noqa: E402


class SynthHostsTests(unittest.TestCase):
    def test_no_banned_keys_or_sensitive_strings_in_profiles_and_skeletons(self) -> None:
        def _walk_prof(obj: object, p: str = "") -> None:
            if isinstance(obj, dict):
                for k, v in obj.items():
                    ks = str(k)
                    self.assertNotIn(ks, BANNED_PROFILE_KEYS, f"banned key {ks} at {p}")
                    self.assertFalse(ks.startswith("total"), f"banned total* key {ks} at {p}")
                    _walk_prof(v, f"{p}.{ks}")
            elif isinstance(obj, list):
                for it in obj:
                    _walk_prof(it, p)
            elif isinstance(obj, str):
                low = obj.lower()
                for bad in ("/users/", "/home/", "sk-live-", "ghp_", "token="):
                    self.assertNotIn(bad, low, f"sensitive token {bad} at {p}")

        def _walk_skel(obj: object, p: str = "") -> None:
            if isinstance(obj, dict):
                self.assertNotIn("count", obj, f"found count in skeleton at {p}")
                for k, v in obj.items():
                    _walk_skel(v, f"{p}.{k}")
            elif isinstance(obj, list):
                for it in obj:
                    _walk_skel(it, p)

        for host in ("claude", "cursor", "opencode"):
            prof = json.loads((HOSTS_DIR / f"{host}_calibration_profile.json").read_text(encoding="utf-8"))
            skel = json.loads((HOSTS_DIR / f"{host}_schema_skeleton.json").read_text(encoding="utf-8"))
            _walk_prof(prof, host)
            _walk_skel(skel, f"{host}_skel")

    def test_generator_anti_overfitting_lint(self) -> None:
        excluded = {"build_host_profiles.py", "fidelity_eval.py", "test_synth_hosts.py"}
        for pyf in sorted(HOSTS_DIR.glob("*.py")):
            if pyf.name in excluded:
                continue
            src = pyf.read_text(encoding="utf-8")
            self.assertNotIn("process" + "_batch", src, f"forbidden literal in {pyf.name}")
            self.assertIsNone(
                re.search(r"\b(import|from)\s+\.?\s*(profile_lib|fidelity_eval)\b", src),
                f"generator {pyf.name} must not import evaluator modules",
            )

    def test_claude_determinism_clean_reset_and_g1(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            out = Path(td) / "cc"
            c1 = generate_claude_corpus(out, target_mib=2.5, seed=101)
            d1 = {
                str(s.file_path.relative_to(c1.projects_dir)): hashlib.sha256(s.file_path.read_bytes()).hexdigest()
                for s in c1.sessions
            }
            chk = eval_claude_fidelity(out)
            self.assertTrue(chk["g1_pass"], chk)
            self.assertGreater(chk["tool_results_total"], 0)
            self.assertEqual(chk["tool_results_matched"], chk["tool_results_total"])
            self.assertEqual(chk["tool_result_link_rate"], 1.0)
            generate_claude_corpus(out, target_mib=2.5, seed=202)
            c2 = generate_claude_corpus(out, target_mib=2.5, seed=101)
            d2 = {
                str(s.file_path.relative_to(c2.projects_dir)): hashlib.sha256(s.file_path.read_bytes()).hexdigest()
                for s in c2.sessions
            }
            self.assertEqual(d1, d2)

    def test_cursor_determinism_clean_reset_and_g1(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            out = Path(td) / "cur"
            generate_cursor_corpus(out, target_mib=2.0, seed=101)
            chk = eval_cursor_fidelity(out)
            self.assertTrue(chk["g1_pass"], chk)
            conn1 = sqlite3.connect(str(out / "User" / "globalStorage" / "state.vscdb"))
            rows1 = conn1.execute("SELECT key, value FROM cursorDiskKV ORDER BY key").fetchall()
            conn1.close()

            generate_cursor_corpus(out, target_mib=2.0, seed=202)
            generate_cursor_corpus(out, target_mib=2.0, seed=101)
            conn2 = sqlite3.connect(str(out / "User" / "globalStorage" / "state.vscdb"))
            rows2 = conn2.execute("SELECT key, value FROM cursorDiskKV ORDER BY key").fetchall()
            conn2.close()
            self.assertEqual(rows1, rows2)

    def test_opencode_determinism_clean_reset_and_g1(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            out = Path(td) / "oc"
            generate_opencode_corpus(out, target_mib=1.5, seed=101)
            chk = eval_opencode_fidelity(out)
            self.assertTrue(chk["g1_pass"], chk)
            conn1 = sqlite3.connect(str(out / "opencode.db"))
            parts1 = conn1.execute("SELECT id, data FROM part ORDER BY id").fetchall()
            conn1.close()

            generate_opencode_corpus(out, target_mib=1.5, seed=202)
            generate_opencode_corpus(out, target_mib=1.5, seed=101)
            conn2 = sqlite3.connect(str(out / "opencode.db"))
            parts2 = conn2.execute("SELECT id, data FROM part ORDER BY id").fetchall()
            conn2.close()
            self.assertEqual(parts1, parts2)

    def test_rsvu_release_cli_ingest_and_search_smoke_all_hosts(self) -> None:
        rsvu_bin = REPO_ROOT / "target" / "release" / "rsvu"
        if not rsvu_bin.is_file():
            self.skipTest("target/release/rsvu not built")
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            # 1) Claude Code
            cc = generate_claude_corpus(root / "cc", target_mib=1.5, seed=42)
            cc_db = root / "cc_rsvu.db"
            subprocess.run([str(rsvu_bin), "init-db", "--db", str(cc_db)], check=True, stdout=subprocess.DEVNULL)
            for s in cc.sessions:
                subprocess.run(
                    [str(rsvu_bin), "ingest-claude", "--db", str(cc_db), "--jsonl", str(s.file_path), "--cwd", str(s.repo_path), "--mode", "offline"],
                    check=True,
                    stdout=subprocess.DEVNULL,
                )
            r_cc = subprocess.run(
                [
                    str(rsvu_bin), "search", "--db", str(cc_db),
                    "--cwd", str(cc.active_session.repo_path),
                    "--host", "claude-code", "--session", "smoke-cc",
                    "--query", cc.repos[cc.active_session.repo_idx].mod,
                ],
                check=True,
                capture_output=True,
                text=True,
            )
            self.assertGreaterEqual(len(json.loads(r_cc.stdout).get("hits", [])), 1)

            # 2) Cursor
            cur = generate_cursor_corpus(root / "cur", target_mib=1.5, seed=42)
            cur_db = root / "cur_rsvu.db"
            subprocess.run([str(rsvu_bin), "init-db", "--db", str(cur_db)], check=True, stdout=subprocess.DEVNULL)
            subprocess.run(
                [str(rsvu_bin), "ingest-cursor", "--db", str(cur_db), "--cursor-db", str(cur.global_db), "--mode", "offline"],
                check=True,
                stdout=subprocess.DEVNULL,
            )
            r_cur = subprocess.run(
                [
                    str(rsvu_bin), "search", "--db", str(cur_db),
                    "--cwd", str(cur.active_composer.repo_path),
                    "--host", "cursor", "--session", "smoke-cur",
                    "--query", cur.repos[cur.active_composer.repo_idx].mod,
                ],
                check=True,
                capture_output=True,
                text=True,
            )
            self.assertGreaterEqual(len(json.loads(r_cur.stdout).get("hits", [])), 1)

            # 3) OpenCode
            oc = generate_opencode_corpus(root / "oc", target_mib=1.0, seed=42)
            oc_db = root / "oc_rsvu.db"
            subprocess.run([str(rsvu_bin), "init-db", "--db", str(oc_db)], check=True, stdout=subprocess.DEVNULL)
            subprocess.run(
                [str(rsvu_bin), "ingest-opencode", "--db", str(oc_db), "--opencode-db", str(oc.db_path), "--mode", "offline"],
                check=True,
                stdout=subprocess.DEVNULL,
            )
            r_oc = subprocess.run(
                [
                    str(rsvu_bin), "search", "--db", str(oc_db),
                    "--cwd", str(oc.active_session.repo_path),
                    "--host", "opencode", "--session", "smoke-oc",
                    "--query", oc.repos[oc.active_session.repo_idx].mod,
                ],
                check=True,
                capture_output=True,
                text=True,
            )
            self.assertGreaterEqual(len(json.loads(r_oc.stdout).get("hits", [])), 1)

    def test_fidelity_evaluators_handle_split_claude_and_missing_sqlite_tables(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            # Split Claude session across two files where sample_files=1 visits only result first.
            proj = root / "cc" / "projects" / "-tmp-demo"
            proj.mkdir(parents=True)
            (proj / "01_result.jsonl").write_text(
                json.dumps({
                    "type": "user", "uuid": "u1", "sessionId": "s-split", "cwd": "/tmp/demo",
                    "timestamp": "2026-06-01T00:00:02Z",
                    "message": {"role": "user", "content": [{"type": "tool_result", "tool_use_id": "call_1", "content": "ok"}]},
                }) + "\n",
                encoding="utf-8",
            )
            (proj / "02_call.jsonl").write_text(
                json.dumps({
                    "type": "assistant", "uuid": "a1", "sessionId": "s-split", "cwd": "/tmp/demo",
                    "timestamp": "2026-06-01T00:00:01Z",
                    "message": {"role": "assistant", "content": [{"type": "tool_use", "id": "call_1", "name": "Bash", "input": {"command": "true"}}]},
                }) + "\n",
                encoding="utf-8",
            )
            cc_chk = eval_claude_fidelity(root / "cc", sample_files=1)
            self.assertTrue(cc_chk["g1_pass"], cc_chk)
            self.assertEqual(cc_chk["tool_results_matched"], 1)

            # Empty Cursor DB without cursorDiskKV must return g1_pass=False rather than raising.
            cur_db = root / "cur" / "User" / "globalStorage" / "state.vscdb"
            cur_db.parent.mkdir(parents=True)
            sqlite3.connect(str(cur_db)).close()
            cur_chk = eval_cursor_fidelity(root / "cur")
            self.assertFalse(cur_chk["g1_pass"])
            self.assertIn("missing table cursorDiskKV", cur_chk["violations"])

            # Empty OpenCode DB without part must return g1_pass=False rather than raising.
            oc_db = root / "oc" / "opencode.db"
            oc_db.parent.mkdir(parents=True)
            sqlite3.connect(str(oc_db)).close()
            oc_chk = eval_opencode_fidelity(root / "oc")
            self.assertFalse(oc_chk["g1_pass"])
            self.assertIn("missing table part", oc_chk["violations"])

    def test_profile_opencode_v1_extracts_real_distributions_and_rejects_empty_db(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            oc = generate_opencode_corpus(root / "oc", target_mib=1.0, seed=42)
            prof, skel = profile_opencode(oc.db_path)
            pt_shares = prof["message_composition"]["part_type_shares"]
            self.assertGreater(pt_shares.get("tool", 0.0), 0.1)
            self.assertGreater(pt_shares.get("text", 0.0), 0.1)
            self.assertLess(pt_shares.get("text", 1.0), 1.0)
            self.assertGreater(prof["scale"]["messages_per_session_quantiles"]["max"], 1)
            self.assertEqual(skel["host"], "opencode")

            bad_db = root / "empty.db"
            sqlite3.connect(str(bad_db)).close()
            with self.assertRaises(ValueError):
                profile_opencode(bad_db)


if __name__ == "__main__":
    unittest.main()
