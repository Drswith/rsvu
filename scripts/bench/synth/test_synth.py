#!/usr/bin/env python3
"""Unit tests and anti-overfitting lint checks for scripts/bench/synth."""

from __future__ import annotations

import hashlib
import json
import re
import sys
import tempfile
import unittest
from pathlib import Path

SYNTH_DIR = Path(__file__).resolve().parent
if str(SYNTH_DIR.parent) not in sys.path:
    sys.path.insert(0, str(SYNTH_DIR.parent))

from synth.corpus import generate_corpus  # noqa: E402
from synth.fidelity_eval import check_schema_conformance  # noqa: E402
from synth.profile import BANNED_PROFILE_KEYS, default_profile_path  # noqa: E402


class SynthV2Tests(unittest.TestCase):
    def test_no_banned_keys_in_profile_or_skeleton(self) -> None:
        prof = json.loads(default_profile_path().read_text(encoding="utf-8"))
        skel = json.loads((SYNTH_DIR / "schema_skeleton.json").read_text(encoding="utf-8"))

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

        def _walk_skel(obj: object, p: str = "") -> None:
            if isinstance(obj, dict):
                self.assertNotIn("count", obj, f"found count in skeleton at {p}")
                for k, v in obj.items():
                    _walk_skel(v, f"{p}.{k}")
            elif isinstance(obj, list):
                for it in obj:
                    _walk_skel(it, p)

        _walk_prof(prof)
        _walk_skel(skel)

    def test_generator_anti_overfitting_lint(self) -> None:
        excluded = {"profile_lib.py", "fidelity_eval.py", "build_calibration_profile.py", "test_synth.py"}
        for pyf in sorted(SYNTH_DIR.glob("*.py")):
            if pyf.name in excluded:
                continue
            src = pyf.read_text(encoding="utf-8")
            self.assertNotIn("process" + "_batch", src, f"forbidden literal in {pyf.name}")
            self.assertIsNone(
                re.search(r"\b(import|from)\s+\.?\s*(profile_lib|fidelity_eval)\b", src),
                f"generator {pyf.name} must not import evaluator modules",
            )

    def test_determinism_and_schema_conformance_20mib(self) -> None:
        skel = json.loads((SYNTH_DIR / "schema_skeleton.json").read_text(encoding="utf-8"))

        with tempfile.TemporaryDirectory() as td:
            out_dir = Path(td) / "corpus"
            info1 = generate_corpus(out_dir, total_mib=20.0, seed=777)
            self.assertGreaterEqual(len(info1.files), 4)
            digests1 = {
                str(p.relative_to(info1.sessions_dir)): hashlib.sha256(p.read_bytes()).hexdigest()
                for p in info1.files
            }
            chk = check_schema_conformance(info1.sessions_dir, skel)
            self.assertTrue(
                chk["conforms"],
                f"schema violation: unknown={chk['unknown_signatures']} keys={chk['key_violation_samples']}",
            )

            # Generating with a different seed into the same directory must reset workspaces too
            generate_corpus(out_dir, total_mib=20.0, seed=1)
            info2 = generate_corpus(out_dir, total_mib=20.0, seed=777)
            self.assertEqual(len(info1.files), len(info2.files))
            digests2 = {
                str(p.relative_to(info2.sessions_dir)): hashlib.sha256(p.read_bytes()).hexdigest()
                for p in info2.files
            }
            self.assertEqual(digests1, digests2, "20 MiB generation must be bitwise deterministic")


if __name__ == "__main__":
    unittest.main()
