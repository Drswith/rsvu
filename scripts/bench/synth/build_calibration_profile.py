#!/usr/bin/env python3
"""Build sanitized calibration_profile.json from local Codex rollout sessions.

Anyone can recalibrate this profile against their own historical rollout logs
(`--sessions <DIR>`). The output contains ONLY aggregate proportions, per-MiB
rates, quantiles, low-cardinality enums, and derived normalized ratios—never any
raw text, paths, identifiers, or personal absolute counts.
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
from typing import Any

from profile_lib import profile_dir

BANNED_KEYS = frozenset(
    {
        "count",
        "files",
        "bad_lines",
        "user_msgs_total",
        "user_msgs_with_signal",
        "decision_signals_total",
        "developer_msg_total_bytes",
        "developer_msg_unique_bytes",
        "sample_files",
        "sample_mib",
        "sessions_without_cwd",
        "distinct_cwds",
        "distinct_tokens",
        "bytes",
        "total",
    }
)


def sanitize_profile(raw: dict[str, Any]) -> dict[str, Any]:
    raw_files = max(1, int(raw["scale"]["files"]))
    raw_bytes = max(1, int(raw["scale"]["total_bytes"]))
    raw_cwds = max(1, int(raw["session_structure"]["distinct_cwds"]))

    mean_file_bytes = round(raw_bytes / raw_files, 1)
    cwds_per_session = round(raw_cwds / raw_files, 5)

    def _strip(obj: Any) -> Any:
        if isinstance(obj, dict):
            out: dict[str, Any] = {}
            for k, v in obj.items():
                if k in BANNED_KEYS or k.startswith("total"):
                    continue
                out[k] = _strip(v)
            return out
        if isinstance(obj, list):
            return [_strip(x) for x in obj]
        return obj

    cleaned = _strip(raw)
    cleaned["scale"]["mean_file_bytes"] = mean_file_bytes
    cleaned["session_structure"]["cwds_per_session"] = cwds_per_session
    return cleaned


def main() -> int:
    ap = argparse.ArgumentParser(description="Build sanitized calibration_profile.json")
    ap.add_argument(
        "--sessions",
        default="~/.codex/sessions",
        help="Input Codex sessions directory (read-only)",
    )
    ap.add_argument(
        "--out",
        default=str(Path(__file__).resolve().parent / "calibration_profile.json"),
        help="Output calibration_profile.json path",
    )
    args = ap.parse_args()

    sessions_root = Path(os.path.expanduser(args.sessions))
    raw_prof = profile_dir(sessions_root)
    cal_prof = sanitize_profile(raw_prof)

    out_path = Path(args.out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(cal_prof, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print(f"Wrote sanitized calibration profile to {out_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
