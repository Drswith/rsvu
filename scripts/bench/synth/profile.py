"""Calibration profile loader and quantile interpolation utilities.

Anti-overfitting contract:
- Generator modules MUST read only `calibration_profile.json` and MUST NEVER import
  `profile_lib` or `fidelity_eval`.
- Generator modules MUST NOT contain the benchmark placeholder literal or inject
  artificial frequencies/modulo terms to boost benchmark or evaluation metrics.
"""

from __future__ import annotations

import json
import random
from pathlib import Path
from typing import Any

BANNED_PROFILE_KEYS = frozenset(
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


def default_profile_path() -> Path:
    return Path(__file__).resolve().parent / "calibration_profile.json"


def _assert_no_banned_keys(obj: Any, path: str = "") -> None:
    if isinstance(obj, dict):
        for k, v in obj.items():
            ks = str(k)
            if ks in BANNED_PROFILE_KEYS or ks.startswith("total"):
                raise ValueError(f"Forbidden absolute-count key {ks!r} in calibration profile at {path}")
            _assert_no_banned_keys(v, f"{path}.{ks}" if path else ks)
    elif isinstance(obj, list):
        for i, item in enumerate(obj):
            _assert_no_banned_keys(item, f"{path}[{i}]")


def load_calibration_profile(path: str | Path | None = None) -> dict[str, Any]:
    p = Path(path) if path is not None else default_profile_path()
    prof = json.loads(p.read_text(encoding="utf-8"))
    _assert_no_banned_keys(prof)
    return prof


def quant(
    qmap: dict[str, float],
    u: float,
    low: float = 0.0,
    power: float = 1.0,
    tail_power: float | None = None,
) -> float:
    """Interpolate piecewise quantile map with optional tail exponent (Codex scheme)."""
    pts: list[tuple[float, float]] = []
    for key, val in qmap.items():
        if key == "mean":
            continue
        q = 1.0 if key == "max" else int(key[1:]) / 100.0
        pts.append((q, float(val)))
    pts.sort(key=lambda item: item[0])

    prev_q = 0.0
    prev_v = float(low)
    u_clamped = max(0.0, min(1.0, u))
    for q, v in pts:
        if u_clamped <= q:
            span = max(1e-9, q - prev_q)
            t = (u_clamped - prev_q) / span
            exp_p = power if prev_q >= 0.90 else (tail_power if (tail_power is not None and abs(prev_q - 0.75) < 1e-6) else 1.0)
            return prev_v + (v - prev_v) * (t**exp_p)
        prev_q = q
        prev_v = v
    return prev_v


def pick_weighted(rng: random.Random, shares: dict[str, float]) -> str:
    keys = list(shares.keys())
    weights = [max(0.0, float(shares[k])) for k in keys]
    if not keys or sum(weights) <= 0:
        return keys[0] if keys else "_unknown"
    return rng.choices(keys, weights=weights, k=1)[0]
