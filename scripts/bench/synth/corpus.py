"""Top-level corpus generator orchestrating repos, quantile sizing, and session streaming."""

from __future__ import annotations

import argparse
import math
import random
import shutil
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .profile import load_calibration_profile, quant
from .repos import RepoInfo, build_repo_pool
from .session import SessionState, write_session
from .text import DeveloperPool


@dataclass
class CorpusInfo:
    out_root: Path
    sessions_dir: Path
    workspaces_dir: Path
    repos: list[RepoInfo]
    files: list[Path]
    session_states: list[SessionState]
    total_bytes: int
    file_size_quantiles_bytes: dict[str, float]


def _percentile(sorted_vals: list[int], q: float) -> float:
    if not sorted_vals:
        return 0.0
    pos = (len(sorted_vals) - 1) * q
    lo = math.floor(pos)
    hi = math.ceil(pos)
    if lo == hi:
        return float(sorted_vals[lo])
    return sorted_vals[lo] + (sorted_vals[hi] - sorted_vals[lo]) * (pos - lo)


def generate_corpus(
    out_root: str | Path,
    *,
    total_mib: float = 1024.0,
    seed: int = 20261216,
    profile_path: str | Path | None = None,
) -> CorpusInfo:
    prof = load_calibration_profile(profile_path)
    out = Path(out_root).resolve()
    sessions_dir = out / "sessions"
    workspaces_dir = out / "workspaces"
    if sessions_dir.exists() and any(sessions_dir.iterdir()):
        shutil.rmtree(sessions_dir)
    sessions_dir.mkdir(parents=True, exist_ok=True)
    workspaces_dir.mkdir(parents=True, exist_ok=True)

    root_rng = random.Random(seed)
    repo_rng = random.Random(root_rng.getrandbits(64))
    plan_rng = random.Random(root_rng.getrandbits(64))

    r_scale = prof["scale"]
    r_sess = prof["session_structure"]
    mean_file_bytes = float(r_scale["mean_file_bytes"])
    target_total_bytes = max(1, int(round(total_mib * 1024.0 * 1024.0)))
    n_files = max(4, round(target_total_bytes / mean_file_bytes))
    n_cwds = max(2, round(n_files * float(r_sess["cwds_per_session"])))

    ext_shares = prof["text_sample_every_5"]["tool_input_extensions"]["shares"]
    repos = build_repo_pool(workspaces_dir, n_cwds, repo_rng, ext_shares)

    # Distribute sessions across cwds using empirical sessions_per_cwd quantiles
    raw_counts = [
        max(1, round(quant(r_sess["sessions_per_cwd"], i / max(1, n_cwds - 1), low=1.0, power=2.0)))
        for i in range(n_cwds)
    ]
    diff = sum(raw_counts) - n_files
    if diff > 0:
        elig = [i for i, c in enumerate(raw_counts) if c >= 2]
        plan_rng.shuffle(elig)
        for idx in elig:
            take = min(diff, raw_counts[idx] - 1)
            raw_counts[idx] -= take
            diff -= take
            if diff == 0:
                break
        while diff > 0:
            for idx in sorted(range(n_cwds), key=lambda x: raw_counts[x], reverse=True):
                if raw_counts[idx] > 1:
                    raw_counts[idx] -= 1
                    diff -= 1
                    if diff == 0:
                        break
    elif diff < 0:
        for k in range(-diff):
            raw_counts[k % n_cwds] += 1

    work_repos: list[RepoInfo] = []
    for r_idx, cnt in enumerate(raw_counts):
        work_repos.extend([repos[r_idx]] * cnt)
    plan_rng.shuffle(work_repos)
    work_repos = work_repos[:n_files]

    subagent_n = max(1, round(n_files * float(r_sess["subagent_file_ratio"])))
    team_indices = set(sorted(range(n_files), key=lambda i: i + plan_rng.gauss(0.0, max(1.0, n_files * 0.16)))[-subagent_n:])

    durations = [
        quant(r_sess["session_duration_sec"], i / max(1, n_files - 1), low=5.0, power=3.0, tail_power=2.5)
        for i in range(n_files)
    ]
    dur_order = sorted(range(n_files), key=lambda i: i + plan_rng.gauss(0.0, max(1.0, n_files * 0.09)))

    # Stratify sizes by quantile rank and rescale gently only if scale ratio falls outside +-5%
    q_files = r_scale["file_size_bytes_quantiles"]
    raw_sizes = [
        max(48_000, int(quant(q_files, i / max(1, n_files - 1), low=62_000.0, power=1.68)))
        for i in range(n_files)
    ]
    size_scale = target_total_bytes / max(1, sum(raw_sizes))
    if not (0.94 <= size_scale <= 1.06):
        raw_sizes = [max(48_000, int(round(s * size_scale))) for s in raw_sizes]

    dev_pool = DeveloperPool(prof["tools"]["message_text_bytes_by_role"]["developer"])
    files: list[Path] = []
    states: list[SessionState] = []
    file_sizes: list[int] = []

    for i in range(n_files):
        sess_rng = random.Random(root_rng.getrandbits(64))
        u_rank = i / max(1, n_files - 1)
        turns = max(1, round(quant(r_sess["user_turns_per_file"], u_rank, low=1.0, power=2.0)))
        dur_s = durations[dur_order.index(i)]
        # ~6.5% multi-turn sessions include explicit rsvu-extractable lifecycle change (~0.065 decisions/MiB)
        dec_lifecycle = (turns >= 2) and (i % 15 == 0)
        p, st = write_session(
            sessions_dir,
            repo=work_repos[i],
            prof=prof,
            dev_pool=dev_pool,
            rng=sess_rng,
            target_bytes=raw_sizes[i],
            turns=turns,
            duration_sec=dur_s,
            is_team=(i in team_indices),
            force_decision_lifecycle=dec_lifecycle,
        )
        files.append(p)
        states.append(st)
        file_sizes.append(p.stat().st_size)

    sorted_sz = sorted(file_sizes)
    return CorpusInfo(
        out_root=out,
        sessions_dir=sessions_dir,
        workspaces_dir=workspaces_dir,
        repos=repos,
        files=files,
        session_states=states,
        total_bytes=sum(file_sizes),
        file_size_quantiles_bytes={
            "p50": round(_percentile(sorted_sz, 0.50), 1),
            "p90": round(_percentile(sorted_sz, 0.90), 1),
            "p95": round(_percentile(sorted_sz, 0.95), 1),
            "max": float(sorted_sz[-1]) if sorted_sz else 0.0,
        },
    )


def main() -> int:
    ap = argparse.ArgumentParser(description="Generate calibrated synthetic Codex rollout corpus (v2).")
    ap.add_argument("--out", required=True, help="Output root directory")
    ap.add_argument("--total-mib", type=float, default=1024.0, help="Target corpus size in MiB")
    ap.add_argument("--seed", type=int, default=20261216)
    ap.add_argument("--profile", default=None, help="Optional calibration_profile.json path")
    args = ap.parse_args()

    info = generate_corpus(args.out, total_mib=args.total_mib, seed=args.seed, profile_path=args.profile)
    print(
        f"Generated {len(info.files)} sessions across {len(info.repos)} repos: "
        f"{info.total_bytes / (1024 * 1024):.2f} MiB at {info.out_root}",
        flush=True,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
