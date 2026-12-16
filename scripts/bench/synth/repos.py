"""Multi-stack temporary Git repository scaffolding for synthetic Codex corpora."""

from __future__ import annotations

import json
import random
import subprocess
from dataclasses import dataclass
from pathlib import Path

WORDS = (
    "anchor atlas beacon bloom bridge brook canvas cedar channel circuit cloud comet "
    "coral delta drift echo ember ferry field finch flow forest frost garden gate "
    "harbor hazel hill honey iris island jade kite lake leaf lemon light lotus lunar "
    "maple meadow mint mist moon nest ocean olive orbit otter pebble pine pixel plum "
    "pond prism pulse quartz rain reed ridge river rose route sail sand shell shore "
    "sky snow solar spark spring stone storm stream tide trail tree valley wave willow "
    "wind wing winter wood zenith"
).split()

PARTS = (
    "adapter archive audit badge buffer cache catalog client codec config controller "
    "cursor dashboard decoder editor endpoint engine export filter gateway graph header "
    "import index inspector job layout listener loader manifest mapper matcher menu "
    "migration model monitor notifier panel parser policy preview queue reader renderer "
    "report request router scheduler schema search selector server session snapshot "
    "sorter store stream sync table toolbar tracker transport validator view worker writer"
).split()

# Stack allocations calibrated for multi-language daily repos with organic src/, tests/, and crates/ layouts
STACK_CONFIGS: list[tuple[str, float, tuple[str, ...], tuple[str, ...]]] = [
    ("ts_web", 0.27, ("ts", "tsx", "js", "vue", "html", "css", "json", "md"), ("web/components", "app/routes", "web/views", "lib/api", "src/ui", "tests/unit", "docs", "configs")),
    ("node_tool", 0.21, ("js", "json", "md", "sh", "yaml", "html"), ("lib/cli", "lib/runner", "scripts", "tests", "src/core", "docs", "configs")),
    ("docs_ops", 0.22, ("md", "json", "yaml", "toml", "sh", "html"), ("docs/specs", "docs/guides", "configs", "scripts", "schemas", "tests")),
    ("python_svc", 0.15, ("py", "json", "md", "toml", "yaml", "sh"), ("app/api", "app/workers", "lib/service", "src/core", "tests", "scripts", "configs")),
    ("go_svc", 0.09, ("go", "yaml", "json", "md", "sh"), ("cmd/server", "internal/handler", "pkg/client", "tests", "configs")),
    ("rust_sys", 0.06, ("rs", "toml", "md", "json", "sh"), ("crates/core", "crates/store", "src/cli", "src/engine", "tests", "docs")),
]


@dataclass(frozen=True)
class RepoInfo:
    idx: int
    name: str
    mod: str
    stack: str
    path: Path
    sha: str
    files: tuple[str, ...]
    symbols: tuple[str, ...]
    agents_md: str


def _repo_git_init(folder: Path, name: str, agents_md: str, stack: str) -> str:
    env = {
        "TMPDIR": "/tmp",
        "PATH": "/usr/bin:/bin:/usr/local/bin",
        "GIT_CONFIG_NOSYSTEM": "1",
        "GIT_CONFIG_GLOBAL": "/dev/null",
        "GIT_AUTHOR_DATE": "2025-01-01T00:00:00Z",
        "GIT_COMMITTER_DATE": "2025-01-01T00:00:00Z",
    }

    def _git(*args: str) -> str:
        return subprocess.check_output(
            ["git", "-c", "user.name=Fixture", "-c", "user.email=dev@example.invalid", *args],
            cwd=folder,
            env=env,
            text=True,
            stderr=subprocess.DEVNULL,
        ).strip()

    if not folder.exists():
        folder.mkdir(parents=True, exist_ok=True)
        _git("init", "-q", "-b", "main")
        (folder / "README.md").write_text(f"# {name}\n\nLocal integration workspace ({stack}).\n", encoding="utf-8")
        (folder / "AGENTS.md").write_text(agents_md, encoding="utf-8")
        add_files = ["README.md", "AGENTS.md"]
        if stack in ("ts_web", "node_tool"):
            (folder / "package.json").write_text(
                json.dumps({"name": name, "version": "0.1.0", "private": True}, indent=2) + "\n",
                encoding="utf-8",
            )
            add_files.append("package.json")
        elif stack == "python_svc":
            (folder / "pyproject.toml").write_text(
                f'[project]\nname = "{name}"\nversion = "0.1.0"\nrequires-python = ">=3.11"\n',
                encoding="utf-8",
            )
            add_files.append("pyproject.toml")
        elif stack == "go_svc":
            (folder / "go.mod").write_text(f"module example.invalid/{name}\n\ngo 1.22\n", encoding="utf-8")
            add_files.append("go.mod")
        elif stack == "rust_sys":
            (folder / "Cargo.toml").write_text(
                f'[package]\nname = "{name}"\nversion = "0.1.0"\nedition = "2021"\n',
                encoding="utf-8",
            )
            add_files.append("Cargo.toml")
        _git("add", *add_files)
        _git("commit", "-qm", f"Initialize {name}")
    if folder.is_symlink() or not (folder / ".git").is_dir():
        raise ValueError(f"Invalid repo path: {folder}")
    return _git("rev-parse", "HEAD")


def build_repo_pool(
    ws_root: Path,
    n_cwds: int,
    rng: random.Random,
    ext_shares: dict[str, float],
) -> list[RepoInfo]:
    ws_root.mkdir(parents=True, exist_ok=True)
    stacks = [s[0] for s in STACK_CONFIGS]
    stack_w = [s[1] for s in STACK_CONFIGS]
    stack_map = {s[0]: s for s in STACK_CONFIGS}

    repos: list[RepoInfo] = []
    for i in range(n_cwds):
        w = WORDS[i % len(WORDS)]
        mod = PARTS[(i * 7 + i // len(WORDS)) % len(PARTS)]
        name = f"{w}-{mod}-{i:03d}"
        stack = rng.choices(stacks, weights=stack_w, k=1)[0]
        _, _, primary_exts, dirs = stack_map[stack]

        # Build coherent file list blending stack paths with empirical extension profile
        files: list[str] = []
        ext_keys = list(ext_shares.keys()) or list(primary_exts)
        ext_weights = [max(0.0, float(ext_shares.get(k, 0.01))) for k in ext_keys]
        for j in range(28):
            d = dirs[j % len(dirs)]
            stem_a = WORDS[(i * 5 + j * 3) % len(WORDS)]
            stem_b = PARTS[(i * 11 + j * 7) % len(PARTS)]
            ext = primary_exts[j % len(primary_exts)] if j < 10 else rng.choices(ext_keys, weights=ext_weights, k=1)[0]
            if d.startswith("tests"):
                files.append(f"{d}/test_{stem_a}_{stem_b}.{ext}")
            else:
                files.append(f"{d}/{stem_a}_{stem_b}.{ext}")

        symbols = tuple(
            f"{WORDS[(i + k) % len(WORDS)].title()}{PARTS[(i * 3 + k) % len(PARTS)].title()}_{i:03d}_{k:02d}"
            if k % 3 == 0
            else f"{stem}_{PARTS[(i + k * 5) % len(PARTS)]}_{i:02d}"
            for k, stem in enumerate(["parse", "apply", "sync", "check", "build", "render", "merge", "verify", "cache", "scan", "reset", "split"] * 2)
        )

        # Repo-level AGENTS.md reused across developer messages (~1.0-4.8 KiB)
        agents_lines = [f"# {name} ({stack}) Workspace Guide\n\nPrimary module: `{mod}`\n"]
        target_len = rng.randint(1000, 4800)
        cur_len = len(agents_lines[0])
        while cur_len < target_len:
            sym = rng.choice(symbols)
            fp = rng.choice(files)
            ln = rng.choice((
                f"- Entry `{fp}` coordinates `{sym}` across local modules.\n",
                f"- Update tests alongside `{fp}` whenever `{sym}` changes.\n",
                f"* `{sym}` reads config paths relative to `{fp}`.\n",
                f"* Validate inputs near `{fp}` before calling `{sym}`.\n",
                f"- Keep error handling explicit inside `{fp}` (`{sym}`).\n",
                f"- Inspect `{fp}` logs if `{sym}` reports unexpected latency.\n",
            ))
            agents_lines.append(ln)
            cur_len += len(ln)
        agents_md = "".join(agents_lines)

        folder = ws_root / name
        sha = _repo_git_init(folder, name, agents_md, stack)
        repos.append(
            RepoInfo(
                idx=i,
                name=name,
                mod=mod,
                stack=stack,
                path=folder,
                sha=sha,
                files=tuple(files),
                symbols=symbols,
                agents_md=agents_md,
            )
        )
    return repos
