#!/usr/bin/env bash
set -euo pipefail

# Build an offline, read-only APFS CoW private benchmark snapshot outside git.
# Never modifies ~/.cache/deja, ~/.local/share/deja, ~/.config/deja, or ~/.codex.
# Enforces umask 077, path safety checks, source stability verification,
# path exclusion + secret redaction, anonymous filenames, and 0500/0400 locking.

umask 077

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
PUBLIC_FROZEN="$REPO_ROOT/fixtures/frozen/v1"
PRIVATE_ROOT="${RSVU_PRIVATE_BENCH_DIR:-$HOME/.local/share/rsvu-bench/private-v1}"
DEJA_SRC="${DEJA_INDEX_SRC:-$HOME/.cache/deja/index-v114.db}"
CODEX_SESSIONS_SRC="${CODEX_SESSIONS_SRC:-$HOME/.codex/sessions}"

if [ ! -d "$DEJA_SRC" ]; then
  echo "ERROR: DEJA_INDEX_SRC directory not found" >&2
  exit 1
fi
if [ ! -d "$CODEX_SESSIONS_SRC" ]; then
  echo "ERROR: CODEX_SESSIONS_SRC directory not found" >&2
  exit 1
fi
if [ ! -d "$PUBLIC_FROZEN/workspaces" ] || [ ! -d "$PUBLIC_FROZEN/oracles" ]; then
  echo "ERROR: PUBLIC_FROZEN workspaces/oracles missing" >&2
  exit 1
fi

# 1. Canonical path safety & non-destructive target checks
python3 - "$REPO_ROOT" "$PUBLIC_FROZEN" "$DEJA_SRC" "$CODEX_SESSIONS_SRC" "$PRIVATE_ROOT" "$HOME" <<'PY'
import os, sys
from pathlib import Path

repo_root = Path(sys.argv[1]).resolve()
public_frozen = Path(sys.argv[2]).resolve()
deja_src = Path(sys.argv[3]).resolve()
codex_src = Path(sys.argv[4]).resolve()
private_root = Path(os.path.abspath(os.path.expanduser(sys.argv[5]))).resolve()
home_dir = Path(sys.argv[6]).resolve()

def is_same_or_nested(a: Path, b: Path) -> bool:
    return a == b or a in b.parents or b in a.parents

if private_root == Path("/") or private_root == home_dir:
    raise SystemExit("ERROR: Refusing dangerous target path (/ or HOME)")
if private_root.exists():
    raise SystemExit("ERROR: Target already exists; refusing to overwrite or delete existing frozen snapshot")
if is_same_or_nested(private_root, repo_root):
    raise SystemExit("ERROR: Target must not be inside or overlap repository root")
for src in (public_frozen, deja_src, codex_src):
    if is_same_or_nested(private_root, src):
        raise SystemExit("ERROR: Target overlaps an input source directory")
PY

PARENT_DIR="$(dirname "$PRIVATE_ROOT")"
mkdir -p "$PARENT_DIR"
chmod 0700 "$PARENT_DIR"

STAGE_DIR="$(mktemp -d "$PARENT_DIR/.rsvu-private-stage.XXXXXX")"
chmod 0700 "$STAGE_DIR"

cleanup() {
  if [ -n "${STAGE_DIR:-}" ] && [ -e "$STAGE_DIR" ]; then
    find "$STAGE_DIR" -type d -exec chmod u+rwx {} + 2>/dev/null || true
    find "$STAGE_DIR" -type f -exec chmod u+rw {} + 2>/dev/null || true
    rm -rf "$STAGE_DIR"
  fi
}
trap cleanup EXIT

# 2. Snapshot source metadata, copy DEJA_SRC (+ matching sidecars) and verify stability
DEJA_PARENT="$(dirname "$DEJA_SRC")"
DEJA_BASE="$(basename "$DEJA_SRC")"

python3 - "$DEJA_SRC" "$DEJA_PARENT" "$DEJA_BASE" "$STAGE_DIR" <<'PY'
import json, subprocess, sys
from pathlib import Path

deja_src = Path(sys.argv[1]).resolve()
deja_parent = Path(sys.argv[2]).resolve()
deja_base = sys.argv[3]
stage_dir = Path(sys.argv[4]).resolve()

def snapshot_tree(root: Path) -> dict[str, tuple[int, int]]:
    snap: dict[str, tuple[int, int]] = {}
    for p in sorted(root.rglob("*")):
        if p.is_file():
            st = p.stat()
            snap[p.relative_to(root).as_posix()] = (st.st_size, st.st_mtime_ns)
    return snap

sidecars = sorted(
    p for p in deja_parent.glob(f"{deja_base}.*")
    if p.is_file() and not p.name.endswith(".lock")
)

pre_tree = snapshot_tree(deja_src)
if not pre_tree:
    raise SystemExit("ERROR: DEJA_INDEX_SRC contains no files")
pre_sidecars = {p.name: (p.stat().st_size, p.stat().st_mtime_ns) for p in sidecars}

subprocess.run(["cp", "-cR", str(deja_src), str(stage_dir / deja_base)], check=True)
for sc in sidecars:
    subprocess.run(["cp", "-c", str(sc), str(stage_dir / sc.name)], check=True)

post_tree = snapshot_tree(deja_src)
post_sidecars = {p.name: (p.stat().st_size, p.stat().st_mtime_ns) for p in sidecars}
if pre_tree != post_tree or pre_sidecars != post_sidecars:
    raise SystemExit("ERROR: Source index changed during snapshot copy; aborting for consistency")
print(f"Cloned index files: {len(pre_tree)}, sidecars: {len(sidecars)}")
PY

# 3. Select up to 3 eligible Codex sessions, verify stability, exclude sensitive paths, redact secrets,
#    and write sanitized anonymous outputs (session_01..03.jsonl) without printing raw filenames.
mkdir -p "$STAGE_DIR/real_codex_sessions"
python3 - "$CODEX_SESSIONS_SRC" "$STAGE_DIR/real_codex_sessions" <<'PY'
import json, re, sys
from pathlib import Path

src_root = Path(sys.argv[1]).resolve()
dst_root = Path(sys.argv[2]).resolve()

EXCLUDE_SEGMENTS = {".private", ".env", "secrets", "credentials"}
SECRET_PATTERNS = [
    (re.compile(r"sk-[A-Za-z0-9_-]{16,}"), "[REDACTED_OPENAI_KEY]"),
    (re.compile(r"gh[pousr]_[A-Za-z0-9_]{16,}"), "[REDACTED_GITHUB_TOKEN]"),
    (re.compile(r"AKIA[0-9A-Z]{16}"), "[REDACTED_AWS_KEY]"),
    (re.compile(r"xox[baprs]-[0-9A-Za-z-]{10,}"), "[REDACTED_SLACK_TOKEN]"),
    (re.compile(r"(?i)(Bearer\s+)[A-Za-z0-9._-]{16,}"), r"\1[REDACTED_BEARER]"),
    (
        re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----[\s\S]*?-----END [A-Z ]*PRIVATE KEY-----"),
        "[REDACTED_PRIVATE_KEY]",
    ),
]

def is_excluded(p: Path) -> bool:
    parts = {part.lower() for part in p.parts}
    return bool(parts & EXCLUDE_SEGMENTS) or p.name.startswith(".env")

cands: list[tuple[int, Path]] = []
for p in src_root.rglob("*.jsonl"):
    if is_excluded(p):
        continue
    try:
        st = p.stat()
    except OSError:
        continue
    if st.st_size > 0:
        cands.append((st.st_size, p))

if not cands:
    raise SystemExit("ERROR: CODEX_SESSIONS_SRC contains 0 eligible .jsonl sessions")

in_band = sorted([c for c in cands if 5 * 1024 * 1024 <= c[0] <= 20 * 1024 * 1024], reverse=True)
others = sorted([c for c in cands if c[0] < 5 * 1024 * 1024], reverse=True)
picked = (in_band + others)[:3]
if not picked:
    picked = sorted(cands, reverse=True)[:3]

total_redactions = 0
for idx, (pre_sz, p) in enumerate(picked, start=1):
    pre_stat = p.stat()
    raw = p.read_text(encoding="utf-8", errors="replace")
    post_stat = p.stat()
    if (pre_stat.st_size, pre_stat.st_mtime_ns) != (post_stat.st_size, post_stat.st_mtime_ns):
        raise SystemExit("ERROR: Codex session file changed during copy; aborting")

    out_lines: list[str] = []
    for line in raw.splitlines():
        if not line.strip():
            continue
        for pat, repl in SECRET_PATTERNS:
            line, n = pat.subn(repl, line)
            total_redactions += n
        # Ensure JSON remains valid; normalize cwd if it contains user home prefix
        try:
            obj = json.loads(line)
            if obj.get("type") == "session_meta" and isinstance(obj.get("payload"), dict):
                cwd = obj["payload"].get("cwd")
                if isinstance(cwd, str) and cwd.startswith("/"):
                    obj["payload"]["cwd"] = "/workspace/redacted_private"
            out_lines.append(json.dumps(obj, ensure_ascii=False, separators=(",", ":")))
        except json.JSONDecodeError:
            out_lines.append(line)

    out_file = dst_root / f"session_{idx:02d}.jsonl"
    out_file.write_text("\n".join(out_lines) + "\n", encoding="utf-8")

print(f"Sanitized Codex sessions: {len(picked)}, redactions: {total_redactions}")
PY

# 4. Copy isomorphic workspaces & oracles from public frozen v1
cp -R "$PUBLIC_FROZEN/workspaces" "$STAGE_DIR/workspaces"
cp -R "$PUBLIC_FROZEN/oracles" "$STAGE_DIR/oracles"

# 5. Generate manifest.sha256.json and SHA256SUMS inside staging dir
python3 - "$STAGE_DIR" <<'PY'
import hashlib, json, sys
from pathlib import Path

root = Path(sys.argv[1])
files = sorted(
    [p for p in root.rglob("*") if p.is_file() and p.name not in ("SHA256SUMS", "manifest.sha256.json")],
    key=lambda p: p.relative_to(root).as_posix().encode("utf-8"),
)
entries = []
tree_hasher = hashlib.sha256()
for p in files:
    rel = p.relative_to(root).as_posix()
    data = p.read_bytes()
    digest = hashlib.sha256(data).hexdigest()
    tree_hasher.update(f"{rel}\0{digest}\0{len(data)}\n".encode("utf-8"))
    entries.append({
        "rel_path": rel,
        "sha256": digest,
        "byte_size": len(data),
        "readonly_required": True,
    })

manifest = {
    "manifest_version": 1,
    "corpus_id": "rsvu-frozen-private-v1",
    "sanitized": True,
    "tree_root_sha256": tree_hasher.hexdigest(),
    "file_count": len(entries),
    "files": entries,
}
(root / "manifest.sha256.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")

sum_files = sorted(
    [p for p in root.rglob("*") if p.is_file() and p.name != "SHA256SUMS"],
    key=lambda p: p.relative_to(root).as_posix().encode("utf-8"),
)
with (root / "SHA256SUMS").open("wb") as f:
    for p in sum_files:
        rel = p.relative_to(root).as_posix()
        digest = hashlib.sha256(p.read_bytes()).hexdigest()
        f.write(f"{digest}  {rel}\n".encode("utf-8"))
print(f"Private snapshot manifest ready: files={len(entries)}, tree_root_sha256={manifest['tree_root_sha256']}")
PY

# 6. Verify checksums & enforce strict owner-only permissions (0500 dirs / 0400 files / 0500 skeleton script)
(cd "$STAGE_DIR" && LC_ALL=C shasum -a 256 -c SHA256SUMS >/dev/null)
chmod -R go-rwx "$STAGE_DIR"
find "$STAGE_DIR" -type f -exec chmod 0400 {} +
if [ -f "$STAGE_DIR/workspaces/materialize_git_skeleton.sh" ]; then
  chmod 0500 "$STAGE_DIR/workspaces/materialize_git_skeleton.sh"
fi
find "$STAGE_DIR" -type d -exec chmod 0500 {} +

# 7. Atomically publish staged snapshot
mv "$STAGE_DIR" "$PRIVATE_ROOT"
STAGE_DIR=""
echo "Frozen private snapshot published (0500/0400): $PRIVATE_ROOT"
