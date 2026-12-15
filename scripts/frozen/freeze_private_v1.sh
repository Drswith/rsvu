#!/usr/bin/env bash
set -euo pipefail

# Build an offline, read-only APFS CoW private benchmark snapshot outside git.
# Never modifies ~/.cache/deja, ~/.local/share/deja, ~/.config/deja, or ~/.codex.

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
PUBLIC_FROZEN="$REPO_ROOT/fixtures/frozen/v1"
PRIVATE_ROOT="${RSVU_PRIVATE_BENCH_DIR:-$HOME/.local/share/rsvu-bench/private-v1}"
DEJA_SRC="${DEJA_INDEX_SRC:-$HOME/.cache/deja/index-v114.db}"
CODEX_SESSIONS_SRC="${CODEX_SESSIONS_SRC:-$HOME/.codex/sessions}"

if [ ! -d "$DEJA_SRC" ]; then
  echo "Source index directory not found: $DEJA_SRC" >&2
  exit 1
fi

if [ -e "$PRIVATE_ROOT" ]; then
  find "$PRIVATE_ROOT" -type d -exec chmod u+rwx {} + 2>/dev/null || true
  find "$PRIVATE_ROOT" -type f -exec chmod u+rw {} + 2>/dev/null || true
  rm -rf "$PRIVATE_ROOT"
fi

mkdir -p "$PRIVATE_ROOT"

# 1. APFS CoW clone of index-v114.db (and matching companion metadata if present)
cp -cR "$DEJA_SRC" "$PRIVATE_ROOT/index-v114.db"
for sidecar in "$HOME/.cache/deja/index-v114.db."*; do
  if [ -f "$sidecar" ]; then
    cp -c "$sidecar" "$PRIVATE_ROOT/$(basename "$sidecar")"
  fi
done

# 2. Clone up to 3 largest real Codex JSONL sessions (preferring 5-20 MiB range)
mkdir -p "$PRIVATE_ROOT/real_codex_sessions"
if [ -d "$CODEX_SESSIONS_SRC" ]; then
  python3 - "$CODEX_SESSIONS_SRC" "$PRIVATE_ROOT/real_codex_sessions" <<'PY'
import os, shutil, subprocess, sys
from pathlib import Path

src = Path(sys.argv[1])
dst = Path(sys.argv[2])
cands = []
for p in src.rglob("*.jsonl"):
    try:
        sz = p.stat().st_size
    except OSError:
        continue
    cands.append((sz, p))
# Prefer 5-20 MiB files first, then largest overall
in_band = sorted([c for c in cands if 5*1024*1024 <= c[0] <= 20*1024*1024], reverse=True)
others = sorted([c for c in cands if c[0] < 5*1024*1024], reverse=True)
picked = (in_band + others)[:3]
for sz, p in picked:
    out = dst / p.name
    subprocess.run(["cp", "-c", str(p), str(out)], check=True)
    print(f"Cloned {p.name} ({sz} bytes)")
PY
fi

# 3. Copy isomorphic workspaces & oracles from public frozen v1
cp -R "$PUBLIC_FROZEN/workspaces" "$PRIVATE_ROOT/workspaces"
cp -R "$PUBLIC_FROZEN/oracles" "$PRIVATE_ROOT/oracles"

# 4. Generate manifest.sha256.json and SHA256SUMS for private-v1
python3 - "$PRIVATE_ROOT" <<'PY'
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
print(f"Private snapshot tree_root_sha256={manifest['tree_root_sha256']} files={len(entries)}")
PY

# 5. Verify checksums & lock read-only
(cd "$PRIVATE_ROOT" && LC_ALL=C shasum -a 256 -c SHA256SUMS >/dev/null)
chmod -R a-w "$PRIVATE_ROOT"
echo "Frozen private snapshot ready and locked read-only: $PRIVATE_ROOT"
