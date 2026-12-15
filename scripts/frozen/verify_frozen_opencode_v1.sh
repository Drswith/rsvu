#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
FROZEN_DIR="$REPO_ROOT/fixtures/frozen/opencode_v1"

(cd "$FROZEN_DIR" && LC_ALL=C shasum -a 256 -c SHA256SUMS)

diff -u \
  <(cd "$FROZEN_DIR" && find . -type f ! -name 'SHA256SUMS' | sed 's|^\./||' | LC_ALL=C sort) \
  <(awk '{print $2}' "$FROZEN_DIR/SHA256SUMS" | LC_ALL=C sort)

python3 - "$FROZEN_DIR" <<'PY'
import hashlib, json, pathlib, sys
root = pathlib.Path(sys.argv[1])
manifest = json.loads((root / "manifest.sha256.json").read_text())
for rel, expected in manifest["files"].items():
    actual = hashlib.sha256((root / rel).read_bytes()).hexdigest()
    if actual != expected:
        raise SystemExit(f"SHA256 mismatch for {rel}: expected {expected}, got {actual}")
print(f"VERIFIED OK: {root} ({len(manifest['files'])} files)")
PY
