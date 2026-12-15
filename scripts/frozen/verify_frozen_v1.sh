#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
FROZEN_DIR="$REPO_ROOT/fixtures/frozen/v1"

# 1. Coreutils / shasum verification
(cd "$FROZEN_DIR" && LC_ALL=C shasum -a 256 -c SHA256SUMS)

# 2. Exact file-set parity check (no untracked or missing files)
diff -u \
  <(cd "$FROZEN_DIR" && find . -type f ! -name 'SHA256SUMS' | sed 's|^\./||' | LC_ALL=C sort) \
  <(awk '{print $2}' "$FROZEN_DIR/SHA256SUMS" | LC_ALL=C sort)

# 3. Structural, byte-offset, hygiene, oracle, and git-skeleton verification
python3 "$REPO_ROOT/scripts/frozen/verify_frozen_v1.py"
