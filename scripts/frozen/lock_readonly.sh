#!/usr/bin/env bash
set -euo pipefail

# Lock a frozen directory strictly read-only without stripping execute bits
# (preserves +x on executables like materialize_git_skeleton.sh: 0555/0444),
# or pass --unlock to restore ONLY owner write bit (never widening group/other).
TARGET="${1:-$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)/fixtures/frozen/v1}"
MODE="${2:-lock}"

if [ ! -d "$TARGET" ]; then
  echo "ERROR: Target directory not found: $TARGET" >&2
  exit 1
fi

if [ "$MODE" = "--unlock" ]; then
  chmod -R u+w "$TARGET"
  echo "Unlocked owner write bit: $TARGET"
elif [ "$MODE" = "lock" ]; then
  chmod -R a-w "$TARGET"
  echo "Locked read-only (a-w, preserving +x): $TARGET"
else
  echo "Usage: $0 [target_dir] [lock|--unlock]" >&2
  exit 2
fi
