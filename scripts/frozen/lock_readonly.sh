#!/usr/bin/env bash
set -euo pipefail

# Lock a frozen directory strictly read-only (0444 files, 0555 directories),
# or pass --unlock before regenerating/checkout if needed.
TARGET="${1:-$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)/fixtures/frozen/v1}"
MODE="${2:-lock}"

if [ "$MODE" = "--unlock" ]; then
  find "$TARGET" -type d -exec chmod u+rwx,go+rx {} +
  find "$TARGET" -type f -exec chmod u+rw,go+r {} +
  if [ -f "$TARGET/workspaces/materialize_git_skeleton.sh" ]; then
    chmod 0755 "$TARGET/workspaces/materialize_git_skeleton.sh"
  fi
  echo "Unlocked: $TARGET"
else
  find "$TARGET" -type f -exec chmod 0444 {} +
  find "$TARGET" -type d -exec chmod 0555 {} +
  echo "Locked read-only (0444/0555): $TARGET"
fi
