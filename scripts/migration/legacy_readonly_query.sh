#!/usr/bin/env bash
set -euo pipefail

# Read-only legacy fallback query wrapper (`DRS-208`).
# Clones legacy deja config/data/index directories into an ephemeral temporary directory
# (APFS CoW via `cp -cR` on macOS, fallback `cp -R`) and runs `deja --json` strictly inside
# an isolated HOME/XDG/DEJA_* environment so live `~/.cache/deja` is never opened or modified.

usage() {
  cat <<'EOF'
Usage: legacy_readonly_query.sh [--legacy-config-dir PATH] [--legacy-data-dir PATH] [--legacy-index-dir PATH] -- <deja args...>
EOF
}

CFG_DIR="${HOME}/.config/deja"
DATA_DIR="${HOME}/.local/share/deja"
IDX_DIR="${HOME}/.cache/deja"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --legacy-config-dir)
      CFG_DIR="$2"
      shift 2
      ;;
    --legacy-data-dir)
      DATA_DIR="$2"
      shift 2
      ;;
    --legacy-index-dir)
      IDX_DIR="$2"
      shift 2
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    --)
      shift
      break
      ;;
    *)
      break
      ;;
  esac
done

if [[ $# -eq 0 ]]; then
  usage >&2
  exit 2
fi

if ! command -v deja >/dev/null 2>&1; then
  echo '{"error":"deja_binary_not_found"}' >&2
  exit 127
fi

resolve_bundle_dir() {
  local raw="$1"
  if [[ -f "${raw}/sessions.bin" || -f "${raw}/tombstones" ]]; then
    echo "${raw}"
    return 0
  fi
  local best=""
  local best_ver=-1
  if [[ -d "${raw}" ]]; then
    for cand in "${raw}"/index-v*.db; do
      [[ -d "${cand}" && -f "${cand}/sessions.bin" ]] || continue
      local base="${cand##*/}"
      local ver="${base#index-v}"
      ver="${ver%.db}"
      if [[ "${ver}" =~ ^[0-9]+$ ]] && (( ver > best_ver )); then
        best_ver="${ver}"
        best="${cand}"
      fi
    done
    if [[ -n "${best}" ]]; then
      echo "${best}"
      return 0
    fi
    if [[ -d "${raw}/index.db" ]]; then
      echo "${raw}/index.db"
      return 0
    fi
  fi
  echo "${raw}"
}

SANDBOX="$(mktemp -d "${TMPDIR:-/tmp}/rsvu-deja-ro.XXXXXX")"
trap 'rm -rf "${SANDBOX}"' EXIT

SANDBOX_HOME="${SANDBOX}/home"
SANDBOX_CFG="${SANDBOX}/xdg_config"
SANDBOX_DATA="${SANDBOX}/xdg_data"
SANDBOX_CACHE="${SANDBOX}/xdg_cache"
SANDBOX_IDX="${SANDBOX_CACHE}/deja/index.db"

mkdir -p "${SANDBOX_HOME}" "${SANDBOX_CFG}/deja" "${SANDBOX_DATA}/deja" "${SANDBOX_IDX}"

cow_copy_dir() {
  local src="$1"
  local dst="$2"
  if [[ -d "${src}" ]]; then
    rm -rf "${dst}"
    if ! cp -cR "${src}" "${dst}" 2>/dev/null; then
      cp -R "${src}" "${dst}"
    fi
  fi
}

RESOLVED_IDX_DIR="$(resolve_bundle_dir "${IDX_DIR}")"
cow_copy_dir "${CFG_DIR}" "${SANDBOX_CFG}/deja"
cow_copy_dir "${DATA_DIR}" "${SANDBOX_DATA}/deja"
cow_copy_dir "${RESOLVED_IDX_DIR}" "${SANDBOX_IDX}"

# Neutralize any hardcoded path overrides in cloned config.toml so deja cannot redirect
# reads or writes outside SANDBOX regardless of config precedence.
CLONED_CFG_TOML="${SANDBOX_CFG}/deja/config.toml"
if [[ -f "${CLONED_CFG_TOML}" ]]; then
  sed -E 's/^([[:space:]]*)(dir|index_dir|notes_file|policy_file)[[:space:]]*=/\1# neutralized-\2 =/' \
    "${CLONED_CFG_TOML}" > "${CLONED_CFG_TOML}.tmp"
  mv "${CLONED_CFG_TOML}.tmp" "${CLONED_CFG_TOML}"
fi

env -u RUSTUP_TOOLCHAIN \
  HOME="${SANDBOX_HOME}" \
  XDG_CONFIG_HOME="${SANDBOX_CFG}" \
  XDG_DATA_HOME="${SANDBOX_DATA}" \
  XDG_CACHE_HOME="${SANDBOX_CACHE}" \
  DEJA_INDEX_DIR="${SANDBOX_IDX}" \
  DEJA_NOTES_FILE="${SANDBOX_DATA}/deja/notes.jsonl" \
  DEJA_POLICY_FILE="${SANDBOX_CFG}/deja/policy.json" \
  DEJA_OFFLINE=1 \
  DEJA_NO_AUTO_INDEX=1 \
  DEJA_NO_UPDATE_NOTICE=1 \
  deja --json "$@"
