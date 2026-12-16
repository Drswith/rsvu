#!/usr/bin/env bash
set -euo pipefail

# Read-only legacy fallback query wrapper (`DRS-208`).
# Clones legacy deja config/data/index directories into an ephemeral temporary directory,
# dereferences symlinks safely so live config/data files can NEVER be written via symlinks,
# aborts if any symlink survives inside SANDBOX, and runs `deja --json` strictly isolated.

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

mkdir -p "${SANDBOX_HOME}" "${SANDBOX_CFG}" "${SANDBOX_DATA}" "${SANDBOX_CACHE}/deja"

# Dereference symlinks for config and data so mutations inside SANDBOX can never traverse out.
copy_deref_dir() {
  local src="$1"
  local dst="$2"
  rm -rf "${dst}"
  if [[ -d "${src}" ]]; then
    cp -RL "${src}" "${dst}"
  else
    mkdir -p "${dst}"
  fi
}

# For large index bundles, resolve canonical source dir first and clone with APFS CoW when regular files.
copy_index_dir_safe() {
  local src="$1"
  local dst="$2"
  rm -rf "${dst}"
  if [[ -d "${src}" ]]; then
    local real_src
    real_src="$(cd "${src}" && pwd -P)"
    if [[ -n "$(find "${real_src}" -type l -print -quit 2>/dev/null)" ]]; then
      cp -RL "${real_src}" "${dst}"
    elif ! cp -cR "${real_src}" "${dst}" 2>/dev/null; then
      cp -RL "${real_src}" "${dst}"
    fi
  else
    mkdir -p "${dst}"
  fi
}

RESOLVED_IDX_DIR="$(resolve_bundle_dir "${IDX_DIR}")"
copy_deref_dir "${CFG_DIR}" "${SANDBOX_CFG}/deja"
copy_deref_dir "${DATA_DIR}" "${SANDBOX_DATA}/deja"
copy_index_dir_safe "${RESOLVED_IDX_DIR}" "${SANDBOX_IDX}"

# Hard security invariant: fail closed if any symlink exists inside SANDBOX before mutating or invoking deja.
if [[ -n "$(find "${SANDBOX}" -type l -print -quit 2>/dev/null)" ]]; then
  echo '{"error":"sandbox_symlink_detected"}' >&2
  exit 1
fi

# Neutralize any hardcoded path overrides in cloned config.toml so deja cannot redirect
# reads or writes outside SANDBOX regardless of config precedence.
CLONED_CFG_TOML="${SANDBOX_CFG}/deja/config.toml"
if [[ -f "${CLONED_CFG_TOML}" && ! -L "${CLONED_CFG_TOML}" ]]; then
  sed -E 's/^([[:space:]]*)(dir|index_dir|notes_file|policy_file)[[:space:]]*=/\1# neutralized-\2 =/' \
    "${CLONED_CFG_TOML}" > "${CLONED_CFG_TOML}.tmp"
  rm -f "${CLONED_CFG_TOML}"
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
