#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
TARGET="aarch64-apple-darwin"
OUT_DIR="${ROOT_DIR}/dist"
VERSION=""
SKIP_SMOKE=0

while [[ $# -gt 0 ]]; do
  case "$1" in
    --target)
      TARGET="${2:?missing value for --target}"
      shift 2
      ;;
    --version)
      VERSION="${2:?missing value for --version}"
      shift 2
      ;;
    --out-dir)
      OUT_DIR="${2:?missing value for --out-dir}"
      shift 2
      ;;
    --skip-smoke)
      SKIP_SMOKE=1
      shift
      ;;
    *)
      echo "usage: $0 [--target <TRIPLE>] [--version <SEMVER>] [--out-dir <DIR>] [--skip-smoke]" >&2
      exit 2
      ;;
  esac
done

if [[ -z "$VERSION" ]]; then
  VERSION="$(awk '
    /^\[workspace\.package\]/ { in_pkg = 1; next }
    /^\[/ { in_pkg = 0 }
    in_pkg && /^version[[:space:]]*=/ {
      gsub(/"/, "", $3)
      print $3
      exit
    }
  ' "${ROOT_DIR}/Cargo.toml")"
fi

if [[ -z "$VERSION" ]]; then
  echo "error: failed to resolve package version from Cargo.toml" >&2
  exit 1
fi

TOOLCHAIN_CHANNEL=""
if [[ -f "${ROOT_DIR}/rust-toolchain.toml" ]]; then
  TOOLCHAIN_CHANNEL="$(awk '
    /^channel[[:space:]]*=/ {
      gsub(/"/, "", $3)
      print $3
      exit
    }
  ' "${ROOT_DIR}/rust-toolchain.toml")"
fi
export RUSTUP_TOOLCHAIN="${RSVU_RUSTUP_TOOLCHAIN:-${TOOLCHAIN_CHANNEL:-1.100.1}}"

echo "[rsvu-release] building version=${VERSION} target=${TARGET} toolchain=${RUSTUP_TOOLCHAIN}"
(
  cd "$ROOT_DIR"
  cargo build --release --locked --target "$TARGET" --bin rsvu
)

BIN_PATH="${ROOT_DIR}/target/${TARGET}/release/rsvu"
if [[ ! -f "$BIN_PATH" ]]; then
  echo "error: built binary missing at $BIN_PATH" >&2
  exit 1
fi

HOST_OS="$(uname -s)"
HOST_ARCH="$(uname -m)"
if [[ "$SKIP_SMOKE" -eq 0 && "$HOST_OS" == "Darwin" && "$HOST_ARCH" == "arm64" && "$TARGET" == "aarch64-apple-darwin" ]]; then
  SMOKE_DIR="$(mktemp -d)"
  trap 'rm -rf "$SMOKE_DIR"' EXIT
  mkdir -p "${SMOKE_DIR}/home" "${SMOKE_DIR}/repo"
  git -C "${SMOKE_DIR}/repo" init -q

  echo "[rsvu-release] running isolated self-check & doctor smoke verification..."
  "$BIN_PATH" self-check \
    --db "${SMOKE_DIR}/smoke.db" \
    --cwd "${SMOKE_DIR}/repo" \
    --verify-nomem-guard \
    --memory-profile baseline >/dev/null
  "$BIN_PATH" doctor \
    --home-dir "${SMOKE_DIR}/home" \
    --json >/dev/null
  printf '' | "$BIN_PATH" mcp-stdio \
    --cwd "${SMOKE_DIR}/repo" \
    --runtime-dir "${SMOKE_DIR}/rt" \
    --host codex \
    --session release-smoke >/dev/null 2>&1 || true
fi

STAGE_DIR="$(mktemp -d)"
cleanup_stage() {
  rm -rf "$STAGE_DIR"
  if [[ -n "${SMOKE_DIR:-}" && -d "${SMOKE_DIR:-}" ]]; then
    rm -rf "$SMOKE_DIR"
  fi
}
trap cleanup_stage EXIT

cp "$BIN_PATH" "${STAGE_DIR}/rsvu"
chmod 0755 "${STAGE_DIR}/rsvu"
if [[ -f "${ROOT_DIR}/README.md" ]]; then
  cp "${ROOT_DIR}/README.md" "${STAGE_DIR}/README.md"
fi
if [[ -f "${ROOT_DIR}/LICENSE" ]]; then
  cp "${ROOT_DIR}/LICENSE" "${STAGE_DIR}/LICENSE"
fi

mkdir -p "$OUT_DIR"
OUT_ABS="$(cd "$OUT_DIR" && pwd)"
ARCHIVE_NAME="rsvu-${VERSION}-${TARGET}.tar.gz"
ARCHIVE_PATH="${OUT_ABS}/${ARCHIVE_NAME}"

COPYFILE_DISABLE=1 tar -C "$STAGE_DIR" -czf "$ARCHIVE_PATH" .

(
  cd "$OUT_ABS"
  shasum -a 256 "$ARCHIVE_NAME" > SHA256SUMS
  shasum -a 256 -c SHA256SUMS
)

echo "[rsvu-release] archive=${ARCHIVE_PATH}"
echo "[rsvu-release] checksums=${OUT_ABS}/SHA256SUMS"
