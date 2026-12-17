#!/usr/bin/env bash
set -euo pipefail

VERSION="${RSVU_VERSION:-0.1.0}"
INSTALL_DIR="${RSVU_INSTALL_DIR:-${HOME}/.local/bin}"
TARGET="${RSVU_TARGET:-}"

if [[ -z "$TARGET" ]]; then
  OS="$(uname -s)"
  ARCH="$(uname -m)"
  case "${OS}/${ARCH}" in
    Darwin/arm64)
      TARGET="aarch64-apple-darwin"
      ;;
    *)
      echo "error: unsupported platform ${OS}/${ARCH} (currently prebuilt for Darwin/arm64)" >&2
      exit 1
      ;;
  esac
fi

BASE_URL="${RSVU_RELEASE_BASE_URL:-https://github.com/Drswith/rsvu/releases/download/v${VERSION}}"
ARCHIVE_NAME="rsvu-${VERSION}-${TARGET}.tar.gz"

TMP_DIR="$(mktemp -d)"
trap 'rm -rf "$TMP_DIR"' EXIT

echo "[rsvu-install] downloading ${ARCHIVE_NAME} from ${BASE_URL}"
curl -fsSL "${BASE_URL}/${ARCHIVE_NAME}" -o "${TMP_DIR}/${ARCHIVE_NAME}"
curl -fsSL "${BASE_URL}/SHA256SUMS" -o "${TMP_DIR}/SHA256SUMS"

EXPECTED_LINE="$(awk -v name="$ARCHIVE_NAME" '$2 == name { print; exit }' "${TMP_DIR}/SHA256SUMS")"
if [[ -z "$EXPECTED_LINE" ]]; then
  echo "error: SHA256SUMS missing entry for ${ARCHIVE_NAME}" >&2
  exit 1
fi
printf '%s\n' "$EXPECTED_LINE" > "${TMP_DIR}/SHA256SUMS.target"

(
  cd "$TMP_DIR"
  if command -v shasum >/dev/null 2>&1; then
    shasum -a 256 -c SHA256SUMS.target
  else
    sha256sum -c SHA256SUMS.target
  fi
)

tar -C "$TMP_DIR" -xzf "${TMP_DIR}/${ARCHIVE_NAME}"
if [[ ! -f "${TMP_DIR}/rsvu" ]]; then
  echo "error: extracted archive did not contain 'rsvu' binary" >&2
  exit 1
fi

mkdir -p "$INSTALL_DIR"
install -m 0755 "${TMP_DIR}/rsvu" "${INSTALL_DIR}/rsvu"

mkdir -p "${TMP_DIR}/smoke"
"${INSTALL_DIR}/rsvu" self-check \
  --db "${TMP_DIR}/smoke/selfcheck.db" \
  --verify-nomem-guard >/dev/null

echo "[rsvu-install] installed to ${INSTALL_DIR}/rsvu"
echo "Next steps:"
echo "  1. Run health diagnostics: ${INSTALL_DIR}/rsvu doctor"
echo "  2. Preview legacy cutover: ${INSTALL_DIR}/rsvu setup --from-deja --dry-run"
echo "  3. Apply one-step setup:  ${INSTALL_DIR}/rsvu setup --from-deja"
