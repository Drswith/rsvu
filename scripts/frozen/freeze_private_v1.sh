#!/usr/bin/env bash
set -euo pipefail

# Build an offline, read-only APFS CoW private benchmark snapshot outside git.
# Never modifies ~/.cache/deja, ~/.local/share/deja, ~/.config/deja, or ~/.codex.
# Enforces:
# - umask 077, canonical paths used uniformly in Python & shell
# - non-destructive exclusive target claim (no rm -rf on target, no chmod on pre-existing parent)
# - pre/post full file-set + (dev, ino, size, mtime_ns) consistency for index + sidecars
# - strict UTF-8 / JSONL validation, recursive path normalization & secret redaction,
#   post-redaction verification, and separated privacy status in manifest.sha256.json
# - >= 1 valid 5-20 MiB session required by default (configurable via RSVU_MIN_LONG_SESSION_BYTES)

umask 077

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
PUBLIC_FROZEN="$REPO_ROOT/fixtures/frozen/v1"
PRIVATE_ROOT_RAW="${RSVU_PRIVATE_BENCH_DIR:-$HOME/.local/share/rsvu-bench/private-v1}"
DEJA_SRC_RAW="${DEJA_INDEX_SRC:-$HOME/.cache/deja/index-v114.db}"
CODEX_SESSIONS_SRC_RAW="${CODEX_SESSIONS_SRC:-$HOME/.codex/sessions}"
MIN_LONG_BYTES="${RSVU_MIN_LONG_SESSION_BYTES:-5242880}"
MAX_LONG_BYTES="${RSVU_MAX_LONG_SESSION_BYTES:-20971520}"

# 1. Resolve canonical paths uniformly and validate target safety
RESOLVED_PATHS="$(python3 - "$REPO_ROOT" "$PUBLIC_FROZEN" "$DEJA_SRC_RAW" "$CODEX_SESSIONS_SRC_RAW" "$PRIVATE_ROOT_RAW" "$HOME" <<'PY'
import os, sys
from pathlib import Path

repo_root = Path(sys.argv[1]).resolve()
public_frozen = Path(sys.argv[2]).resolve()
deja_src = Path(sys.argv[3]).resolve()
codex_src = Path(sys.argv[4]).resolve()
# Resolve parent strictly, keep leaf name for non-existent target
raw_target = Path(os.path.expanduser(sys.argv[5]))
if not raw_target.is_absolute():
    raw_target = (Path.cwd() / raw_target)
target_parent = raw_target.parent.resolve()
private_root = target_parent / raw_target.name
home_dir = Path(sys.argv[6]).resolve()

def is_same_or_nested(a: Path, b: Path) -> bool:
    return a == b or a in b.parents or b in a.parents

if not deja_src.is_dir():
    raise SystemExit("ERROR: DEJA_INDEX_SRC directory not found")
if not codex_src.is_dir():
    raise SystemExit("ERROR: CODEX_SESSIONS_SRC directory not found")
if not (public_frozen / "workspaces").is_dir() or not (public_frozen / "oracles").is_dir():
    raise SystemExit("ERROR: PUBLIC_FROZEN workspaces/oracles missing")
if raw_target.is_symlink() or private_root == Path("/") or private_root == home_dir:
    raise SystemExit("ERROR: Refusing dangerous or symlink target path")
if private_root.exists():
    raise SystemExit("ERROR: Target already exists; refusing to overwrite or delete existing frozen snapshot")
if is_same_or_nested(private_root, repo_root):
    raise SystemExit("ERROR: Target must not be inside or overlap repository root")
for src in (public_frozen, deja_src, codex_src):
    if is_same_or_nested(private_root, src):
        raise SystemExit("ERROR: Target overlaps an input source directory")

print(f"{public_frozen}\t{deja_src}\t{codex_src}\t{private_root}\t{target_parent}")
PY
)"

IFS=$'\t' read -r PUBLIC_FROZEN DEJA_SRC CODEX_SESSIONS_SRC PRIVATE_ROOT PARENT_DIR <<< "$RESOLVED_PATHS"

# Create only missing parent directory components without altering pre-existing parent permissions
if [ ! -d "$PARENT_DIR" ]; then
  mkdir -p "$PARENT_DIR"
fi

# Atomically claim PRIVATE_ROOT via mkdir (fails if raced or already exists)
if ! mkdir -m 0700 "$PRIVATE_ROOT" 2>/dev/null; then
  echo "ERROR: Could not exclusively create target directory (already exists or permission denied): $PRIVATE_ROOT" >&2
  exit 1
fi

PUBLISHED=0
STAGE_DIR=""
cleanup() {
  if [ -n "${STAGE_DIR:-}" ] && [ -e "$STAGE_DIR" ]; then
    find "$STAGE_DIR" -type d -exec chmod u+rwx {} + 2>/dev/null || true
    find "$STAGE_DIR" -type f -exec chmod u+rw {} + 2>/dev/null || true
    rm -rf "$STAGE_DIR"
  fi
  if [ "$PUBLISHED" -eq 0 ] && [ -d "$PRIVATE_ROOT" ]; then
    find "$PRIVATE_ROOT" -type d -exec chmod u+rwx {} + 2>/dev/null || true
    find "$PRIVATE_ROOT" -type f -exec chmod u+rw {} + 2>/dev/null || true
    rmdir "$PRIVATE_ROOT" 2>/dev/null || rm -rf "$PRIVATE_ROOT"
  fi
}
trap cleanup EXIT

STAGE_DIR="$(mktemp -d "$PARENT_DIR/.rsvu-private-stage.XXXXXX")"
chmod 0700 "$STAGE_DIR"

# 2. Pre/post full enumeration + identity/size/mtime check for DEJA_SRC and its sidecars
DEJA_PARENT="$(dirname "$DEJA_SRC")"
DEJA_BASE="$(basename "$DEJA_SRC")"

python3 - "$DEJA_SRC" "$DEJA_PARENT" "$DEJA_BASE" "$STAGE_DIR" <<'PY'
import subprocess, sys
from pathlib import Path

deja_src = Path(sys.argv[1])
deja_parent = Path(sys.argv[2])
deja_base = sys.argv[3]
stage_dir = Path(sys.argv[4])

def snap_dir(root: Path) -> dict[str, tuple[int, int, int, int]]:
    out: dict[str, tuple[int, int, int, int]] = {}
    for p in sorted(root.rglob("*")):
        if p.is_file():
            st = p.lstat()
            out[p.relative_to(root).as_posix()] = (st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns)
    return out

def snap_sidecars() -> dict[str, tuple[Path, tuple[int, int, int, int]]]:
    out: dict[str, tuple[Path, tuple[int, int, int, int]]] = {}
    for p in sorted(deja_parent.glob(f"{deja_base}.*")):
        if p.is_file() and not p.name.endswith(".lock"):
            st = p.lstat()
            out[p.name] = (p, (st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns))
    return out

pre_tree = snap_dir(deja_src)
if not pre_tree:
    raise SystemExit("ERROR: DEJA_INDEX_SRC contains no files")
pre_sidecars = snap_sidecars()

subprocess.run(["cp", "-cR", str(deja_src), str(stage_dir / deja_base)], check=True)
for name, (sc_path, _) in pre_sidecars.items():
    subprocess.run(["cp", "-c", str(sc_path), str(stage_dir / name)], check=True)

post_tree = snap_dir(deja_src)
post_sidecars = snap_sidecars()

if pre_tree != post_tree:
    raise SystemExit("ERROR: DEJA_INDEX_SRC file set or metadata changed during copy; aborting")
if set(pre_sidecars.keys()) != set(post_sidecars.keys()):
    raise SystemExit("ERROR: Sidecar file set changed during copy; aborting")
for name in pre_sidecars:
    if pre_sidecars[name][1] != post_sidecars[name][1]:
        raise SystemExit("ERROR: Sidecar file metadata changed during copy; aborting")

# Verify copied destination matches source byte sizes and complete file set
copied_tree = {
    p.relative_to(stage_dir / deja_base).as_posix(): p.lstat().st_size
    for p in (stage_dir / deja_base).rglob("*")
    if p.is_file()
}
if {k: v[2] for k, v in pre_tree.items()} != copied_tree:
    raise SystemExit("ERROR: Copied index tree mismatch against source")
for name, (_, meta) in pre_sidecars.items():
    dst_sc = stage_dir / name
    if not dst_sc.is_file() or dst_sc.lstat().st_size != meta[2]:
        raise SystemExit("ERROR: Copied sidecar mismatch against source")

print(f"Cloned index files: {len(pre_tree)}, sidecars: {len(pre_sidecars)}")
PY

# 3. Validate, exclude, recursively sanitize, and post-verify up to 3 Codex sessions
mkdir -p "$STAGE_DIR/real_codex_sessions"
SESSION_META_JSON="$STAGE_DIR/.session_meta.json"
python3 - "$CODEX_SESSIONS_SRC" "$STAGE_DIR/real_codex_sessions" "$MIN_LONG_BYTES" "$MAX_LONG_BYTES" "$SESSION_META_JSON" <<'PY'
import json, os, re, sys
from pathlib import Path

src_root = Path(sys.argv[1])
dst_root = Path(sys.argv[2])
min_long_bytes = int(sys.argv[3])
max_long_bytes = int(sys.argv[4])
meta_out = Path(sys.argv[5])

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
    (
        re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----"),
        "[REDACTED_PRIVATE_KEY_HEADER]",
    ),
]
HOST_PATH_PATTERNS = [
    (re.compile(r"/Users/[A-Za-z0-9._-]+"), "/workspace/redacted_home"),
    (re.compile(r"/home/[A-Za-z0-9._-]+"), "/workspace/redacted_home"),
]
POST_SECRET_CHECK = [
    re.compile(r"sk-[A-Za-z0-9_-]{16,}"),
    re.compile(r"gh[pousr]_[A-Za-z0-9_]{16,}"),
    re.compile(r"AKIA[0-9A-Z]{16}"),
    re.compile(r"xox[baprs]-[0-9A-Za-z-]{10,}"),
    re.compile(r"(?i)Bearer\s+(?!\[REDACTED_BEARER\])[A-Za-z0-9._-]{16,}"),
    re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----"),
    re.compile(r"/Users/[A-Za-z0-9._-]+"),
    re.compile(r"/home/[A-Za-z0-9._-]+"),
]

def is_excluded(p: Path) -> bool:
    parts = {part.lower() for part in p.parts}
    return bool(parts & EXCLUDE_SEGMENTS) or p.name.startswith(".env")

def sanitize_str(s: str, counts: dict[str, int]) -> str:
    for pat, repl in SECRET_PATTERNS:
        s, n = pat.subn(repl, s)
        counts["secrets"] += n
    for pat, repl in HOST_PATH_PATTERNS:
        s, n = pat.subn(repl, s)
        counts["paths"] += n
    return s

def sanitize_obj(obj: object, counts: dict[str, int]) -> object:
    if isinstance(obj, str):
        return sanitize_str(obj, counts)
    if isinstance(obj, list):
        return [sanitize_obj(v, counts) for v in obj]
    if isinstance(obj, dict):
        return {
            (sanitize_str(k, counts) if isinstance(k, str) else k): sanitize_obj(v, counts)
            for k, v in obj.items()
        }
    return obj

def validate_and_sanitize(path: Path) -> tuple[list[bytes], dict[str, int]] | None:
    pre_st = path.lstat()
    raw_bytes = path.read_bytes()
    post_st = path.lstat()
    if (pre_st.st_dev, pre_st.st_ino, pre_st.st_size, pre_st.st_mtime_ns) != (
        post_st.st_dev, post_st.st_ino, post_st.st_size, post_st.st_mtime_ns
    ):
        raise SystemExit("ERROR: Codex session file changed during read; aborting")

    try:
        text = raw_bytes.decode("utf-8")
    except UnicodeDecodeError:
        return None

    lines = text.splitlines(keepends=True)
    if not lines:
        return None

    has_meta = False
    valid_msgs = 0
    counts = {"secrets": 0, "paths": 0}
    sanitized_lines: list[bytes] = []

    for idx, line in enumerate(lines):
        is_last = idx == len(lines) - 1
        stripped = line.rstrip("\r\n")
        if not stripped.strip():
            continue
        try:
            obj = json.loads(stripped)
        except json.JSONDecodeError:
            # Allow dropping only an incomplete trailing line without newline; reject internal corruption
            if is_last and not line.endswith("\n"):
                continue
            return None
        if not isinstance(obj, dict) or "type" not in obj:
            return None
        if obj.get("type") == "session_meta":
            pl = obj.get("payload")
            if not isinstance(pl, dict) or not (pl.get("session_id") or pl.get("id")):
                return None
            orig_cwd = pl.get("cwd")
            if isinstance(orig_cwd, str) and is_excluded(Path(orig_cwd)):
                return None
            has_meta = True
        elif obj.get("type") == "response_item":
            pl = obj.get("payload")
            if isinstance(pl, dict) and pl.get("type") in ("message", "function_call", "function_call_output"):
                valid_msgs += 1
        clean_obj = sanitize_obj(obj, counts)
        if clean_obj.get("type") == "session_meta" and isinstance(clean_obj.get("payload"), dict):
            cwd = clean_obj["payload"].get("cwd")
            if isinstance(cwd, str) and cwd.startswith("/"):
                clean_obj["payload"]["cwd"] = "/workspace/redacted_private"
        encoded = (json.dumps(clean_obj, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8")
        sanitized_lines.append(encoded)

    if not has_meta or valid_msgs == 0:
        return None

    # Independent post-sanitization verification before accepting
    joined = b"".join(sanitized_lines).decode("utf-8")
    for pat_idx, pat in enumerate(POST_SECRET_CHECK):
        if pat.search(joined) is not None:
            raise SystemExit(f"ERROR: Post-sanitization leak check failed (rule_index={pat_idx})")

    counts["valid_messages"] = valid_msgs
    counts["valid_bytes"] = sum(len(l) for l in sanitized_lines)
    return sanitized_lines, counts

all_files: list[tuple[int, Path]] = []
for p in src_root.rglob("*.jsonl"):
    if is_excluded(p):
        continue
    try:
        st = p.lstat()
    except OSError:
        continue
    if st.st_size > 0:
        all_files.append((st.st_size, p))

if not all_files:
    raise SystemExit("ERROR: CODEX_SESSIONS_SRC contains 0 eligible .jsonl sessions")

in_band = sorted([c for c in all_files if min_long_bytes <= c[0] <= max_long_bytes], reverse=True)
others = sorted([c for c in all_files if c[0] < min_long_bytes or c[0] > max_long_bytes], reverse=True)
ordered = in_band + others

picked_meta: list[dict[str, object]] = []
has_long = False
total_secrets = 0
total_paths = 0

for orig_sz, p in ordered:
    if len(picked_meta) >= 3:
        break
    res = validate_and_sanitize(p)
    if res is None:
        continue
    sanitized_lines, counts = res
    idx = len(picked_meta) + 1
    out_file = dst_root / f"session_{idx:02d}.jsonl"
    out_file.write_bytes(b"".join(sanitized_lines))
    total_secrets += counts["secrets"]
    total_paths += counts["paths"]
    if min_long_bytes <= counts["valid_bytes"] <= max_long_bytes or min_long_bytes <= orig_sz <= max_long_bytes:
        has_long = True
    picked_meta.append({
        "rel_path": f"real_codex_sessions/session_{idx:02d}.jsonl",
        "valid_messages": counts["valid_messages"],
        "valid_bytes": counts["valid_bytes"],
        "sanitized": True,
    })

if not picked_meta:
    raise SystemExit("ERROR: No valid UTF-8 Codex JSONL sessions passed structural validation")
if not has_long:
    raise SystemExit(
        f"ERROR: No valid long Codex session in [{min_long_bytes}, {max_long_bytes}] bytes"
    )

meta_out.write_text(json.dumps({
    "sessions": picked_meta,
    "redactions_secrets": total_secrets,
    "redactions_paths": total_paths,
}, indent=2), encoding="utf-8")
print(f"Sanitized Codex sessions: {len(picked_meta)}, secret_redactions: {total_secrets}, path_redactions: {total_paths}")
PY

# 4. Copy isomorphic workspaces & oracles from public frozen v1
cp -R "$PUBLIC_FROZEN/workspaces" "$STAGE_DIR/workspaces"
cp -R "$PUBLIC_FROZEN/oracles" "$STAGE_DIR/oracles"

# 5. Generate manifest.sha256.json (with separated privacy tiers) and SHA256SUMS
python3 - "$STAGE_DIR" "$SESSION_META_JSON" <<'PY'
import hashlib, json, sys
from pathlib import Path

root = Path(sys.argv[1])
sess_meta = json.loads(Path(sys.argv[2]).read_text(encoding="utf-8"))
Path(sys.argv[2]).unlink()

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
    if rel.startswith("real_codex_sessions/"):
        tier = "sanitized_codex_replay"
        san = True
    elif rel.startswith(("workspaces/", "oracles/")):
        tier = "public_frozen_oracle_or_topology"
        san = True
    else:
        tier = "raw_offline_index_owner_only"
        san = False
    entries.append({
        "rel_path": rel,
        "privacy_tier": tier,
        "sanitized": san,
        "sha256": digest,
        "byte_size": len(data),
        "readonly_required": True,
    })

manifest = {
    "manifest_version": 1,
    "corpus_id": "rsvu-frozen-private-v1",
    "privacy_status": {
        "index_v114_copy": {
            "sanitized": False,
            "access_policy": "offline_owner_only_0500_0400",
        },
        "codex_replay_corpus": {
            "sanitized": True,
            "redaction_verified": True,
            "sessions": sess_meta["sessions"],
        },
    },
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

# 6. Verify checksums & publish into exclusively claimed PRIVATE_ROOT, then lock 0500/0400
(cd "$STAGE_DIR" && LC_ALL=C shasum -a 256 -c SHA256SUMS >/dev/null)
python3 - "$STAGE_DIR" "$PRIVATE_ROOT" <<'PY'
import os, shutil, sys
from pathlib import Path

stage = Path(sys.argv[1])
target = Path(sys.argv[2])
for item in stage.iterdir():
    shutil.move(str(item), str(target / item.name))
stage.rmdir()
PY
STAGE_DIR=""

chmod -R go-rwx "$PRIVATE_ROOT"
find "$PRIVATE_ROOT" -type f -exec chmod 0400 {} +
if [ -f "$PRIVATE_ROOT/workspaces/materialize_git_skeleton.sh" ]; then
  chmod 0500 "$PRIVATE_ROOT/workspaces/materialize_git_skeleton.sh"
fi
find "$PRIVATE_ROOT" -type d -exec chmod 0500 {} +
PUBLISHED=1

echo "Frozen private snapshot published (0500/0400): $PRIVATE_ROOT"
