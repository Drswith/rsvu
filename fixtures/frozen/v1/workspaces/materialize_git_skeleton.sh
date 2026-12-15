#!/usr/bin/env bash
set -euo pipefail

if [ "$#" -ne 1 ]; then
  echo "Usage: $0 <target_dir>" >&2
  exit 2
fi

TARGET_DIR="$1"
if [ -L "$TARGET_DIR" ]; then
  echo "ERROR: target_dir must not be a symlink: $TARGET_DIR" >&2
  exit 1
fi
if [ -e "$TARGET_DIR" ]; then
  if [ ! -d "$TARGET_DIR" ]; then
    echo "ERROR: target_dir exists and is not a directory: $TARGET_DIR" >&2
    exit 1
  fi
  if [ -n "$(ls -A "$TARGET_DIR" 2>/dev/null)" ]; then
    echo "ERROR: target_dir must be empty or non-existent: $TARGET_DIR" >&2
    exit 1
  fi
fi

mkdir -p "$TARGET_DIR"
TARGET_ABS="$(cd "$TARGET_DIR" && pwd)"

init_repo() {
  local repo_dir="$1"
  shift
  mkdir -p "$repo_dir"
  git -C "$repo_dir" init -q -b main
  git -C "$repo_dir" config user.name "rsvu-fixture"
  git -C "$repo_dir" config user.email "fixture@rsvu.local"
  for sub in "$@"; do
    mkdir -p "$repo_dir/$sub"
    touch "$repo_dir/$sub/.keep"
  done
  git -C "$repo_dir" add .
  GIT_AUTHOR_DATE="2026-12-10T09:00:00Z" \
  GIT_COMMITTER_DATE="2026-12-10T09:00:00Z" \
    git -C "$repo_dir" commit -q -m "init frozen skeleton"
}

ALPHA_MAIN="$TARGET_ABS/org_alpha/core_platform"
init_repo "$ALPHA_MAIN" "packages/order-core/src" "packages/billing-sync/src"

ALPHA_WT="$TARGET_ABS/org_alpha/core_platform_wt_feat"
mkdir -p "$(dirname "$ALPHA_WT")"
git -C "$ALPHA_MAIN" worktree add -q -b feat/order-refactor "$ALPHA_WT"

mkdir -p "$TARGET_ABS/aliases"
ln -sfn "$ALPHA_MAIN/packages/order-core" "$TARGET_ABS/aliases/order_core_link"

BETA_MAIN="$TARGET_ABS/org_beta/payment_gateway"
init_repo "$BETA_MAIN" "src"

GAMMA_MAIN="$TARGET_ABS/org_gamma/order-core"
init_repo "$GAMMA_MAIN" "src"

SCRATCH_DIR="$TARGET_ABS/scratch/adhoc_scripts"
mkdir -p "$SCRATCH_DIR"
printf '# non-git scratch workspace\n' > "$SCRATCH_DIR/README.txt"

# Materialize noise project directories so all 2x/5x session_meta cwds resolve deterministically
init_repo "$TARGET_ABS/noise_org/unrelated_proj_101" "src"
init_repo "$TARGET_ABS/noise_org/unrelated_proj_102" "src"
init_repo "$TARGET_ABS/noise_org/unrelated_proj_103" "src"
init_repo "$TARGET_ABS/noise_org/unrelated_proj_501" "src"
init_repo "$TARGET_ABS/noise_org/unrelated_proj_502" "src"
init_repo "$TARGET_ABS/noise_org/unrelated_proj_503" "src"
init_repo "$TARGET_ABS/noise_org/unrelated_proj_504" "src"
init_repo "$TARGET_ABS/noise_org/unrelated_proj_505" "src"
init_repo "$TARGET_ABS/noise_org/unrelated_proj_506" "src"
init_repo "$TARGET_ABS/noise_org/unrelated_proj_507" "src"
init_repo "$TARGET_ABS/noise_org/unrelated_proj_508" "src"
init_repo "$TARGET_ABS/noise_org/unrelated_proj_509" "src"
init_repo "$TARGET_ABS/noise_org/unrelated_proj_510" "src"
init_repo "$TARGET_ABS/noise_org/unrelated_proj_511" "src"
init_repo "$TARGET_ABS/noise_org/unrelated_proj_512" "src"

cat <<JSON > "$TARGET_ABS/materialized_topology.json"
{
  "root": "$TARGET_ABS",
  "proj_a_main_order": "$ALPHA_MAIN/packages/order-core",
  "proj_a_main_billing": "$ALPHA_MAIN/packages/billing-sync",
  "proj_a_wt_feature": "$ALPHA_WT/packages/order-core",
  "proj_a_symlink_alias": "$TARGET_ABS/aliases/order_core_link",
  "proj_b_independent": "$BETA_MAIN",
  "proj_b_same_name": "$GAMMA_MAIN",
  "scratch_non_git": "$SCRATCH_DIR",
  "noise_workspaces": {
    "noise_2x_001": "$TARGET_ABS/noise_org/unrelated_proj_101",
    "noise_2x_002": "$TARGET_ABS/noise_org/unrelated_proj_102",
    "noise_2x_003": "$TARGET_ABS/noise_org/unrelated_proj_103",
    "noise_5x_001": "$TARGET_ABS/noise_org/unrelated_proj_501",
    "noise_5x_002": "$TARGET_ABS/noise_org/unrelated_proj_502",
    "noise_5x_003": "$TARGET_ABS/noise_org/unrelated_proj_503",
    "noise_5x_004": "$TARGET_ABS/noise_org/unrelated_proj_504",
    "noise_5x_005": "$TARGET_ABS/noise_org/unrelated_proj_505",
    "noise_5x_006": "$TARGET_ABS/noise_org/unrelated_proj_506",
    "noise_5x_007": "$TARGET_ABS/noise_org/unrelated_proj_507",
    "noise_5x_008": "$TARGET_ABS/noise_org/unrelated_proj_508",
    "noise_5x_009": "$TARGET_ABS/noise_org/unrelated_proj_509",
    "noise_5x_010": "$TARGET_ABS/noise_org/unrelated_proj_510",
    "noise_5x_011": "$TARGET_ABS/noise_org/unrelated_proj_511",
    "noise_5x_012": "$TARGET_ABS/noise_org/unrelated_proj_512"
  }
}
JSON

cat "$TARGET_ABS/materialized_topology.json"
