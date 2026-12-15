#!/usr/bin/env bash
set -euo pipefail

if [ "$#" -ne 1 ]; then
  echo "Usage: $0 <target_dir>" >&2
  exit 2
fi

TARGET_DIR="$1"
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

# 1. org_alpha/core_platform (main worktree + monorepo subpackages + linked worktree)
ALPHA_MAIN="$TARGET_ABS/org_alpha/core_platform"
init_repo "$ALPHA_MAIN" "packages/order-core/src" "packages/billing-sync/src"

ALPHA_WT="$TARGET_ABS/org_alpha/core_platform_wt_feat"
mkdir -p "$(dirname "$ALPHA_WT")"
git -C "$ALPHA_MAIN" worktree add -q -b feat/order-refactor "$ALPHA_WT"

# Symlink alias pointing to packages/order-core
mkdir -p "$TARGET_ABS/aliases"
ln -sfn "$ALPHA_MAIN/packages/order-core" "$TARGET_ABS/aliases/order_core_link"

# 2. org_beta/payment_gateway (independent repo B)
BETA_MAIN="$TARGET_ABS/org_beta/payment_gateway"
init_repo "$BETA_MAIN" "src"

# 3. org_gamma/order-core (independent repo with colliding leaf directory name)
GAMMA_MAIN="$TARGET_ABS/org_gamma/order-core"
init_repo "$GAMMA_MAIN" "src"

# 4. scratch/adhoc_scripts (non-Git plain directory)
SCRATCH_DIR="$TARGET_ABS/scratch/adhoc_scripts"
mkdir -p "$SCRATCH_DIR"
printf '# non-git scratch workspace\n' > "$SCRATCH_DIR/README.txt"

cat <<JSON > "$TARGET_ABS/materialized_topology.json"
{
  "root": "$TARGET_ABS",
  "proj_a_main_order": "$ALPHA_MAIN/packages/order-core",
  "proj_a_main_billing": "$ALPHA_MAIN/packages/billing-sync",
  "proj_a_wt_feature": "$ALPHA_WT/packages/order-core",
  "proj_a_symlink_alias": "$TARGET_ABS/aliases/order_core_link",
  "proj_b_independent": "$BETA_MAIN",
  "proj_b_same_name": "$GAMMA_MAIN",
  "scratch_non_git": "$SCRATCH_DIR"
}
JSON

cat "$TARGET_ABS/materialized_topology.json"
