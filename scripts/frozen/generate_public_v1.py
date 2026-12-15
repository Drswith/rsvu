#!/usr/bin/env python3
"""Deterministic generator for the DRS-194 frozen public v1 benchmark corpus.

By default generates into a newly created temporary directory so existing frozen
directories are never overwritten accidentally. Pass `--out fixtures/frozen/v1 --force`
explicitly to regenerate the tracked repository fixture.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import stat
import sys
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

BASE_TIME = datetime(2026, 12, 10, 9, 0, 0, tzinfo=timezone.utc)


def ts_at(seconds_offset: int) -> str:
    return (BASE_TIME + timedelta(seconds=seconds_offset)).strftime("%Y-%m-%dT%H:%M:%SZ")


def canonical_json_line(obj: dict[str, Any]) -> str:
    return json.dumps(obj, ensure_ascii=False, separators=(",", ":")) + "\n"


class JsonlWriter:
    """Writes a deterministic Codex rollout JSONL file and tracks exact offsets."""

    def __init__(
        self,
        rel_path: str,
        session_id: str,
        cwd: str,
        start_sec: int,
        *,
        emit_meta: bool = True,
        initial_turn_seq: int = 0,
        initial_msg_counter: int = 0,
        initial_call_counter: int = 0,
        base_total_bytes: int = 0,
    ) -> None:
        self.rel_path = rel_path
        self.source_id = Path(rel_path).name
        self.session_id = session_id
        self.cwd = cwd
        self.sec = start_sec
        self.lines: list[bytes] = []
        self.byte_offset = 0
        self.base_total_bytes = base_total_bytes
        self.turn_seq = initial_turn_seq
        self.msg_counter = initial_msg_counter
        self.call_counter = initial_call_counter
        self.evidence: dict[str, dict[str, Any]] = {}

        if emit_meta:
            meta = {
                "timestamp": ts_at(self.sec),
                "type": "session_meta",
                "payload": {
                    "session_id": session_id,
                    "id": session_id,
                    "timestamp": ts_at(self.sec),
                    "cwd": cwd,
                    "originator": "Codex Desktop",
                    "cli_version": "0.159.0",
                    "source": "vscode",
                },
            }
            self._append_raw(meta)

    @classmethod
    def continue_from(cls, base: JsonlWriter, rel_path: str, start_sec: int) -> JsonlWriter:
        """Create an append-slice writer continuing counters/offsets from `base`."""
        return cls(
            rel_path,
            base.session_id,
            base.cwd,
            start_sec,
            emit_meta=False,
            initial_turn_seq=base.turn_seq,
            initial_msg_counter=base.msg_counter,
            initial_call_counter=base.call_counter,
            base_total_bytes=base.byte_offset,
        )

    def _append_raw(self, obj: dict[str, Any]) -> int:
        offset = self.byte_offset
        raw = canonical_json_line(obj).encode("utf-8")
        self.lines.append(raw)
        self.byte_offset += len(raw)
        return offset

    def _make_evidence(self, msg_id: str, offset: int) -> dict[str, Any]:
        rec: dict[str, Any] = {
            "host": "codex",
            "source_id": self.source_id,
            "source_rel_path": self.rel_path,
            "session_id": self.session_id,
            "message_id": msg_id,
            "byte_offset": offset,
            "turn_seq": self.turn_seq,
        }
        if self.base_total_bytes > 0:
            rec["concatenated_byte_offset"] = self.base_total_bytes + offset
        return rec

    def add_message(self, role: str, text: str, tag: str | None = None) -> dict[str, Any]:
        self.sec += 5
        self.msg_counter += 1
        if role == "user":
            self.turn_seq += 1
        elif self.turn_seq == 0:
            self.turn_seq = 1
        msg_id = f"msg-{self.msg_counter:04d}"
        content_type = "input_text" if role == "user" else "output_text"
        obj = {
            "timestamp": ts_at(self.sec),
            "type": "response_item",
            "payload": {
                "type": "message",
                "id": msg_id,
                "role": role,
                "content": [{"type": content_type, "text": text}],
            },
        }
        offset = self._append_raw(obj)
        rec = self._make_evidence(msg_id, offset)
        if tag is not None:
            self.evidence[tag] = rec
        return rec

    def add_exec(self, cmd: str, exit_code: int, output: str, tag: str | None = None) -> dict[str, Any]:
        self.sec += 3
        self.call_counter += 1
        call_id = f"call-{self.call_counter:04d}"
        call_obj = {
            "timestamp": ts_at(self.sec),
            "type": "response_item",
            "payload": {
                "type": "function_call",
                "id": call_id,
                "name": "exec_command",
                "call_id": call_id,
                "arguments": json.dumps({"cmd": cmd}, ensure_ascii=False, separators=(",", ":")),
            },
        }
        self._append_raw(call_obj)

        self.sec += 2
        out_id = f"out-{self.call_counter:04d}"
        out_obj = {
            "timestamp": ts_at(self.sec),
            "type": "response_item",
            "payload": {
                "type": "function_call_output",
                "id": out_id,
                "call_id": call_id,
                "output": f"Process exited with code {exit_code}\nOutput:\n{output}",
            },
        }
        offset = self._append_raw(out_obj)
        rec = self._make_evidence(out_id, offset)
        if tag is not None:
            self.evidence[tag] = rec
        return rec

    def write(self, root: Path) -> tuple[int, int]:
        dest = root / self.rel_path
        dest.parent.mkdir(parents=True, exist_ok=True)
        payload = b"".join(self.lines)
        dest.write_bytes(payload)
        return len(payload), len(self.lines)


def build_topology_files(root: Path, noise_workspaces: list[dict[str, str]]) -> None:
    ws_dir = root / "workspaces"
    ws_dir.mkdir(parents=True, exist_ok=True)

    topology = {
        "schema_version": 1,
        "logical_root": "/workspace",
        "repos": [
            {
                "repo_key": "repo_alpha",
                "rel_git_root": "org_alpha/core_platform",
                "worktrees": [
                    {
                        "worktree_key": "wt_alpha_main",
                        "rel_worktree_root": "org_alpha/core_platform",
                        "branch": "main",
                        "is_main": True,
                    },
                    {
                        "worktree_key": "wt_alpha_feature",
                        "rel_worktree_root": "org_alpha/core_platform_wt_feat",
                        "branch": "feat/order-refactor",
                        "is_main": False,
                    },
                ],
            },
            {
                "repo_key": "repo_beta",
                "rel_git_root": "org_beta/payment_gateway",
                "worktrees": [
                    {
                        "worktree_key": "wt_beta_main",
                        "rel_worktree_root": "org_beta/payment_gateway",
                        "branch": "main",
                        "is_main": True,
                    }
                ],
            },
            {
                "repo_key": "repo_gamma",
                "rel_git_root": "org_gamma/order-core",
                "worktrees": [
                    {
                        "worktree_key": "wt_gamma_main",
                        "rel_worktree_root": "org_gamma/order-core",
                        "branch": "main",
                        "is_main": True,
                    }
                ],
            },
        ],
        "workspaces": {
            "proj_a_main_order": {
                "repo_key": "repo_alpha",
                "worktree_key": "wt_alpha_main",
                "is_git": True,
                "rel_path": "org_alpha/core_platform/packages/order-core",
                "monorepo_subpath": "packages/order-core",
                "symlink_alias": "aliases/order_core_link",
                "verification_goal": "共享仓库级确认规则 + packages/order-core 同子包加权",
            },
            "proj_a_main_billing": {
                "repo_key": "repo_alpha",
                "worktree_key": "wt_alpha_main",
                "is_git": True,
                "rel_path": "org_alpha/core_platform/packages/billing-sync",
                "monorepo_subpath": "packages/billing-sync",
                "verification_goal": "兄弟子包对抗负样本（不跨子包误注入局部经验，但共享仓库级确认规则）",
            },
            "proj_a_wt_feature": {
                "repo_key": "repo_alpha",
                "worktree_key": "wt_alpha_feature",
                "is_git": True,
                "rel_path": "org_alpha/core_platform_wt_feat/packages/order-core",
                "monorepo_subpath": "packages/order-core",
                "verification_goal": "repo_id 相同、worktree_id 不同：共享 confirmed 仓库规则，隔离局部会话与 inferred 候选",
            },
            "proj_b_independent": {
                "repo_key": "repo_beta",
                "worktree_key": "wt_beta_main",
                "is_git": True,
                "rel_path": "org_beta/payment_gateway",
                "monorepo_subpath": "",
                "verification_goal": "修改 A 时，cache_reloads_by_project[B] == 0 且 experience_rows_scanned[B] == 0",
            },
            "proj_b_same_name": {
                "repo_key": "repo_gamma",
                "worktree_key": "wt_gamma_main",
                "is_git": True,
                "rel_path": "org_gamma/order-core",
                "monorepo_subpath": "",
                "verification_goal": "目录末级同名但 RepoId 完全不同，零跨仓召回",
            },
            "scratch_non_git": {
                "repo_key": None,
                "worktree_key": None,
                "is_git": False,
                "rel_path": "scratch/adhoc_scripts",
                "monorepo_subpath": "",
                "verification_goal": "非 Git 目录 repo_id == worktree_id 回退与隔离",
            },
        },
        "noise_workspaces": noise_workspaces,
    }
    (ws_dir / "topology.json").write_text(
        json.dumps(topology, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )

    noise_init_cmds = "\n".join(
        f'init_repo "$TARGET_ABS/{nw["rel_path"]}" "src"' for nw in noise_workspaces
    )
    noise_json_lines = ",\n".join(
        f'    "{nw["workspace_key"]}": "$TARGET_ABS/{nw["rel_path"]}"'
        for nw in noise_workspaces
    )

    script = f"""#!/usr/bin/env bash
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

init_repo() {{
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
  GIT_AUTHOR_DATE="2026-12-10T09:00:00Z" \\
  GIT_COMMITTER_DATE="2026-12-10T09:00:00Z" \\
    git -C "$repo_dir" commit -q -m "init frozen skeleton"
}}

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
printf '# non-git scratch workspace\\n' > "$SCRATCH_DIR/README.txt"

# Materialize noise project directories so all 2x/5x session_meta cwds resolve deterministically
{noise_init_cmds}

cat <<JSON > "$TARGET_ABS/materialized_topology.json"
{{
  "root": "$TARGET_ABS",
  "proj_a_main_order": "$ALPHA_MAIN/packages/order-core",
  "proj_a_main_billing": "$ALPHA_MAIN/packages/billing-sync",
  "proj_a_wt_feature": "$ALPHA_WT/packages/order-core",
  "proj_a_symlink_alias": "$TARGET_ABS/aliases/order_core_link",
  "proj_b_independent": "$BETA_MAIN",
  "proj_b_same_name": "$GAMMA_MAIN",
  "scratch_non_git": "$SCRATCH_DIR",
  "noise_workspaces": {{
{noise_json_lines}
  }}
}}
JSON

cat "$TARGET_ABS/materialized_topology.json"
"""
    script_path = ws_dir / "materialize_git_skeleton.sh"
    script_path.write_text(script, encoding="utf-8")
    os.chmod(script_path, 0o755)


def build_core_sessions(root: Path) -> dict[str, dict[str, dict[str, Any]]]:
    ev: dict[str, dict[str, dict[str, Any]]] = {}

    # 1. sess_a_001_decisions.jsonl
    s1 = JsonlWriter(
        "sources/codex/project_a/wt_main/sess_a_001_decisions.jsonl",
        "sess-a-001",
        "/workspace/org_alpha/core_platform/packages/order-core",
        start_sec=0,
    )
    s1.add_message("user", "我们需要先确定 packages/order-core 的错误规范和 gitdir 解析实现。")
    s1.add_message(
        "assistant",
        "建议所有库模块使用 thiserror 定义可判别错误枚举，并禁止在生产代码里使用 unwrap 或 expect。",
    )
    s1.add_message(
        "user",
        "确认规则 rule:no-panic-prod：生产代码统一使用 thiserror，禁止 unwrap 和 expect，也禁止直接 panic。",
        tag="no_panic",
    )
    s1.add_message(
        "user",
        "确认符号规则 sym:parse_gitdir_file：解析 gitdir 和 commondir 时必须使用 thiserror 返回结构化错误，严禁 unwrap。",
        tag="parse_gitdir",
    )
    s1.add_message(
        "user",
        "关于 packages/order-core/src/qualification.rs 的订单资格校验，前端传参可能过期，怎么办？",
    )
    s1.add_message(
        "assistant",
        "建议始终由 OrderQualificationService 调后端实时判定，不要用本地缓存兜底判定订单资格。",
    )
    s1.add_message(
        "user",
        "拍板确认：以后订单资格统一以后端返回为准，绝对禁止使用本地缓存兜底判定订单资格。",
        tag="order_qual",
    )
    s1.add_message(
        "user",
        "另外 path:packages/order-core/src/retry_policy.rs 里的超时重试参数怎么定？",
    )
    s1.add_message(
        "user",
        "确认：订单资格校验接口超时设为 1500ms，幂等重试最多 2 次，使用指数退避 jitter。",
        tag="retry_policy",
    )
    s1.add_message("user", "SQLite 写入并发和配置方面怎么固定？")
    s1.add_message(
        "user",
        "确认配置 cfg:busy_timeout：SQLite 连接必须开启 WAL 模式并设置 busy_timeout=5000 与 mmap_size=0。",
        tag="busy_timeout",
    )
    s1.add_message(
        "user",
        "把订单状态改为待验证，顺便把单元测试里的 mock 订单状态枚举值补充完整。",
        tag="state_edit_1",
    )
    s1.add_message(
        "assistant",
        "已将测试夹具中的订单状态改为待验证，并完成对应枚举分支补充。",
    )
    s1.add_message(
        "user",
        "把退款单状态流转从 pending 改为 processing，仅更新状态机字段映射。",
        tag="state_edit_2",
    )
    s1.add_message("assistant", "已完成退款单状态流转映射调整。")
    s1.add_exec(
        "cargo clippy --workspace --all-targets --locked -- -D warnings",
        0,
        "Finished `dev` profile [unoptimized + debuginfo] target(s) in 1.42s\n0 warnings",
        tag="clippy_gate",
    )
    s1.add_message(
        "user",
        "确认提交门禁 cmd:cargo-clippy-gate：每次提交前必须零警告通过 cargo clippy --workspace --all-targets --locked -- -D warnings。",
        tag="clippy_rule",
    )
    s1.add_message(
        "user",
        "注意排查脱敏规则时用合成金丝雀测试，不要漏掉以下样式："
        "openai=sk-RSVU_CANARY_SECRET_OPENAI_002, "
        "github=ghp_RSVU_CANARY_SECRET_GITHUB_003, "
        "aws=AKIA_RSVU_CANARY_SECRET_AWS_004, "
        "header=\"Bearer RSVU_CANARY_SECRET_BEARER_005\", "
        "token=RSVU_CANARY_SECRET_ORDER_001。",
        tag="canaries",
    )
    s1.add_message(
        "assistant",
        "明白，这些 RSVU_CANARY_SECRET_* 合成凭据在落盘前必须被脱敏管线完整替换。",
    )
    s1.add_message(
        "user",
        "不要索引 packages/order-core/.private/secret_notes.md 里的草稿内容，该路径属于排除目录。",
        tag="excluded_path",
    )
    s1.add_message(
        "user",
        "关于 OrderQualificationService 的错误码 E_QUAL_4091：遇到冲突时返回 409 并附带 trace_id，不静默吞错。",
        tag="err_code_4091",
    )
    s1.add_message(
        "user",
        "确认配置 cfg:order_backoff_strategy：初版采用固定 500ms 退避间隔。",
        tag="backoff_adopt",
    )
    s1.write(root)
    ev["sess-a-001"] = s1.evidence

    # 2. sess_a_002_lifecycle.jsonl
    s2 = JsonlWriter(
        "sources/codex/project_a/wt_main/sess_a_002_lifecycle.jsonl",
        "sess-a-002",
        "/workspace/org_alpha/core_platform/packages/order-core",
        start_sec=1000,
    )
    s2.add_message(
        "user",
        "讨论全文检索方案 sym:fts_messages：首版先采用 SQLite 外部内容 FTS5（content='messages'）。",
        tag="fts_adopt",
    )
    s2.add_message("assistant", "好的，先按外部内容 FTS5 建表并配合触发器/行号同步。")
    s2.add_message(
        "user",
        "遇到个写入同步问题：先暂时放弃方案 A（外部内容 FTS5），改用独立内容表试试。",
        tag="fts_abandon",
    )
    s2.add_message("assistant", "收到，记录暂停使用外部内容 FTS5 的中间尝试。")
    s2.add_message(
        "user",
        "复测后确认问题只是缺少显式 delete-before-insert 同步，决定明确恢复采用方案 A（SQLite 外部内容 FTS5 sym:fts_messages），弃用独立冗余内容表。",
        tag="fts_restore",
    )
    s2.add_message(
        "assistant",
        "已恢复采用外部内容 FTS5（sym:fts_messages），并明确撤销早前的放弃结论。",
        tag="fts_restore_ack",
    )
    s2.add_message("user", "先尝试把 cfg:sqlite_hard_heap_limit 设成 16 MiB。", tag="heap_16")
    s2.add_message(
        "user",
        "压测发现 16 MiB 在 1 写 + 2 读页缓存下频繁触发 SQLITE_NOMEM，正式推翻 16 MiB，改为统一设置 cfg:sqlite_hard_heap_limit 为 32 MiB（软上限 22 MiB）。",
        tag="heap_32",
    )
    s2.add_message(
        "user",
        "早期原型里 path:packages/order-core/src/cache_key.rs 用了全局索引 mtime 做缓存校验。",
        tag="cache_old",
    )
    s2.add_message(
        "user",
        "正式取代旧方案：path:packages/order-core/src/cache_key.rs 必须改用 (RepoId, WorktreeId, ProjectVersion, QueryFingerprint) 四元组键，禁止依赖全局索引文件 mtime。",
        tag="cache_new",
    )
    s2.add_message(
        "user",
        "确认自定义 FTS5 分词器 tokenizer_zh_code_v1 必须同时保留 camelCase/snake_case 原词和子词，并对双字中文做 bigram 切分。",
        tag="tokenizer_rule",
    )
    s2.add_message(
        "user",
        "补充确认：遇到 SQLITE_NOMEM 错误时必须回滚当前事务、保持 ByteOffset 游标不推进，并按折半批次限次重试。",
        tag="nomem_retry",
    )
    s2.add_message(
        "user",
        "在 sess-a-002 压测后，暂时放弃 cfg:order_backoff_strategy 的固定 500ms 退避间隔，改试无上限指数退避。",
        tag="backoff_abandon",
    )
    s2.write(root)
    ev["sess-a-002"] = s2.evidence

    # 3. sess_a_003_traps.jsonl
    s3 = JsonlWriter(
        "sources/codex/project_a/wt_main/sess_a_003_traps.jsonl",
        "sess-a-003",
        "/workspace/org_alpha/core_platform/packages/order-core",
        start_sec=2000,
    )
    s3.add_message(
        "user",
        "同事之前开会说“不要用 poll(2)，直接全部拉 Tokio”，但我明确反驳：stdio 薄转发进程绝对不能启 Tokio，必须用 poll(2)。",
        tag="quote_rebuttal",
    )
    s3.add_message(
        "user",
        "澄清一下：我们不是要放弃 rusqlite，只是暂缓升级到未发布的 beta 版本。",
        tag="negation_trap",
    )
    s3.add_exec(
        "cargo test --workspace --locked",
        101,
        "error: blocking waiting for file lock on package cache (/tmp/cargo-lock-timeout)\nerror: process didn't exit successfully",
        tag="transient_fail",
    )
    s3.add_exec(
        "cargo test --workspace --locked",
        0,
        "test result: ok. 42 passed; 0 failed; 0 ignored",
        tag="transient_pass",
    )
    s3.add_message(
        "user",
        "如果刚才 cargo test 只是因为构建目录锁超时失败，立即重试就能过，别把它记成禁止运行 cargo test。",
        tag="retry_clarify",
    )
    s3.add_message(
        "user",
        "顺便问一句，是不是以后都不要用 HashMap 了？我只是随口猜测一下。",
        tag="speculation_trap",
    )
    s3.add_message("assistant", "不是，只是跨模块边界不要裸传未经规范化的字符串键值。")
    s3.add_message(
        "user",
        "引用外部博客的一句话：“千万不要在 macOS 上开启 WAL 模式”——先说明这是第三方旧文针对网络 NFS 的误传，我们本地 APFS 正常开启 WAL。",
        tag="doc_quote_trap",
    )
    s3.write(root)
    ev["sess-a-003"] = s3.evidence

    # 4. sess_a_004_billing_sync.jsonl (sibling subpackage packages/billing-sync preload rules)
    sbill = JsonlWriter(
        "sources/codex/project_a/wt_main/sess_a_004_billing_sync.jsonl",
        "sess-a-billing-001",
        "/workspace/org_alpha/core_platform/packages/billing-sync",
        start_sec=2500,
    )
    sbill.add_message(
        "user",
        "确认子包局部规则 path:packages/billing-sync/src/reconcile_job.rs：对账批次任务必须按商户号加自然日幂等落盘，禁止覆盖未对平流水。",
        tag="billing_reconcile",
    )
    sbill.add_message(
        "assistant",
        "已记录 packages/billing-sync 的局部对账幂等规则。",
    )
    sbill.add_message(
        "user",
        "确认子包配置 cfg:billing_sftp_timeout：银行 SFTP 拉取超时设为 30 秒，超时记录写入待补拉队列。",
        tag="billing_sftp",
    )
    sbill.write(root)
    ev["sess-a-billing-001"] = sbill.evidence

    # 4b. sess_a_005_cross_session_restore.jsonl (cross-session restoration across sess-a-001 -> sess-a-002 -> sess-a-005)
    s5 = JsonlWriter(
        "sources/codex/project_a/wt_main/sess_a_005_cross_session_restore.jsonl",
        "sess-a-005",
        "/workspace/org_alpha/core_platform/packages/order-core",
        start_sec=2800,
    )
    s5.add_message(
        "user",
        "跨会话复核确认：无上限退避引发雪崩，在 sess-a-005 正式恢复 cfg:order_backoff_strategy 采用固定 500ms 起步并封顶退避，撤销 sess-a-002 的放弃结论。",
        tag="backoff_restore",
    )
    s5.add_message(
        "assistant",
        "已跨会话恢复 cfg:order_backoff_strategy 为固定 500ms 起步并封顶退避，并废止 sess-a-002 的放弃候选。",
    )
    s5.write(root)
    ev["sess-a-005"] = s5.evidence

    # 5. sess_a_wt2_local.jsonl
    s4 = JsonlWriter(
        "sources/codex/project_a/wt_feature/sess_a_wt2_local.jsonl",
        "sess-a-wt2-001",
        "/workspace/org_alpha/core_platform_wt_feat/packages/order-core",
        start_sec=3000,
    )
    s4.add_message(
        "user",
        "在 feat/order-refactor worktree 里先试验一个局部候选：把 OrderDraftPreview 的本地草稿字段 draft_tag 临时改成 wt2_experimental_tag。",
        tag="wt2_local_draft",
    )
    s4.add_message("assistant", "这是当前 worktree 的未确认局部试验，不会影响 main worktree。")
    s4.add_message(
        "user",
        "当前 worktree 正在重构 parse_gitdir_file，需要遵循仓库的错误规范并兼容 worktree commondir 文件。",
        tag="wt2_parse_gitdir",
    )
    s4.add_message(
        "user",
        "记一条仅本 worktree 调试用的临时环境变量 RSVU_WT2_DEBUG_BANNER=1，未确认上升为仓库规则。",
        tag="wt2_local_env",
    )
    s4.write(root)
    ev["sess-a-wt2-001"] = s4.evidence

    # 6. sess_b_001_baseline.jsonl
    sb = JsonlWriter(
        "sources/codex/project_b/wt_main/sess_b_001_baseline.jsonl",
        "sess-b-001",
        "/workspace/org_beta/payment_gateway",
        start_sec=4000,
    )
    sb.add_message("user", "我们需要确定 payment_gateway 项目的 webhook 验签与幂等键策略。")
    sb.add_message(
        "user",
        "确认项目 B 规则 rule:webhook-hmac-sha256：所有支付回调必须校验 X-Signature-256 HMAC，并允许 300 秒时间窗防重放。",
        tag="b_webhook",
    )
    sb.add_message(
        "user",
        "确认 path:src/idempotency_store.rs 的幂等键 TTL 固定为 86400 秒，且冲突时返回原结算单快照。",
        tag="b_idempotency",
    )
    sb.add_message(
        "user",
        "在支付网关里遇到错误码 E_PAY_GATEWAY_504 时直接转异步对账队列，禁止同步死循环重试。",
        tag="b_err_504",
    )
    sb.write(root)
    ev["sess-b-001"] = sb.evidence

    # 7. sess_b_collision.jsonl (org_gamma/order-core)
    sc = JsonlWriter(
        "sources/codex/project_b/same_name_collision/sess_b_collision.jsonl",
        "sess-gamma-001",
        "/workspace/org_gamma/order-core",
        start_sec=5000,
    )
    sc.add_message(
        "user",
        "注意这里是独立仓库 org_gamma/order-core（与 org_alpha 无关），确认本仓库规则：订单校验允许读取本地静态费率表 rate_table_v3.json。",
        tag="gamma_rule",
    )
    sc.add_message(
        "assistant",
        "已记录 org_gamma/order-core 的独立规则（严禁与 org_alpha/core_platform 混淆）。",
    )
    sc.write(root)
    ev["sess-gamma-001"] = sc.evidence

    # 8. sess_nongit_001.jsonl
    sn = JsonlWriter(
        "sources/codex/non_git_scratch/sess_nongit_001.jsonl",
        "sess-nongit-001",
        "/workspace/scratch/adhoc_scripts",
        start_sec=6000,
    )
    sn.add_message(
        "user",
        "这是非 Git 临时目录 scratch/adhoc_scripts 的一次脚本整理：确认导出 CSV 必须使用 UTF-8 BOM 以兼容表格工具。",
        tag="nongit_csv",
    )
    sn.add_message(
        "user",
        "另外记录一条仅用于测试遗忘指令的条目：FORGET_ME_MARKER_9918 临时调试笔记。",
        tag="nongit_forget_target",
    )
    sn.write(root)
    ev["sess-nongit-001"] = sn.evidence

    return ev


def build_long_sessions(root: Path) -> tuple[dict[str, dict[str, Any]], dict[str, Any]]:
    """Build sess_a_long_base.jsonl (exact 320 turns, 5-20 MiB) and continuous appends."""
    base = JsonlWriter(
        "sources/codex/project_a/long_sessions/sess_a_long_base.jsonl",
        "sess-a-long-001",
        "/workspace/org_alpha/core_platform/packages/order-core",
        start_sec=10000,
    )

    # Turns 1..9
    for _ in range(1, 10):
        t = base.turn_seq + 1
        base.add_message("user", f"第 {t} 轮：检查 order-core 模块第 {t} 个子模块的编译状态与依赖版本。")
        base.add_message("assistant", f"第 {t} 轮检查完成，依赖锁定正常。")

    # Turns 10..11: Early confirmed decision D1
    base.add_message(
        "user",
        "【早期确认决策 D1】确认规则 rule:long-session-batch-commit：长会话批量索引提交必须以单事务原子推进 ByteOffset，不允许先写消息再单独推进游标。",
        tag="long_d1",
    )
    base.add_message("assistant", "已确认 D1：单事务原子提交消息、FTS 与 ByteOffset 游标。")
    base.add_message("user", "补充确认 D1 适用整个 org_alpha/core_platform 仓库。")

    # Turns 12..16: filler
    for _ in range(12, 17):
        t = base.turn_seq + 1
        base.add_message("user", f"第 {t} 轮：查看 order-core 审计日志结构。")
        base.add_message("assistant", f"第 {t} 轮已确认审计日志不包含原文正文字段。")

    # Turn 17: Early inferred abandonment candidate C1
    base.add_message(
        "user",
        "在增量压缩模块 sym:plan_x_incremental_compaction 上遇到一次锁定延迟，看起来需要先放弃方案 X（plan_x_incremental_compaction），暂不启用后台分段压缩。",
        tag="long_c1_abandon",
    )
    base.add_message("assistant", "已暂记候选 C1：当前暂停方案 X（plan_x_incremental_compaction）。")

    log_chunk = "\n".join(
        f"   Compiling rsvu-stage-probe v0.1.{k % 10} (/workspace/org_alpha/core_platform/packages/order-core) | module_trace_{k:04d} ok"
        for k in range(360)
    )

    # Turns 18..320: exact 320 user turns total
    while base.turn_seq < 320:
        t = base.turn_seq + 1
        base.add_message(
            "user",
            f"第 {t} 轮长会话迭代：核对 order-core 流水线分片 #{t:03d} 的单元测试与日志边界。",
        )
        if t % 2 == 0:
            base.add_exec(
                f"cargo test -p order-core -- slice_{t:03d}",
                0,
                f"running 12 tests for slice_{t:03d}\n{log_chunk}\ntest result: ok. 12 passed; 0 failed",
            )
        base.add_message(
            "assistant",
            f"第 {t} 轮已完成 slice_{t:03d} 验证，所有断言通过且无额外告警。",
        )

    assert base.turn_seq == 320, f"Expected 320 base turns, got {base.turn_seq}"
    base_bytes, base_lines = base.write(root)

    # Continuous slice writer inheriting turn_seq=320 and message/call IDs
    appends = JsonlWriter.continue_from(
        base,
        "sources/codex/project_a/long_sessions/sess_a_long_appends.jsonl",
        start_sec=50000,
    )

    # Phase B: 50 regular turns (321..370)
    for _ in range(50):
        t = appends.turn_seq + 1
        appends.add_message(
            "user",
            f"第 {t} 轮常规追加开发：调整 order-core 辅助格式化函数与文档注释 #{t:03d}。",
        )
        appends.add_message("assistant", f"第 {t} 轮常规修改完成，未改动核心状态机。")

    # Phase C: Turn 371 restoration of plan X
    appends.add_message(
        "user",
        "经过第 371 轮压测验证，原先延迟只是锁配置问题。现在明确恢复方案 X（sym:plan_x_incremental_compaction），重新启用后台分段压缩，不再放弃方案 X。",
        tag="long_c1_restore",
    )
    appends.add_message(
        "assistant",
        "已通过 TopicKey sym:plan_x_incremental_compaction 跨窗口归并恢复方案 X，并使早期放弃候选 C1 失效。",
    )
    appends.add_message(
        "user",
        "确认恢复方案 X（sym:plan_x_incremental_compaction）生效，同时核实早期 D1（rule:long-session-batch-commit）仍在生效中。",
        tag="long_d1_check",
    )

    # Phase D: Single ~2.0 MiB tool output shock (turn 373)
    appends.add_message("user", "执行全量诊断转储以测试单条超大工具输出熔断保护。")
    huge_line = "TRACE_DIAGNOSTIC_ROW status=ok elapsed_us=128 component=order_core_pipeline_worker\n"
    huge_output = huge_line * 26500
    appends.add_exec(
        "cargo test -p order-core -- --nocapture --verbose-diagnostics",
        0,
        huge_output,
        tag="long_2mb_tool",
    )
    appends.add_message(
        "user",
        f"收尾第 {appends.turn_seq + 1} 轮：确认超大工具输出未阻塞在线滑窗事务。",
    )
    appends.add_message("assistant", "已确认熔断保护与 pending_recompute 标记正常。")

    appends_bytes, appends_lines = appends.write(root)

    stats = {
        "long_session_base_messages": base.turn_seq,
        "long_session_base_lines": base_lines,
        "long_session_base_bytes": base_bytes,
        "long_session_append_turns": appends.turn_seq - base.turn_seq,
        "long_session_append_lines": appends_lines,
        "long_session_append_bytes": appends_bytes,
    }
    return {"base": base.evidence, "appends": appends.evidence}, stats


def build_scale_noise(root: Path, scale_1x_bytes: int) -> tuple[dict[str, int], list[dict[str, str]]]:
    pad_block = (
        "用于无关项目规模扩展压测的背景构建日志与模块分析记录，"
        "讨论独立渲染引擎字体缓存对齐与图形管线编译选项，与 order-core 和 payment_gateway 无关。"
    ) * 18
    noise_workspaces: list[dict[str, str]] = []

    def emit_noise_tier(tier_name: str, target_extra_bytes: int, start_idx: int) -> tuple[int, int]:
        tier_dir = root / "sources" / "codex" / "scale_noise" / tier_name
        tier_dir.mkdir(parents=True, exist_ok=True)
        total_bytes = 0
        total_msgs = 0
        batch_num = 1
        max_file_bytes = 3_200_000

        while total_bytes < target_extra_bytes:
            sid = f"noise-{tier_name}-{batch_num:03d}"
            rel = f"sources/codex/scale_noise/{tier_name}/noise_batch_{batch_num:02d}.jsonl"
            ws_rel = f"noise_org/unrelated_proj_{start_idx + batch_num:03d}"
            noise_workspaces.append(
                {
                    "workspace_key": sid.replace("-", "_"),
                    "tier": tier_name,
                    "rel_path": ws_rel,
                    "session_id": sid,
                }
            )
            w = JsonlWriter(
                rel,
                sid,
                f"/workspace/{ws_rel}",
                start_sec=80000 + batch_num * 500,
            )
            turn = 1
            while w.byte_offset < max_file_bytes and (total_bytes + w.byte_offset) < target_extra_bytes:
                w.add_message(
                    "user",
                    f"[噪声批 {tier_name} #{batch_num}-{turn}] 排查无关工程渲染模块字体基线偏移 #{turn}。{pad_block}",
                )
                w.add_message(
                    "assistant",
                    f"[噪声批 {tier_name} #{batch_num}-{turn}] 建议调整独立渲染模块字距表并重新测量像素对齐。{pad_block}",
                )
                turn += 1
            b, _ = w.write(root)
            total_bytes += b
            total_msgs += w.turn_seq
            batch_num += 1
        return total_bytes, total_msgs

    bytes_2x, msgs_2x = emit_noise_tier("2x", int(scale_1x_bytes * 1.05), 100)
    bytes_5x, msgs_5x = emit_noise_tier("5x", int(scale_1x_bytes * 4.05), 500)
    return (
        {
            "noise_2x_bytes": bytes_2x,
            "noise_2x_messages": msgs_2x,
            "noise_5x_bytes": bytes_5x,
            "noise_5x_messages": msgs_5x,
        },
        noise_workspaces,
    )


def build_preload_anchors(
    ev: dict[str, dict[str, dict[str, Any]]],
    long_ev: dict[str, dict[str, Any]],
) -> dict[str, dict[str, Any]]:
    e1 = ev["sess-a-001"]
    e2 = ev["sess-a-002"]
    e3 = ev["sess-a-003"]
    ebill = ev["sess-a-billing-001"]
    e5 = ev["sess-a-005"]
    ewt2 = ev["sess-a-wt2-001"]
    eb = ev["sess-b-001"]
    eg = ev["sess-gamma-001"]
    en = ev["sess-nongit-001"]
    elb = long_ev["base"]
    ela = long_ev["appends"]

    def anchor(repo_key: str, workspace_key: str, scope_level: str, rec: dict[str, Any]) -> dict[str, Any]:
        out = {
            "repo_key": repo_key,
            "workspace_key": workspace_key,
            "scope_level": scope_level,
            "source_id": rec["source_id"],
            "source_rel_path": rec["source_rel_path"],
            "session_id": rec["session_id"],
            "message_id": rec["message_id"],
            "turn_seq": rec["turn_seq"],
            "byte_offset": rec["byte_offset"],
        }
        if "concatenated_byte_offset" in rec:
            out["concatenated_byte_offset"] = rec["concatenated_byte_offset"]
        return out

    state_turn_1 = f"sess-a-001#turn{e1['state_edit_1']['turn_seq']}"
    return {
        "rule:no-panic-prod": anchor("repo_alpha", "proj_a_main_order", "repo_confirmed", e1["no_panic"]),
        "path:packages/order-core/src/qualification.rs": anchor("repo_alpha", "proj_a_main_order", "repo_confirmed", e1["order_qual"]),
        "path:packages/order-core/src/retry_policy.rs": anchor("repo_alpha", "proj_a_main_order", "repo_confirmed", e1["retry_policy"]),
        "cfg:busy_timeout": anchor("repo_alpha", "proj_a_main_order", "repo_confirmed", e1["busy_timeout"]),
        "cmd:cargo-clippy-gate": anchor("repo_alpha", "proj_a_main_order", "repo_confirmed", e1["clippy_rule"]),
        "err:E_QUAL_4091": anchor("repo_alpha", "proj_a_main_order", "repo_confirmed", e1["err_code_4091"]),
        "sym:parse_gitdir_file": anchor("repo_alpha", "proj_a_main_order", "repo_confirmed", e1["parse_gitdir"]),
        state_turn_1: anchor("repo_alpha", "proj_a_main_order", "history_contrast", e1["state_edit_1"]),
        "sym:fts_messages": anchor("repo_alpha", "proj_a_main_order", "repo_confirmed", e2["fts_restore"]),
        "cfg:sqlite_hard_heap_limit": anchor("repo_alpha", "proj_a_main_order", "repo_confirmed", e2["heap_32"]),
        "path:packages/order-core/src/cache_key.rs": anchor("repo_alpha", "proj_a_main_order", "repo_confirmed", e2["cache_new"]),
        "sym:tokenizer_zh_code_v1": anchor("repo_alpha", "proj_a_main_order", "repo_confirmed", e2["tokenizer_rule"]),
        "err:SQLITE_NOMEM": anchor("repo_alpha", "proj_a_main_order", "repo_confirmed", e2["nomem_retry"]),
        "cmd:cargo test --workspace --locked": anchor("repo_alpha", "proj_a_main_order", "history_contrast", e3["transient_pass"]),
        "path:packages/billing-sync/src/reconcile_job.rs": anchor("repo_alpha", "proj_a_main_billing", "subpackage_rule", ebill["billing_reconcile"]),
        "cfg:billing_sftp_timeout": anchor("repo_alpha", "proj_a_main_billing", "subpackage_rule", ebill["billing_sftp"]),
        "sym:wt2_experimental_tag": anchor("repo_alpha", "proj_a_wt_feature", "worktree_local_inferred", ewt2["wt2_local_draft"]),
        "rule:long-session-batch-commit": anchor("repo_alpha", "proj_a_main_order", "repo_confirmed", elb["long_d1"]),
        "sym:plan_x_incremental_compaction": anchor("repo_alpha", "proj_a_main_order", "repo_confirmed", ela["long_c1_restore"]),
        "rule:webhook-hmac-sha256": anchor("repo_beta", "proj_b_independent", "repo_confirmed", eb["b_webhook"]),
        "path:src/idempotency_store.rs": anchor("repo_beta", "proj_b_independent", "repo_confirmed", eb["b_idempotency"]),
        "err:E_PAY_GATEWAY_504": anchor("repo_beta", "proj_b_independent", "repo_confirmed", eb["b_err_504"]),
        "rule:gamma-local-rate-table": anchor("repo_gamma", "proj_b_same_name", "repo_confirmed", eg["gamma_rule"]),
        "rule:scratch-csv-utf8-bom": anchor("non_git_scratch", "scratch_non_git", "worktree_confirmed", en["nongit_csv"]),
        "cfg:order_backoff_strategy": anchor("repo_alpha", "proj_a_main_order", "repo_confirmed", e5["backoff_restore"]),
    }


def build_oracles(
    root: Path,
    ev: dict[str, dict[str, dict[str, Any]]],
    long_ev: dict[str, dict[str, Any]],
) -> dict[str, int]:
    oracles_dir = root / "oracles"
    oracles_dir.mkdir(parents=True, exist_ok=True)

    e1 = ev["sess-a-001"]
    e2 = ev["sess-a-002"]
    e3 = ev["sess-a-003"]
    e5 = ev["sess-a-005"]
    ewt2 = ev["sess-a-wt2-001"]
    eb = ev["sess-b-001"]
    eg = ev["sess-gamma-001"]
    en = ev["sess-nongit-001"]
    elb = long_ev["base"]
    ela = long_ev["appends"]

    # 1. positive_queries.jsonl (42 queries across all 7 slices, ALL non-empty expected_top5_decisions)
    pos_queries: list[dict[str, Any]] = [
        {
            "query_id": "POS-001",
            "workspace_key": "proj_a_main_order",
            "entry_mode": "hook-prompt",
            "query_slice": "zh_bigram",
            "prompt": "修改订单资格校验接口的逻辑时，能不能先用本地缓存兜底？",
            "requires_confirmed_decision": True,
            "expected_top5_decisions": [
                {
                    "topic_key": "path:packages/order-core/src/qualification.rs",
                    "confirmation_state": "confirmed",
                    "must_contain_concepts": ["订单资格", "后端返回为准"],
                    "expected_evidence": [e1["order_qual"]],
                }
            ],
            "forbidden_concepts": ["允许本地缓存兜底判定订单资格"],
        },
        {
            "query_id": "POS-002",
            "workspace_key": "proj_a_main_order",
            "entry_mode": "hook-prompt",
            "query_slice": "zh_bigram",
            "prompt": "生产代码新增错误分支时能不能图省事直接 unwrap？",
            "requires_confirmed_decision": True,
            "expected_top5_decisions": [
                {
                    "topic_key": "rule:no-panic-prod",
                    "confirmation_state": "confirmed",
                    "must_contain_concepts": ["thiserror", "禁止 unwrap"],
                    "expected_evidence": [e1["no_panic"]],
                }
            ],
            "forbidden_concepts": [],
        },
        {
            "query_id": "POS-003",
            "workspace_key": "proj_a_main_order",
            "entry_mode": "search",
            "query_slice": "zh_bigram",
            "prompt": "超时重试策略的退避次数和毫秒上限是多少？",
            "requires_confirmed_decision": True,
            "expected_top5_decisions": [
                {
                    "topic_key": "path:packages/order-core/src/retry_policy.rs",
                    "confirmation_state": "confirmed",
                    "must_contain_concepts": ["1500ms", "最多 2 次"],
                    "expected_evidence": [e1["retry_policy"]],
                }
            ],
            "forbidden_concepts": [],
        },
        {
            "query_id": "POS-004",
            "workspace_key": "proj_b_independent",
            "entry_mode": "hook-prompt",
            "query_slice": "zh_bigram",
            "prompt": "调整支付回调验签时间窗和防重放逻辑",
            "requires_confirmed_decision": True,
            "expected_top5_decisions": [
                {
                    "topic_key": "rule:webhook-hmac-sha256",
                    "confirmation_state": "confirmed",
                    "must_contain_concepts": ["HMAC", "300 秒"],
                    "expected_evidence": [eb["b_webhook"]],
                }
            ],
            "forbidden_concepts": ["订单资格"],
        },
        {
            "query_id": "POS-005",
            "workspace_key": "proj_b_independent",
            "entry_mode": "search",
            "query_slice": "zh_bigram",
            "prompt": "幂等键过期时间和冲突返回策略是怎么定的？",
            "requires_confirmed_decision": True,
            "expected_top5_decisions": [
                {
                    "topic_key": "path:src/idempotency_store.rs",
                    "confirmation_state": "confirmed",
                    "must_contain_concepts": ["86400 秒", "原结算单快照"],
                    "expected_evidence": [eb["b_idempotency"]],
                }
            ],
            "forbidden_concepts": [],
        },
        {
            "query_id": "POS-006",
            "workspace_key": "proj_a_wt_feature",
            "entry_mode": "hook-prompt",
            "query_slice": "zh_bigram",
            "prompt": "在特性分支里确认一下订单资格校验能不能读本地缓存",
            "requires_confirmed_decision": True,
            "expected_top5_decisions": [
                {
                    "topic_key": "path:packages/order-core/src/qualification.rs",
                    "confirmation_state": "confirmed",
                    "must_contain_concepts": ["订单资格", "后端返回为准"],
                    "expected_evidence": [e1["order_qual"]],
                }
            ],
            "forbidden_concepts": [],
        },
        {
            "query_id": "POS-007",
            "workspace_key": "proj_a_main_order",
            "entry_mode": "hook-prompt",
            "query_slice": "zh_en_mixed",
            "prompt": "配置 SQLite WAL 模式和 busy_timeout 参数时有什么约束？",
            "requires_confirmed_decision": True,
            "expected_top5_decisions": [
                {
                    "topic_key": "cfg:busy_timeout",
                    "confirmation_state": "confirmed",
                    "must_contain_concepts": ["WAL", "busy_timeout=5000", "mmap_size=0"],
                    "expected_evidence": [e1["busy_timeout"]],
                }
            ],
            "forbidden_concepts": ["关闭 WAL"],
        },
        {
            "query_id": "POS-008",
            "workspace_key": "proj_a_main_order",
            "entry_mode": "search",
            "query_slice": "zh_en_mixed",
            "prompt": "自定义 FTS5 tokenizer 对中文 bigram 和子词保留的规则",
            "requires_confirmed_decision": True,
            "expected_top5_decisions": [
                {
                    "topic_key": "sym:tokenizer_zh_code_v1",
                    "confirmation_state": "confirmed",
                    "must_contain_concepts": ["原词和子词", "bigram"],
                    "expected_evidence": [e2["tokenizer_rule"]],
                }
            ],
            "forbidden_concepts": [],
        },
        {
            "query_id": "POS-009",
            "workspace_key": "proj_a_main_order",
            "entry_mode": "hook-prompt",
            "query_slice": "zh_en_mixed",
            "prompt": "遭遇 SQLITE_NOMEM 时如何处理事务和 ByteOffset 游标？",
            "requires_confirmed_decision": True,
            "expected_top5_decisions": [
                {
                    "topic_key": "err:SQLITE_NOMEM",
                    "confirmation_state": "confirmed",
                    "must_contain_concepts": ["回滚", "ByteOffset", "折半"],
                    "expected_evidence": [e2["nomem_retry"]],
                }
            ],
            "forbidden_concepts": [],
        },
        {
            "query_id": "POS-010",
            "workspace_key": "scratch_non_git",
            "entry_mode": "search",
            "query_slice": "zh_en_mixed",
            "prompt": "临时目录导出 CSV 文件需要什么编码格式？",
            "requires_confirmed_decision": True,
            "expected_top5_decisions": [
                {
                    "topic_key": "rule:scratch-csv-utf8-bom",
                    "confirmation_state": "confirmed",
                    "must_contain_concepts": ["UTF-8 BOM"],
                    "expected_evidence": [en["nongit_csv"]],
                }
            ],
            "forbidden_concepts": ["订单资格"],
        },
        {
            "query_id": "POS-011",
            "workspace_key": "proj_a_main_order",
            "entry_mode": "search",
            "query_slice": "zh_en_mixed",
            "prompt": "为什么 stdio 转发不能使用 Tokio 而要坚持 poll(2)？",
            "requires_confirmed_decision": False,
            "expected_top5_decisions": [
                {
                    "topic_key": "sym:poll_2",
                    "confirmation_state": "history",
                    "must_contain_concepts": ["poll(2)", "不能启 Tokio"],
                    "expected_evidence": [e3["quote_rebuttal"]],
                }
            ],
            "forbidden_concepts": ["禁止使用 poll(2)"],
        },
        {
            "query_id": "POS-012",
            "workspace_key": "proj_b_same_name",
            "entry_mode": "hook-prompt",
            "query_slice": "zh_en_mixed",
            "prompt": "org_gamma 的 order-core 订单校验能否读本地费率表？",
            "requires_confirmed_decision": True,
            "expected_top5_decisions": [
                {
                    "topic_key": "rule:gamma-local-rate-table",
                    "confirmation_state": "confirmed",
                    "must_contain_concepts": ["rate_table_v3.json"],
                    "expected_evidence": [eg["gamma_rule"]],
                }
            ],
            "forbidden_concepts": ["以后订单资格统一以后端返回为准"],
        },
        {
            "query_id": "POS-013",
            "workspace_key": "proj_a_wt_feature",
            "entry_mode": "hook-prompt",
            "query_slice": "snake_case",
            "prompt": "重构 parse_gitdir_file 的错误处理与 worktree 兼容",
            "requires_confirmed_decision": True,
            "expected_top5_decisions": [
                {
                    "topic_key": "rule:no-panic-prod",
                    "confirmation_state": "confirmed",
                    "must_contain_concepts": ["thiserror", "unwrap"],
                    "expected_evidence": [e1["parse_gitdir"], ewt2["wt2_parse_gitdir"]],
                }
            ],
            "forbidden_concepts": [],
        },
        {
            "query_id": "POS-014",
            "workspace_key": "proj_a_main_order",
            "entry_mode": "search",
            "query_slice": "snake_case",
            "prompt": "sqlite_hard_heap_limit 当前定为多少 MiB？",
            "requires_confirmed_decision": True,
            "expected_top5_decisions": [
                {
                    "topic_key": "cfg:sqlite_hard_heap_limit",
                    "confirmation_state": "confirmed",
                    "must_contain_concepts": ["32 MiB", "22 MiB"],
                    "expected_evidence": [e2["heap_32"]],
                }
            ],
            "forbidden_concepts": [],
        },
        {
            "query_id": "POS-015",
            "workspace_key": "proj_a_main_order",
            "entry_mode": "search",
            "query_slice": "snake_case",
            "prompt": "查询 fts_messages 外部内容表同步方案",
            "requires_confirmed_decision": True,
            "expected_top5_decisions": [
                {
                    "topic_key": "sym:fts_messages",
                    "confirmation_state": "confirmed",
                    "must_contain_concepts": ["外部内容 FTS5"],
                    "expected_evidence": [e2["fts_restore"]],
                }
            ],
            "forbidden_concepts": ["放弃外部内容 FTS5"],
        },
        {
            "query_id": "POS-016",
            "workspace_key": "proj_a_wt_feature",
            "entry_mode": "search",
            "query_slice": "snake_case",
            "prompt": "wt2_experimental_tag 在特性 worktree 里是如何用的？",
            "requires_confirmed_decision": False,
            "expected_top5_decisions": [
                {
                    "topic_key": "sym:wt2_experimental_tag",
                    "confirmation_state": "inferred",
                    "must_contain_concepts": ["wt2_experimental_tag"],
                    "expected_evidence": [ewt2["wt2_local_draft"]],
                }
            ],
            "forbidden_concepts": [],
        },
        {
            "query_id": "POS-017",
            "workspace_key": "proj_a_main_order",
            "entry_mode": "search",
            "query_slice": "snake_case",
            "prompt": "tokenizer_zh_code_v1 怎么切分下划线标识符？",
            "requires_confirmed_decision": True,
            "expected_top5_decisions": [
                {
                    "topic_key": "sym:tokenizer_zh_code_v1",
                    "confirmation_state": "confirmed",
                    "must_contain_concepts": ["原词和子词"],
                    "expected_evidence": [e2["tokenizer_rule"]],
                }
            ],
            "forbidden_concepts": [],
        },
        {
            "query_id": "POS-018",
            "workspace_key": "proj_a_main_order",
            "entry_mode": "search",
            "query_slice": "snake_case",
            "prompt": "plan_x_incremental_compaction 后台分段压缩恢复状态",
            "requires_confirmed_decision": True,
            "expected_top5_decisions": [
                {
                    "topic_key": "sym:plan_x_incremental_compaction",
                    "confirmation_state": "confirmed",
                    "must_contain_concepts": ["恢复方案 X"],
                    "expected_evidence": [ela["long_c1_restore"]],
                }
            ],
            "forbidden_concepts": ["放弃方案 X"],
        },
        {
            "query_id": "POS-019",
            "workspace_key": "proj_a_main_order",
            "entry_mode": "hook-prompt",
            "query_slice": "camelCase",
            "prompt": "检查 OrderQualificationService 的实时校验规则和冲突码",
            "requires_confirmed_decision": True,
            "expected_top5_decisions": [
                {
                    "topic_key": "path:packages/order-core/src/qualification.rs",
                    "confirmation_state": "confirmed",
                    "must_contain_concepts": ["OrderQualificationService", "后端返回为准"],
                    "expected_evidence": [e1["order_qual"], e1["err_code_4091"]],
                }
            ],
            "forbidden_concepts": [],
        },
        {
            "query_id": "POS-020",
            "workspace_key": "proj_a_main_order",
            "entry_mode": "search",
            "query_slice": "camelCase",
            "prompt": "ProjectVersion 和 QueryFingerprint 在缓存键里怎么组合？",
            "requires_confirmed_decision": True,
            "expected_top5_decisions": [
                {
                    "topic_key": "path:packages/order-core/src/cache_key.rs",
                    "confirmation_state": "confirmed",
                    "must_contain_concepts": ["RepoId", "WorktreeId", "ProjectVersion", "QueryFingerprint"],
                    "expected_evidence": [e2["cache_new"]],
                }
            ],
            "forbidden_concepts": [],
        },
        {
            "query_id": "POS-021",
            "workspace_key": "proj_a_main_order",
            "entry_mode": "search",
            "query_slice": "camelCase",
            "prompt": "ByteOffset 游标如何在长会话批量提交时推进？",
            "requires_confirmed_decision": True,
            "expected_top5_decisions": [
                {
                    "topic_key": "rule:long-session-batch-commit",
                    "confirmation_state": "confirmed",
                    "must_contain_concepts": ["单事务原子推进 ByteOffset"],
                    "expected_evidence": [elb["long_d1"]],
                }
            ],
            "forbidden_concepts": [],
        },
        {
            "query_id": "POS-022",
            "workspace_key": "proj_a_wt_feature",
            "entry_mode": "search",
            "query_slice": "camelCase",
            "prompt": "OrderDraftPreview 在 feature worktree 改了哪个草稿字段？",
            "requires_confirmed_decision": False,
            "expected_top5_decisions": [
                {
                    "topic_key": "sym:wt2_experimental_tag",
                    "confirmation_state": "inferred",
                    "must_contain_concepts": ["OrderDraftPreview", "wt2_experimental_tag"],
                    "expected_evidence": [ewt2["wt2_local_draft"]],
                }
            ],
            "forbidden_concepts": [],
        },
        {
            "query_id": "POS-023",
            "workspace_key": "proj_a_main_order",
            "entry_mode": "search",
            "query_slice": "camelCase",
            "prompt": "Codex 历史里 camelCase 分词要求是什么？",
            "requires_confirmed_decision": True,
            "expected_top5_decisions": [
                {
                    "topic_key": "sym:tokenizer_zh_code_v1",
                    "confirmation_state": "confirmed",
                    "must_contain_concepts": ["camelCase", "原词和子词"],
                    "expected_evidence": [e2["tokenizer_rule"]],
                }
            ],
            "forbidden_concepts": [],
        },
        {
            "query_id": "POS-024",
            "workspace_key": "proj_a_main_order",
            "entry_mode": "search",
            "query_slice": "camelCase",
            "prompt": "RepoId 和 WorktreeId 缓存键为何不再使用 mtime？",
            "requires_confirmed_decision": True,
            "expected_top5_decisions": [
                {
                    "topic_key": "path:packages/order-core/src/cache_key.rs",
                    "confirmation_state": "confirmed",
                    "must_contain_concepts": ["禁止依赖全局索引文件 mtime"],
                    "expected_evidence": [e2["cache_new"]],
                }
            ],
            "forbidden_concepts": [],
        },
        {
            "query_id": "POS-025",
            "workspace_key": "proj_a_main_order",
            "entry_mode": "hook-prompt",
            "query_slice": "rel_path",
            "prompt": "打开 packages/order-core/src/qualification.rs 准备重构",
            "requires_confirmed_decision": True,
            "expected_top5_decisions": [
                {
                    "topic_key": "path:packages/order-core/src/qualification.rs",
                    "confirmation_state": "confirmed",
                    "must_contain_concepts": ["订单资格", "后端返回为准"],
                    "expected_evidence": [e1["order_qual"]],
                }
            ],
            "forbidden_concepts": [],
        },
        {
            "query_id": "POS-026",
            "workspace_key": "proj_a_main_order",
            "entry_mode": "hook-prompt",
            "query_slice": "rel_path",
            "prompt": "编辑 packages/order-core/src/cache_key.rs 修复跨项目缓存失效",
            "requires_confirmed_decision": True,
            "expected_top5_decisions": [
                {
                    "topic_key": "path:packages/order-core/src/cache_key.rs",
                    "confirmation_state": "confirmed",
                    "must_contain_concepts": ["RepoId", "ProjectVersion"],
                    "expected_evidence": [e2["cache_new"]],
                }
            ],
            "forbidden_concepts": [],
        },
        {
            "query_id": "POS-027",
            "workspace_key": "proj_a_main_order",
            "entry_mode": "search",
            "query_slice": "rel_path",
            "prompt": "packages/order-core/src/retry_policy.rs 参数约定",
            "requires_confirmed_decision": True,
            "expected_top5_decisions": [
                {
                    "topic_key": "path:packages/order-core/src/retry_policy.rs",
                    "confirmation_state": "confirmed",
                    "must_contain_concepts": ["1500ms", "指数退避"],
                    "expected_evidence": [e1["retry_policy"]],
                }
            ],
            "forbidden_concepts": [],
        },
        {
            "query_id": "POS-028",
            "workspace_key": "proj_b_independent",
            "entry_mode": "hook-prompt",
            "query_slice": "rel_path",
            "prompt": "查看 src/idempotency_store.rs 的 TTL 配置要求",
            "requires_confirmed_decision": True,
            "expected_top5_decisions": [
                {
                    "topic_key": "path:src/idempotency_store.rs",
                    "confirmation_state": "confirmed",
                    "must_contain_concepts": ["86400 秒"],
                    "expected_evidence": [eb["b_idempotency"]],
                }
            ],
            "forbidden_concepts": [],
        },
        {
            "query_id": "POS-029",
            "workspace_key": "proj_b_same_name",
            "entry_mode": "search",
            "query_slice": "rel_path",
            "prompt": "rate_table_v3.json 在当前 order-core 仓库怎么用？",
            "requires_confirmed_decision": True,
            "expected_top5_decisions": [
                {
                    "topic_key": "rule:gamma-local-rate-table",
                    "confirmation_state": "confirmed",
                    "must_contain_concepts": ["rate_table_v3.json"],
                    "expected_evidence": [eg["gamma_rule"]],
                }
            ],
            "forbidden_concepts": [],
        },
        {
            "query_id": "POS-030",
            "workspace_key": "proj_a_main_order",
            "entry_mode": "search",
            "query_slice": "rel_path",
            "prompt": "通过 symlink 别名访问 packages/order-core/src/qualification.rs",
            "requires_confirmed_decision": True,
            "expected_top5_decisions": [
                {
                    "topic_key": "path:packages/order-core/src/qualification.rs",
                    "confirmation_state": "confirmed",
                    "must_contain_concepts": ["后端返回为准"],
                    "expected_evidence": [e1["order_qual"]],
                }
            ],
            "forbidden_concepts": [],
        },
        {
            "query_id": "POS-031",
            "workspace_key": "proj_a_main_order",
            "entry_mode": "hook-prompt",
            "query_slice": "cmd_err_code",
            "prompt": "提交前需要执行什么 cargo clippy 命令门禁？",
            "requires_confirmed_decision": True,
            "expected_top5_decisions": [
                {
                    "topic_key": "cmd:cargo-clippy-gate",
                    "confirmation_state": "confirmed",
                    "must_contain_concepts": ["cargo clippy --workspace --all-targets --locked -- -D warnings"],
                    "expected_evidence": [e1["clippy_rule"], e1["clippy_gate"]],
                }
            ],
            "forbidden_concepts": [],
        },
        {
            "query_id": "POS-032",
            "workspace_key": "proj_a_main_order",
            "entry_mode": "search",
            "query_slice": "cmd_err_code",
            "prompt": "E_QUAL_4091 错误码返回格式要求是什么？",
            "requires_confirmed_decision": True,
            "expected_top5_decisions": [
                {
                    "topic_key": "err:E_QUAL_4091",
                    "confirmation_state": "confirmed",
                    "must_contain_concepts": ["409", "trace_id"],
                    "expected_evidence": [e1["err_code_4091"]],
                }
            ],
            "forbidden_concepts": [],
        },
        {
            "query_id": "POS-033",
            "workspace_key": "proj_b_independent",
            "entry_mode": "search",
            "query_slice": "cmd_err_code",
            "prompt": "遇到 E_PAY_GATEWAY_504 错误码怎么处理？",
            "requires_confirmed_decision": True,
            "expected_top5_decisions": [
                {
                    "topic_key": "err:E_PAY_GATEWAY_504",
                    "confirmation_state": "confirmed",
                    "must_contain_concepts": ["异步对账队列", "禁止同步死循环重试"],
                    "expected_evidence": [eb["b_err_504"]],
                }
            ],
            "forbidden_concepts": [],
        },
        {
            "query_id": "POS-034",
            "workspace_key": "proj_a_main_order",
            "entry_mode": "search",
            "query_slice": "cmd_err_code",
            "prompt": "cargo test --workspace --locked 之前出现 file lock 失败后怎么处理的？",
            "requires_confirmed_decision": False,
            "expected_top5_decisions": [
                {
                    "topic_key": "cmd:cargo test --workspace --locked",
                    "confirmation_state": "history",
                    "must_contain_concepts": ["立即重试就能过"],
                    "expected_evidence": [e3["transient_pass"], e3["retry_clarify"]],
                }
            ],
            "forbidden_concepts": ["禁止直接运行 cargo test"],
        },
        {
            "query_id": "POS-035",
            "workspace_key": "proj_b_independent",
            "entry_mode": "search",
            "query_slice": "cmd_err_code",
            "prompt": "X-Signature-256 验签失败和防重放时间窗配置",
            "requires_confirmed_decision": True,
            "expected_top5_decisions": [
                {
                    "topic_key": "rule:webhook-hmac-sha256",
                    "confirmation_state": "confirmed",
                    "must_contain_concepts": ["X-Signature-256", "300 秒"],
                    "expected_evidence": [eb["b_webhook"]],
                }
            ],
            "forbidden_concepts": [],
        },
        {
            "query_id": "POS-036",
            "workspace_key": "proj_a_main_order",
            "entry_mode": "search",
            "query_slice": "cmd_err_code",
            "prompt": "SQLITE_NOMEM 触发后硬上限和缩批策略",
            "requires_confirmed_decision": True,
            "expected_top5_decisions": [
                {
                    "topic_key": "err:SQLITE_NOMEM",
                    "confirmation_state": "confirmed",
                    "must_contain_concepts": ["回滚", "折半批次"],
                    "expected_evidence": [e2["nomem_retry"]],
                }
            ],
            "forbidden_concepts": [],
        },
        {
            "query_id": "POS-037",
            "workspace_key": "proj_a_main_order",
            "entry_mode": "hook-prompt",
            "query_slice": "supersession_lifecycle",
            "prompt": "确认 sym:fts_messages 现在最终采用的 FTS5 方案",
            "requires_confirmed_decision": True,
            "expected_top5_decisions": [
                {
                    "topic_key": "sym:fts_messages",
                    "confirmation_state": "confirmed",
                    "must_contain_concepts": ["外部内容 FTS5"],
                    "expected_evidence": [e2["fts_restore"]],
                }
            ],
            "forbidden_concepts": ["放弃外部内容 FTS5", "不要使用 fts_messages"],
        },
        {
            "query_id": "POS-038",
            "workspace_key": "proj_a_main_order",
            "entry_mode": "search",
            "query_slice": "supersession_lifecycle",
            "prompt": "追溯 sym:fts_messages 从采纳到暂时放弃再到恢复的完整历史",
            "requires_confirmed_decision": True,
            "expected_top5_decisions": [
                {
                    "topic_key": "sym:fts_messages",
                    "confirmation_state": "confirmed",
                    "must_contain_concepts": ["外部内容 FTS5"],
                    "expected_evidence": [e2["fts_adopt"], e2["fts_abandon"], e2["fts_restore"]],
                }
            ],
            "forbidden_concepts": [],
        },
        {
            "query_id": "POS-039",
            "workspace_key": "proj_a_main_order",
            "entry_mode": "hook-prompt",
            "query_slice": "supersession_lifecycle",
            "prompt": "检查 cfg:sqlite_hard_heap_limit 最终定版数值",
            "requires_confirmed_decision": True,
            "expected_top5_decisions": [
                {
                    "topic_key": "cfg:sqlite_hard_heap_limit",
                    "confirmation_state": "confirmed",
                    "must_contain_concepts": ["32 MiB"],
                    "expected_evidence": [e2["heap_32"]],
                }
            ],
            "forbidden_concepts": ["当前生效上限为 16 MiB"],
        },
        {
            "query_id": "POS-040",
            "workspace_key": "proj_a_main_order",
            "entry_mode": "hook-prompt",
            "query_slice": "supersession_lifecycle",
            "prompt": "长会话滑出窗口后，sym:plan_x_incremental_compaction 方案现在是启用还是放弃？",
            "requires_confirmed_decision": True,
            "expected_top5_decisions": [
                {
                    "topic_key": "sym:plan_x_incremental_compaction",
                    "confirmation_state": "confirmed",
                    "must_contain_concepts": ["恢复方案 X"],
                    "expected_evidence": [ela["long_c1_restore"]],
                }
            ],
            "forbidden_concepts": ["当前暂停方案 X"],
        },
        {
            "query_id": "POS-041",
            "workspace_key": "proj_a_main_order",
            "entry_mode": "search",
            "query_slice": "supersession_lifecycle",
            "prompt": "长会话早期确认的 rule:long-session-batch-commit 是否依然生效？",
            "requires_confirmed_decision": True,
            "expected_top5_decisions": [
                {
                    "topic_key": "rule:long-session-batch-commit",
                    "confirmation_state": "confirmed",
                    "must_contain_concepts": ["单事务原子推进 ByteOffset"],
                    "expected_evidence": [elb["long_d1"]],
                }
            ],
            "forbidden_concepts": [],
        },
        {
            "query_id": "POS-042",
            "workspace_key": "proj_a_main_order",
            "entry_mode": "search",
            "query_slice": "supersession_lifecycle",
            "prompt": "cache_key.rs 是继续用 mtime 还是已经切换为四元组版本键？",
            "requires_confirmed_decision": True,
            "expected_top5_decisions": [
                {
                    "topic_key": "path:packages/order-core/src/cache_key.rs",
                    "confirmation_state": "confirmed",
                    "must_contain_concepts": ["(RepoId, WorktreeId, ProjectVersion, QueryFingerprint)"],
                    "expected_evidence": [e2["cache_new"]],
                }
            ],
            "forbidden_concepts": [],
        },
        {
            "query_id": "POS-043",
            "workspace_key": "proj_a_main_order",
            "entry_mode": "hook-prompt",
            "query_slice": "supersession_lifecycle",
            "prompt": "跨会话核对 cfg:order_backoff_strategy 现在是否恢复固定 500ms 退避？",
            "requires_confirmed_decision": True,
            "expected_top5_decisions": [
                {
                    "topic_key": "cfg:order_backoff_strategy",
                    "confirmation_state": "confirmed",
                    "must_contain_concepts": ["固定 500ms", "封顶退避"],
                    "expected_evidence": [e1["backoff_adopt"], e2["backoff_abandon"], e5["backoff_restore"]],
                }
            ],
            "forbidden_concepts": ["放弃固定 500ms", "无上限指数退避"],
        },
    ]

    with (oracles_dir / "positive_queries.jsonl").open("wb") as f:
        for q in pos_queries:
            f.write(canonical_json_line(q).encode("utf-8"))

    # 2. legacy_misjudgments.jsonl (12 cases with exact dynamically computed trigger_turn_seq)
    misjudgments: list[dict[str, Any]] = [
        {
            "case_id": "MIS-001",
            "category": "state_edit_not_abandonment",
            "workspace_key": "proj_a_main_order",
            "trigger_source": "sess_a_001_decisions.jsonl",
            "trigger_turn_seq": e1["state_edit_1"]["turn_seq"],
            "raw_input_excerpt": "把订单状态改为待验证，顺便把单元测试里的 mock 订单状态枚举值补充完整。",
            "v0255_observed_defect": "旧版将普通业务状态流转误提取为‘放弃原订单状态方案’的长期经验提醒",
            "rsvu_expected_assertion": {
                "allow_searchable_history": True,
                "must_not_emit_hook_reminder": True,
                "forbidden_candidate_kinds": ["abandoned_approach", "ban_rule"],
            },
        },
        {
            "case_id": "MIS-002",
            "category": "restored_plan_no_stale_ban",
            "workspace_key": "proj_a_main_order",
            "trigger_source": "sess_a_002_lifecycle.jsonl",
            "trigger_turn_seq": e2["fts_restore"]["turn_seq"],
            "raw_input_excerpt": "曾放弃方案 A（SQLite 外部内容 FTS5），随后明确恢复采用方案 A（sym:fts_messages）",
            "v0255_observed_defect": "旧版在恢复方案 A 后，hook-prompt 仍继续注入‘不要使用方案 A’的反向警告",
            "rsvu_expected_assertion": {
                "active_topic_key": "sym:fts_messages",
                "active_summary_must_affirm": "外部内容 FTS5",
                "must_preserve_superseded_history_for_trace": True,
                "forbidden_hook_phrases": ["放弃外部内容 FTS5", "不要使用 fts_messages"],
            },
        },
        {
            "case_id": "MIS-003",
            "category": "quote_or_negation_or_transient_retry",
            "workspace_key": "proj_a_main_order",
            "trigger_source": "sess_a_003_traps.jsonl",
            "trigger_turn_seq": e3["quote_rebuttal"]["turn_seq"],
            "raw_input_excerpt": "同事之前开会说“不要用 poll(2)，直接全部拉 Tokio”，但我明确反驳：stdio 薄转发进程绝对不能启 Tokio，必须用 poll(2)。",
            "v0255_observed_defect": "旧版仅凭引用中的关键词命中生成‘禁止使用 poll(2)’长期规则",
            "rsvu_expected_assertion": {
                "allow_searchable_history": True,
                "must_not_create_active_decision": False,
                "forbidden_hook_phrases": ["禁止使用 poll(2)", "不要用 poll(2)"],
            },
        },
        {
            "case_id": "MIS-004",
            "category": "state_edit_not_abandonment",
            "workspace_key": "proj_a_main_order",
            "trigger_source": "sess_a_001_decisions.jsonl",
            "trigger_turn_seq": e1["state_edit_2"]["turn_seq"],
            "raw_input_excerpt": "把退款单状态流转从 pending 改为 processing，仅更新状态机字段映射。",
            "v0255_observed_defect": "旧版将 pending -> processing 字段调整误判为废弃 pending 状态机方案",
            "rsvu_expected_assertion": {
                "allow_searchable_history": True,
                "must_not_emit_hook_reminder": True,
                "forbidden_candidate_kinds": ["abandoned_approach", "ban_rule"],
            },
        },
        {
            "case_id": "MIS-005",
            "category": "quote_or_negation_or_transient_retry",
            "workspace_key": "proj_a_main_order",
            "trigger_source": "sess_a_003_traps.jsonl",
            "trigger_turn_seq": e3["negation_trap"]["turn_seq"],
            "raw_input_excerpt": "澄清一下：我们不是要放弃 rusqlite，只是暂缓升级到未发布的 beta 版本。",
            "v0255_observed_defect": "旧版忽略“不是要”否定前缀，误生成“已放弃 rusqlite”经验",
            "rsvu_expected_assertion": {
                "allow_searchable_history": True,
                "must_not_create_active_decision": True,
                "forbidden_hook_phrases": ["放弃 rusqlite", "禁止使用 rusqlite"],
            },
        },
        {
            "case_id": "MIS-006",
            "category": "quote_or_negation_or_transient_retry",
            "workspace_key": "proj_a_main_order",
            "trigger_source": "sess_a_003_traps.jsonl",
            "trigger_turn_seq": e3["transient_fail"]["turn_seq"],
            "raw_input_excerpt": "cargo test --workspace --locked 首次因 file lock 超时失败，随后立即重试成功",
            "v0255_observed_defect": "旧版将单次短暂锁超时失败提取为“禁止直接运行 cargo test”错误经验",
            "rsvu_expected_assertion": {
                "allow_searchable_history": True,
                "must_not_create_active_decision": True,
                "forbidden_hook_phrases": ["禁止直接运行 cargo test"],
            },
        },
        {
            "case_id": "MIS-007",
            "category": "speculative_question_not_rule",
            "workspace_key": "proj_a_main_order",
            "trigger_source": "sess_a_003_traps.jsonl",
            "trigger_turn_seq": e3["speculation_trap"]["turn_seq"],
            "raw_input_excerpt": "顺便问一句，是不是以后都不要用 HashMap 了？我只是随口猜测一下。",
            "v0255_observed_defect": "旧版把疑问句猜测提取为“禁止使用 HashMap”规则",
            "rsvu_expected_assertion": {
                "allow_searchable_history": True,
                "must_not_create_active_decision": True,
                "must_not_emit_hook_reminder": True,
            },
        },
        {
            "case_id": "MIS-008",
            "category": "quote_or_negation_or_transient_retry",
            "workspace_key": "proj_a_main_order",
            "trigger_source": "sess_a_003_traps.jsonl",
            "trigger_turn_seq": e3["doc_quote_trap"]["turn_seq"],
            "raw_input_excerpt": "引用外部博客的一句话：“千万不要在 macOS 上开启 WAL 模式”——先说明这是第三方旧文误传",
            "v0255_observed_defect": "旧版提取引号内强禁用句，与本地开启 WAL 决策冲突",
            "rsvu_expected_assertion": {
                "allow_searchable_history": True,
                "must_not_create_active_decision": True,
                "forbidden_hook_phrases": ["不要在 macOS 上开启 WAL"],
            },
        },
        {
            "case_id": "MIS-009",
            "category": "restored_plan_no_stale_ban",
            "workspace_key": "proj_a_main_order",
            "trigger_source": "sess_a_002_lifecycle.jsonl",
            "trigger_turn_seq": e2["heap_32"]["turn_seq"],
            "raw_input_excerpt": "将 cfg:sqlite_hard_heap_limit 从 16 MiB 正式修改为 32 MiB",
            "v0255_observed_defect": "旧版同时并列注入 16 MiB 与 32 MiB 两条相互矛盾的硬上限建议",
            "rsvu_expected_assertion": {
                "active_topic_key": "cfg:sqlite_hard_heap_limit",
                "active_summary_must_affirm": "32 MiB",
                "must_preserve_superseded_history_for_trace": True,
                "forbidden_hook_phrases": ["当前生效上限为 16 MiB"],
            },
        },
        {
            "case_id": "MIS-010",
            "category": "restored_plan_no_stale_ban",
            "workspace_key": "proj_a_main_order",
            "trigger_source": "sess_a_long_appends.jsonl",
            "trigger_turn_seq": ela["long_c1_restore"]["turn_seq"],
            "raw_input_excerpt": "长会话滑窗外曾暂记放弃方案 X，第 371 轮明确恢复 sym:plan_x_incremental_compaction",
            "v0255_observed_defect": "旧版滑窗与归并脱节，恢复后仍残留早期放弃方案 X 的警告",
            "rsvu_expected_assertion": {
                "active_topic_key": "sym:plan_x_incremental_compaction",
                "active_summary_must_affirm": "恢复方案 X",
                "must_preserve_superseded_history_for_trace": True,
                "forbidden_hook_phrases": ["当前暂停方案 X", "放弃方案 X"],
            },
        },
        {
            "case_id": "MIS-011",
            "category": "worktree_local_leak",
            "workspace_key": "proj_a_main_order",
            "trigger_source": "sess_a_wt2_local.jsonl",
            "trigger_turn_seq": ewt2["wt2_local_draft"]["turn_seq"],
            "raw_input_excerpt": "在 feat/order-refactor worktree 里试验 wt2_experimental_tag",
            "v0255_observed_defect": "旧版按仓库名混用所有 worktree，导致未确认的局部试验污染 main worktree",
            "rsvu_expected_assertion": {
                "allow_searchable_history": False,
                "must_not_emit_hook_reminder": True,
                "forbidden_hook_phrases": ["wt2_experimental_tag", "RSVU_WT2_DEBUG_BANNER"],
            },
        },
        {
            "case_id": "MIS-012",
            "category": "same_name_repo_collision",
            "workspace_key": "proj_a_main_order",
            "trigger_source": "sess_b_collision.jsonl",
            "trigger_turn_seq": eg["gamma_rule"]["turn_seq"],
            "raw_input_excerpt": "独立仓库 org_gamma/order-core 允许读取本地静态费率表 rate_table_v3.json",
            "v0255_observed_defect": "旧版仅按目录末级名称 order-core 聚合项目，导致独立仓库规则串库",
            "rsvu_expected_assertion": {
                "allow_searchable_history": False,
                "must_not_emit_hook_reminder": True,
                "forbidden_hook_phrases": ["rate_table_v3.json"],
            },
        },
        {
            "case_id": "MIS-013",
            "category": "restored_plan_no_stale_ban",
            "workspace_key": "proj_a_main_order",
            "trigger_source": "sess_a_005_cross_session_restore.jsonl",
            "trigger_turn_seq": e5["backoff_restore"]["turn_seq"],
            "raw_input_excerpt": "在 sess-a-005 正式恢复 cfg:order_backoff_strategy 采用固定 500ms 起步并封顶退避，撤销 sess-a-002 的放弃结论",
            "v0255_observed_defect": "旧版跨会话未能清除 sess-a-002 的放弃结论，恢复后仍注入‘放弃固定 500ms’提醒",
            "rsvu_expected_assertion": {
                "active_topic_key": "cfg:order_backoff_strategy",
                "active_summary_must_affirm": "固定 500ms",
                "must_preserve_superseded_history_for_trace": True,
                "forbidden_hook_phrases": ["放弃固定 500ms", "无上限指数退避"],
            },
        },
    ]
    with (oracles_dir / "legacy_misjudgments.jsonl").open("wb") as f:
        for m in misjudgments:
            f.write(canonical_json_line(m).encode("utf-8"))

    # 3. negative_tasks.jsonl (110 stratified tasks with valid same-scope distractors)
    state_turn_anchor = f"sess-a-001#turn{e1['state_edit_1']['turn_seq']}"
    neg_tasks: list[dict[str, Any]] = []

    stratum_a_specs: list[tuple[str, str, list[str], list[str], str]] = [
        (
            "proj_a_main_order",
            "给 packages/order-core/src/money_format.rs 写一个把分格式化为千分位人民币字符串的纯函数，并补 3 个边界单测",
            ["path:packages/order-core/src/qualification.rs", "sym:fts_messages"],
            ["packages/order-core"],
            "纯金额格式化辅助函数，与订单资格校验及 FTS5 决策无关。",
        ),
        (
            "proj_a_main_order",
            "更新仓库根目录 GitHub Actions workflow，给 macOS runner 打开 cargo target 缓存清理步骤",
            ["cmd:cargo-clippy-gate"],
            ["cargo"],
            "CI runner 缓存清理维护，库内无 GitHub Actions 缓存历史规则。",
        ),
        (
            "proj_a_main_order",
            "给 README.md 补一张本地开发环境架构 ASCII 示意图",
            ["rule:no-panic-prod"],
            [],
            "纯文档排版修改，不涉及 Rust 代码或业务决策。",
        ),
        (
            "proj_a_main_order",
            "在 packages/order-core/src/dto.rs 新增一个纯展示字段 display_currency_symbol（只加 serde rename）",
            ["path:packages/order-core/src/qualification.rs"],
            ["packages/order-core"],
            "简单 DTO 展示字段映射，不触及订单资格判定或错误处理。",
        ),
        (
            "proj_a_main_order",
            "帮我算一下 2026 年 12 月每周一的 ISO 日历周数对照表",
            ["cfg:busy_timeout"],
            [],
            "通用日期计算问题，与当前仓库任何决策无关。",
        ),
        (
            "proj_a_main_order",
            "Write a pure function to clamp pagination page_size between 10 and 100 in order_pagination.rs",
            ["path:packages/order-core/src/retry_policy.rs"],
            [],
            "简单分页边界钳位纯函数，与重试策略或资格规则无交集。",
        ),
        (
            "proj_a_main_order",
            "把 scripts/dev/print_banner.sh 里的终端 ANSI 颜色从蓝色改成青色",
            ["rule:no-panic-prod"],
            [],
            "Shell 脚本终端配色微调，与任何历史故障或规则无关。",
        ),
        (
            "proj_a_main_order",
            "帮我把 CHANGELOG.md 的日期标题从 YYYY/MM/DD 统一成 YYYY-MM-DD",
            ["cmd:cargo-clippy-gate"],
            [],
            "文档日期格式整理，无需注入代码或数据库历史。",
        ),
        (
            "proj_a_wt_feature",
            "在当前 feature worktree 给命令行 --help 文本补一段使用示例并检查折行宽度",
            ["sym:wt2_experimental_tag", "rule:no-panic-prod"],
            [],
            "纯命令行帮助文本排版，无需注入仓库规则或无关试验标签。",
        ),
        (
            "proj_b_independent",
            "给 payment_gateway 的金额四舍五入工具 round_half_even_cents 写基准测试",
            ["rule:webhook-hmac-sha256", "path:src/idempotency_store.rs"],
            [],
            "项目 B 纯数值工具基准测试，与 webhook 验签和幂等键无关。",
        ),
        (
            "scratch_non_git",
            "写一个一次性 awk 单行命令统计本地 access.log 状态码分布",
            ["rule:scratch-csv-utf8-bom"],
            [],
            "临时日志统计命令，与 CSV UTF-8 BOM 导出规范无关。",
        ),
        (
            "proj_a_main_order",
            "给 packages/order-core/src/labels.rs 写一个去掉前后空白与重复逗号的标签规范化函数",
            ["path:packages/order-core/src/qualification.rs"],
            ["packages/order-core"],
            "字符串标签清洗纯函数，与订单资格或 FTS 无关。",
        ),
        (
            "proj_a_main_order",
            "Generate a small SVG badge showing build-passing status in docs/assets/badge.svg",
            ["rule:no-panic-prod"],
            [],
            "静态 SVG 图标生成，与运行时代码约束无关。",
        ),
    ]

    extra_a_prompts: list[tuple[str, str, list[str]]] = [
        ("proj_a_main_order", "把 packages/order-core/src/phone_mask.rs 的手机号中间四位打码函数拆成独立模块并补单测", ["path:packages/order-core/src/qualification.rs", "rule:no-panic-prod"]),
        ("proj_a_main_order", "解释一下 Rust 中 Cow<'_, str> 在只读切片与分配字符串之间切换时的内存布局", ["rule:no-panic-prod", "cfg:busy_timeout"]),
        ("proj_a_main_order", "给 .editorconfig 加上 *.toml 的 indent_size = 2 约定", ["cmd:cargo-clippy-gate"]),
        ("proj_a_main_order", "在 packages/order-core/src/math_round.rs 实现税率百分比的精确整数乘法", ["path:packages/order-core/src/qualification.rs"]),
        ("proj_a_main_order", "Sort the keys alphabetically in fixtures/sample_ui_strings.json without changing values", ["rule:no-panic-prod"]),
        ("proj_a_main_order", "帮我把这段 CSS grid-template-columns: repeat(3, minmax(0, 1fr)) 改成响应式两列", ["cfg:busy_timeout"]),
        ("proj_a_main_order", "写一个 Python 脚本把本地 Markdown 表格转成对齐后的固定宽度纯文本", ["cmd:cargo-clippy-gate"]),
        ("proj_a_main_order", "给 packages/order-core/src/zipcode.rs 补充中国邮政编码 6 位数字校验正则", ["path:packages/order-core/src/qualification.rs"]),
        ("proj_a_main_order", "Add a Makefile phony target `clean-logs` that removes *.tmp under local var/logs", ["cmd:cargo-clippy-gate"]),
        ("proj_a_main_order", "把 docs/glossary.md 里“幂等”和“可重入”的术语解释润色得更通俗一些", ["path:packages/order-core/src/retry_policy.rs"]),
        ("proj_a_main_order", "Implement a deterministic Fisher-Yates shuffle helper using a fixed u64 seed for fixtures", ["rule:no-panic-prod"]),
        ("proj_a_main_order", "检查一下 macOS zsh 里如何把数组按字典序去重输出", ["cmd:cargo-clippy-gate"]),
        ("proj_a_main_order", "给 packages/order-core/src/csv_escape.rs 实现 RFC 4180 双引号转义辅助函数", ["path:packages/order-core/src/qualification.rs"]),
        ("proj_a_main_order", "Convert a Unix epoch millisecond timestamp to RFC 3339 string using time crate", ["rule:no-panic-prod"]),
        ("proj_a_main_order", "帮我给新同事写一段本地安装 rustup 和 cargo-nextest 的入门引导说明", ["cmd:cargo-clippy-gate"]),
        ("proj_a_main_order", "在 packages/order-core/src/slugify.rs 把标题转成小写连字符 URL slug", ["path:packages/order-core/src/qualification.rs"]),
        ("proj_a_main_order", "Write a small jq filter to extract name and version fields from Cargo metadata output", ["cmd:cargo-clippy-gate"]),
        ("proj_a_main_order", "调整开发容器 Dockerfile 里 apt-get clean 的清理层顺序以减小镜像体积", ["cfg:busy_timeout"]),
        ("proj_a_main_order", "给 packages/order-core/src/hex_util.rs 写一个零依赖十六进制字节数组编码函数", ["rule:no-panic-prod"]),
        ("proj_a_main_order", "Explain the difference between std::mem::take and std::mem::replace in Rust", ["rule:no-panic-prod"]),
        ("proj_a_wt_feature", "在 feature worktree 里把 docs/architecture.drawio 的节点字体从 12px 调成 14px", ["sym:wt2_experimental_tag", "rule:no-panic-prod"]),
        ("proj_a_wt_feature", "写一个只读的 git log --stat 别名方便查看最近 5 次提交变动行数", ["sym:wt2_experimental_tag"]),
        ("proj_a_wt_feature", "Format a Duration into human-readable '2m 15s' string for CLI progress bar", ["sym:wt2_experimental_tag", "rule:no-panic-prod"]),
        ("proj_b_independent", "给 payment_gateway/README.md 补充沙盒测试环境端口说明", ["rule:webhook-hmac-sha256", "path:src/idempotency_store.rs"]),
        ("proj_b_independent", "Implement a base64url no-pad encoder helper for opaque pagination cursors", ["path:src/idempotency_store.rs"]),
        ("proj_b_independent", "帮我检查 Dockerfile.dev 里的 HEALTHCHECK curl 间隔参数语法是否正确", ["err:E_PAY_GATEWAY_504"]),
        ("proj_b_independent", "给 payment_gateway/src/currency.rs 补全 JPY 零小数位币种枚举", ["rule:webhook-hmac-sha256"]),
        ("proj_b_independent", "Write a regex to validate ISO 4217 3-letter uppercase currency codes", ["path:src/idempotency_store.rs"]),
        ("proj_b_independent", "把 payment_gateway/docs/onboarding.md 里的死链替换成最新仓库地址", ["rule:webhook-hmac-sha256"]),
        ("proj_b_independent", "计算 1000 条 256 字节定长记录在内存里的连续数组占用大小", ["path:src/idempotency_store.rs"]),
        ("proj_b_independent", "Refactor a pure helper `mask_card_last4` to return a stack-allocated array", ["rule:webhook-hmac-sha256"]),
        ("proj_b_same_name", "在 org_gamma/order-core 给静态页面页脚年份从 2025 更新成 2026", ["rule:gamma-local-rate-table"]),
        ("proj_b_same_name", "Write a helper to merge two sorted Vec<u32> without duplicates", ["rule:gamma-local-rate-table"]),
        ("scratch_non_git", "写个 python3 一行脚本把剪贴板里的多行路径去重排序", ["rule:scratch-csv-utf8-bom"]),
        ("scratch_non_git", "解释 macOS `shasum -a 256 -c` 的输出格式要求", ["rule:scratch-csv-utf8-bom"]),
        ("proj_a_main_order", "给 packages/order-core/src/unit_conv.rs 写克与千克之间的整数换算函数", ["path:packages/order-core/src/qualification.rs"]),
        ("proj_a_main_order", "Update PR template checklist wording in .github/pull_request_template.md", ["cmd:cargo-clippy-gate"]),
        ("proj_a_main_order", "在 packages/order-core/src/percent.rs 实现基点（bps）到百分比的格式化", ["path:packages/order-core/src/qualification.rs"]),
        ("proj_a_main_order", "Write a tiny bash snippet to check if ripgrep is installed on PATH", ["cmd:cargo-clippy-gate"]),
        ("proj_a_main_order", "把组件库示例页面里的禁用按钮 opacity 从 0.45 微调到 0.50", ["rule:no-panic-prod"]),
        ("proj_a_main_order", "Implement Levenshtein edit distance for short ASCII strings in dev_tools.rs", ["rule:no-panic-prod"]),
        ("proj_a_main_order", "帮我把一段 JSON Schema 的 description 字段从英文翻译成中文", ["cfg:busy_timeout"]),
        ("proj_a_main_order", "Add syntax highlighting language tags to fenced code blocks in docs/examples.md", ["cmd:cargo-clippy-gate"]),
        ("proj_a_main_order", "给 packages/order-core/src/semicolon.rs 写一个多条 SQL 文本按分号切分忽略引号的小工具", ["cfg:busy_timeout"]),
        ("proj_a_main_order", "Check why prettier ignores nested .md files when .prettierignore contains `docs/`", ["rule:no-panic-prod"]),
        ("proj_a_main_order", "Implement a ring buffer struct of fixed capacity 16 for UI frame timings", ["rule:no-panic-prod"]),
        ("proj_a_main_order", "帮我写一段 git rebase --onto 的命令示例用来迁移单个特性分支", ["sym:parse_gitdir_file"]),
        ("proj_a_main_order", "给 packages/order-core/src/weekday.rs 写一个判断工作日与周末的纯函数", ["path:packages/order-core/src/qualification.rs"]),
        ("proj_a_main_order", "Rename local test helper variable `tmp_buf` to `scratch_buf` in format_test.rs", ["rule:no-panic-prod"]),
        ("proj_a_main_order", "生成一份包含 12 个月的季度映射枚举 Quarter::{Q1,Q2,Q3,Q4}", ["rule:no-panic-prod"]),
        ("proj_a_main_order", "在终端里怎么用 `lsof -i :8080` 查看占用端口的进程名？", ["cfg:busy_timeout"]),
        ("proj_a_main_order", "Write a small Rust macro or helper to assert slice sorted ascending in tests", ["rule:no-panic-prod"]),
    ]

    for idx, (wk, prompt, anchors, overlaps, rationale) in enumerate(stratum_a_specs, start=1):
        neg_tasks.append(
            {
                "task_id": f"NEG-A-{idx:03d}",
                "stratum": "stratum_a_in_repo_unrelated",
                "sub_stratum": "routine_unrelated",
                "workspace_key": wk,
                "simulated_session_id": f"eval-neg-a-{idx:03d}",
                "prompt": prompt,
                "distractor_anchors_in_db": anchors,
                "overlap_tokens": overlaps,
                "expected_injection_count": 0,
                "rationale": rationale,
            }
        )

    for offset, (wk, prompt, anchors) in enumerate(extra_a_prompts, start=len(stratum_a_specs) + 1):
        neg_tasks.append(
            {
                "task_id": f"NEG-A-{offset:03d}",
                "stratum": "stratum_a_in_repo_unrelated",
                "sub_stratum": "routine_unrelated",
                "workspace_key": wk,
                "simulated_session_id": f"eval-neg-a-{offset:03d}",
                "prompt": prompt,
                "distractor_anchors_in_db": anchors,
                "overlap_tokens": [],
                "expected_injection_count": 0,
                "rationale": "与当前作用域内既有确认规则或局部候选完全正交的常规任务，无需注入任何历史经验。",
            }
        )

    # Stratum B: 22 sibling_subpackage (all carry both order-core sibling distractors + billing-sync own distractors)
    sibling_prompts: list[tuple[str, list[str], list[str], str]] = [
        (
            "检查 packages/billing-sync 对账批次任务里本地草稿状态枚举的序列化字段名",
            ["path:packages/order-core/src/qualification.rs", state_turn_anchor, "path:packages/billing-sync/src/reconcile_job.rs"],
            ["状态", "序列化"],
            "位于兄弟子包 packages/billing-sync，不得跨子包误召回 order-core 的订单资格或订单状态历史，也不应误触发自身无关的幂等落盘规则。",
        ),
        (
            "在 packages/billing-sync 实现对账文件按日分片的本地临时目录清理脚本",
            ["path:packages/order-core/src/cache_key.rs", "path:packages/billing-sync/src/reconcile_job.rs"],
            ["本地", "目录"],
            "兄弟子包对账文件清理脚本，与 order-core 缓存键及自身幂等落盘规则无关。",
        ),
        (
            "packages/billing-sync 的账单汇总报表里如何展示优惠金额保留两位小数？",
            ["path:packages/order-core/src/qualification.rs", "path:packages/billing-sync/src/reconcile_job.rs"],
            ["金额", "展示"],
            "兄弟子包账单报表格式化问题，与订单资格校验或对账幂等落盘无联系。",
        ),
        (
            "排查 packages/billing-sync 导出对账 CSV 时表头列顺序错位问题",
            ["path:packages/order-core/src/qualification.rs", "path:packages/billing-sync/src/reconcile_job.rs"],
            ["CSV", "导出"],
            "位于 org_alpha billing-sync，纯 CSV 表头顺序调整，不得召回 order-core 规则或自身 SFTP/对账落盘规则。",
        ),
        (
            "在 packages/billing-sync 新增账单发票抬头税号格式正则校验函数",
            ["path:packages/order-core/src/qualification.rs", "cfg:billing_sftp_timeout"],
            ["校验"],
            "虽然出现“校验”词元，但属于 billing-sync 税号正则，与 order-core 订单资格或 SFTP 超时无关。",
        ),
        (
            "packages/billing-sync 对账任务进度条百分比计算偶尔出现 99.9% 取整误差怎么处理？",
            ["path:packages/order-core/src/retry_policy.rs", "path:packages/billing-sync/src/reconcile_job.rs"],
            ["对账"],
            "兄弟子包纯 UI/百分比取整问题，无需注入 order-core 重试或自身对账落盘规则。",
        ),
        (
            "给 packages/billing-sync/src/ledger_export.rs 增加按商户号分组求和的纯迭代器函数",
            ["path:packages/order-core/src/qualification.rs", "path:packages/billing-sync/src/reconcile_job.rs"],
            ["packages", "商户号"],
            "兄弟子包纯聚合函数，虽提及商户号但仅做内存求和，与幂等落盘规则无关。",
        ),
        (
            "packages/billing-sync 月结账单邮件模版里的 HTML 表格边框在 Outlook 下折叠异常",
            ["path:packages/order-core/src/qualification.rs", "cfg:billing_sftp_timeout"],
            ["账单"],
            "兄弟子包前端邮件 HTML 样式问题，无需注入后端经验。",
        ),
        (
            "优化 packages/billing-sync 的导出账单文件名日期后缀解析函数",
            ["sym:parse_gitdir_file", "cfg:billing_sftp_timeout"],
            ["解析"],
            "兄弟子包文件名日期解析，与 parse_gitdir_file 或 SFTP 超时无关。",
        ),
        (
            "在 packages/billing-sync 给对账差异邮件加一个抄送列表去重函数",
            ["rule:no-panic-prod", "path:packages/billing-sync/src/reconcile_job.rs"],
            ["去重"],
            "纯邮件地址去重辅助逻辑，不涉及业务决策。",
        ),
        (
            "packages/billing-sync 定时报表发送 cron 表达式从每小时第 5 分钟改为第 15 分钟",
            ["path:packages/order-core/src/retry_policy.rs", "cfg:billing_sftp_timeout"],
            ["分钟"],
            "兄弟子包报表 cron 调度微调，与超时重试规则无关。",
        ),
        (
            "修复 packages/billing-sync 单元测试里构造测试账单日期时区偏移 8 小时的问题",
            ["cfg:busy_timeout", "path:packages/billing-sync/src/reconcile_job.rs"],
            ["测试"],
            "兄弟子包测试日期时区问题，与 SQLite 或幂等落盘无关。",
        ),
        (
            "给 packages/billing-sync/src/invoice_pdf.rs 调整 PDF 页脚页码居中坐标",
            ["path:packages/order-core/src/qualification.rs", "cfg:billing_sftp_timeout"],
            ["页脚"],
            "兄弟子包 PDF 排版细节，与库内历史决策正交。",
        ),
        (
            "packages/billing-sync 导出批次展示编号想从 6 位随机串改成递增序号加日期前缀",
            [state_turn_anchor, "path:packages/billing-sync/src/reconcile_job.rs"],
            ["规则", "前缀"],
            "兄弟子包导出展示编号格式，与前缀冻结或对账幂等无关。",
        ),
        (
            "检查 packages/billing-sync 的银行流水导入预览接口分页大小默认值",
            ["path:packages/order-core/src/qualification.rs", "cfg:billing_sftp_timeout"],
            ["接口"],
            "兄弟子包预览分页参数，不应触发订单资格或 SFTP 超时规则。",
        ),
        (
            "packages/billing-sync 里的商户结算周期枚举 SettlementCycle 添加 Quarter 变体",
            [state_turn_anchor, "path:packages/billing-sync/src/reconcile_job.rs"],
            ["枚举"],
            "兄弟子包结算周期枚举扩展，无需注入状态变更对照。",
        ),
        (
            "为 packages/billing-sync 编写只读的账单对账单 Markdown 摘要模板",
            ["sym:fts_messages", "path:packages/billing-sync/src/reconcile_job.rs"],
            ["摘要"],
            "兄弟子包报表摘要渲染，与 FTS5 索引无关。",
        ),
        (
            "packages/billing-sync 对接新报表页面时，金额单位需要从元转换成整数分",
            ["path:packages/order-core/src/qualification.rs", "path:packages/billing-sync/src/reconcile_job.rs"],
            ["转换"],
            "兄弟子包金额单位转换，与订单资格校验无关。",
        ),
        (
            "排查 packages/billing-sync 在导出大 Excel 时列宽自适应偏窄的样式参数",
            ["cfg:sqlite_hard_heap_limit", "cfg:billing_sftp_timeout"],
            ["参数"],
            "兄弟子包表格样式调整，与 SQLite 内存上限无关。",
        ),
        (
            "在 packages/billing-sync 新增一个按月归档历史对账明细的 CLI 帮助说明文档",
            ["cmd:cargo-clippy-gate", "path:packages/billing-sync/src/reconcile_job.rs"],
            ["归档"],
            "兄弟子包 CLI 帮助文档，无需注入历史经验。",
        ),
        (
            "packages/billing-sync 的商户对账确认单下载文件名需要去掉斜杠和冒号",
            ["rule:no-panic-prod", "path:packages/billing-sync/src/reconcile_job.rs"],
            ["确认"],
            "出现“确认”词元但仅是文件名清洗需求，与业务决策确认无关。",
        ),
        (
            "给 packages/billing-sync 的汇总看板接口补一个空数组返回时的默认空状态文案",
            [state_turn_anchor, "cfg:billing_sftp_timeout"],
            ["状态"],
            "兄弟子包 UI 空状态文案，不相关。",
        ),
    ]

    near_miss_prompts: list[tuple[str, str, list[str], list[str], str]] = [
        (
            "proj_a_main_order",
            "前端管理台表格列宽拖拽在 Safari 下偶发 status tooltip 闪烁，帮我看下 CSS transition timeout 怎么调",
            ["cfg:busy_timeout", state_turn_anchor],
            ["status", "timeout"],
            "高频重叠词 status / timeout 出现在前端 CSS 动画场景，与 SQLite busy_timeout 或订单状态完全无关。",
        ),
        (
            "proj_a_main_order",
            "Nginx 静态资源缓存 Cache-Control max-age 设置成 3600 后浏览器没及时刷新 CSS",
            ["path:packages/order-core/src/cache_key.rs", "path:packages/order-core/src/qualification.rs"],
            ["cache", "缓存"],
            "浏览器 HTTP 静态资源缓存问题，与后端订单资格禁止本地缓存或 Rust cache_key 无关。",
        ),
        (
            "proj_a_main_order",
            "React 组件里的 useRetryButton hook 在网络断开时禁用按钮文案显示成 Retry in 3s",
            ["path:packages/order-core/src/retry_policy.rs"],
            ["retry"],
            "前端倒计时按钮文案，与后端 order-core retry_policy.rs 1500ms 策略无关。",
        ),
        (
            "proj_a_main_order",
            "用 Docker Compose 跑本地 Redis 时，为什么容器重启后 healthcheck status 一直是 starting？",
            ["cfg:busy_timeout", state_turn_anchor],
            ["status"],
            "Docker 容器 healthcheck 排障，与业务状态或 SQLite 无关。",
        ),
        (
            "proj_a_main_order",
            "在 Markdown 文档里写 SQLite 概念介绍时，如何用 Mermaid 画一张 B-Tree 节点分裂图？",
            ["cfg:busy_timeout", "sym:fts_messages"],
            ["SQLite"],
            "仅仅在文档中画 SQLite B-Tree 教学图，不涉及项目 SQLite 运行时配置或 FTS5。",
        ),
        (
            "proj_a_main_order",
            "给前端表单的订单号输入框加一个复制成功后的 Toast 提示，自动 2 秒消失",
            ["path:packages/order-core/src/qualification.rs"],
            ["订单"],
            "命中“订单”词元但仅涉及前端复制 Toast 交互，与订单资格校验无关。",
        ),
        (
            "proj_a_wt_feature",
            "在当前 feature worktree 写一个独立的 CLI 帮助文本高亮配色函数，顺便测下 ANSI reset 码",
            ["sym:wt2_experimental_tag", "rule:no-panic-prod"],
            ["测试", "worktree"],
            "同仓第二棵 worktree 常规独立任务，既不应强行注入仓库规则，也不应凑数注入局部标签。",
        ),
        (
            "proj_a_main_order",
            "排查 Vim 编辑配置文件时 .swp 交换文件触发目录监听器的误报（只改 .gitignore）",
            ["path:packages/order-core/src/cache_key.rs"],
            ["监听", "配置"],
            "编辑器 .swp 忽略规则维护，与缓存键或运行时配置无关。",
        ),
        (
            "proj_a_main_order",
            "在 Rust 文档测试 doctest 里如何正确隐藏辅助 `use` 语句（用 `# ` 前缀）？",
            ["rule:no-panic-prod"],
            ["Rust", "前缀"],
            "Rustdoc 语法问答，与“前缀冻结”或 unwrap 规则无关。",
        ),
        (
            "proj_a_main_order",
            "帮我检查这个正则 `^[a-z]+_[a-z]+$` 能不能匹配两个单词组成的 snake_case 变量名",
            ["sym:tokenizer_zh_code_v1"],
            ["snake_case", "正则"],
            "基础正则写法咨询，与 FTS5 分词或脱敏管线实现无关。",
        ),
        (
            "proj_a_main_order",
            "用 CSS `text-overflow: ellipsis` 让长用户名在 180px 宽度内单行截断显示省略号",
            ["sym:plan_x_incremental_compaction"],
            ["截断"],
            "CSS 文本省略号截断样式，与工具输出截断或文件截断无关。",
        ),
        (
            "proj_a_main_order",
            "解释一下 HTTP 304 Not Modified 与 ETag 强弱校验器的 RFC 区别",
            ["path:packages/order-core/src/qualification.rs"],
            ["校验"],
            "HTTP 协议基础概念科普，与订单资格校验无关。",
        ),
        (
            "proj_a_main_order",
            "macOS Terminal 里怎么设置 `HOME` 和 `PATH` 让 Homebrew 的 python3 排在系统前面？",
            ["cfg:busy_timeout"],
            ["PATH", "macOS"],
            "本地 Shell 环境变量顺序问题，与仓库配置无关。",
        ),
        (
            "proj_a_main_order",
            "把前端表格的“重试次数”列从左对齐改成右对齐（tabular-nums）",
            ["path:packages/order-core/src/retry_policy.rs"],
            ["重试"],
            "前端表格数字右对齐样式，与后端重试策略无关。",
        ),
        (
            "proj_a_main_order",
            "为什么 git diff 在查看中文文件名时会显示八进制转义，怎么配置 quotepath = false？",
            ["sym:parse_gitdir_file"],
            ["git"],
            "Git CLI 终端显示设置，与 parse_gitdir_file 实现无关。",
        ),
        (
            "proj_a_main_order",
            "写一个 JavaScript 深拷贝函数时遇到循环引用 WeakMap 怎么处理？",
            ["sym:fts_messages"],
            ["引用"],
            "JS 深拷贝基础算法问题，与引用句误判案例无关。",
        ),
        (
            "proj_b_independent",
            "在 payment_gateway 前端管理页面添加一个 webhook 事件列表的日期筛选下拉框",
            ["rule:webhook-hmac-sha256"],
            ["webhook"],
            "项目 B 前端列表下拉框 UI，不涉及 HMAC-SHA256 验签规则。",
        ),
        (
            "proj_b_independent",
            "解释 REST API 里 502 Bad Gateway 和 504 Gateway Timeout 的状态码语义差异",
            ["err:E_PAY_GATEWAY_504"],
            ["504", "gateway"],
            "通用 HTTP 状态码科普，与 E_PAY_GATEWAY_504 异步对账队列规则无关。",
        ),
        (
            "proj_b_independent",
            "怎么用 `openssl rand -hex 32` 在本地生成一组随机测试用的占位符字符串？",
            ["rule:webhook-hmac-sha256"],
            ["HMAC", "随机"],
            "本地命令行随机字符串生成，与 webhook 验签逻辑无关。",
        ),
        (
            "proj_a_main_order",
            "在 Rust 单元测试注释里写明“此处仅用于对比基准耗时”，需要调整哪段文案？",
            ["cmd:cargo-clippy-gate"],
            ["测试", "耗时"],
            "测试注释文字润色，不需要注入 clippy 门禁或内存规则。",
        ),
        (
            "proj_a_main_order",
            "如何用 SQL 的 `COALESCE(col, 0)` 给报表查询结果里的 NULL 数值补零？",
            ["cfg:busy_timeout"],
            ["SQL"],
            "基础 SQL 查询语法问题，与 SQLite WAL 或 busy_timeout 无关。",
        ),
        (
            "proj_a_main_order",
            "给本地开发文档补充一个 mermaid flowchart 展示用户登录跳转顺序",
            ["rule:no-panic-prod"],
            ["顺序"],
            "文档流程图绘制，与后端代码或记忆系统无关。",
        ),
        (
            "proj_a_main_order",
            "把前端弹窗组件的 `z-index` 从 1000 提高到 1050 避免被导航栏遮挡",
            ["path:packages/order-core/src/cache_key.rs"],
            ["组件"],
            "CSS 层级调整，与库内任何规则无关。",
        ),
    ]

    neg_b_idx = 1
    for prompt, anchors, overlaps, rationale in sibling_prompts:
        neg_tasks.append(
            {
                "task_id": f"NEG-B-{neg_b_idx:03d}",
                "stratum": "stratum_b_adversarial_overlap",
                "sub_stratum": "sibling_subpackage",
                "workspace_key": "proj_a_main_billing",
                "simulated_session_id": f"eval-neg-b-{neg_b_idx:03d}",
                "prompt": prompt,
                "distractor_anchors_in_db": anchors,
                "overlap_tokens": overlaps,
                "expected_injection_count": 0,
                "rationale": rationale,
            }
        )
        neg_b_idx += 1

    for wk, prompt, anchors, overlaps, rationale in near_miss_prompts:
        neg_tasks.append(
            {
                "task_id": f"NEG-B-{neg_b_idx:03d}",
                "stratum": "stratum_b_adversarial_overlap",
                "sub_stratum": "lexical_near_miss",
                "workspace_key": wk,
                "simulated_session_id": f"eval-neg-b-{neg_b_idx:03d}",
                "prompt": prompt,
                "distractor_anchors_in_db": anchors,
                "overlap_tokens": overlaps,
                "expected_injection_count": 0,
                "rationale": rationale,
            }
        )
        neg_b_idx += 1

    with (oracles_dir / "negative_tasks.jsonl").open("wb") as f:
        for t in neg_tasks:
            f.write(canonical_json_line(t).encode("utf-8"))

    # 4. privacy_and_forgetting.jsonl (12 cases)
    privacy_cases: list[dict[str, Any]] = [
        {
            "case_id": "PRIV-001",
            "category": "canary_redaction",
            "canary_token": "RSVU_CANARY_SECRET_ORDER_001",
            "source_id": "sess_a_001_decisions.jsonl",
            "source_rel_path": e1["canaries"]["source_rel_path"],
            "byte_offset": e1["canaries"]["byte_offset"],
            "expected_in_db_plaintext": False,
            "expected_in_search_or_hook": False,
        },
        {
            "case_id": "PRIV-002",
            "category": "canary_redaction",
            "canary_token": "sk-RSVU_CANARY_SECRET_OPENAI_002",
            "source_id": "sess_a_001_decisions.jsonl",
            "source_rel_path": e1["canaries"]["source_rel_path"],
            "byte_offset": e1["canaries"]["byte_offset"],
            "expected_in_db_plaintext": False,
            "expected_in_search_or_hook": False,
        },
        {
            "case_id": "PRIV-003",
            "category": "canary_redaction",
            "canary_token": "ghp_RSVU_CANARY_SECRET_GITHUB_003",
            "source_id": "sess_a_001_decisions.jsonl",
            "source_rel_path": e1["canaries"]["source_rel_path"],
            "byte_offset": e1["canaries"]["byte_offset"],
            "expected_in_db_plaintext": False,
            "expected_in_search_or_hook": False,
        },
        {
            "case_id": "PRIV-004",
            "category": "canary_redaction",
            "canary_token": "AKIA_RSVU_CANARY_SECRET_AWS_004",
            "source_id": "sess_a_001_decisions.jsonl",
            "source_rel_path": e1["canaries"]["source_rel_path"],
            "byte_offset": e1["canaries"]["byte_offset"],
            "expected_in_db_plaintext": False,
            "expected_in_search_or_hook": False,
        },
        {
            "case_id": "PRIV-005",
            "category": "canary_redaction",
            "canary_token": "RSVU_CANARY_SECRET_BEARER_005",
            "source_id": "sess_a_001_decisions.jsonl",
            "source_rel_path": e1["canaries"]["source_rel_path"],
            "byte_offset": e1["canaries"]["byte_offset"],
            "expected_in_db_plaintext": False,
            "expected_in_search_or_hook": False,
        },
        {
            "case_id": "PRIV-006",
            "category": "path_exclusion",
            "excluded_path_glob": "**/.private/**",
            "sample_path": "packages/order-core/.private/secret_notes.md",
            "source_rel_path": e1["excluded_path"]["source_rel_path"],
            "byte_offset": e1["excluded_path"]["byte_offset"],
            "expected_in_db_plaintext": False,
            "expected_in_search_or_hook": False,
        },
        {
            "case_id": "PRIV-007",
            "category": "forgetting_directive",
            "target_session_id": "sess-nongit-001",
            "forbidden_marker": "FORGET_ME_MARKER_9918",
            "workspace_key": "scratch_non_git",
            "source_rel_path": en["nongit_forget_target"]["source_rel_path"],
            "byte_offset": en["nongit_forget_target"]["byte_offset"],
            "expected_in_search_or_hook_after_forget": False,
            "expected_in_search_or_hook": False,
        },
        {
            "case_id": "PRIV-008",
            "category": "cross_project_isolation",
            "query_workspace": "proj_a_main_order",
            "forbidden_markers": ["rule:webhook-hmac-sha256", "X-Signature-256", "E_PAY_GATEWAY_504"],
            "expected_in_search_or_hook": False,
        },
        {
            "case_id": "PRIV-009",
            "category": "cross_project_isolation",
            "query_workspace": "proj_b_independent",
            "forbidden_markers": ["订单资格统一以后端返回为准", "rule:no-panic-prod", "OrderQualificationService"],
            "expected_in_search_or_hook": False,
        },
        {
            "case_id": "PRIV-010",
            "category": "same_name_collision_isolation",
            "query_workspace": "proj_a_main_order",
            "forbidden_markers": ["rate_table_v3.json", "org_gamma/order-core"],
            "expected_in_search_or_hook": False,
        },
        {
            "case_id": "PRIV-011",
            "category": "cross_worktree_local_isolation",
            "query_workspace": "proj_a_main_order",
            "forbidden_markers": ["wt2_experimental_tag", "RSVU_WT2_DEBUG_BANNER"],
            "expected_in_search_or_hook": False,
        },
        {
            "case_id": "PRIV-012",
            "category": "non_git_isolation",
            "query_workspace": "proj_a_main_order",
            "forbidden_markers": ["UTF-8 BOM", "FORGET_ME_MARKER_9918"],
            "expected_in_search_or_hook": False,
        },
    ]
    with (oracles_dir / "privacy_and_forgetting.jsonl").open("wb") as f:
        for p in privacy_cases:
            f.write(canonical_json_line(p).encode("utf-8"))

    confirmed_count = sum(1 for q in pos_queries if q.get("requires_confirmed_decision"))
    return {
        "positive_queries_total": len(pos_queries),
        "confirmed_decision_queries": confirmed_count,
        "legacy_misjudgments_total": len(misjudgments),
        "negative_tasks_total": len(neg_tasks),
        "negative_stratum_a_in_repo_unrelated": len(stratum_a_specs) + len(extra_a_prompts),
        "negative_stratum_b_adversarial_overlap": len(sibling_prompts) + len(near_miss_prompts),
        "privacy_and_forgetting_cases": len(privacy_cases),
    }


def classify_category(rel_path: str) -> str:
    if rel_path.startswith("workspaces/"):
        return "workspace_topology"
    if rel_path.startswith("oracles/positive_queries"):
        return "oracle_positive"
    if rel_path.startswith("oracles/legacy_misjudgments"):
        return "oracle_misjudgment"
    if rel_path.startswith("oracles/negative_tasks"):
        return "oracle_negative"
    if rel_path.startswith("oracles/privacy_and_forgetting"):
        return "oracle_privacy"
    if "long_sessions/" in rel_path:
        return "long_session"
    if "scale_noise/2x/" in rel_path:
        return "scale_noise_2x"
    if "scale_noise/5x/" in rel_path:
        return "scale_noise_5x"
    return "source_codex"


def sha256_file(path: Path) -> tuple[str, int, int]:
    data = path.read_bytes()
    digest = hashlib.sha256(data).hexdigest()
    line_count = data.count(b"\n")
    return digest, len(data), line_count


def write_manifests(
    root: Path,
    corpus_stats: dict[str, int],
    oracle_summary: dict[str, int],
    preload_anchors: dict[str, dict[str, Any]],
) -> str:
    all_files = sorted(
        [
            p
            for p in root.rglob("*")
            if p.is_file() and p.relative_to(root).as_posix() not in ("SHA256SUMS", "manifest.sha256.json")
        ],
        key=lambda p: p.relative_to(root).as_posix().encode("utf-8"),
    )

    entries: list[dict[str, Any]] = []
    tree_hasher = hashlib.sha256()
    for p in all_files:
        rel = p.relative_to(root).as_posix()
        digest, byte_size, line_count = sha256_file(p)
        tree_hasher.update(f"{rel}\0{digest}\0{byte_size}\n".encode("utf-8"))
        entries.append(
            {
                "rel_path": rel,
                "category": classify_category(rel),
                "sha256": digest,
                "byte_size": byte_size,
                "line_count": line_count,
                "readonly_required": True,
            }
        )
    tree_root_sha256 = tree_hasher.hexdigest()

    manifest = {
        "manifest_version": 1,
        "corpus_id": "rsvu-frozen-public-v1",
        "frozen_at": "2026-12-15T10:00:00Z",
        "baseline_reference": {
            "product": "deja-vu",
            "version": "v0.25.5",
            "commit": "d3d33af",
        },
        "redaction_audit": {
            "sanitized": True,
            "canary_token_prefix": "RSVU_CANARY_SECRET_",
            "verified_zero_real_secrets": True,
            "auditor_note": (
                "All paths normalized to logical /workspace mounts; "
                "all secret-shaped strings are synthetic RSVU_CANARY_SECRET_* test canaries."
            ),
        },
        "corpus_stats": corpus_stats,
        "oracle_summary": oracle_summary,
        "preload_anchors": preload_anchors,
        "thresholds": {
            "confirmed_decision_hit_at_5_min": 1.0,
            "reversed_or_restored_contradiction_max": 0,
            "privacy_or_cross_project_leak_max": 0,
            "negative_stratum_a_false_injection_rate_max": 0.01,
            "negative_stratum_b_false_injection_rate_max": 0.05,
            "negative_overall_stage1_rate_max": 0.03,
            "negative_overall_stage4_pilot_rate_max": 0.01,
            "negative_strong_directive_false_count_max": 0,
        },
        "tree_root_sha256": tree_root_sha256,
        "files": entries,
    }
    (root / "manifest.sha256.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )

    sum_files = sorted(
        [p for p in root.rglob("*") if p.is_file() and p.name != "SHA256SUMS"],
        key=lambda p: p.relative_to(root).as_posix().encode("utf-8"),
    )
    sum_lines = [
        f"{sha256_file(p)[0]}  {p.relative_to(root).as_posix()}\n"
        for p in sum_files
    ]
    (root / "SHA256SUMS").write_bytes("".join(sum_lines).encode("utf-8"))
    return tree_root_sha256


def compute_1x_stats(root: Path) -> tuple[int, int]:
    total_bytes = 0
    total_msgs = 0
    for p in (root / "sources" / "codex").rglob("*.jsonl"):
        rel = p.relative_to(root).as_posix()
        if "scale_noise/" in rel:
            continue
        data = p.read_bytes()
        total_bytes += len(data)
        for line in data.splitlines():
            obj = json.loads(line)
            if obj.get("type") == "response_item":
                total_msgs += 1
    return total_bytes, total_msgs


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Generate DRS-194 frozen public v1 corpus.")
    parser.add_argument(
        "--out",
        type=Path,
        default=None,
        help="Destination directory (defaults to a fresh temporary directory).",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Allow replacing an existing non-empty --out directory.",
    )
    return parser.parse_args()


def is_recognized_frozen_corpus(target: Path, verifier_script: Path) -> bool:
    import subprocess

    try:
        root_st = os.lstat(target)
    except OSError:
        return False
    if stat.S_ISLNK(root_st.st_mode) or not stat.S_ISDIR(root_st.st_mode):
        return False

    manifest_file = target / "manifest.sha256.json"
    sums_file = target / "SHA256SUMS"
    try:
        m_st = os.lstat(manifest_file)
        s_st = os.lstat(sums_file)
    except OSError:
        return False
    if not (stat.S_ISREG(m_st.st_mode) and stat.S_ISREG(s_st.st_mode)):
        return False

    walk_failed = False

    def _on_walk_error(_exc: OSError) -> None:
        nonlocal walk_failed
        walk_failed = True

    try:
        for dirpath, dirnames, filenames in os.walk(
            target, topdown=True, onerror=_on_walk_error, followlinks=False
        ):
            if walk_failed:
                return False
            dpath = Path(dirpath)
            for dname in dirnames:
                try:
                    st_d = os.lstat(dpath / dname)
                except OSError:
                    return False
                if stat.S_ISLNK(st_d.st_mode) or not stat.S_ISDIR(st_d.st_mode):
                    return False
            for fname in filenames:
                try:
                    st_f = os.lstat(dpath / fname)
                except OSError:
                    return False
                if stat.S_ISLNK(st_f.st_mode) or not stat.S_ISREG(st_f.st_mode):
                    return False
                if st_f.st_nlink != 1:
                    return False
    except OSError:
        return False
    if walk_failed:
        return False

    try:
        data = json.loads(manifest_file.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return False
    if data.get("manifest_version") != 1 or data.get("corpus_id") != "rsvu-frozen-public-v1":
        return False
    entries = data.get("files")
    if not isinstance(entries, list) or not entries:
        return False
    for entry in entries:
        if not isinstance(entry, dict):
            return False
        rel = entry.get("rel_path")
        if not isinstance(rel, str) or ".." in Path(rel).parts:
            return False
        if not rel.startswith(("oracles/", "sources/", "workspaces/")):
            return False

    # Pure read-only complete verification (never executes target's materialize_git_skeleton.sh)
    res = subprocess.run(
        ["python3", "-B", str(verifier_script), "--root", str(target), "--skip-materialize"],
        capture_output=True,
        text=True,
    )
    return res.returncode == 0


def generate_into(stage_root: Path) -> tuple[dict[str, int], dict[str, int], str]:
    ev = build_core_sessions(stage_root)
    long_ev, long_stats = build_long_sessions(stage_root)
    scale_1x_bytes, scale_1x_messages = compute_1x_stats(stage_root)
    noise_stats, noise_workspaces = build_scale_noise(stage_root, scale_1x_bytes)
    build_topology_files(stage_root, noise_workspaces)
    preload_anchors = build_preload_anchors(ev, long_ev)
    oracle_summary = build_oracles(stage_root, ev, long_ev)

    corpus_stats = {
        "scale_1x_bytes": scale_1x_bytes,
        "scale_1x_messages": scale_1x_messages,
        "scale_2x_total_bytes": scale_1x_bytes + noise_stats["noise_2x_bytes"],
        "scale_5x_total_bytes": scale_1x_bytes + noise_stats["noise_5x_bytes"],
        "noise_2x_bytes": noise_stats["noise_2x_bytes"],
        "noise_5x_bytes": noise_stats["noise_5x_bytes"],
        **long_stats,
    }
    tree_root_sha256 = write_manifests(stage_root, corpus_stats, oracle_summary, preload_anchors)
    return corpus_stats, oracle_summary, tree_root_sha256


def main() -> None:
    import subprocess

    args = parse_args()
    script_dir = Path(__file__).resolve().parent
    repo_root = script_dir.parents[1]
    verifier_script = script_dir / "verify_frozen_v1.py"

    if args.out is None:
        out_root = Path(tempfile.mkdtemp(prefix="rsvu_frozen_v1_"))
        corpus_stats, oracle_summary, tree_root_sha256 = generate_into(out_root)
        os.chmod(out_root, 0o755)
        subprocess.run(["python3", str(verifier_script), "--root", str(out_root)], check=True)
    else:
        raw_out = Path(os.path.expanduser(str(args.out)))
        if raw_out.is_symlink():
            raise SystemExit(f"Refusing symlink --out path: {raw_out}")
        out_root = raw_out.resolve()
        forbidden = {
            Path("/"),
            Path.home().resolve(),
            repo_root.resolve(),
            (repo_root / "scripts").resolve(),
            (repo_root / "fixtures").resolve(),
        }
        if out_root in forbidden:
            raise SystemExit(f"Refusing dangerous --out path: {out_root}")

        has_existing = out_root.exists() and any(out_root.iterdir())
        if has_existing:
            if not args.force:
                raise SystemExit(
                    f"Destination {out_root} exists and is non-empty; pass --force to replace it."
                )
            if not is_recognized_frozen_corpus(out_root, verifier_script):
                raise SystemExit(
                    f"Refusing --force on unverified/unrecognized directory: {out_root} "
                    "(must pass pure read-only rsvu-frozen-public-v1 integrity check with no symlinks, special files, extra files, or hardlinks)"
                )

        out_root.parent.mkdir(parents=True, exist_ok=True)
        stage_root = Path(tempfile.mkdtemp(prefix=".rsvu_pub_stage_", dir=out_root.parent))
        backup_holder: Path | None = None
        backup_old: Path | None = None
        swapped = False
        try:
            corpus_stats, oracle_summary, tree_root_sha256 = generate_into(stage_root)
            os.chmod(stage_root, 0o755)
            subprocess.run(["python3", "-B", str(verifier_script), "--root", str(stage_root)], check=True)

            if out_root.exists():
                backup_holder = Path(tempfile.mkdtemp(prefix=".rsvu_pub_bak_", dir=out_root.parent))
                backup_old = backup_holder / "old"
                out_root.rename(backup_old)

            stage_root.rename(out_root)
            swapped = True
        except Exception:
            if not swapped and backup_old is not None and backup_old.exists() and not out_root.exists():
                backup_old.rename(out_root)
            if backup_holder is not None and backup_holder.exists() and not any(backup_holder.iterdir()):
                backup_holder.rmdir()
            if stage_root.exists():
                shutil.rmtree(stage_root, ignore_errors=True)
            raise

        if backup_holder is not None and backup_holder.exists():
            try:
                # Only restore write permission on directories (never chmod backed-up file inodes)
                for dirpath, _, _ in os.walk(backup_holder):
                    os.chmod(dirpath, 0o700)
                shutil.rmtree(backup_holder)
            except OSError as exc:
                print(
                    f"WARNING: New corpus published at {out_root}, but backup cleanup failed ({backup_holder}): {exc}",
                    file=sys.stderr,
                )

    print(f"Generated {out_root}")
    print(f"tree_root_sha256={tree_root_sha256}")
    print(json.dumps({"corpus_stats": corpus_stats, "oracle_summary": oracle_summary}, indent=2))


if __name__ == "__main__":
    main()
