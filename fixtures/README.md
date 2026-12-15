# `rsvu` Frozen Benchmark Fixtures (`DRS-194`)

本目录存放阶段 0.1（`DRS-194`）冻结的公开脱敏基准集与相关规范说明。所有实现任务（阶段 1–4）在消费本目录时必须遵循 [AGENTS.md](../AGENTS.md) 第 4 节的**只读真值纪律**。

## 目录分工

- `fixtures/frozen/v1/`：提交至 Git 的公开脱敏只读夹具，含：
  - `SHA256SUMS` 与 `manifest.sha256.json`（双层完整性校验清单，含 `preload_anchors` 真值索引）
  - `workspaces/topology.json` 与 `workspaces/materialize_git_skeleton.sh`（双项目、同仓双 Worktree、兄弟子包、同名独立仓、符号链接、非 Git 目录及 `2x`/`5x` 扩容工作区映射；脚本拒绝非空目录）
  - `sources/codex/`（A/B 项目历史、兄弟子包 `sess_a_004_billing_sync.jsonl`、跨会话恢复 `sess_a_005_cross_session_restore.jsonl`、长会话 `sess_a_long_base.jsonl` + 连续编号追加分片 `sess_a_long_appends.jsonl`、`2x`/`5x` 无关历史扩充包）
  - `oracles/`（43 条覆盖 7 类切片且含跨会话方案推翻与恢复的正样本 `positive_queries.jsonl`、13 条旧版已知误判 `legacy_misjudgments.jsonl`、110 条非空库分层负样本 `negative_tasks.jsonl`、12 条隐私脱敏与遗忘隔离用例 `privacy_and_forgetting.jsonl`）
- `fixtures/baselines/v0.25.5/`（将在 `DRS-195` 中产出）：放于 `frozen/v1/` 外部，确保 `DRS-194` 冻结的 `frozen/v1/SHA256SUMS` 与文件集合哈希永久保持不变。
- 本机私有全量负载快照 `${RSVU_PRIVATE_BENCH_DIR:-~/.local/share/rsvu-bench/private-v1/}`：通过 `scripts/frozen/freeze_private_v1.sh` 从 `~/.cache/deja/index-v114.db` 与真实 Codex 会话做 APFS CoW 克隆（对会话正文与参数执行严格 JSONL 结构校验、路径排除、递归脱敏与后验检查，并在 `manifest.sha256.json` 中将原始离线索引副本与脱敏回放语料的隐私状态分别声明；强制 `0500/0400` 权限锁定并排他发布），**严禁提交 Git**。

## 生成与权限约定（Git 兼容只读）

- `scripts/frozen/generate_public_v1.py` 默认写入新临时目录；显式 `--force` 仅允许替换空目录或已识别的 `rsvu-frozen-public-v1` 语料目录（经同级暂存校验后再受控切换），拒绝符号链接与未识别的非空目录。
- 仓库内的 `fixtures/frozen/v1/` 保留标准 Git 权限（普通文件 `0644`，`materialize_git_skeleton.sh` 为 `0755`），避免 `0555` 目录影响 `git checkout` / `git merge`。
- 在运行基准评测前，可执行 `bash scripts/frozen/lock_readonly.sh` 对 `fixtures/frozen/v1/` 仅移除写位（保留脚本 `+x` 权限：`0555/0444`）；评测后如需切分支可执行 `bash scripts/frozen/lock_readonly.sh fixtures/frozen/v1 --unlock`（仅恢复所有者写位）。

## 校验命令

```bash
bash scripts/frozen/verify_frozen_v1.sh
```
