# `rsvu` Frozen Benchmark Fixtures (`DRS-194`)

本目录存放阶段 0.1（`DRS-194`）冻结的公开脱敏基准集与相关规范说明。所有实现任务（阶段 1–4）在消费本目录时必须遵循 [AGENTS.md](../AGENTS.md) 第 4 节的**只读真值纪律**。

## 目录分工

- `fixtures/frozen/v1/`：提交至 Git 的公开脱敏只读夹具，含：
  - `SHA256SUMS` 与 `manifest.sha256.json`（双层完整性校验清单）
  - `workspaces/topology.json` 与 `workspaces/materialize_git_skeleton.sh`（双项目、同仓双 Worktree、兄弟子包、同名独立仓、符号链接与非 Git 目录拓扑）
  - `sources/codex/`（A/B 项目历史、长会话 `sess_a_long_base.jsonl` + `sess_a_long_appends.jsonl`、`2x`/`5x` 无关历史扩充包）
  - `oracles/`（42 条覆盖 7 类切片的正样本 `positive_queries.jsonl`、12 条旧版已知误判 `legacy_misjudgments.jsonl`、110 条非空库分层负样本 `negative_tasks.jsonl`、12 条隐私脱敏与遗忘隔离用例 `privacy_and_forgetting.jsonl`）
- `fixtures/baselines/v0.25.5/`（将在 `DRS-195` 中产出）：放于 `frozen/v1/` 外部，确保 `DRS-194` 冻结的 `frozen/v1/SHA256SUMS` 与文件集合哈希永久保持不变。
- 本机私有全量负载快照 `${RSVU_PRIVATE_BENCH_DIR:-~/.local/share/rsvu-bench/private-v1/}`：通过 `scripts/frozen/freeze_private_v1.sh` 从 `~/.cache/deja/index-v114.db` 与真实 Codex 会话做 APFS CoW 只读克隆，**严禁提交 Git**。

## 权限约定（Git 兼容只读）

- 仓库内的 `fixtures/frozen/v1/` 保留标准 Git 权限（普通文件 `0644`，`materialize_git_skeleton.sh` 为 `0755`），避免 `0555` 目录影响 `git checkout` / `git merge`。
- 在运行基准评测前，可执行 `bash scripts/frozen/lock_readonly.sh` 在本地对 `fixtures/frozen/v1/` 加只读锁（`0444/0555`），并在测试前后运行 `bash scripts/frozen/verify_frozen_v1.sh` 校验 `SHA256SUMS` 与文件集合无增删篡改；评测后如需切分支可执行 `bash scripts/frozen/lock_readonly.sh fixtures/frozen/v1 --unlock`。
- 私有快照 `~/.local/share/rsvu-bench/private-v1/` 由 `freeze_private_v1.sh` 直接执行 `chmod -R a-w` 锁定为系统级只读。

## 校验命令

```bash
bash scripts/frozen/verify_frozen_v1.sh
```
