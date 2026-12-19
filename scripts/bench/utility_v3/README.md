# `rsvu` Benchmark v3：真实编程记忆效用盲测评测框架 (`utility_v3`)

本目录针对 `2026-12-17` 跨模型红队架构审计暴露的“跑分与合成分布好看、真实口语记忆失灵与毒化”问题，将 `rsvu` 的评测体系从**静态物理字节形状压测（v1/v2）**升级为**严格因果前缀时间线 + 可见输出效用与毒化红线盲测（v3）**。

## 1. 为什么需要 Benchmark v3（与 `frozen/v1`、`synth_v2` 的职责分离）

| 基准轨道 | 目录 | 职责定位 | 严禁越界声明 |
| --- | --- | --- | --- |
| **轨道 A：确定性回归单测** | `fixtures/frozen/v1` | 验证显式前缀（`rule:/sym:/cfg:`）与状态机不退化 | **严禁**再将其 `100%` 分数宣称为真实自然语言召回率 |
| **轨道 B：系统容量与 I/O 压测** | `scripts/bench/synth*` | 测量 1 GiB 冷建库、16 路并发驻留内存、WAL 写放大与尾延迟 | **严禁**用 `S2` 首条消息自命中充当记忆准确率证明 |
| **轨道 C：真实记忆效用盲测 (v3)** | `scripts/bench/utility_v3` | 在因果时间线上评测真实口语拍板、排障根因留存、人工纠偏持久性、多规则并存与零毒化红线 | 必须通过 `lint.py` 防泄题门禁，以**可见输出**和**下游 Agent 任务合规率**判卷 |

## 2. 目录结构

- `scripts/bench/run_v3_utility_bench.py`：顶层一键评测 CLI（支持 `rsvu-db`、`rsvu-ipc`、`deja` 双系统同时间线对标，以及 `mock-rsvu-v1` / `mock-ideal-v3` 零依赖对照）。
- `scripts/bench/utility_v3/schema.py`：严格按时间推进的 `TimelineStep`（`ingest_turns` / `manual_note` / `git_mutate` / `noise_flood` / `probe`）与四象限语义真值 `ProbeOracle`。
- `scripts/bench/utility_v3/lint.py`：**防古德哈特盲测集审计器**——自动拦截对话中夹带 `rule:/sym:/cfg:` 标签、公文词（`拍板确认`/`正式恢复`）占比超标、`S2` 式原句拷贝自命中，以及缺少同锚点静默负例。
- `scripts/bench/utility_v3/replay.py`：在 `/tmp` 隔离 `HOME`/`CODEX_HOME`/`XDG_*` 构建真实 Git 仓库与双 Worktree，以 **`ab` 保 inode 追加**模拟真实长会话流式演进，杜绝未来信息穿越。
- `scripts/bench/utility_v3/scorer.py`：直接对用户/Agent **实际可见的 `formatted_context`**（计入 `--max-chars` 截断后）打分，单独统计**记忆毒化率（Poison Rate）**、**字符预算截断丢失率**、**同仓兄弟文件凑数噪声占比**、**主动检索 `Decision` 提炼命中 vs `Message` 原始日志兜底占比**，并输出按仓库聚类的 Bootstrap 95% 置信区间。
- `scripts/bench/utility_v3/seed_suite.py`：内置 12 组跨领域纵深公开回归场景（17 个因果探针；注：内置种子集用于公开确定性回归，外部独立泛化须通过未参与开发的隔离盲测集评估），100% 覆盖口语序号拍板、>5 轮排障转绿假报错、异目标测试误消警、`rsvu note` 重算抹除、同文件三规则并存、90 天代码重构僵尸规则、220 字截头丢尾、无锚点业务红线、同义异词、英文试探句与跨 Worktree 禁令、单仓 120 规则高密度抗噪。
- `scripts/bench/utility_v3/agent_ab.py`：下游 Coding Agent 四臂交叉端到端任务评测器（`no_memory` / `search_only` / `rsvu_hook_mcp` / `deja_hook_mcp`），用隐藏测试与 `git diff` 约束正则检验记忆是否真正减少了违约与返工。

## 3. 快速上手命令

将本目录置于 `rsvu` 仓库根目录后：

```bash
# 1. 运行框架自测（校验防作弊 Linter、保 inode 回放、计分器与四臂 A/B 引擎）
python3 -m unittest discover -s scripts/bench/utility_v3 -p "test_*.py" -v

# 2. 零依赖运行“v1 现存缺陷基线 vs v3 目标修复态”对照报告
python3 scripts/bench/run_v3_utility_bench.py \
  --adapter mock-rsvu-v1 \
  --compare-adapter mock-ideal-v3 \
  --strict-lint

# 3. 评测真实编译的 rsvu 二进制（直连 DB 或守护进程 IPC），并开启零毒化硬红线门禁
cargo build --release --locked
python3 scripts/bench/run_v3_utility_bench.py \
  --adapter rsvu-ipc \
  --rsvu-bin ./target/release/rsvu \
  --strict-lint \
  --fail-on-poison \
  --out-json baselines/utility_v3/rsvu_v3_summary.json \
  --out-md baselines/utility_v3/rsvu_v3_report.md

# 4. 与本机 déjà vu 在完全相同的因果时间线上同台盲测对比
python3 scripts/bench/run_v3_utility_bench.py \
  --adapter rsvu-ipc --rsvu-bin ./target/release/rsvu \
  --compare-adapter deja --deja-bin "$(command -v deja)" \
  --out-json baselines/utility_v3/rsvu_vs_deja_v3.json \
  --out-md baselines/utility_v3/rsvu_vs_deja_v3.md

# 5. 导出种子盲测集为 JSONL，供独立标注员扩充真实脱敏口语样本
python3 scripts/bench/run_v3_utility_bench.py \
  --export-seed-jsonl fixtures/blind_v3/seed_scenarios.jsonl
```
