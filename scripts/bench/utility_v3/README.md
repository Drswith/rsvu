# `rsvu` Benchmark v3：真实编程记忆效用盲测评测框架 (`utility_v3`)

本目录针对架构与去跑分化独立审计暴露的“跑分与合成分布好看、真实口语记忆失灵与主场裁判偏差”问题，将 `rsvu` 的评测体系从**静态物理字节形状压测（v1/v2）**收敛为**严格因果前缀时间线 + 系统中立可见输出判卷 + 源码字面量防泄漏门禁（v3）**。

## 1. 为什么需要 Benchmark v3（与 `frozen/v1`、`synth_v2` 的职责分离）

| 基准轨道 | 目录 | 职责定位 | 严禁越界声明 |
| --- | --- | --- | --- |
| **轨道 A：确定性回归单测** | `fixtures/frozen/v1` | 验证显式前缀（`rule:/sym:/cfg:`）与状态机不退化 | **严禁**再将其 `100%` 分数宣称为真实自然语言召回率 |
| **轨道 B：系统容量与 I/O 压测** | `scripts/bench/synth*` | 测量 1 GiB 冷建库、16 路并发驻留内存、WAL 写放大与尾延迟 | **严禁**用 `S2` 首条消息自命中充当记忆准确率证明 |
| **轨道 C：真实记忆效用评测 (v3)** | `scripts/bench/utility_v3` | 在因果时间线上评测口语拍板、排障根因留存、人工纠偏持久性、多规则并存与零毒化红线 | 必须通过 `lint.py` 与 `check_literal_leakage.py` 双重防泄题门禁，以**系统中立可见输出**和**下游 Agent 任务合规率**判卷 |

## 2. 去主场裁判化与防泄漏设计（`DRS-289`）

- **零 `Decision` 类型权重（系统中立综合分）**：`scorer.py` 的 `utility_score_100` 仅按实际可见 Hook 有效召回（`55%`）、不区分 `Decision`/`Message` 的主动检索总有效 `Recall@5`（`25%`）、演化历史可追溯率（`5%`）与同锚点静默率（`15%`）扣减毒化与噪声计分，`active_decision_tier_rate` 仅作诊断观测不计入总分。
- **子句级中立极性判卷（零系统标签特权）**：`schema.py` 的 `ClaimExpectation.matches_item` 剥离系统外框，仅对主张目标词所在子句检查极性，不再因 `[CONFIRMED RULE]` 标签豁免否定检查，使 `deja` 原话摘录与 `rsvu` `[OBSERVED ...]` / `[CONFIRMED ...]` 在含补充否定子句（如 `", don't over-engineer"`）时判卷完全一致；对同一摘录内按时间先后完整展示“旧提议 → 新推翻结论”的演进回放不误判为毒化。
- **`deja` 同口径适配修复**：`adapters.py` 的 `DejaCliAdapter.run_hook_prompt` 按完整多行条目保留前 `max_items` 条（修复原 5 原始行截断缺陷），并从输出中解析 `deja:<session_id>` 会话指针执行 `deja show` 真实回读核验。
- **公文词拦截与哈希防泄漏门禁**：
  - `lint.py` 将 `"确认："` / `"确认:"` 纳入 `BUREAUCRATIC_MARKERS` 硬门禁，并提供 `evaluate_paraphrase_variance` 统计多改写探针方差。
  - `scripts/bench/check_literal_leakage.py` 强制校验 `crates/rsvu-experience/src` 中文字面量预算上限、已清退个案补丁与外部 OOD 词元的 SHA-256 哈希零命中（仓库不存明文），以及生产字面量与 `fixtures/blind_v3/*.jsonl` 零长串重叠。

## 3. 快速上手命令

```bash
# 1. 运行框架单测与源码字面量防泄漏突变自检
python3 -m unittest discover -s scripts/bench/utility_v3 -p "test_*.py" -v
python3 scripts/bench/check_literal_leakage.py --self-test

# 2. 评测真实编译的 rsvu 二进制（直连 DB 或守护进程 IPC），并开启严格 Lint 与零毒化门禁
cargo build --release --locked
python3 scripts/bench/run_v3_utility_bench.py \
  --adapter rsvu-ipc \
  --rsvu-bin ./target/release/rsvu \
  --strict-lint \
  --fail-on-poison \
  --out-json baselines/utility_v3/rsvu_v3_baseline_summary.json \
  --out-md baselines/utility_v3/rsvu_v3_baseline_report.md

# 3. 与本机 déjà vu 在完全相同的因果时间线与系统中立判卷器上同台对比
python3 scripts/bench/run_v3_utility_bench.py \
  --adapter rsvu-ipc --rsvu-bin ./target/release/rsvu \
  --compare-adapter deja --deja-bin "$(command -v deja)" \
  --strict-lint
```
