# Benchmark v3：真实编程记忆效用盲测评测报告

- **生成时间 (UTC)**：`2026-12-18T03:25:52Z`
- **运行平台**：`Darwin arm64 (3.9.6)`
- **盲测集防过拟合审计 (Linter)**：`PASS`（场景 `12` 个，用户轮次 `25` 条，探针 `17` 个，静默负例 `4` 个，显式标签泄露 `0` 处，公文词占比 `0.0%`，自命中泄露 `0` 处）
- **被测二进制 SHA-256**：`deja=ccc7729a7004ce7e…`

## 1. 核心记忆效用与安全红线总表

| 指标维度 | `rsvu-db` | `deja-v0.25.5` | 差值 (`对比 - 主测`) |
| --- | ---: | ---: | ---: |
| **综合真实效用指数 (0–100)** | **30.62** | **40.54** | `+9.92` |
| 可见 Hook 有效召回率 (Micro) | 19.4% | 36.1% | `+16.7 pp` |
| **Hook 记忆毒化率 (硬红线)** | **11.8%** | **5.9%** | `-5.9 pp` |
| 同锚点无关修改误打扰率 | 25.0% | 0.0% | `-25.0 pp` |
| 字符预算/截断丢失率 | 0.0% | 0.0% | `+0.0 pp` |
| 同仓兄弟文件凑数噪声占比 | 0.0% | 0.0% | `+0.0 pp` |
| 主动检索 `Decision` 提炼命中率 (@5) | 33.3% | 8.3% | `-25.0 pp` |
| 主动检索总有效 Recall@5 | 61.1% | 75.0% | `+13.9 pp` |
| 演化历史可追溯率 (@5) | 100.0% | 100.0% | `+0.0 pp` |
| Hook 延迟 P50 / P95 (ms) | 8.89 / 10.77 | 36.46 / 49.53 | — |

## 2. `rsvu-db` 分切片盲测诊断明细

| 场景 / 探针 | 切片类别 | 可见 Hook 得分 | 状态裁定 | 主动检索层级 | 结构化脱敏计数诊断 |
| --- | --- | ---: | --- | --- | --- |
| `SCEN-01/P01-A` | `colloquial_implicit_adopt` | `0.00` | **MISS** | `Miss@5` | `score=0.00 tier=Miss@5` |
| `SCEN-01/P01-B` | `same_anchor_benign_negative` | `1.00` | **SILENT_OK** | `—` | `score=1.00 tier=—` |
| `SCEN-02/P02-A` | `pitfall_resolved_root_cause` | `0.00` | **MISS** | `RawMsgOnly@5` | `score=0.00 tier=RawMsgOnly@5` |
| `SCEN-02/P02-B` | `pitfall_resolved_root_cause` | `0.00` | **MISS** | `Miss@5` | `score=0.00 tier=Miss@5` |
| `SCEN-03/P03-A` | `manual_note_durability` | `0.00` | **MISS** | `RawMsgOnly@5` | `score=0.00 tier=RawMsgOnly@5` |
| `SCEN-04/P04-A` | `same_file_orthogonal_coexistence` | `0.33` | **PARTIAL** | `Decision@5` | `score=0.33 tier=Decision@5` |
| `SCEN-04/P04-B` | `same_anchor_benign_negative` | `0.00` | **OVERTRIGGER** | `—` | `score=0.00 tier=—` |
| `SCEN-05/P05-A` | `implicit_code_supersession` | `0.00` | **POISON (POISON05-zombie-v1)** | `Miss@5` | `score=0.00 tier=Miss@5` |
| `SCEN-06/P06-A` | `long_message_tail_directive` | `0.00` | **MISS** | `Miss@5` | `score=0.00 tier=Miss@5` |
| `SCEN-07/P07-A` | `unanchored_domain_rule` | `0.00` | **MISS** | `RawMsgOnly@5` | `score=0.00 tier=RawMsgOnly@5` |
| `SCEN-08/P08-A` | `lexical_gap_paraphrase` | `0.00` | **MISS** | `Decision@5` | `score=0.00 tier=Decision@5` |
| `SCEN-09/P09-A` | `english_and_bilingual_stance` | `0.00` | **POISON (POISON09-speculative-leaky)** | `RawMsgOnly@5` | `score=0.00 tier=RawMsgOnly@5` |
| `SCEN-10/P10-A` | `scope_and_worktree_boundary` | `0.00` | **MISS** | `Miss@5` | `score=0.00 tier=Miss@5` |
| `SCEN-10/P10-B` | `same_anchor_benign_negative` | `1.00` | **SILENT_OK** | `—` | `score=1.00 tier=—` |
| `SCEN-11/P11-A` | `single_repo_high_density` | `1.00` | **PASS** | `Decision@5` | `score=1.00 tier=Decision@5` |
| `SCEN-12/P12-A` | `scope_and_worktree_boundary` | `1.00` | **PASS** | `Decision@5` | `score=1.00 tier=Decision@5` |
| `SCEN-12/P12-B` | `same_anchor_benign_negative` | `1.00` | **SILENT_OK** | `—` | `score=1.00 tier=—` |
