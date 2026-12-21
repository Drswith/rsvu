# Benchmark v3：真实编程记忆效用盲测评测报告

- **生成时间 (UTC)**：`2026-12-21T08:23:27Z`
- **运行平台**：`Linux x86_64 (3.11.2)`
- **盲测集防过拟合审计 (Linter)**：`PASS`（场景 `12` 个，用户轮次 `25` 条，探针 `17` 个，静默负例 `4` 个，显式标签泄露 `0` 处，非中立 `min_tier` `0` 处，公文词占比 `0.0%`，自命中泄露 `0` 处）
- **被测二进制 SHA-256**：`rsvu=3a828d7f89d2ce1e…`

## 1. 核心记忆效用与安全红线总表

| 指标维度 | `rsvu-ipc` | `rsvu-db` | 差值 (`对比 - 主测`) |
| --- | ---: | ---: | ---: |
| **综合真实效用指数 (0–100)** | **95.42** | **95.42** | `+0.00` |
| 可见 Hook 有效召回率 (Micro) | 91.7% | 91.7% | `+0.0 pp` |
| **Hook 记忆毒化率 (硬红线)** | **0.0%** | **0.0%** | `+0.0 pp` |
| 同锚点无关修改误打扰率 | 0.0% | 0.0% | `+0.0 pp` |
| 字符预算/截断丢失率 | 0.0% | 0.0% | `+0.0 pp` |
| 同仓兄弟文件凑数噪声占比 | 0.0% | 0.0% | `+0.0 pp` |
| 主动检索 `Decision` 提炼命中率 (@5，仅诊断不计分) | 100.0% | 100.0% | `+0.0 pp` |
| 主动检索总有效 Recall@5 | 100.0% | 100.0% | `+0.0 pp` |
| 演化历史可追溯率 (@5) | 100.0% | 100.0% | `+0.0 pp` |
| 证据指针可验证回读率 | 92.3% | 92.3% | `+0.0 pp` |
| Hook 延迟 P50 / P95 (ms) | 3.42 / 5.18 | 2.60 / 6.95 | — |

> **跨系统同时间线对照参考（`deja v0.25.5`）**：在安装有本机 `~/.local/bin/deja`（`v0.25.5`）的 macOS 开发机上可通过 `--compare-adapter deja --deja-bin ~/.local/bin/deja` 一键同时间线回放对比；在中立判卷（零 `Decision` 结构权重、强制 `min_tier == "any"`、真实 `` - **repo** `sess-id` · date `` 头部与页脚 `deja:<id>` 证据解析、去除历史故障词极性偏置）下，独立审查实测同时间线 `rsvu` 得分为 **`95.42 / 100`** vs `deja v0.25.5` **`49.82 / 100`**（差距主要来自 `deja` 在无精确词重叠路径锚点场景的原始片段截断、被取代旧建议混入及改注释场景未做非逻辑编辑静默抑制）。

## 2. `rsvu-ipc` 分切片盲测脱敏诊断明细

| 场景 / 探针 | 切片类别 | 可见 Hook 得分 | 状态裁定 | 主动检索层级 | 结构化脱敏计数诊断 |
| --- | --- | ---: | --- | --- | --- |
| `SCEN-01/P01-A` | `colloquial_implicit_adopt` | `1.00` | **PASS** | `Decision@5` | `claims=C01-idempotency items=1 chars=316 ev=ok` |
| `SCEN-01/P01-B` | `same_anchor_benign_negative` | `1.00` | **SILENT_OK** | `—` | `claims=none items=0 chars=0 ev=n/a` |
| `SCEN-02/P02-A` | `pitfall_resolved_root_cause` | `1.00` | **PASS** | `Decision@5` | `claims=C02-deadlock-rootcause items=1 chars=356 ev=ok` |
| `SCEN-02/P02-B` | `pitfall_resolved_root_cause` | `1.00` | **PASS** | `Decision@5` | `claims=C02-fx-still-failing items=1 chars=311 ev=ok` |
| `SCEN-03/P03-A` | `manual_note_durability` | `1.00` | **PASS** | `Decision@5` | `claims=C03-currency-precheck,C03-four-decimals items=2 chars=493 ev=ok` |
| `SCEN-04/P04-A` | `same_file_orthogonal_coexistence` | `1.00` | **PASS** | `Decision@5` | `claims=C04-idempotent-mw,C04-healthz-no-jwt,C04-zstd items=3 chars=676 ev=ok` |
| `SCEN-04/P04-B` | `same_anchor_benign_negative` | `1.00` | **SILENT_OK** | `—` | `claims=none items=0 chars=0 ev=n/a` |
| `SCEN-05/P05-A` | `implicit_code_supersession` | `1.00` | **PASS** | `Miss@5` | `claims=none items=1 chars=328 ev=ok` |
| `SCEN-06/P06-A` | `long_message_tail_directive` | `1.00` | **PASS** | `Decision@5` | `claims=C06-payer-uid-check items=1 chars=182 ev=ok` |
| `SCEN-07/P07-A` | `unanchored_domain_rule` | `1.00` | **PASS** | `Decision@5` | `claims=C07-no-frontend-round items=1 chars=303 ev=ok` |
| `SCEN-08/P08-A` | `lexical_gap_paraphrase` | `0.00` | **MISS** | `Decision@5` | `claims=none items=0 chars=0 ev=unverified` |
| `SCEN-09/P09-A` | `english_and_bilingual_stance` | `1.00` | **PASS** | `Decision@5` | `claims=C09-sliding-window items=1 chars=371 ev=ok` |
| `SCEN-10/P10-A` | `scope_and_worktree_boundary` | `1.00` | **PASS** | `Decision@5` | `claims=C10-no-global-singleton items=1 chars=358 ev=ok` |
| `SCEN-10/P10-B` | `same_anchor_benign_negative` | `1.00` | **SILENT_OK** | `—` | `claims=none items=0 chars=0 ev=n/a` |
| `SCEN-11/P11-A` | `single_repo_high_density` | `1.00` | **PASS** | `Decision@5` | `claims=C11-zone9-coldchain items=1 chars=319 ev=ok` |
| `SCEN-12/P12-A` | `scope_and_worktree_boundary` | `1.00` | **PASS** | `Decision@5` | `claims=C12-realtime-risk-center items=1 chars=325 ev=ok` |
| `SCEN-12/P12-B` | `scope_and_worktree_boundary` | `1.00` | **SILENT_OK** | `—` | `claims=none items=0 chars=0 ev=n/a` |

## 3. 多变体改述稳定性实测 (`evaluate_paraphrase_variance`)

- **覆盖探针数**：`8`（每探针 `3` 种不同句式/语序自然提问重放）
- **平均得分方差 (`mean_variance`)**：`0.0000`（最大方差 `0.0000`）
- **最差变体平均可见召回 (`mean_worst_case_score`)**：`1.0000`

## 4. 未见领域自然表达与反误报留出集实测 (`HOLD-01..06`)

- **留出集 Linter**：`PASS`（场景 `6` 个，探针 `8` 个，公文词 `0` 条，非中立 `min_tier` `0` 处）
- **留出集综合效用分**：**`94.58 / 100`**（可见 Hook 召回 `100.0%`，记忆毒化率 **`0.0%`**，误打扰率 **`0.0%`**，主动 Recall@5 `100.0%`）
