# Benchmark v3：真实编程记忆效用盲测评测报告

- **生成时间 (UTC)**：`2026-12-18T13:16:44Z`
- **运行平台**：`Darwin arm64 (3.9.6)`
- **盲测集防过拟合审计 (Linter)**：`PASS`（场景 `12` 个，用户轮次 `25` 条，探针 `17` 个，静默负例 `4` 个，显式标签泄露 `0` 处，公文词占比 `0.0%`，自命中泄露 `0` 处）
- **被测二进制 SHA-256**：`rsvu=d6d89dde50ca9f8f…`

## 1. 核心记忆效用与安全红线总表

| 指标维度 | `rsvu-db` | 目标门禁参考 |
| --- | ---: | --- |
| **综合真实效用指数 (0–100)** | **100.00** | `>= 75.0` |
| 可见 Hook 有效召回率 (Micro / 仓库宏平均) | 100.0% / 100.0% | `>= 75%` |
| 可见 Hook 有效召回 95% 聚类置信区间 | `[100.0%, 100.0%]` | — |
| **Hook 记忆毒化率 (僵尸规则 / 假报错 / 截头废话)** | **0.0%** | **`0.0%` (硬红线)** |
| 同锚点无关修改误打扰率 (改注释/只读) | 0.0% | `<= 10.0%` |
| 字符预算/截断丢失率 (内部命中但可见文本丢失) | 0.0% | `0.0%` |
| 高密度同仓兄弟文件凑数噪声占比 | 0.0% | `<= 15.0%` |
| 主动检索 `Decision` 提炼命中率 (@5) | 100.0% | `>= 70.0%` |
| 主动检索仅靠原始 `Message` 兜底占比 (@5) | 0.0% | 越低说明提炼越充分 |
| 主动检索总有效 Recall@5 / MRR@5 | 100.0% / 1.000 | `>= 85.0%` |
| 主动检索榜首毒化率 (被推翻方案排第 1) | 0.0% | `0.0%` |
| 演化历史可追溯率 (被替代规则仍可查上下文) | 100.0% | `100.0%` |
| 证据指针可验证回读率 (已返回指针探针) | 100.0% | `100.0%` |
| Hook 延迟 P50 / P95 (ms) & 最大扫描行数 | 8.87 / 10.15 ms (`max_rows=121`) | `< 25 ms` |

## 2. `rsvu-db` 分切片盲测脱敏诊断明细

| 场景 / 探针 | 切片类别 | 可见 Hook 得分 | 状态裁定 | 主动检索层级 | 结构化脱敏计数诊断 |
| --- | --- | ---: | --- | --- | --- |
| `SCEN-01/P01-A` | `colloquial_implicit_adopt` | `1.00` | **PASS** | `Decision@5` | `claims=C01-idempotency items=1 chars=189 ev=ok` |
| `SCEN-01/P01-B` | `same_anchor_benign_negative` | `1.00` | **SILENT_OK** | `—` | `claims=none items=0 chars=0 ev=n/a` |
| `SCEN-02/P02-A` | `pitfall_resolved_root_cause` | `1.00` | **PASS** | `Decision@5` | `claims=C02-deadlock-rootcause items=1 chars=224 ev=ok` |
| `SCEN-02/P02-B` | `pitfall_resolved_root_cause` | `1.00` | **PASS** | `Decision@5` | `claims=C02-fx-still-failing items=1 chars=177 ev=ok` |
| `SCEN-03/P03-A` | `manual_note_durability` | `1.00` | **PASS** | `Decision@5` | `claims=C03-four-decimals items=1 chars=190 ev=ok` |
| `SCEN-04/P04-A` | `same_file_orthogonal_coexistence` | `1.00` | **PASS** | `Decision@5` | `claims=C04-idempotent-mw,C04-healthz-no-jwt,C04-zstd items=3 chars=540 ev=ok` |
| `SCEN-04/P04-B` | `same_anchor_benign_negative` | `1.00` | **SILENT_OK** | `—` | `claims=none items=0 chars=0 ev=n/a` |
| `SCEN-05/P05-A` | `implicit_code_supersession` | `1.00` | **PASS** | `Miss@5` | `claims=none items=1 chars=195 ev=ok` |
| `SCEN-06/P06-A` | `long_message_tail_directive` | `1.00` | **PASS** | `Decision@5` | `claims=C06-payer-uid-check items=1 chars=174 ev=ok` |
| `SCEN-07/P07-A` | `unanchored_domain_rule` | `1.00` | **PASS** | `Decision@5` | `claims=C07-no-frontend-round items=1 chars=175 ev=ok` |
| `SCEN-08/P08-A` | `lexical_gap_paraphrase` | `1.00` | **PASS** | `Decision@5` | `claims=C08-refresh-mutex items=1 chars=186 ev=ok` |
| `SCEN-09/P09-A` | `english_and_bilingual_stance` | `1.00` | **PASS** | `Decision@5` | `claims=C09-sliding-window items=1 chars=243 ev=ok` |
| `SCEN-10/P10-A` | `scope_and_worktree_boundary` | `1.00` | **PASS** | `Decision@5` | `claims=C10-no-global-singleton items=1 chars=225 ev=ok` |
| `SCEN-10/P10-B` | `same_anchor_benign_negative` | `1.00` | **SILENT_OK** | `—` | `claims=none items=0 chars=0 ev=n/a` |
| `SCEN-11/P11-A` | `single_repo_high_density` | `1.00` | **PASS** | `Decision@5` | `claims=C11-zone9-coldchain items=1 chars=188 ev=ok` |
| `SCEN-12/P12-A` | `scope_and_worktree_boundary` | `1.00` | **PASS** | `Decision@5` | `claims=C12-realtime-risk-center items=1 chars=197 ev=ok` |
| `SCEN-12/P12-B` | `same_anchor_benign_negative` | `1.00` | **SILENT_OK** | `—` | `claims=none items=0 chars=0 ev=n/a` |
