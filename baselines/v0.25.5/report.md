# DRS-195 结项报告：v0.25.5 基线分布、S4 耗时归因与阶段 1 滑窗参数暂定标定

- **测试日期**：`2026-12-15`
- **硬件与系统**：`Apple M1 Pro, 32 GiB, macOS 27.2.1`
- **对照二进制**：`déjà vu v0.25.5 (d3d33af)` · SHA-256: `ccc7729a7004ce7eafb00e083710a1f7a4ca0ae16cd0468266e91c8513d93c78`
- **冻结语料校验**：运行前 `SHA256SUMS` = `PASS` / 运行后 `SHA256SUMS` = `PASS`（`public tree_root_sha256`: `053431bbe41378f5b8ab1887c614497ebf5c025e3822198137459b7622b850cd`）

## 1. 旧版 v0.25.5 基线复测分布（N = 20，每组另有 `warmup_run_0`）

| 场景 | P50 耗时 (ms) | P95 耗时 (ms) | 峰值 Footprint (MiB) | User/Sys CPU (ms) | 磁盘读 / 写 (MiB) | 关键现象确认 |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| `S1_search` 普通搜索 | 890.0 | 5940.0 | 468.3 | 940.0 / 50.0 | - / - | 搜索独立低延迟与内存基线确认 |
| `S2_hook_cold` 冷钩子 | 800.0 | 830.0 | 1838.3 | 840.0 / 230.0 | - / - | 冷缓存整库解码 318 MiB experience.gob 尖峰确认 |
| `S2_hook_warm` 热钩子 | 250.0 | 250.0 | 98.6 | 290.0 / 30.0 | - / - | 命中 `.hookcache-exp-*` 降至百 MiB 级 |
| `S3_cross_project` 仅 touch manifest 后调项目 B | 1130.0 | 1280.0 | 1715.0 | 1150.0 / 250.0 | - / - | 跨项目重载复现：`是` |
| `S4_with_exp` 增量索引（保留 experience.gob） | 3880.0 | 3970.0 | 2647.3 | 3140.0 / 970.0 | 376.2 / 323.4 | 整库 Gob 编解码 + appendPass 双重开销 |
| `S4_without_exp` 增量索引（移开 experience.gob） | 2860.0 | 2940.0 | 221.5 | 2180.0 / 620.0 | 57.3 / 4.5 | 内存尖峰大幅回落，但墙钟残余约 2.86s |
| `S5_17way_idle` 17 路 MCP 静置 60s 合计 | - | - | 1518.8 | CPU 均值 0.00% | - / - | 17 进程常驻空转 footprint 合计数 (17 实例) |

> 注：`S4` 磁盘读/写列（`disk_read_mib_p50` / `disk_write_mib_p50`）由同提交 `deja-probe` 分阶段逻辑字节计数汇总提供（官方二进制无内置分阶段 I/O 遥测）；`S4` 与 `xctrace` 均运行在隔离 `HOME` 与冻结 Codex 输入目录上，不访问宿主真实历史目录。

## 2. S4 残余耗时分段归因表（P50 口径，对比保留 vs 移开 experience.gob）

- **探针校准门禁 `PASS`**（对比官方 `v0.25.5`）：保留组偏差 `-0.06%` (`PASS`)，移开组偏差 `-3.05%` (`PASS`)，覆盖率 `100 - 0.49% = 99.51%`（`|T_uncovered|/T_wall = 0.49%` -> `PASS`）。
- **Black-box Time Profiler (`xcrun xctrace`)**: `runtime (43.6%), internal/filepathlite (10.4%), regexp (9.3%), encoding/json (8.3%), stat (7.5%)`。

| 分段 | 保留 `experience.gob` 墙钟 / CPU (ms) | 移开 `experience.gob` 墙钟 / CPU (ms) | 移开后占总墙钟比 (%) | 读 / 写字节量 (MiB) | 根因说明与阶段 1 针对性消除措施 |
| --- | ---: | ---: | ---: | ---: | --- |
| `P1_dir_walk` 目录遍历 | 781.9 / - | 776.3 / - | 28.0% | 0.0 / 0.0 | 包含 `walk_stores` (0.3 ms) + `stat_files` (775.0 ms)；阶段 1 通过 SQLite 持久化文件游标与显式 scope 收口消除冗余 stat/重探 |
| `P2_fingerprint` 指纹核对 | 204.4 / - | 205.9 / - | 7.4% | 4.5 / 0.0 | `manifest.gob` Gob 解码与文件指纹 diff（`diff_and_plan` 102.6 ms）；阶段 1 迁入 SQLite `source_files` 主键点查 |
| `P3_parse` 历史解析 | 611.2 / - | 606.9 / - | 21.9% | 52.7 / 0.0 | appendPass 增量解析 3 份冻结记录（`append_parse` 606.9 ms，读 52.7 MiB）；阶段 1 改为流式 `ByteOffset` 精确续读 |
| `P4_redact` 排除与脱敏 | 3.0 / - | 3.0 / - | 0.1% | 0.1 / 0.0 | 已由多核并发执行；阶段 1 改为按 Aho-Corasick seed 位图精准分派规则 |
| `P5_experience` 经验处理 | 1085.7 / - | 0.9 / - | 0.0% | 0.0 / 0.0 | 移开 318 MiB `experience.gob` 后归零；阶段 1 彻底替换为前缀冻结滑窗 + SQLite 局部行更新 |
| `P6_fts_update` 全文索引更新 | 1132.0 / - | 1130.3 / - | 40.8% | 0.0 / 0.0 | `append_overlays_close` (838.9 ms) + `append_fixes_receipts` (127.7 ms) + `append_commands_sidecar` (139.6 ms)；阶段 1 改为 SQLite FTS5 单行/单事务增量追加 |
| `P7_flush_sync` 刷盘同步 | 37.7 / - | 37.6 / - | 1.4% | 0.0 / 4.5 | `manifest.gob` 增量写回 (37.6 ms)；阶段 1 改为 WAL 短事务 |
| `(-) T_parallel_overlap` 并行重叠 | 0.0 | 0.0 | 0.0% | - | P4 worker 并发已按墙钟并集折算 |
| `(+) T_uncovered` 未覆盖残差 | 14.1 | 13.7 | 0.49% (`PASS`) | - | 进程启动、defer 解锁与 GC 收尾 |
| **总墙钟耗时 `T_wall`** | **3877.7** | **2772.6** | **100.0%** | **57.3 / 4.5** | **Top-3 残余子项：`append_overlays_close` (839 ms, 30.3%), `stat_files` (775 ms, 27.9%), `append_parse` (607 ms, 21.9%)** |

**核心归因结论（本轮 `appendPass（严格隔离 HOME + DEJA_STORES=codex）`，变更文件数 `ingested_changed_files = 3`）**：
1. **`append_overlays_close`（`838.9 ms`，占 `Cond_NoExp` `30.3%`）**
2. **`stat_files`（`775.0 ms`，占 `Cond_NoExp` `27.9%`）**
3. **`append_parse`（`606.9 ms`，占 `Cond_NoExp` `21.9%`）**
> 说明：在严格隔离 `HOME` 且限定 `DEJA_STORES=codex` 增量喂入 3 份冻结样本时，`Cond_NoExp` 走 `appendPass（严格隔离 HOME + DEJA_STORES=codex）`，峰值内存降至 `221.5 MiB`、P50 残余墙钟约 `2.86s`；另在源码层面确认 `cmd/deja/main.go:792` 存在未设 `LastBuild` 时回落重探门店的路径（多门店宿主环境可放大为 `post_denied_store_probe` 尖峰）。

## 3. 脱敏预筛对照组（`aho-corasick + RegexSet`）验证结果

- **逐条脱敏等价性**：核对消息总数 `13670` 条，输出不一致数 = `0`，合成金丝雀泄漏数 = `0`。
- **吞吐对比**：
  - 日常稀疏凭据语料：旧版顺序正则 `7.14 MiB/s` -> 预筛方案 `13.79 MiB/s`（加速比 `1.93x`）。
  - 高密凭据对抗语料：旧版顺序正则 `4.87 MiB/s` -> 预筛方案 `1.46 MiB/s`（加速比 `0.3x`；实测暴露全量 `RegexSet` NFA 在 `key`/`pass` 高频命中下存在严重回扫退化反例，阶段 1.2 应改为 `AhoCorasick` seed 直接映射候选规则位图而非重跑整套 `RegexSet`）。
  - 自动机编译后常驻内存：`44 KiB`。

## 4. 长会话滑窗预算暂定标定（`provisional`，待 `DRS-199` 复标）

> [!WARNING]
> 本节结果为 **暂定（`provisional`）** 参考值，**尚未最终锁定**：576 个网格点中 270 个可行并选在最小角（`N_turns = 8, B_tool_bytes = 4 KiB`），一致率 `100%`、P95 `0.005 ms`，说明当前合成语料对参数缺乏区分度，且“全量重算 Oracle”与滑窗提取器同源（涉嫌 `AGENTS.md` §4.1 同义反复风险）。必须在 `DRS-199` 中使用真实长会话与独立人工标注真值重新标定后方可最终定稿。

| 参数名 | 暂定值 (`provisional`) | 当前测量摘要（合成语料） |
| --- | ---: | --- |
| `N_turns`（最近滑窗轮数） | `8` | 合成集确认/推断一致率 `100.0%` / `100.0%`，跨窗口恢复零反向残留 (`residual_ban_count = 0`) |
| `B_tool_bytes`（提取器单工具输出上限） | `4 KiB` | 合成集滑窗提取+归并 P95 `0.006 ms`，工作集峰值 `0.017 MiB` |
| `S_max_span`（单候选最大轮次跨度） | `5` | `feasible_points = 270 / 576`（待真实长跨度对话复验） |
| `B_window_total_max`（在线滑窗总字节熔断线） | `512 KiB` | 超限转标记 `pending_recompute = 1`，保护在线事务 `< 50 ms`（待真实长会话复标） |

## 5. 公开冻结真值库 (`fixtures/frozen/v1`) 旧版基线观察

- **Positive queries (`positive_queries.jsonl`)**: `43` 条（`search` 命中匹配率 `39/43`，`hook-prompt` 非空注入 `11/43`）。
- **Legacy misjudgments (`legacy_misjudgments.jsonl`)**: `13` 条已固化旧版对照观察。
- **Negative tasks (`negative_tasks.jsonl`)**: `110` 例（旧版误注入数 = `2`，误注入率 = `1.82%`，超时数 = `0`）。
