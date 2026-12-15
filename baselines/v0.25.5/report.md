# DRS-195 结项报告：v0.25.5 基线分布、9.19 秒耗时归因与阶段 1 滑窗参数暂定标定

- **测试日期**：`2026-12-15`
- **硬件与系统**：`Apple M1 Pro, 32 GiB, macOS 27.2.1`
- **对照二进制**：`déjà vu v0.25.5 (d3d33af)` · SHA-256: `ccc7729a7004ce7eafb00e083710a1f7a4ca0ae16cd0468266e91c8513d93c78`
- **冻结语料校验**：运行前 `SHA256SUMS` = `PASS` / 运行后 `SHA256SUMS` = `PASS`（`public tree_root_sha256`: `053431bbe41378f5b8ab1887c614497ebf5c025e3822198137459b7622b850cd`）

## 1. 旧版 v0.25.5 基线复测分布（N = 20，每组另有 `warmup_run_0`）

| 场景 | P50 耗时 (ms) | P95 耗时 (ms) | 峰值 Footprint (MiB) | User/Sys CPU (ms) | 磁盘读 / 写 (MiB) | 关键现象确认 |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| `S1_search` 普通搜索 | 890.0 | 5960.0 | 477.3 | 940.0 / 50.0 | - / - | 搜索独立低延迟与内存基线确认 |
| `S2_hook_cold` 冷钩子 | 810.0 | 900.0 | 1835.4 | 790.0 / 230.0 | - / - | 冷缓存整库解码 318 MiB experience.gob 尖峰确认 |
| `S2_hook_warm` 热钩子 | 250.0 | 250.0 | 99.3 | 290.0 / 30.0 | - / - | 命中 `.hookcache-exp-*` 降至百 MiB 级 |
| `S3_cross_project` 仅 touch manifest 后调项目 B | 1140.0 | 1260.0 | 1715.7 | 1150.0 / 250.0 | - / - | 跨项目重载复现：`是` |
| `S4_with_exp` 增量索引（保留 experience.gob） | 11100.0 | 11540.0 | 2532.2 | 6310.0 / 6310.0 | 1197.5 / 1014.3 | 整库 Gob 编解码 + replacePass 双重开销 |
| `S4_without_exp` 增量索引（移开 experience.gob） | 9790.0 | 10090.0 | 381.0 | 4960.0 / 5820.0 | 878.6 / 695.2 | 内存尖峰大幅回落，但墙钟残余约 9.79s |
| `S5_17way_idle` 17 路 MCP 静置 60s 合计 | - | - | 1574.7 | CPU 均值 0.00% | - / - | 17 进程常驻空转 footprint 合计数 (17 实例) |

## 2. 9.19 秒残余耗时分段归因表（P50 口径，对比保留 vs 移开 experience.gob）

- 探针校准一致性（对比官方 `/Users/.../deja`）：保留组偏差 `+0.49%`，移开组偏差 `-0.40%`（均在 `±5%` 内），覆盖率 `100 - 0.15% = 99.85%`（`|T_uncovered|/T_wall = 0.15% <= 5.0%`）。
- **Black-box Time Profiler (`xcrun xctrace`)**: `runtime (28.6%), __open (18.7%), __getdirentries64 (5.5%), github (5.1%), internal/filepathlite (3.3%)`。

| 分段 | 保留 `experience.gob` 墙钟 / CPU (ms) | 移开 `experience.gob` 墙钟 / CPU (ms) | 移开后占总墙钟比 (%) | 读 / 写字节量 (MiB) | 根因说明与阶段 1 针对性消除措施 |
| --- | ---: | ---: | ---: | ---: | --- |
| `P1_dir_walk` 目录遍历 | 3116.8 / - | 3120.7 / - | 32.0% | 0.0 / 0.0 | 包含 269+158 ms 门店遍历/stat 及增量态未清空 `LastBuild` 触发 `post_denied_store_probe` (2684 ms) 全库重探；阶段 1 通过持久化文件游标 + 消除误判重探消除 |
| `P2_fingerprint` 指纹核对 | 148.7 / - | 148.3 / - | 1.5% | 4.5 / 0.0 | manifest.gob Gob 解码与文件指纹 diff；阶段 1 迁入 SQLite `source_files` 主键点查 |
| `P3_parse` 历史解析 | 3291.5 / - | 3316.2 / - | 34.0% | 212.1 / 0.0 | replacePass 全量重读 212.1 MiB 整本对话（148 份记录）；阶段 1 改为 ByteOffset 单调增量续读 |
| `P4_redact` 排除与脱敏 | 65.7 / - | 65.2 / - | 0.7% | 4.0 / 0.0 | 已由 8 核并发执行；阶段 1 改为按 Aho-Corasick seed 位图精准分派规则 |
| `P5_experience` 经验处理 | 1248.0 / - | 0.9 / - | 0.0% | 0.0 / 0.0 | 移开 318 MiB experience.gob 后归零；阶段 1 彻底替换为前缀冻结滑窗 + SQLite 局部行更新 |
| `P6_fts_update` 全文索引更新 | 2809.6 / - | 2667.8 / - | 27.4% | 658.0 / 690.7 | Gob buckets (1278 ms) + offsets/cursors (538 ms) + 690 MiB `records.bin` 扫描搬运 + fixes/commands/receipts 侧表重写；阶段 1 改为 SQLite FTS5 单行/单事务增量追加 |
| `P7_flush_sync` 刷盘同步 | 435.7 / - | 423.6 / - | 4.3% | 0.0 / 4.5 | 4.77 MiB `manifest.gob` 重写 (94 ms) + 整目录 `swap` 换名清理 (330 ms)；阶段 1 改为 WAL 短事务 |
| `(-) T_parallel_overlap` 并行重叠 | 0.0 | 0.0 | 0.0% | - | P4 worker 并发已按墙钟并集折算 |
| `(+) T_uncovered` 未覆盖残差 | 15.4 | 14.4 | 0.15% (`<= 5%`) | - | 进程启动、defer 解锁与 GC 收尾 |
| **总墙钟耗时 `T_wall`** | **11154.5** | **9750.6** | **100.0%** | **878.6 / 695.2** | **Top-3 残余子项：`parse_sources` (3316 ms, 34.0%), `post_denied_store_probe` (2684 ms, 27.5%), `postings_buckets` (1278 ms, 13.1%)** |

**核心归因结论（`Cond_NoExp` 残余耗时三大主因）**：
1. **`P3_parse` 全量重解析（`3316 ms`）**：增量更新退化为 `replacePass` 从字节 0 重读全部 148 份变更转录（约 `212.1 MiB`）；
2. **`post_denied_store_probe` 疑似旧版缺陷（`2684 ms`）**：增量路径未设置 `index.LastBuild`，导致收尾误入空索引分支 `cmd/deja/main.go:792` 并对全部 54 个宿主门店重探一次；
3. **`P6_fts_update:postings_buckets`（`1278 ms`）及侧表重写**：Gob 倒排桶重写、`offsets/cursors` 与 `records.bin` 线性搬运合计占据近 3 成耗时。

## 3. 脱敏预筛对照组（`aho-corasick + RegexSet`）验证结果

- **逐条脱敏等价性**：核对消息总数 `13670` 条，输出不一致数 = `0`，合成金丝雀泄漏数 = `0`。
- **吞吐对比**：
  - 日常稀疏凭据语料：旧版顺序正则 `7.32 MiB/s` -> 预筛方案 `14.11 MiB/s`（加速比 `1.93x`）。
  - 高密凭据对抗语料：旧版顺序正则 `5.23 MiB/s` -> 预筛方案 `1.58 MiB/s`（加速比 `0.3x`；实测暴露全量 `RegexSet` NFA 在 `key`/`pass` 高频命中下存在严重回扫退化反例，阶段 1.2 应改为 `AhoCorasick` seed 直接映射候选规则位图而非重跑整套 `RegexSet`）。
  - 自动机编译后常驻内存：`44 KiB`。

## 4. 长会话滑窗预算暂定标定（`provisional`，待 `DRS-199` 复标）

> [!WARNING]
> 本节结果为 **暂定（`provisional`）** 参考值，**尚未最终锁定**：576 个网格点中 270 个可行并选在最小角（`N_turns = 8, B_tool_bytes = 4 KiB`），一致率 `100%`、P95 `0.005 ms`，说明当前合成语料对参数缺乏区分度，且“全量重算 Oracle”与滑窗提取器同源（涉嫌 `AGENTS.md` §4.1 同义反复风险）。必须在 `DRS-199` 中使用真实长会话与独立人工标注真值重新标定后方可最终定稿。

| 参数名 | 暂定值 (`provisional`) | 当前测量摘要（合成语料） |
| --- | ---: | --- |
| `N_turns`（最近滑窗轮数） | `8` | 合成集确认/推断一致率 `100.0%` / `100.0%`，跨窗口恢复零反向残留 (`residual_ban_count = 0`) |
| `B_tool_bytes`（提取器单工具输出上限） | `4 KiB` | 合成集滑窗提取+归并 P95 `0.005 ms`，工作集峰值 `0.017 MiB` |
| `S_max_span`（单候选最大轮次跨度） | `5` | `feasible_points = 270 / 576`（待真实长跨度对话复验） |
| `B_window_total_max`（在线滑窗总字节熔断线） | `512 KiB` | 超限转标记 `pending_recompute = 1`，保护在线事务 `< 50 ms`（待真实长会话复标） |

## 5. 公开冻结真值库 (`fixtures/frozen/v1`) 旧版基线观察

- **Positive queries (`positive_queries.jsonl`)**: `43` 条（`search` 命中匹配率 `39/43`，`hook-prompt` 非空注入 `11/43`）。
- **Legacy misjudgments (`legacy_misjudgments.jsonl`)**: `13` 条已固化旧版对照观察。
- **Negative tasks (`negative_tasks.jsonl`)**: `110` 例（旧版误注入数 = `2`，误注入率 = `1.82%`，超时数 = `0`）。
