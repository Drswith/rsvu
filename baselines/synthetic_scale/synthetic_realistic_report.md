# 公开可复现统计校准大规模对比基准：`rsvu` vs `déjà vu v0.25.5`

- **测试时间**：`2026-12-16T15:49:04.025864+00:00`
- **硬件与系统**：`Apple M1 Pro, 32 GiB, macOS 27.2.1 (arm64)`
- **语料规模 (`synth_v2`)**：`402` 份按真实聚合统计比例校准的合成 Codex JSONL（总计 `1029.91 MiB`、可提取消息 `25,211` 条（`24.48 msg/MiB`）、工具调用 `10,491` 次（`10.19 action/MiB`），文件大小 `P50=574.4 KiB / P90=3.85 MiB / P95=8.54 MiB`，覆盖 `134` 个 git 仓库，`seed=20261216`），保真度门禁 `G1=True / G4=True / soft=17/20 pass (mean=0.925)`，双方 **100% 完整入库**（`rsvu` 入库 `402` / 跳过 `0`）
- **数据驱动查询词（由目标仓自动筛选）**：`S1_search` = `anchor_adapter_partial, anchor_manifest_missing, anchor_mapper_missing, anchor_selector_cached, anchor_table_delayed`；`S1_highfreq` = `keep, report, Check, across, json`；`S2` prompt 取目标仓最大会话首条用户指令前 `400` 字符
- **测量口径**：查询、钩子与增量更新 8 项场景严格每组 **`N=20`** 次独立测量；所有经 Daemon 处理的 IPC 场景均按 **`CLI + 共享 Daemon` 合并物理内存与合并 CPU** 报告（与独立运行 `deja` 同口径对比）。首次 ~1 GiB 全量冷建库作为初始化观测单独列出。
- **复现命令**：`python3 scripts/bench/run_synthetic_scale_bench.py`（可用 `--runs-cold-build K` 重复冷建库）

## 1. 首次 ~1 GiB 全量冷建库初始化成本（`N=1` 观测，独立清库重跑可用 `--runs-cold-build`）

| 场景 | `rsvu` P50 / P95 | `rsvu` 峰值内存 & 磁盘产物 | `deja v0.25.5` P50 / P95 | `deja` 峰值内存 & 磁盘产物 |
| --- | ---: | ---: | ---: | ---: |
| 首次全量建库 (`402` 会话 / `1029.91 MiB`, `N=1`) | 71.69 / 71.69 s | 47.172 MiB（DB `220.39 MiB`，总索引 `18.89 MiB`，PR #20 5 索引 `1.93 MiB` / `0.87%`） | 28.63 / 28.63 s | 927.423 MiB（索引 `147.81 MiB` / `experience.gob` `13.98 MiB`） |

## 2. 查询、钩子与增量更新对比（全部 8 项场景严格每组 `N=20`，IPC 含共享 Daemon 同口径）

| 场景 | `rsvu` P50 / P95 | `rsvu` 合并峰值内存 | `rsvu` CPU P50 | `deja v0.25.5` P50 / P95 | `deja` 峰值内存 |
| --- | ---: | ---: | ---: | ---: | ---: |
| S1_search 目标仓低频技术词搜索 (IPC) (`N=20`) | 122.457 / 144.491 ms | 136.798 MiB（CLI `2.032` + 共享 Daemon `134.782`） | 110.0 ms | 41.769 / 45.582 ms | 24.126 MiB |
| S1_highfreq 高频通用词搜索 (IPC) (`N=20`) | 53.701 / 58.006 ms | 136.829 MiB（CLI `2.047` + 共享 Daemon `134.782`） | 40.0 ms | 663.918 / 1340.564 ms | 132.298 MiB |
| S2_hook_cold 冷钩子 (独立进程) (`N=20`) | 12.456 / 14.203 ms（items P50=5.0） | 2.735 MiB | 0.0 ms | 132.333 / 137.027 ms | 129.641 MiB |
| S2_hook_warm 热钩子 (IPC) (`N=20`) | 11.84 / 13.581 ms（items P50=5.0） | 136.72 MiB（CLI `1.969` + 共享 Daemon `134.782`） | 0.0 ms | 104.049 / 107.537 ms | 42.657 MiB |
| S3_cross_project 跨项目隔离/失效 (IPC) (`N=20`) | 12.152 / 13.332 ms | 126.048 MiB（CLI `1.985` + 共享 Daemon `124.11`） | 0.0 ms | 132.976 / 136.499 ms | 128.829 MiB |
| S4a_tail_append 14.01 MiB 长会话尾部追加 (独立进程) (`N=20`) | 75.809 / 96.788 ms | 15.579 MiB | 60.0 ms | 2376.204 / 2459.981 ms | 164.11 MiB |
| S4b_new_session 新增 0.99 MiB 会话 (独立进程) (`N=20`) | 74.413 / 77.304 ms | 8.032 MiB | 50.0 ms | 990.952 / 1030.029 ms | 131.204 MiB |
| S4c_new_long_session 新增 19.99 MiB 长会话（首导，独立进程） (`N=20`) | 1485.418 / 1497.256 ms | 24.532 MiB | 1430.0 ms | 2537.14 / 2563.498 ms | 162.407 MiB |

## 3. 16 路四宿主并发 MCP 稳态内存（4×4，30s `footprint -j`）

| 指标 | `rsvu` (`1 daemon + 16 mcp-stdio`) | `deja v0.25.5` (`16 deja mcp`) |
| --- | ---: | ---: |
| 合计物理内存峰值 | **34.914 MiB**（Daemon `5.61 MiB` + 单转发 `<= 1.875 MiB`） | **339.247 MiB**（单进程 `<= 22.251 MiB`） |
| 空闲期 CPU 均值 | 0.0% | 0.0% |
