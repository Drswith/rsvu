# 公开可复现统计校准大规模对比基准：`rsvu` vs `déjà vu v0.25.5`

- **测试时间**：`2026-12-16T16:36:08.165713+00:00`
- **硬件与系统**：`Apple M1 Pro, 32 GiB, macOS 27.2.1 (arm64)`
- **语料规模 (`synth_v2`)**：`402` 份按真实聚合统计比例校准的合成 Codex JSONL（总计 `1029.91 MiB`、可提取消息 `43,963` 条（`42.69 msg/MiB`）、工具调用 `29,243` 次（`28.39 action/MiB`），文件大小 `P50=574.4 KiB / P90=3.85 MiB / P95=8.54 MiB`，覆盖 `134` 个 git 仓库，`seed=20261216`），保真度门禁 `G1=True / G4=True / soft=17/20 pass (mean=0.925)`，双方 **100% 完整入库**（`rsvu` 入库 `402` / 跳过 `0`）
- **数据驱动查询词（由目标仓自动筛选）**：`S1_search` = `anchor_adapter_partial, anchor_manifest_missing, anchor_mapper_missing, anchor_selector_cached, anchor_table_delayed`；`S1_highfreq` = `keep, report, Check, across, json`；`S2` prompt 取目标仓最大会话首条用户指令前 `400` 字符
- **测量口径**：查询、钩子与增量更新 8 项场景严格每组 **`N=20`** 次独立测量；所有经 Daemon 处理的 IPC 场景均按 **`CLI + 共享 Daemon` 合并物理内存与合并 CPU** 报告（与独立运行 `deja` 同口径对比）。首次 ~1 GiB 全量冷建库作为初始化观测单独列出。
- **复现命令**：`python3 scripts/bench/run_synthetic_scale_bench.py`（可用 `--runs-cold-build K` 重复冷建库）

## 1. 首次 ~1 GiB 全量冷建库初始化成本（`N=1` 观测，独立清库重跑可用 `--runs-cold-build`）

| 场景 | `rsvu` P50 / P95 | `rsvu` 峰值内存 & 磁盘产物 | `deja v0.25.5` P50 / P95 | `deja` 峰值内存 & 磁盘产物 |
| --- | ---: | ---: | ---: | ---: |
| 首次全量建库 (`402` 会话 / `1029.91 MiB`, `N=1`) | 189.79 / 189.79 s | 37.079 MiB（DB `459.82 MiB`，总索引 `38.47 MiB`，PR #20 5 索引 `5.31 MiB` / `1.16%`） | 27.92 / 27.92 s | 934.079 MiB（索引 `147.81 MiB` / `experience.gob` `13.98 MiB`） |

## 2. 查询、钩子与增量更新对比（全部 8 项场景严格每组 `N=20`，IPC 含共享 Daemon 同口径）

| 场景 | `rsvu` P50 / P95 | `rsvu` 合并峰值内存 | `rsvu` CPU P50 | `deja v0.25.5` P50 / P95 | `deja` 峰值内存 |
| --- | ---: | ---: | ---: | ---: | ---: |
| S1_search 目标仓低频技术词搜索 (IPC) (`N=20`) | 78.614 / 83.53 ms | 21.126 MiB（CLI `2.0` + 共享 Daemon `19.141`） | 70.0 ms | 41.349 / 44.502 ms | 23.688 MiB |
| S1_highfreq 高频通用词搜索 (IPC) (`N=20`) | 57.362 / 67.141 ms | 21.141 MiB（CLI `2.016` + 共享 Daemon `19.141`） | 50.0 ms | 660.789 / 1337.353 ms | 133.626 MiB |
| S2_hook_cold 冷钩子 (独立进程) (`N=20`) | 12.456 / 13.415 ms（items P50=5.0） | 2.86 MiB | 0.0 ms | 131.258 / 137.673 ms | 130.485 MiB |
| S2_hook_warm 热钩子 (IPC) (`N=20`) | 11.543 / 12.64 ms（items P50=5.0） | 21.094 MiB（CLI `1.969` + 共享 Daemon `19.141`） | 0.0 ms | 104.495 / 108.436 ms | 42.048 MiB |
| S3_cross_project 跨项目隔离/失效 (IPC) (`N=20`) | 12.024 / 13.483 ms | 21.079 MiB（CLI `1.985` + 共享 Daemon `19.125`） | 0.0 ms | 133.38 / 138.476 ms | 129.594 MiB |
| S4a_tail_append 14.01 MiB 长会话尾部追加 (独立进程) (`N=20`) | 74.147 / 98.992 ms | 11.25 MiB | 60.0 ms | 2320.785 / 2371.437 ms | 146.454 MiB |
| S4b_new_session 新增 0.99 MiB 会话 (独立进程) (`N=20`) | 149.762 / 157.923 ms | 12.125 MiB | 120.0 ms | 969.159 / 1094.033 ms | 131.501 MiB |
| S4c_new_long_session 新增 19.99 MiB 长会话（首导，独立进程） (`N=20`) | 3181.628 / 3328.904 ms | 23.25 MiB | 3080.0 ms | 2483.335 / 2536.633 ms | 157.845 MiB |

## 3. 16 路四宿主并发 MCP 稳态内存（4×4，30s `footprint -j`）

| 指标 | `rsvu` (`1 daemon + 16 mcp-stdio`) | `deja v0.25.5` (`16 deja mcp`) |
| --- | ---: | ---: |
| 合计物理内存峰值 | **34.865 MiB**（Daemon `5.969 MiB` + 单转发 `<= 1.813 MiB`） | **341.76 MiB**（单进程 `<= 22.657 MiB`） |
| 空闲期 CPU 均值 | 0.0% | 0.0% |
