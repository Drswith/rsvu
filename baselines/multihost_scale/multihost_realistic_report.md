# 多宿主公开统计校准基准评测报告（Claude Code / Cursor / OpenCode：`rsvu` vs `déjà vu v0.25.5`）

- **生成时间 (UTC)**: 2026-12-16T21:34:44Z
- **平台**: `Darwin arm64` | **Seed**: `20260417` | **日常负载重复次数 N**: `20` | **冷建库观测次数**: `1`
- **测量口径**: `--release --locked`；由 macOS 内核 `proc_pid_rusage(RUSAGE_INFO_V4)` 精确采集子毫秒 CPU、峰值物理足迹、`ri_logical_writes`（逻辑写盘，规避 SQLite WAL 复用页截断导致的 0 假象）与 `ri_diskio_byteswritten`（物理磁盘写）。IPC 延迟/内存/CPU/写盘严格按 `CLI + shared daemon` 同口径累加，并采集 `cache_reloads_by_project` / `experience_rows_scanned` 审计计数。

> **诚实边界说明 (V1 Scope Boundaries)**:
> 1. **Claude Code 批导入 (`DRS-214`)**：V1 暂未提供 `ingest-claude-dir`，冷建库按每会话文件调用 `rsvu ingest-claude` 实测汇总，因此在多文件冷全量构建耗时上包含多次进程启动开销；增量 Hook 同步（`S4_incremental`）为单文件增量，仅调用 1 次。
> 2. **OpenCode v2 Schema (`DRS-212`)**：`rsvu` V1 `ingest-opencode` 实现的是 OpenCode v1 SQLite Schema（`project`/`session`/`message`/`part`），本地新版 OpenCode v2（`session_v2`/`session_message`/`session_part`）对齐已在 `DRS-212` 跟踪；本评测从本地 OpenCode 实库提取统计分布比例并在 v1 共享 Schema 上执行双工具同库对比。

### 1. 初始化成本：全量冷建库观测（`S0_cold_build`，`N=1`，单次初始化观测，仅报告单次 `wall_ms`，不伪造 P50/P95 分位；可用 `--runs-cold-build K` 重复冷建库）

| 宿主 | 语料规模 | `rsvu` 耗时 | `rsvu` CPU | `rsvu` Peak (MiB) | `rsvu` 逻辑 / 物理写盘 | `rsvu` DB (MiB) | `deja` 耗时 | `deja` CPU | `deja` Peak (MiB) | `deja` 逻辑 / 物理写盘 | `deja` 索引 (MiB) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `claude` | 256.0 MiB (172 sess) | 137.64 s | 134.56 s | 23.72 | 3116.54 / 3666.27 MiB | 390.31 | 19.65 s | 111.46 s | 1147.75 | 544.44 / 519.97 MiB | 363.42 |
| `cursor` | 128.1 MiB (124 sess) | 74.66 s | 72.52 s | 55.33 | 3169.55 / 4221.41 MiB | 480.68 | 5.94 s | 18.39 s | 309.44 | 103.59 / 84.62 MiB | 59.22 |
| `opencode` | 64.0 MiB (266 sess) | 49.25 s | 48.45 s | 31.08 | 1269.05 / 1478.96 MiB | 236.29 | 7.14 s | 22.59 s | 289.11 | 159.84 / 138.30 MiB | 85.48 |

### 2. 日常工作负载对比（每组严格 `N=20`，IPC 含共享 Daemon 同口径）

| 宿主 | 语料规模 | 场景 | `rsvu` P50 / P95 (ms) | `rsvu` CPU P50 (ms) | `rsvu` Peak (MiB) | `rsvu` 逻辑写盘 P50 | `deja` P50 / P95 (ms) | `deja` CPU P50 (ms) | `deja` Peak (MiB) | `deja` 逻辑写盘 P50 |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `claude` | 256.0 MiB (172 sess) | `S1_search` (IPC) | 61.04 / 67.84 | 57.52 | 16.13 | 0.0 KiB | 39.57 / 784.73 | 45.47 | 94.45 | 16.0 KiB |
| `claude` | 256.0 MiB (172 sess) | `S2_hook_cold` | 11.00 / 11.82 | 7.11 | 2.98 | 16.0 KiB | 1719.30 / 1772.35 | 2022.99 | 1026.72 | 25.14 MiB |
| `claude` | 256.0 MiB (172 sess) | `S2_hook_warm` (IPC) | 9.42 / 10.70 | 5.94 | 16.11 | 16.0 KiB | 1178.78 / 1200.56 | 1238.67 | 155.92 | 20.0 KiB |
| `claude` | 256.0 MiB (172 sess) | `S4_incremental` | 144.44 / 197.94 | 139.27 | 13.19 | 350.0 KiB | 8187.46 / 9773.33 | 18064.97 | 1707.60 | 458.42 MiB |
| `cursor` | 128.1 MiB (124 sess) | `S1_search` (IPC) | 86.12 / 98.59 | 81.75 | 13.06 | 0.0 KiB | 142.90 / 148.28 | 150.93 | 29.16 | 16.0 KiB |
| `cursor` | 128.1 MiB (124 sess) | `S2_hook_cold` | 11.56 / 12.71 | 7.09 | 3.23 | 16.0 KiB | 88.00 / 90.20 | 107.26 | 60.11 | 300.0 KiB |
| `cursor` | 128.1 MiB (124 sess) | `S2_hook_warm` (IPC) | 10.33 / 11.75 | 6.02 | 13.03 | 16.0 KiB | 71.22 / 73.36 | 83.64 | 39.09 | 16.0 KiB |
| `cursor` | 128.1 MiB (124 sess) | `S4_incremental` | 4993.73 / 5055.56 | 4856.64 | 79.92 | 198.86 MiB | 1642.10 / 1743.91 | 1387.49 | 122.25 | 35.95 MiB |
| `opencode` | 64.0 MiB (266 sess) | `S1_search` (IPC) | 53.24 / 65.06 | 49.22 | 13.14 | 0.0 KiB | 104.56 / 109.53 | 113.98 | 31.36 | 16.0 KiB |
| `opencode` | 64.0 MiB (266 sess) | `S2_hook_cold` | 12.34 / 14.20 | 7.76 | 3.17 | 16.0 KiB | 235.55 / 257.83 | 252.25 | 88.98 | 492.0 KiB |
| `opencode` | 64.0 MiB (266 sess) | `S2_hook_warm` (IPC) | 10.34 / 11.47 | 6.04 | 13.13 | 16.0 KiB | 60.32 / 66.47 | 48.01 | 20.91 | 16.0 KiB |
| `opencode` | 64.0 MiB (266 sess) | `S4_incremental` | 6944.61 / 7015.78 | 6845.99 | 29.72 | 144.05 MiB | 2887.78 / 3267.54 | 6382.10 | 325.11 | 76.14 MiB |

### 3. 查询与提取审计计数（`rsvu`）

| 宿主 | `S2_hook_cold` (`reloads` / `rows_scanned` P50) | `S2_hook_warm` 预热 (`reloads` / `rows_scanned`) | `S2_hook_warm` 单次增量 (`reloads` / `rows_scanned` Max) | 结构保真补充 |
| --- | ---: | ---: | ---: | --- |
| `claude` | 1 / 13 | 1 / 13 | 0 / 0 | `tool_result_link_rate=1.0000` |
| `cursor` | 1 / 8 | 1 / 8 | 0 / 0 | `soft_mean=0.9543` |
| `opencode` | 1 / 25 | 1 / 25 | 0 / 0 | `soft_mean=0.9923` |
