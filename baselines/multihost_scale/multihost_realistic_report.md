# 多宿主公开统计校准基准评测报告（Claude Code / Cursor / OpenCode：`rsvu` vs `déjà vu v0.25.5`）

- **生成时间 (UTC)**: 2026-12-16T21:59:03Z
- **平台**: `Darwin arm64` | **Seed**: `20260417` | **日常负载重复次数 N**: `20` | **冷建库观测次数**: `1`
- **测量口径**: `--release --locked`；由 macOS 内核 `proc_pid_rusage(RUSAGE_INFO_V4)` 精确采集子毫秒 CPU、生命周期峰值物理足迹 `ri_lifetime_max_phys_footprint`（含共享 Daemon 请求期间高水位峰值）、`ri_logical_writes`（逻辑写盘，规避 SQLite WAL 复用页截断导致的 0 假象）与 `ri_diskio_byteswritten`（物理磁盘写）。IPC 延迟/内存/CPU/写盘严格按 `CLI + shared daemon` 同口径累加，并采集 `cache_reloads_by_project` / `experience_rows_scanned` 审计计数。

> **诚实边界说明 (V1 Scope Boundaries)**:
> 1. **Claude Code 批导入 (`DRS-214`)**：V1 暂未提供 `ingest-claude-dir`，冷建库按每会话文件调用 `rsvu ingest-claude` 实测汇总，因此在多文件冷全量构建耗时上包含多次进程启动开销；增量 Hook 同步（`S4_incremental`）为单文件增量，仅调用 1 次。
> 2. **OpenCode v2 Schema (`DRS-212`)**：`rsvu` V1 `ingest-opencode` 实现的是 OpenCode v1 SQLite Schema（`project`/`session`/`message`/`part`），本地新版 OpenCode v2（`session_v2`/`session_message`/`session_part`）对齐已在 `DRS-212` 跟踪；本评测从本地 OpenCode 实库提取统计分布比例并在 v1 共享 Schema 上执行双工具同库对比。

### 1. 初始化成本：全量冷建库观测（`S0_cold_build`，`N=1`，单次初始化观测，仅报告单次 `wall_ms`，不伪造 P50/P95 分位；可用 `--runs-cold-build K` 重复冷建库）

| 宿主 | 语料规模 | `rsvu` 耗时 | `rsvu` CPU | `rsvu` Peak (MiB) | `rsvu` 逻辑 / 物理写盘 | `rsvu` DB (MiB) | `deja` 耗时 | `deja` CPU | `deja` Peak (MiB) | `deja` 逻辑 / 物理写盘 | `deja` 索引 (MiB) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `claude` | 256.0 MiB (172 sess) | 137.53 s | 134.32 s | 23.80 | 3120.85 / 3672.21 MiB | 390.23 | 20.11 s | 111.99 s | 1096.31 | 546.90 / 519.98 MiB | 363.42 |
| `cursor` | 128.1 MiB (124 sess) | 74.66 s | 72.47 s | 54.80 | 3172.64 / 4228.24 MiB | 480.08 | 5.89 s | 18.30 s | 322.58 | 104.03 / 84.62 MiB | 59.22 |
| `opencode` | 64.0 MiB (266 sess) | 48.92 s | 48.15 s | 30.94 | 1268.00 / 1475.82 MiB | 235.61 | 7.91 s | 22.72 s | 285.61 | 160.00 / 138.28 MiB | 85.47 |

### 2. 日常工作负载对比（每组严格 `N=20`，IPC 含共享 Daemon 同口径）

| 宿主 | 语料规模 | 场景 | `rsvu` P50 / P95 (ms) | `rsvu` CPU P50 (ms) | `rsvu` Peak (MiB) | `rsvu` 逻辑写盘 P50 | `deja` P50 / P95 (ms) | `deja` CPU P50 (ms) | `deja` Peak (MiB) | `deja` 逻辑写盘 P50 |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `claude` | 256.0 MiB (172 sess) | `S1_search` (IPC) | 60.59 / 68.15 | 56.90 | 16.33 | 0.0 KiB | 38.37 / 785.38 | 46.34 | 96.95 | 16.0 KiB |
| `claude` | 256.0 MiB (172 sess) | `S2_hook_cold` | 10.75 / 12.36 | 6.97 | 3.00 | 16.0 KiB | 1728.23 / 1764.79 | 1984.42 | 1028.08 | 25.19 MiB |
| `claude` | 256.0 MiB (172 sess) | `S2_hook_warm` (IPC) | 9.60 / 11.85 | 6.03 | 16.28 | 16.0 KiB | 1180.76 / 1196.23 | 1239.78 | 155.45 | 18.0 KiB |
| `claude` | 256.0 MiB (172 sess) | `S4_incremental` | 146.35 / 198.05 | 139.54 | 13.14 | 362.1 KiB | 8261.89 / 9792.17 | 18070.60 | 1747.67 | 458.76 MiB |
| `cursor` | 128.1 MiB (124 sess) | `S1_search` (IPC) | 85.14 / 97.98 | 80.10 | 13.06 | 0.0 KiB | 141.70 / 146.12 | 150.90 | 29.59 | 16.0 KiB |
| `cursor` | 128.1 MiB (124 sess) | `S2_hook_cold` | 11.98 / 12.97 | 7.22 | 3.22 | 16.0 KiB | 87.61 / 90.19 | 108.30 | 60.39 | 296.0 KiB |
| `cursor` | 128.1 MiB (124 sess) | `S2_hook_warm` (IPC) | 10.04 / 11.65 | 5.90 | 13.00 | 16.0 KiB | 70.92 / 73.16 | 82.77 | 38.61 | 16.0 KiB |
| `cursor` | 128.1 MiB (124 sess) | `S4_incremental` | 4994.67 / 5079.46 | 4858.17 | 79.50 | 199.35 MiB | 1651.46 / 1789.94 | 1405.98 | 120.23 | 36.12 MiB |
| `opencode` | 64.0 MiB (266 sess) | `S1_search` (IPC) | 53.95 / 63.03 | 49.58 | 13.17 | 0.0 KiB | 103.44 / 107.75 | 114.00 | 30.52 | 16.0 KiB |
| `opencode` | 64.0 MiB (266 sess) | `S2_hook_cold` | 12.44 / 14.04 | 7.68 | 3.19 | 16.0 KiB | 229.22 / 259.27 | 250.71 | 103.78 | 488.0 KiB |
| `opencode` | 64.0 MiB (266 sess) | `S2_hook_warm` (IPC) | 10.10 / 11.32 | 5.91 | 13.16 | 16.0 KiB | 60.42 / 66.97 | 47.98 | 20.59 | 16.0 KiB |
| `opencode` | 64.0 MiB (266 sess) | `S4_incremental` | 6908.33 / 7005.91 | 6804.97 | 29.75 | 144.04 MiB | 2868.52 / 3321.37 | 6335.27 | 327.91 | 75.58 MiB |

### 3. 查询与提取审计计数（`rsvu`）

| 宿主 | `S2_hook_cold` (`reloads` / `rows_scanned` P50) | `S2_hook_warm` 预热 (`reloads` / `rows_scanned`) | `S2_hook_warm` 单次增量 (`reloads` / `rows_scanned` Max) | 结构保真补充 |
| --- | ---: | ---: | ---: | --- |
| `claude` | 1 / 13 | 1 / 13 | 0 / 0 | `tool_result_link_rate=1.0000` |
| `cursor` | 1 / 8 | 1 / 8 | 0 / 0 | `soft_mean=0.9543` |
| `opencode` | 1 / 25 | 1 / 25 | 0 / 0 | `soft_mean=0.9923` |
