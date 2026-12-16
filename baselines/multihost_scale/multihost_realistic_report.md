# 多宿主公开统计校准基准评测报告（Claude Code / Cursor / OpenCode：`rsvu` vs `déjà vu v0.25.5`）

- **生成时间 (UTC)**: 2026-12-16T21:09:14Z
- **平台**: `Darwin arm64` | **Seed**: `20260417` | **重复次数 N**: `20`
- **测量口径**: `--release --locked`；IPC 延迟/内存严格按 `CLI + shared daemon` 同口径累加，未省略任何守护进程常驻占用；已采集 CPU 时间、磁盘写入字节与 `cache_reloads_by_project` / `experience_rows_scanned` 审计计数。

> **诚实边界说明 (V1 Scope Boundaries)**:
> 1. **Claude Code 批导入 (`DRS-214`)**：V1 暂未提供 `ingest-claude-dir`，冷建库按每会话文件调用 `rsvu ingest-claude` 实测汇总，因此在多文件冷全量构建耗时上包含多次进程启动开销；增量 Hook 同步（`S4_incremental`）为单文件增量，仅调用 1 次。
> 2. **OpenCode v2 Schema (`DRS-212`)**：`rsvu` V1 `ingest-opencode` 实现的是 OpenCode v1 SQLite Schema（`project`/`session`/`message`/`part`），本地新版 OpenCode v2（`session_v2`/`session_message`/`session_part`）对齐已在 `DRS-212` 跟踪；本评测从本地 OpenCode 实库提取统计分布比例并在 v1 共享 Schema 上执行双工具同库对比。

| 宿主 | 语料规模 | 场景 | `rsvu` P50 / P95 (ms) | `rsvu` CPU P50 (ms) | `rsvu` Peak (MiB) | `rsvu` 写盘 | `deja` P50 / P95 (ms) | `deja` CPU P50 (ms) | `deja` Peak (MiB) | `deja` 写盘 |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `claude` | 256.0 MiB (172 sess) | `S0_cold_build` | 144740.90 / 144740.90 | 139120.00 | 23.45 | 390.02 MiB | 20231.66 / 20231.66 | 112120.00 | 1147.52 | 363.42 MiB |
| `claude` | 256.0 MiB (172 sess) | `S1_search` (IPC) | 62.66 / 68.76 | 50.00 | 16.09 | 0 B | 40.35 / 783.60 | 40.00 | 94.16 | 0 B |
| `claude` | 256.0 MiB (172 sess) | `S2_hook_cold` | 12.85 / 13.89 | 0.00 | 2.94 | 0 B | 1731.47 / 1788.53 | 2015.00 | 1048.02 | 0 B |
| `claude` | 256.0 MiB (172 sess) | `S2_hook_warm` (IPC) | 11.11 / 12.26 | 0.00 | 16.08 | 0 B | 1180.72 / 1201.50 | 1230.00 | 156.86 | 0 B |
| `claude` | 256.0 MiB (172 sess) | `S4_incremental` | 149.86 / 196.89 | 130.00 | 12.97 | 0.0 KiB/次 | 8354.05 / 9956.04 | 18080.00 | 1729.89 | 316.19 MiB/次 |
| `cursor` | 128.1 MiB (124 sess) | `S0_cold_build` | 75271.43 / 75271.43 | 72780.00 | 54.03 | 480.11 MiB | 5975.31 / 5975.31 | 19100.00 | 312.22 | 59.22 MiB |
| `cursor` | 128.1 MiB (124 sess) | `S1_search` (IPC) | 85.55 / 97.79 | 80.00 | 12.92 | 0 B | 143.58 / 146.51 | 140.00 | 29.13 | 0 B |
| `cursor` | 128.1 MiB (124 sess) | `S2_hook_cold` | 13.02 / 17.68 | 0.00 | 3.20 | 0 B | 88.23 / 90.69 | 90.00 | 60.23 | 0 B |
| `cursor` | 128.1 MiB (124 sess) | `S2_hook_warm` (IPC) | 11.33 / 14.23 | 0.00 | 12.91 | 0 B | 72.26 / 74.27 | 70.00 | 38.25 | 0 B |
| `cursor` | 128.1 MiB (124 sess) | `S4_incremental` | 4982.55 / 5056.70 | 4830.00 | 81.91 | 13132.6 KiB/次 | 1622.28 / 1799.51 | 1475.00 | 119.47 | 43.92 MiB/次 |
| `opencode` | 64.0 MiB (266 sess) | `S0_cold_build` | 49309.56 / 49309.56 | 48520.00 | 30.88 | 236.08 MiB | 7045.39 / 7045.39 | 23560.00 | 288.03 | 85.46 MiB |
| `opencode` | 64.0 MiB (266 sess) | `S1_search` (IPC) | 53.45 / 67.97 | 40.00 | 13.08 | 0 B | 105.61 / 110.70 | 110.00 | 30.94 | 0 B |
| `opencode` | 64.0 MiB (266 sess) | `S2_hook_cold` | 13.74 / 15.58 | 0.00 | 3.19 | 0 B | 234.27 / 263.30 | 260.00 | 112.70 | 0 B |
| `opencode` | 64.0 MiB (266 sess) | `S2_hook_warm` (IPC) | 11.28 / 13.95 | 0.00 | 13.06 | 0 B | 60.70 / 66.30 | 50.00 | 20.83 | 0 B |
| `opencode` | 64.0 MiB (266 sess) | `S4_incremental` | 6919.45 / 6998.55 | 6805.00 | 29.64 | 34231.5 KiB/次 | 2864.50 / 3374.00 | 6655.00 | 329.56 | 74.14 MiB/次 |

### 查询与提取审计计数（`rsvu`）

| 宿主 | `S2_hook_cold` (`reloads` / `rows_scanned` P50) | `S2_hook_warm` 预热 (`reloads` / `rows_scanned`) | `S2_hook_warm` 单次增量 (`reloads` / `rows_scanned` Max) | 结构保真补充 |
| --- | ---: | ---: | ---: | --- |
| `claude` | 1 / 13 | 1 / 13 | 0 / 0 | `tool_result_link_rate=1.0000` |
| `cursor` | 1 / 8 | 1 / 8 | 0 / 0 | `soft_mean=0.9543` |
| `opencode` | 1 / 25 | 1 / 25 | 0 / 0 | `soft_mean=0.9923` |
