# 多宿主公开统计校准基准评测报告（Claude Code / Cursor / OpenCode：`rsvu` vs `déjà vu v0.25.5`）

- **生成时间 (UTC)**: 2026-12-16T20:45:21Z
- **平台**: `Darwin arm64` | **Seed**: `20260417` | **重复次数 N**: `20`
- **测量口径**: `--release --locked`；IPC 延迟/内存严格按 `CLI + shared daemon` 同口径累加，未省略任何守护进程常驻占用。

> **诚实边界说明 (V1 Scope Boundaries)**:
> 1. **Claude Code 批导入 (`DRS-214`)**：V1 暂未提供 `ingest-claude-dir`，冷建库按每会话文件调用 `rsvu ingest-claude` 实测汇总，因此在多文件冷全量构建耗时上包含多次进程启动开销；增量 Hook 同步（`S4_incremental`）为单文件增量，仅调用 1 次。
> 2. **OpenCode v2 Schema (`DRS-212`)**：`rsvu` V1 `ingest-opencode` 实现的是 OpenCode v1 SQLite Schema（`project`/`session`/`message`/`part`），本地新版 OpenCode v2（`session_v2`/`session_message`/`session_part`）对齐已在 `DRS-212` 跟踪；本评测从本地 OpenCode 实库提取统计分布比例并在 v1 共享 Schema 上执行双工具同库对比。

| 宿主 | 语料规模 | 场景 | `rsvu` P50 (ms) | `rsvu` P95 (ms) | `rsvu` Peak (MiB) | `deja` P50 (ms) | `deja` P95 (ms) | `deja` Peak (MiB) |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `claude` | 256.1 MiB (118 sess) | `S0_cold_build` | 136113.52 | 136113.52 | 24.05 | 19800.58 | 19800.58 | 981.49 |
| `claude` | 256.1 MiB (118 sess) | `S1_search` (IPC) | 65.98 | 74.25 | 15.92 | 38.58 | 43.01 | 22.92 |
| `claude` | 256.1 MiB (118 sess) | `S2_hook_cold` | 12.24 | 13.46 | 2.95 | 925.50 | 977.55 | 1031.42 |
| `claude` | 256.1 MiB (118 sess) | `S2_hook_warm` (IPC) | 10.59 | 11.63 | 15.91 | 465.39 | 470.67 | 152.58 |
| `claude` | 256.1 MiB (118 sess) | `S4_incremental` | 131.71 | 158.71 | 12.08 | 2795.01 | 2973.53 | 1206.30 |
| `cursor` | 128.1 MiB (124 sess) | `S0_cold_build` | 75231.66 | 75231.66 | 57.62 | 5950.76 | 5950.76 | 312.80 |
| `cursor` | 128.1 MiB (124 sess) | `S1_search` (IPC) | 86.78 | 101.97 | 13.03 | 144.78 | 148.11 | 29.67 |
| `cursor` | 128.1 MiB (124 sess) | `S2_hook_cold` | 13.24 | 13.92 | 3.23 | 88.77 | 91.52 | 60.36 |
| `cursor` | 128.1 MiB (124 sess) | `S2_hook_warm` (IPC) | 10.95 | 14.15 | 12.98 | 72.44 | 74.25 | 39.30 |
| `cursor` | 128.1 MiB (124 sess) | `S4_incremental` | 5027.76 | 5141.96 | 81.44 | 1639.11 | 1777.35 | 130.08 |
| `opencode` | 64.0 MiB (266 sess) | `S0_cold_build` | 49794.30 | 49794.30 | 31.08 | 7239.30 | 7239.30 | 282.31 |
| `opencode` | 64.0 MiB (266 sess) | `S1_search` (IPC) | 53.70 | 62.61 | 13.06 | 105.82 | 110.23 | 31.28 |
| `opencode` | 64.0 MiB (266 sess) | `S2_hook_cold` | 13.65 | 14.81 | 3.16 | 236.60 | 262.57 | 103.31 |
| `opencode` | 64.0 MiB (266 sess) | `S2_hook_warm` (IPC) | 11.16 | 12.40 | 13.10 | 60.37 | 66.03 | 21.05 |
| `opencode` | 64.0 MiB (266 sess) | `S4_incremental` | 6961.10 | 7429.07 | 29.62 | 2901.56 | 3303.13 | 337.81 |
