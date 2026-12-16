# 多宿主公开统计校准基准评测报告（Claude Code / Cursor / OpenCode：`rsvu` vs `déjà vu v0.25.5`）

- **生成时间 (UTC)**: 2026-12-16T20:16:49Z
- **平台**: `Darwin arm64` | **Seed**: `20260417` | **重复次数 N**: `20`
- **测量口径**: `--release --locked`；IPC 延迟/内存严格按 `CLI + shared daemon` 同口径累加，未省略任何守护进程常驻占用。

> **诚实边界说明 (V1 Scope Boundaries)**:
> 1. **Claude Code 批导入 (`DRS-214`)**：V1 暂未提供 `ingest-claude-dir`，冷建库按每会话文件调用 `rsvu ingest-claude` 实测汇总，因此在多文件冷全量构建耗时上包含多次进程启动开销；增量 Hook 同步（`S4_incremental`）为单文件增量，仅调用 1 次。
> 2. **OpenCode v2 Schema (`DRS-212`)**：`rsvu` V1 `ingest-opencode` 实现的是 OpenCode v1 SQLite Schema（`project`/`session`/`message`/`part`），本地新版 OpenCode v2（`session_v2`/`session_message`/`session_part`）对齐已在 `DRS-212` 跟踪；本评测从本地 OpenCode 实库提取统计分布比例并在 v1 共享 Schema 上执行双工具同库对比。

| 宿主 | 语料规模 | 场景 | `rsvu` P50 (ms) | `rsvu` P95 (ms) | `rsvu` Peak (MiB) | `deja` P50 (ms) | `deja` P95 (ms) | `deja` Peak (MiB) |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `claude` | 256.1 MiB (118 sess) | `S0_cold_build` | 136991.89 | 136991.89 | 23.73 | 19627.26 | 19627.26 | 1015.56 |
| `claude` | 256.1 MiB (118 sess) | `S1_search` (IPC) | 65.95 | 71.76 | 15.89 | 38.10 | 42.61 | 23.27 |
| `claude` | 256.1 MiB (118 sess) | `S2_hook_cold` | 11.81 | 12.70 | 2.95 | 912.00 | 942.17 | 1030.61 |
| `claude` | 256.1 MiB (118 sess) | `S2_hook_warm` (IPC) | 10.90 | 11.67 | 15.86 | 460.57 | 467.14 | 151.30 |
| `claude` | 256.1 MiB (118 sess) | `S4_incremental` | 13117.01 | 13311.70 | 23.83 | 24591.71 | 24710.63 | 1795.13 |
| `cursor` | 128.1 MiB (124 sess) | `S0_cold_build` | 75063.09 | 75063.09 | 54.44 | 6035.60 | 6035.60 | 306.53 |
| `cursor` | 128.1 MiB (124 sess) | `S1_search` (IPC) | 87.17 | 97.58 | 12.99 | 143.18 | 147.34 | 29.56 |
| `cursor` | 128.1 MiB (124 sess) | `S2_hook_cold` | 12.85 | 13.39 | 3.23 | 88.46 | 91.50 | 60.58 |
| `cursor` | 128.1 MiB (124 sess) | `S2_hook_warm` (IPC) | 11.69 | 12.82 | 12.94 | 72.08 | 74.28 | 38.89 |
| `cursor` | 128.1 MiB (124 sess) | `S4_incremental` | 84869.87 | 85772.17 | 57.00 | 4415.23 | 4616.86 | 508.19 |
| `opencode` | 64.0 MiB (266 sess) | `S0_cold_build` | 50387.51 | 50387.51 | 31.11 | 7154.82 | 7154.82 | 285.53 |
| `opencode` | 64.0 MiB (266 sess) | `S1_search` (IPC) | 54.91 | 67.20 | 12.97 | 105.37 | 108.56 | 30.81 |
| `opencode` | 64.0 MiB (266 sess) | `S2_hook_cold` | 13.52 | 14.88 | 3.17 | 230.04 | 263.38 | 103.89 |
| `opencode` | 64.0 MiB (266 sess) | `S2_hook_warm` (IPC) | 11.58 | 13.19 | 12.95 | 60.17 | 64.46 | 20.42 |
| `opencode` | 64.0 MiB (266 sess) | `S4_incremental` | 51956.83 | 53108.24 | 31.22 | 12132.89 | 12287.36 | 1044.17 |
