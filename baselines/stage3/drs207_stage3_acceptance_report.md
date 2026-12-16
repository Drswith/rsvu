# DRS-207 阶段 3 多宿主真实启动联调与 SQLite 配额校准报告

- **验收时间**：`2026-12-16T09:49:28Z`
- **运行平台**：`macOS-27.2.1-arm64-arm-64bit-Mach-O` (`arm64`)
- **总门禁状态**：`all_gates_passed=True`
- **锁定进入阶段 4 的默认内存档位**：`expanded`（expanded（28 MiB 页缓存 / 44 MiB 硬上限，总占比 63.6%）在四源并发下入库 P95 更低且 17 路联合仅 38.492 MiB (< 100 MiB)）

## 1. 四大目标宿主真实进程隔离启动端到端联调

| 宿主 | 真实 CLI 版本 | 隔离配置与 MCP 实测 | CLI 拉起耗时 | 工具发现 / 隔离 / Hook / Cancel / 零残留 |
| --- | --- | --- | ---: | --- |
| Codex | `codex-cli 0.178.0` | `codex mcp list --json` 识别 enabled | 198.044 ms | tools=4, `rsvu_search`+`read_evidence`, `notifications/cancelled`=OK, `hook-prompt`=OK, exit=0 |
| Cursor (`agent`) | `2026.12.15-99da7c2` | `agent mcp enable/list-tools rsvu` 实测拉起 4 工具 | 5833.171 ms | worktree 隔离=OK, `hook-cursor`=OK, exit=0 |
| Claude Code | `2.1.348 (Claude Code)` | `claude mcp add-json` + `mcp get` = `Connected` | 690.072 ms | repo 隔离=OK, `hook-claude`=OK, exit=0 |
| OpenCode | `opencode v2.5.1` | `opencode mcp add/list --standalone` + `opencode.json` | 870.141 ms | `repo_b` 搜索=OK, `hook-opencode`=OK, exit=0 |

- **退出后残留转发/守护进程检查**：`residual_process_count = 0`（必须为 `0`）。

## 2. 多源并发 SQLite 页缓存与 `sqlite3_hard_heap_limit64` 联动校准

| 档位 | 配置 (`W + R = Cache / Soft / Hard`, 占比) | 并发入库 P50/P95 | 并发 MCP 搜索 P50/P95 | 并发 Hook P50/P95 | `SQLITE_NOMEM` / 锁错 | Daemon / 单转发峰值 / 17路联合 |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| `baseline` | 8W + 2x4R = 16.0 / 22.0 / 32.0 MiB (50.0%) | 14.307 / 22.728 ms | 0.934 / 2.438 ms | 9.493 / 13.256 ms | 0 / 0 | 7.11 / 1.907 / 38.445 MiB |
| `expanded` | 16W + 3x4R = 28.0 / 32.0 / 44.0 MiB (63.6%) | 13.995 / 20.277 ms | 0.663 / 2.027 ms | 7.709 / 10.463 ms | 0 / 0 | 7.266 / 1.907 / 38.492 MiB |

## 3. 等价功能范围交替基准（`N = 20` + warmup）与全部 9 项 SLO 验收

| 场景 | `DRS-193 §6` SLO | `rsvu` P50 / P95 | `rsvu` Peak Footprint | `deja v0.25.5` P50 / P95 | `deja` Peak Footprint |
| --- | --- | ---: | ---: | ---: | ---: |
| `S1_search` | P95 < 80 ms, < 50 MiB | 13.976 / 16.163 ms | 3.235 MiB | 32.781 / 37.868 ms | 17.266 MiB |
| `S2_hook_cold` | P95 < 150 ms, < 100 MiB | 13.061 / 16.915 ms | 2.797 MiB | 60.776 / 67.748 ms | 20.344 MiB |
| `S2_hook_warm` | P95 < 30 ms | 14.089 / 22.144 ms | 1.922 MiB | 66.905 / 75.719 ms | 19.719 MiB |
| `S4_incr_append` | P95 < 50 ms, < 200 MiB | 46.67 / 49.043 ms | 21.141 MiB | 263.151 / 288.3 ms | 75.204 MiB |

- **S5 17 路四宿主异构常驻空闲（60s, `expanded` 档）**：`combined_max = 37.148 MiB` (< 100 MiB)，`forwarder_single_max = 1.86 MiB` (≤ 2 MiB)，`daemon_max = 5.969 MiB`，`idle_cpu_mean = 0.0%`。

## 4. 冻结校验、全量回归与准入检查清单

- **DRS-194 回归**：`test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 4.54s`
- **Stage 3 E2E**：`test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.77s`

- [x] `four_real_hosts_e2e_and_zero_residuals` = `True`
- [x] `nomem_guard_readback_both_profiles` = `True`
- [x] `page_cache_le_70pct_hard_limit` = `True`
- [x] `calibration_selected_profile_zero_errors` = `True`
- [x] `S1_search_p95_lt_80ms` = `True`
- [x] `S1_search_mem_lt_50mib` = `True`
- [x] `S2_hook_cold_p95_lt_150ms` = `True`
- [x] `S2_hook_cold_mem_lt_100mib` = `True`
- [x] `S2_hook_warm_p95_lt_30ms` = `True`
- [x] `S4_incr_append_p95_lt_50ms` = `True`
- [x] `S4_incr_append_mem_lt_200mib` = `True`
- [x] `S5_17way_idle_lt_100mib` = `True`
- [x] `S5_single_forwarder_le_2mib` = `True`
- [x] `drs194_full_regression_passed` = `True`
- [x] `frozen_four_suites_sha_unchanged` = `True`

- **阶段 4 准出说明**：生产 daemon 默认配额锁定为 `expanded`；新旧系统目录完全隔离，回退至 `deja v0.25.5` 只需恢复宿主 MCP/Hook 配置。
