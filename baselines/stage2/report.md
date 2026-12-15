# DRS-203 阶段 2 共享服务并发内存、竞态矩阵与全链路验收报告

- **验收时间**：`2026-12-15T20:57:44Z`
- **总门禁状态**：`all_gates_passed=True`
- **运行平台**：`macOS-27.2.1-arm64-arm-64bit-Mach-O` (`arm64`)
- **冻结真值目录 SHA-256 校验**：`unchanged=True` (`053431bbe41378f5b8ab1887c614497ebf5c025e3822198137459b7622b850cd`)

## 1. 17 路并发 MCP（10 Cursor + 6 Codex + 1 Grok）稳态 `physical footprint`（60 秒同步采样）

- **并发冷启动核心实例数**：`1`（唯一单实例，零双核并发）
- **稳态驻留窗口**：`60 s`（12 ticks × 5s，`footprint -j` 同步采样 18 进程）

| 指标 | Stage 2 目标 | rsvu `--release` 实测 | `v0.25.5` S5 同口径基线 |
| --- | ---: | ---: | ---: |
| 核心守护进程 `footprint` (P50 / Max) | - | 5.625 / 5.625 MiB | - |
| 17 路 `mcp-stdio` 单进程 Max / 合计 Max | ≤ 2 MiB/路 | 1.954 MiB (2048432 B) / 32.71 MiB | - |
| **1 核心 + 17 转发合计峰值 `footprint`** | **< 100.0 MiB** | **38.335 MiB** (40197464 B) | **1518.8 MiB** |
| 空闲期 CPU 均值（核心 / 17 转发合计） | 无轮询风暴 | 0.0% / 0.0% | 0.00% |

## 2. 17 路驻留下的共享服务全链路延迟（`--release --locked`, `N = 20`）

| 场景 | Stage 2 SLO | P50 (ms) | P95 (ms) | Max (ms) | 进程峰值内存 (MiB) |
| --- | ---: | ---: | ---: | ---: | ---: |
| `hook-prompt`（热缓存命中） | P95 < 30 ms | 8.212 | 8.951 | 9.117 | 1.969 |
| `hook-prompt`（冷缓存未命中） | P95 < 150 ms | 9.055 | 9.576 | 10.291 | 1.985 |
| `search`（IPC 搜索） | P95 < 80 ms | 8.991 | 9.591 | 9.731 | 2.047 |

## 3. 跨项目隔离、故障注入矩阵与快速降级验收

- **项目 A 连续写入 vs 项目 B 零重载隔离**：向项目 A 连续推送 `20` 次 `IngestHint`（`online`）并收到 `IngestAck` 后，项目 B 执行 `20` 次热查询全部命中缓存（`cache_hits=20/20`），`cache_reloads_by_project` 非零次数 = `0`，`experience_rows_scanned` 非零次数 = `0`。
- **无守护进程快速降级**：`empty_stdout=True`，`degraded_reason=daemon_unavailable`，wall 耗时 = `6.652 ms`（进程内 `192 us`），退出码 = `0`。
- **协议竞态、取消与滚动升级矩阵（`cargo test --workspace --release --locked` 全通过）**：
  - 17 路并发冷启动单守护进程与滚动升级后 17/17 透明重连（`e2e_17way_concurrent_cold_start_and_rolling_upgrade_transparent_recovery`）
  - 响应写回瞬间断线竞态精确单次投递零重复（`e2e_response_writeback_disconnect_race_exact_once_no_dup`）
  - 核心 `SIGKILL` 崩溃按需透明重连且不重放旧在途请求（`e2e_daemon_sigkill_crash_transparent_reconnect_without_replaying_inflight`）
  - 长请求中途 `notifications/cancelled` 中断 SQLite 读槽位、双向同 ID 交错零串扰、协议断代干净退出、流式与滑窗 `proptest` 属性测试全通过。

## 4. 阶段 2 准出清单与门禁核对

- [x] `minimum_sample_counts_met` = `True`
- [x] `single_daemon_under_17way` = `True`
- [x] `forwarder_single_footprint_le_2_mib` = `True`
- [x] `combined_footprint_lt_100_mib` = `True`
- [x] `hot_hook_p95_lt_30ms` = `True`
- [x] `cold_hook_p95_lt_150ms` = `True`
- [x] `search_p95_lt_80ms` = `True`
- [x] `project_b_zero_reloads_after_20x_project_a_writes` = `True`
- [x] `failopen_fast_degrade` = `True`
- [x] `release_test_matrix_passed` = `True`
- [x] `frozen_sha_unchanged` = `True`
