# DRS-198 阶段 1 最小闭环差分验收、2x/5x 扩展压测与性能 SLO 报告

- **验收日期**：`2026-12-15T18:06:38Z`
- **环境与隔离条件**：`macOS 27.2.1` (`arm64`)，严格隔离临时 `HOME` 与 APFS 工作区，默认模型调用次数 = `0`
- **只读基准 SHA-256 校验**：`pre=True`, `post=True`, `tree_root_sha256=053431bbe41378f5b8ab1887c614497ebf5c025e3822198137459b7622b850cd`

## 1. 同机同输入交替基准（`--release --locked`，每组 `N = 20` 次 + `warmup_run_0`）

| 场景 | 阶段 1 SLO | rsvu P50 / P95 | rsvu Peak Footprint | rsvu User/Sys CPU | rsvu 磁盘写 P50 | v0.25.5 P50 / P95 | v0.25.5 Peak Footprint | v0.25.5 写 P50 |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `S1_search` | P95 < 80 ms, < 50 MiB | 7.963 / 9.253 ms | 2.532 MiB | 0.0/0.0 ms | - | 20.0 / 20.0 ms | 17.563 MiB | - |
| `S2_hook_cold` | P95 < 150 ms, < 100 MiB | 8.002 / 8.675 ms | 2.172 MiB | 0.0/0.0 ms | - | 50.0 / 60.0 ms | 21.782 MiB | - |
| `S2_hook_warm_cli` | P95 < 30 ms | 7.621 / 8.614 ms | 2.157 MiB | 0.0/0.0 ms | - | 50.0 / 60.0 ms | 21.501 MiB | - |
| `S4_incr_append` | P95 < 50 ms, < 200 MiB | 30.0 / 30.0 ms | 20.594 MiB | 20.0/0.0 ms | 0.0 KiB | 230.0 / 240.0 ms | 64.282 MiB | 0.08 KiB |

> 注：阶段 1 为单短进程 CLI 路径，每次 `rsvu` 子进程冷/热执行均包含完整进程启动与只读 SQLite 初始化；`/usr/bin/time -l` 的 `real` 精度为 10ms，凡低于 5ms 舍入为 `0.00` 的样本以高精度 `time.perf_counter()` 实测墙钟耗时兜底，SQLite WAL 复用已预分配页时物理文件增量可为 `0.0 KiB`；`S2_hook_warm` 内存缓存零扫描不变量由 `ProjectExperienceEngine` 审计测试（`cache_hit=true`, `experience_rows_scanned=0`）同步覆盖。

## 2. 2 倍 / 5 倍无关历史扩展对比（`rsvu --release --locked`, `N = 20`）

| 倍率 | `S1_search` P50 / P95 | `S2_hook_cold` P50 / P95 | `S2_hook_cold` 读取行数上限 | `S4_incr_append` P50 / P95 | `S4` Peak Footprint |
| --- | ---: | ---: | ---: | ---: | ---: |
| `1x` | 7.963 / 9.253 ms | 8.002 / 8.675 ms | 18 | 30.0 / 30.0 ms | 20.594 MiB |
| `2x` | 7.884 / 8.49 ms | 6.874 / 8.29 ms | 18 | 30.0 / 30.0 ms | 7.61 MiB |
| `5x` | 8.065 / 8.573 ms | 7.449 / 8.374 ms | 18 | 30.0 / 30.0 ms | 5.313 MiB |

## 3. 召回质量、已知误判、隐私遗忘与负样本误注入（Release CLI 端到端实测）

- **正样本 Hit@5（显式确认决策）**：`39/39` = **100.0%**（全集 43 条命中 `43/43`，不可追溯证据数 = `0`）
- **旧版已知误判与典型输入**：`frozen_v1_misjudgments`（13/13）与 `canonical_cases_and_audit` 全部通过（0 反向提醒）
- **隐私脱敏与遗忘（12 条）**：`stage1_acceptance_oracle` 覆盖 12/12 全通过（金丝雀零落盘、`.private` 排除、`sess-nongit-001` 遗忘清理、同仓 worktree 局部隔离、同名独立仓库零泄漏）
- **非空库负样本误注入（`N = 110`）**：Stratum A `0/65` (`0.0%`, 门禁 ≤ 1%)；Stratum B `0/45` (`0.0%`, 门禁 ≤ 5%)；总集 `0.0%` (门禁 ≤ 3%)；强指令错误提醒 = `0` (门禁 = 0)；超时/错误 = `0`

## 4. `DRS-193` 阶段 1 原型验收清单与差异说明

- [x] 冻结 A/B 项目修改 A 时 B 的 `cache_reloads_by_project[B] == 0`、`experience_rows_scanned[B] == 0`（`stage1_scaling_and_crash` 验证）
- [x] 2x / 5x 无关历史扩充下，SQLite `FullscanStep == 0`、`VmStep` 保持 $O(1)$（`round1_regressions` & `stage1_scaling_and_crash` 验证）
- [x] 中断恢复、半行截断续读、`SQLITE_NOMEM` 缩批重试与重复导入完全幂等（`stage1_scaling_and_crash` & `rsvu self-check --verify-nomem-guard` 验证）
- [x] 同口径实测 `rsvu` 峰值内存与延迟全面满足阶段 1 SLO（模型调用 = 0），准许进入阶段 2（Unix socket 共享守护 + 17 路 `poll(2)` 转发）
- **相对 `v0.25.5` 的已知有意行为差异**：修复旧版 13 例误判（含引用/否定/失败重试误判为禁用、方案恢复后仍残留禁用提示、跨工作树/同名仓库污染与遗忘残留）；检索严格收口至 `(RepoId, WorktreeId)` 且默认只跨工作树共享显式确认决策。
- **回退验证**：`rsvu` 使用独立 `--db` SQLite 文件（默认路径与 `~/.cache/deja-vu` / `DEJA_INDEX_DIR` 完全物理隔离），未修改任何旧版 `.gob`/索引文件与生产客户端配置；如需回退直接继续使用 `deja` 既有配置即可零损恢复。
