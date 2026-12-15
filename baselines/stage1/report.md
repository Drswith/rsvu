# DRS-198 阶段 1 最小闭环差分验收、2x/5x 扩展压测与性能 SLO 报告

- **验收日期**：`2026-12-15T18:38:40Z`
- **总门禁状态**：`all_gates_passed=True`（模型调用次数 = `0`）
- **环境与隔离条件**：`macOS 27.2.1` (`arm64`)，严格隔离临时 `HOME` 与 APFS 工作区
- **只读基准 SHA-256 校验**：`pre=True`, `post=True`, `tree_root_sha256=053431bbe41378f5b8ab1887c614497ebf5c025e3822198137459b7622b850cd`

## 1. 同机同输入交替基准（`--release --locked`，每组 `N = 20` 次 + `warmup_run_0`）

| 场景 | 阶段 1 SLO | rsvu P50 / P95 | rsvu Peak Footprint | rsvu User/Sys CPU | rsvu 磁盘写 / WAL / 块写 P50 | v0.25.5 P50 / P95 | v0.25.5 Peak Footprint | v0.25.5 写/块写 P50 |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `S1_search` | P95 < 80 ms, < 50 MiB | 10.049 / 10.898 ms | 2.625 MiB | 0.0/0.0 ms | 0.0 blk | 20.0 / 20.0 ms | 17.235 MiB | - |
| `S2_hook_cold` | P95 < 150 ms, < 100 MiB | 9.663 / 10.43 ms | 2.297 MiB | 0.0/0.0 ms | 0.0 blk | 60.0 / 60.0 ms | 21.454 MiB | - |
| `S2_hook_warm_cli` | P95 < 30 ms | 9.889 / 10.46 ms | 2.313 MiB | 0.0/0.0 ms | 0.0 blk | 60.0 / 60.0 ms | 21.016 MiB | - |
| `S4_incr_append` | P95 < 50 ms, < 200 MiB | 30.0 / 30.0 ms | 20.375 MiB | 30.0/0.0 ms | Δ60.352 KiB / WAL 712.18 KiB / 0.0 blk | 230.0 / 240.0 ms | 67.813 MiB | Δ0.08 KiB / 0.0 blk |

> 说明：`/usr/bin/time -l` 同步采集物理峰值内存（`peak memory footprint`）与块写操作数（`block output operations`）；`S4_incr_append` 分项披露 DB+WAL+SHM 文件字节增量、WAL 文件大小与内核块写次数（SQLite 复用既有 WAL 预分配帧时文件长度增量可为 `0.0 KiB`，实际页写入由 WAL 占用与 `block output operations` 反映）。

## 2. 2 倍 / 5 倍无关历史扩展对比（`rsvu --release --locked`, `N = 20`）

| 倍率 | `messages` / `sessions` / `sources` | `S1_search` P50 / P95 | `S2_hook_cold` P50 / P95 | `S2_hook_cold` 扫描行数上限 | `S4_incr_append` P50 / P95 | `S4` Peak Footprint |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `1x` | 957 / 10 / 10 | 10.049 / 10.898 ms | 9.663 / 10.43 ms | 18 | 30.0 / 30.0 ms | 20.375 MiB |
| `2x` | 3437 / 13 / 13 | 9.377 / 10.447 ms | 8.657 / 9.498 ms | 18 | 30.0 / 30.0 ms | 20.344 MiB |
| `5x` | 13001 / 25 / 25 | 10.674 / 11.257 ms | 9.917 / 11.14 ms | 18 | 30.0 / 30.0 ms | 20.422 MiB |

## 3. 召回质量、已知误判、隐私遗忘与负样本误注入（Release CLI 端到端实测）

- **正样本 Hit@5（显式确认决策）**：`39/39` = **100.0%**（全集 43 条命中 `43/43`，`symlink_alias` 动态实测 = `1`，禁用概念泄漏 = `0`，不可追溯证据 = `0`）
- **隐私脱敏与遗忘（Release CLI + DB）**：`12/12` 通过（`PRIV-007` 在克隆临时库通过 `rsvu forget-session` 实测清理，`failures=[]`）
- **旧版已知误判消除（Release CLI + DB）**：`13/13` 通过（`failures=[]`）
- **非空库负样本误注入（`N = 110`）**：Stratum A `0/65` (`0.0%`, ≤ 1%)；Stratum B `0/45` (`0.0%`, ≤ 5%)；总集 `0.0%` (≤ 3%)；强指令错误提醒 = `0` (= 0)；退出错误 = `0`；`degraded_reason` 非空 = `0`

## 4. `DRS-193` 阶段 1 验收清单与阶段门禁状态

- [x] 只读基准快照与 SHA-256 校验未篡改（`pre == post`）
- [x] 43/43 正样本 Hit@5 = 100%、全概念与精确证据可追溯、`symlink_alias` 动态覆盖
- [x] 12/12 隐私脱敏、`.private` 排除、遗忘清理与跨 worktree/同名仓隔离通过
- [x] 13/13 旧版误判案例全部在当前 CLI/DB 上消除且无反向提醒
- [x] 110 条非空库负样本严格满足分层误注入阈值且 0 降级静默失败
- [x] 2x/5x 噪声语料以唯一 `SourceId` 单调入库（`+3` / `+12` 源）且 `O(1)` 扫描不变
- [x] 同口径 `--release --locked` 实测延迟与内存峰值全面满足阶段 1 SLO
- **阶段门禁声明**：阶段 1 自动验收证据与报告已生成完毕，**待人工核对准出清单确认后再进入阶段 2**；本次验收未修改任何既有 `deja v0.25.5` `.gob`/索引目录及生产客户端配置。
- **相对 `v0.25.5` 的已知有意行为差异**：修复旧版 13 例误判（含引用/否定/失败重试/疑问句误判、方案恢复后仍残留禁用提示、跨工作树/同名仓库污染与遗忘残留）；检索严格收口至 `(RepoId, WorktreeId)` 且默认只跨工作树共享显式确认决策的摘要。
- **回退验证**：`rsvu` 使用独立 `--db` SQLite 文件，与 `~/.cache/deja-vu` / `DEJA_INDEX_DIR` 完全物理隔离；如需回退继续使用 `deja` 既有配置即可零损恢复。
