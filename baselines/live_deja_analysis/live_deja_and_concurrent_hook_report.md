# 生产级 GB 内存 `deja v0.25.5` 现场剖析、连续采样与高并发 Hook 压测实证报告

- **归档日期**：`2026-12-17`（本地取证窗口 `21:16` / `22:04–22:07 +08:00`；压测结束 `22:18 +08:00`）
- **运行平台**：`Apple M1 Pro (32 GiB RAM, 8 GiB Swap) / macOS 27.2.1 (Darwin arm64)`
- **对照基线**：`déjà vu v0.25.5`（`d3d33af`, `go1.26.11`, `CGO_ENABLED=0`） vs `rsvu`（`HEAD 3addb4e`, `--release --locked`）
- **关联数据与可复现脚本**：
  - 180 秒连续采样脚本与原始汇总：[sample_live_deja.py](../../scripts/bench/sample_live_deja.py) / [live_deja_timeline_summary.json](live_deja_timeline_summary.json)
  - 4 路 / 8 路并发 `PreToolUse` / `hook-tool` 压测脚本与汇总：[run_concurrent_hook_bench.py](../../scripts/bench/run_concurrent_hook_bench.py) / [rsvu_concurrent_hook_summary.json](rsvu_concurrent_hook_summary.json)

---

## 执行摘要（Executive Summary）

1. **真实生产 `deja v0.25.5` 进程群瞬时飙升至 ~9.6 GB**：在 `21:16 +08:00` 现场采样中，单个长期活跃的 `deja mcp`（`1,888 MB`，峰值 `2,676 MB`）派生的 `deja index`（`2,189–2,358 MB`）与宿主 `grok-agents` 同秒拉起的 **4 路并发 `deja hook-tool`**（合计 **`5,509 MB`**，单进程 `1,299–1,447 MB`）叠加，将本机 Swap 顶至 `7,263.94 / 8,192.00 MiB`。
2. **180 秒连续采样捕获单次 `hook-prompt` 1.53 GiB 尖峰**：在静默期后半程（`t = 167.501 s`），单次 `deja hook-prompt` 瞬时占用 **`1,570.39 MiB`**，将 `deja` 总足迹从基线 `182.14 MiB`（4 个低负载 `mcp` 进程）直接拉高至 **`1,752.54 MiB`**；同时 `~/.cache/deja` 磁盘膨胀至 **`4,055.60 MiB`（~3.96 GiB）**，其中仅无淘汰机制的 `.hookcache-*`（750 个文件）就占 `1,308.20 MiB`。
3. **同口径 4 路 / 8 路并发 `PreToolUse` 压测复现 8.60 GiB 风暴与 `rsvu` 262× 内存降幅**：在 `256.02 MiB` 统计校准 Claude Code 语料（`experience.gob = 162.52 MiB`）上，`N=20` 波实测显示：
   - **4 路冷缓存并发 (`W1`)**：`rsvu` 波次 P50/P95 **`14.67 / 25.11 ms`**、合并峰值 **`13.38 MiB`**；`deja` **`893.88 / 1,556.81 ms`**、峰值 **`3,611.44 MiB`**（内存低 **270×**、P50 快 **60.9×**）。
   - **8 路写入并发 (`W6_8way_under_write`)**：`deja` 在并发 `deja index` + 8× `hook-tool` 下峰值冲至 **`8,805.65 MiB`（8.60 GiB）**、波次 P95 **`8,502.25 ms`**；`rsvu`（含后台增量写入者 + 共享 Daemon + 8 路 Hook）合计峰值仅 **`33.55 MiB`**（**262× 更低**），8 个 Hook 并发工作进程全部 **`0` 降级 (`degraded=0`)**、单路 P50/P95 **`17.94 / 25.52 ms`**。
   - **唯一边界观测**：`W3_8way_cold`（紧接 `deja` 7.57 GiB 内存尖峰之后运行的 8 路并发）出现 `1 / 160`（`0.625%`）`ipc_timeout` 快速降级（`worker_wall_ms_max = 759.68 ms`，P95 仍为 `85.69 ms`），`rsvu` 按 `DEFAULT_HOOK_TIMEOUT_MS = 150 ms` 安全返回空上下文（`rc = 0`）。

---

## 第一部分：真实生产 GB 级现场剖析与四条根因链

### 1.1 `2026-12-17 21:16 +08:00` 并发内存风暴快照

> **采集方式**：只读运行 `footprint` / `vmmap` / `sample` / `ps` / `top` / `sysctl` / `go tool nm`，未读取任何会话正文、未向生产进程发送信号或写入生产目录。

| PID | 子命令 | 宿主 / 父进程 | 存活时长 | 当前 `phys_footprint` | 生命周期峰值 | `Untagged` (Go 堆) | 现场状态说明 |
| ---: | --- | --- | ---: | ---: | ---: | ---: | --- |
| `29884` | `deja mcp` | `grok-agents` | `11:52:18` | **1,888 MB** | **2,676 MB** | `1,881 MB` (99.6%) | 空闲睡眠（20 线程全阻塞等待，堆内存不回落） |
| `77935` | `deja index` | `29884` (`deja mcp`) | `00:10` | **2,358 MB** | **2,358 MB** | — | 运行中（150.3% CPU） |
| `80425` | `deja index` | `29884` (`deja mcp`) | `00:11` | **2,189 MB** | **2,189 MB** | `2,183 MB` (99.7%) | 约 40s 后再次派生的后台全量重索引 |
| `81177` | `deja hook-tool` | `grok-agents` (`deja-hook`) | `00:02` | **1,447 MB** | **1,447 MB** | `1,442 MB` (99.7%) | 4 路并发之一（56.8% CPU） |
| `81199` | `deja hook-tool` | `grok-agents` (`deja-hook`) | `00:02` | **1,382 MB** | **1,382 MB** | `1,378 MB` (99.7%) | 4 路并发之一（43.9% CPU） |
| `81216` | `deja hook-tool` | `grok-agents` (`deja-hook`) | `00:02` | **1,381 MB** | **1,381 MB** | `1,376 MB` (99.6%) | 4 路并发之一（48.0% CPU） |
| `81194` | `deja hook-tool` | `grok-agents` (`deja-hook`) | `00:02` | **1,299 MB** | **1,299 MB** | `1,295 MB` (99.7%) | 4 路并发之一（51.5% CPU） |
| `75730` | `deja` (`hook-refresh`) | `launchd` (`1`) | 短时 | **619 MB** | — | — | 后台异步刷新进程 |
| `31229` / `86149` / `71618` | `deja mcp` | 其他宿主 / IDE | 17–37 min | **65 / 48 / 19 MB** | 99 / 83 / 48 MB | 60 / 44 / 14 MB | 未触发全量经验解码的低负载对照实例 |

- **系统 Swap 侧证**：取证瞬间 `vm.swapusage: total = 8,192.00 MiB, used = 7,263.94 MiB, free = 928.06 MiB`，内存压缩器占用 `692,629` 页（约 `10.6 GiB`）。
- **`PID 29884` `vmmap` 堆解剖**：
  - `MALLOC ZONE` 仅 `1.8 MB`，`99.6%`（`1,881 MB`）位于 Go arm64 运行时申请的 `Untagged` 匿名映射（`0xa5b...` 区间，虚拟内存 `4.0 GB`，`496` 个区段）。
  - 前 14 个大区段（含 8 个整 `128 MB` 区段 + `100 / 88 / 72 / 72 / 64 / 56 MB`）合计 `1,476 MB`；其中 `1,690.7 MB` 已被 macOS 压缩/换出、仅 `190.0 MB` 保持脏页常驻。
  - `sample 29884 1` 显示全部 20 个线程处于 `__psynch_cvwait` / `read` / `kevent` 静默状态，但进程内缓存与 Go Arena 长期保持高水位。

### 1.2 `~/.cache/deja` 磁盘结构与无界膨胀审计（总计 `4,055.60 MiB`）

依据 [live_deja_timeline_summary.json](live_deja_timeline_summary.json) 中只读元数据统计（零正文、零路径、零哈希）：

| 类别 | 磁盘占用 (`MiB`) | 条目 / 文件数 | 关键构成与问题 |
| --- | ---: | ---: | --- |
| `index-v114.db/` | `1,378.10` | `896` 文件 | `records.bin` `629.25 MiB`、`buckets/` `369.40 MiB` (879 文件)、**`experience.gob` `327.07 MiB`**、`receipts.bin` `27.09 MiB`、`commands-state.bin` `9.35 MiB`、`sessions.bin` `6.13 MiB`、`manifest.gob` `3.67 MiB` |
| `.hookcache-*` | **`1,308.20`** | **`750` 文件** | 单文件直方图：`<10 KiB` 233 个 (`0.72 MiB`)、`10–100 KiB` 121 个 (`1.73 MiB`)、`100 KiB–1 MiB` 27 个 (`9.57 MiB`)、**`1–10 MiB` 367 个 (`1,272.31 MiB`)**、**`≥10 MiB` 2 个 (`23.87 MiB`)**；单文件最大 **`13.39 MiB`**；残留 `.refreshing` 标记 `49` 个 |
| `index.db/`（旧版残留） | `1,240.45` | `308` 文件 | 升级至 `v114` 后旧版索引库完整遗留在磁盘 |
| `.symmap-*` | `111.04` | `241` 文件 | 按哈希累积的符号映射副本 |
| `.repotree-*` | `15.65` | `152` 文件 | 按哈希累积的仓库目录树副本 |
| 其他状态/日志 (`usage.jsonl` 等) | `2.17` | `27` 文件 | `usage.jsonl` 共 `4,910` 条事件：高频入口前五为 `tool` (`1,845`, `37.6%`)、`hook` (`1,359`)、`recall` (`584`)、`dejavu` (`418`)、`blame` (`197`) |

### 1.3 四条根因链（对应二进制符号追踪）

1. **单体 `experience.gob` 整库反序列化 ~4× 堆放大**：`readExperienceSidecarState` / `loadOrUpdateExperienceCacheMode` 每次冷缓存加载需将 `327.07 MiB` `encoding/gob` 整库解码为 Go 对象图与 map，实测单进程瞬时膨胀至 `1.30–1.57 GB`；`deja index` 叠加解析、合并与重写编码后峰值达 `2.19–2.68 GB`。
2. **无共享守护进程 + 跨项目缓存失效引发多路 `hook-tool` 惊群**：`deja mcp` 派生的 `deja index` 会推进 `ExperienceHookStamp` 使 `.hookcache-exp-*` 失效；同时宿主（如 `grok-agents`）在 `~/.grok/hooks/deja.json` 中对 `Bash|Read|Edit|Write|MultiEdit|NotebookEdit|Task|Agent|ExitPlanMode` 挂载 `PreToolUse -> deja-hook hook-tool`，并发工具调用时 4 个短命子进程在同一秒各自全量解码 `327 MiB` `experience.gob`，2 秒内叠加 `5.51 GB`。
3. **长驻 `deja mcp` 进程内状态滞留**：活跃实例在通过 `storeExperienceMemo` / `indexSnapshot` 缓存全量对象后，即使回归空闲也维持 `1.89 GB` 足迹不向 OS 归还。
4. **外置缓存目录无 GC**：跨会话、跨项目的 `.hookcache-exp-*`、`symmap-*`、`repotree-*` 及旧版 `index.db` 从不回收，持续占用 `~2.68 GiB` 额外空间。

---

## 第二部分：180 秒连续只读采样时间线

使用 [sample_live_deja.py](../../scripts/bench/sample_live_deja.py)（`--duration-secs 180 --interval-secs 0.5`，调用内核 `proc_pid_rusage(RUSAGE_INFO_V4)`）在 `2026-12-17T14:04:25Z – 14:07:25Z`（`22:04–22:07 +08:00`）连续采集 **360 个时间点**（实际耗时 `180.005 s`）：

- **进程与衍生频率**：窗口内共观测到 `5` 个独立 `deja` PID（4 个稳态 `mcp` + 1 个新派生 `hook-prompt`，衍生速率 `0.33 次/分钟`；该静默窗口未发生并发 `hook-tool` 批调用或 `deja index` 爆发，因而 `21:16` 的 ~9.6 GB 现场与本段 `180s` 连续样本分别反映“高并发活跃峰值”与“低负载偶发尖峰”两种真实工况）。
- **聚合足迹分布**：并发活跃 PID 数 P50 = `4`、Max = `5`；总 `phys_footprint` P50 = **`182.14 MiB`**、P95 = **`182.52 MiB`**、Max = **`1,752.54 MiB`**。
- **窗口内唯一瞬时尖峰（`t = 167.501 s`）**：`PID 83967`（`deja hook-prompt`）在 0.5s 采样间隙内出现 1 个样本，单进程 `phys_footprint` 与 `lifetime_peak` 直接冲至 **`1,570.39 MiB`**，将全机 `deja` 瞬时内存推升至 **`1,752.54 MiB`**（4 个 `mcp` 合计 `182.14 MiB` + `hook-prompt` `1,570.39 MiB`）。
- **稳态 `deja mcp` 对照**：4 个长驻 `mcp` 实例（分别隶属 `grok-agents`、`copilot-runtime` 及 `sh` 包装）在 360 次采样中 `max_phys_mib` 分别为 `64.92 / 50.55 / 48.42 / 18.63 MiB`（历史 `lifetime_peak` `48.17–117.06 MiB`），CPU 增量 `9.84–19.46 ms`。
- **系统内存轨迹**：窗口起止 `vm.swapusage` 为 `7,023.94 -> 7,007.94 MiB`（空闲内存百分比 `61% -> 62%`，压缩器页数 `526,256 -> 491,596`）。

---

## 第三部分：可复现 4 路 / 8 路并发 `PreToolUse` / `hook-tool` 压力测试（`rsvu` vs `deja v0.25.5`）

### 3.1 测试设计与同口径说明

- **一键复现命令**：
  ```bash
  python3 scripts/bench/run_concurrent_hook_bench.py --corpus-mib 256 --waves 20 \
    --out-json baselines/live_deja_analysis/rsvu_concurrent_hook_summary.json
  ```
- **隔离语料与构建产物**：在 `/tmp` 下以 `seed=20261217` 确定性生成 **`256.02 MiB`** Claude Code 语料（`120` 会话、`32` git 仓库、`43,262` 条消息、`11,323` 次动作、`49` 条决策）：
  - `rsvu`（`ingest-claude-dir` 单次目录入库）：耗时 `143.57 s`，建库峰值 **`25.67 MiB`**，SQLite WAL 库大小 `409.31 MiB`。
  - `deja v0.25.5`（`index --rebuild`）：耗时 `29.58 s`，建库峰值 **`1,144.99 MiB`**，索引总大小 `330.93 MiB`，其中 **`experience.gob = 162.52 MiB`**。
- **有效载荷预检（关键验证）**：初期以只读 `rg` 作为 `Bash` 载荷时，`deja hook-tool` 会跳过 `experience.gob` 解码（仅 `16.77 MiB`）；改为交替注入 **`Edit`（含真实 `file_path`）与测试类 `Bash`（`cargo test && pytest`）** 后，`deja hook-tool` 冷启动触发完整经验解码（单进程 **`904.44 MiB` / `826.60 ms`**），`rsvu hook-claude --event PreToolUse` 单进程 **`1.922 MiB` / `9.772 ms`**（`degraded_reason = null`）。
- **同口径统计**：每场景严格 **`N = 20` 波**（另有 1 波预热），采用线程栅栏（`threading.Barrier`）同时拉起 `K` 个并发子进程，并由 `proc_pid_rusage(RUSAGE_INFO_V4)` 精确统计：
  - `rsvu_ipc`：`K` 个并发 `rsvu hook-claude --runtime-dir <rt> --event PreToolUse` 进程峰值之和 + **共享 `rsvu daemon` 峰值（`5.61 MiB`）** +（在 `W5`/`W6` 下）后台 `rsvu ingest-claude` 写入者峰值；CPU 与逻辑写盘同步累加 Daemon 与后台写入者增量。
  - `deja_v0255`：`K` 个并发 `deja hook-tool` 进程峰值之和 +（在 `W5`/`W6` 下）并发 `deja index --quiet` 写入者峰值。

### 3.2 六场景同口径实测矩阵（`N = 20` 波）

| 场景 | `rsvu` 波次耗时 P50 / P95 (`ms`) | `rsvu` 单路 Hook P50 / P95 (`ms`) | `rsvu` 同口径峰值 (`MiB`) | `rsvu` 逻辑写盘 P50 | `rsvu` 审计 (`degraded` / `reloads` / `scanned`) | `deja` 波次耗时 P50 / P95 (`ms`) | `deja` 单路 P50 / P95 (`ms`) | `deja` 合并峰值 (`MiB`) | `deja` 逻辑写盘 P50 | 并发峰值内存降幅 |
| --- | ---: | ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| `W1_4way_cold`（4 路跨仓更新/冷缓存） | **14.67 / 25.11** | **12.05 / 19.98** | **13.38**（Daemon 5.61） | 68.0 KiB | `0` / `6` / `36` | 893.88 / 1,556.81 | 827.38 / 1,545.86 | **3,611.44** | 48.15 MiB | **270.0×** |
| `W2_4way_warm`（4 路热缓存） | **14.92 / 33.89** | **11.11 / 17.66** | **13.38**（Daemon 5.61） | 68.0 KiB | `0` / `0` / `0` | 300.93 / 403.99 | 284.77 / 388.52 | **285.22** | 270.0 KiB | **21.3×** |
| `W3_8way_cold`（8 路跨仓更新/冷缓存） | **44.30 / 125.47** | **24.85 / 85.69** | **21.13**（Daemon 5.61） | 138.0 KiB | **`1` (`ipc_timeout`)** / `6` / `36` | 1,878.08 / 5,399.35 | 1,651.26 / 4,764.89 | **7,571.26** | 96.71 MiB | **358.3×** |
| `W4_8way_warm`（8 路热缓存） | **40.55 / 117.70** | **25.02 / 54.41** | **21.11**（Daemon 5.61） | 138.0 KiB | `0` / `0` / `0` | 561.11 / 759.52 | 416.96 / 677.74 | **1,669.97** | 574.0 KiB | **79.1×** |
| `W5_4way_under_write`（4 路并发 + 在线增量写） | **120.71 / 167.76** | **13.56 / 21.38** | **25.94**（含 Writer 12.56） | 355.7 KiB | `0` / `80` / `480` | 3,281.47 / 8,605.71 | 882.36 / 1,638.61 | **5,524.76**（含 Index 1,362.7） | 240.19 MiB | **213.0×** |
| `W6_8way_under_write`（8 路并发 + 在线增量写） | **125.20 / 165.13** | **17.94 / 25.52** | **33.55**（含 Writer 12.55） | 435.8 KiB | `0` / `160` / `960` | 3,792.99 / 8,502.25 | 1,345.89 / 2,448.26 | **8,805.65**（含 Index 1,365.3） | 269.00 MiB | **262.5×** |

> 补充观测：
> - **冷 Daemon 首波突发（独立重启 Daemon 后首波并发）**：4 路冷启动突发合计 **`13.10 MiB` / `28.42 ms`**（`reloads=4, degraded=0`）；8 路冷启动突发合计 **`21.13 MiB` / `106.41 ms`**（`reloads=8, degraded=0`）。
> - **`W5`/`W6` 延迟构成**：`rsvu` 的 `wave_wall_ms`（`120.7 / 125.2 ms`）主要由并发运行的后台 `rsvu ingest-claude` 写入进程耗时决定，8 个前端 Hook 并发读取全部在 **`13.56–25.52 ms`（P50/P95）** 内完成且 **`0` 次超时或 `SQLITE_BUSY`**。
> - **`W3_8way_cold` 单例降级剖析**：160 次 8 路冷并发中出现 1 次 `ipc_timeout`（`worker_wall_ms_max = 759.68 ms`），`rsvu` 按 `150 ms` fail-open 上限安全退出（`rc=0`，返回 `{}`），未阻塞宿主工具流；而 `W4_8way_warm` 与 `W6_8way_under_write` 均保持 `0` 降级。

---

## 第四部分：切换就绪状态评估与安全回退清单

### 4.1 `rsvu doctor` 只读核验摘要

- **宿主历史源自动发现**：本机共发现 `5` 处历史源（`codex=1`, `claude=1`, `cursor_db=1`, `cursor_dirs=1`, `opencode_db=1`）。
- **物理隔离与 SQLite 内存硬上限**：`isolated=true, conflicts=0`，`fts5=true, mem_mgmt=true, hard_heap_limit64=33554432 B (32 MiB)`。
- **四端内置客户端状态**：`codex`、`cursor`、`claude-code`、`opencode` 当前均为 **`legacy_only`**，支持直接通过 `rsvu setup` 或 `rsvu cutover backup -> apply -> check-single-hook` 原子切换，以及 `rsvu setup --rollback` / `rsvu cutover rollback` 校验 SHA-256 一键回退。

### 4.2 针对 `grok-agents`（9.6 GB 现场主因宿主）的适配缺口与手动迁移路径

只读核对 `ClientKind` 与本机 `$HOME/.grok` 配置确认：
- **自动化缺口**：`rsvu cutover` / `rsvu setup` 当前内置支持 `codex | cursor | claude-code | opencode` 四个目标，**尚未将 `grok-agents` 纳入自动化切换列表**。
- **`grok-agents` 现网集成点（已只读确认，未做修改）**：
  1. `$HOME/.grok/config.toml`（`[mcp_servers.deja]`）与 `$HOME/.grok/user-settings.json`（`mcp.servers`）：均以 stdio 启动 `deja mcp`；切换时可替换为 `rsvu mcp-stdio --host grok --runtime-dir "$HOME/Library/Caches/rsvu/run" --spawn-db "$HOME/Library/Application Support/rsvu/rsvu.db" --require-migrated-policy --auto-discover-sources --session-auto --cwd-from-host-process`。
  2. `$HOME/.grok/hooks/deja.json`：`PreToolUse`（匹配 `Bash|Read|Edit|Write|MultiEdit|NotebookEdit|Task|Agent|ExitPlanMode`）调用 `deja-hook hook-tool`、`UserPromptSubmit` 调用 `deja-hook hook-prompt`；由于两者采用 Claude 兼容的 `hookSpecificOutput` JSON 协议，切换前应先备份 `$HOME/.grok` 原文件，并将 `PreToolUse` / `UserPromptSubmit` 分别指向 `rsvu hook-claude --runtime-dir ... --event PreToolUse` 与 `rsvu hook-claude --runtime-dir ... --event UserPromptSubmit`（待补充专属 `grok` 会话源/状态映射或通过 `rsvu cutover` 原生支持后即可一键纳管）。

> **后续跟进（`DRS-225` / PR #33, `de6b087`）**：在 `3addb4e` 观测基线之后，`DRS-225` 已补齐 `--client grok`（`grok-build` 别名、`GROK_HOME`）、`rsvu hook-grok` 自动化切换与 `rsvu` / `setup` / `doctor` / `cutover` 的零副作用 `--help` / `-h` 拦截。

### 4.3 生产只读合规与环境清理说明

1. **旧版数据与生产配置零变更**：`$HOME/.cache/deja`（及 `$HOME/.config/deja`、`$HOME/.local/share/deja`、`$HOME/.grok`）在整个调查与压测过程中完全只读，未做任何写入、删除或进程干预。
2. **排查过程中的一次误触切换与即时 SHA-256 完整回退**：在排查 `rsvu setup` 参数时曾误将 `rsvu setup --help` 作为帮助命令执行（该子命令未实现 `--help` 拦截），导致四端内置客户端被短暂切换并创建 `$HOME/Library/Application Support/rsvu/rsvu.db`（`718 MiB`）与 `cutover-backups`；发现后已立即执行 `rsvu setup --rollback --json` 完成 **4/4 客户端 `all_sha256_matched: true` 原样回退**，并通过 `drain_and_stop` + `SIGTERM` 停止了自动拉起的 `rsvu daemon`，随后 `rsvu doctor` 再次确认四端均已恢复 `legacy_only`。
3. **进程清理确认**：本次压测脚本全部通过 `try ... finally` 退出临时 Daemon，压测后检查确认 **0 个新增残留 `rsvu daemon` 进程**（此前机器上遗留的早期测试临时目录 `rsvu daemon` 未作干预）。
