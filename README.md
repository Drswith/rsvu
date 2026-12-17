# rsvu

> **Rust-powered local coding memory for AI agents** — 对标并致敬 [`vshulcz/deja-vu`](https://github.com/vshulcz/deja-vu)（对照基线 `v0.25.5`）的本地编程记忆系统。

`rsvu`（`rs` + `vu`）从本机 Coding Agent 的历史会话中增量提取决策、踩坑与上下文线索，在用户提交提示时自动注入高置信度提醒，并通过 MCP 工具按原始字节偏移追溯证据。全栈采用纯安全 Rust 业务逻辑 + 隔离 SQLite FTS5 WAL 边界，单二进制交付（`6.0 MiB`）、**默认零 LLM 模型推理**、macOS 优先。

---

## 为什么做 `rsvu`？

在多窗口、多客户端并行的 Coding Agent 日常负载下，本地记忆系统主要面临四类瓶颈：

1. **多客户端并发内存膨胀**：传统架构下每个 `stdio` MCP 实例各自加载索引与运行时；在 402 会话（`1,029.91 MiB` `synth_v2` 高保真统计校准）规模下，**16 路并发（4 客户端 × 4 窗口）** 时旧版驻留达 **`341.76 MiB`**（在真实多月历史 `experience.gob` 更大时可进一步膨胀）。`rsvu` 将前端拆分为零 Tokio、基于 `poll(2)` 的超薄 `mcp-stdio` 转发进程（单进程 `<= 1.81 MiB`），全部客户端共享单一 `rsvu daemon`（空闲期 `5.97 MiB`；活跃查询期合并约 `~21.1 MiB`，不随窗口数线性倍增）：
   * **4 路四宿主并发**（Codex / Cursor / Claude Code / OpenCode，冻结基线）：合计 **`12.21 MiB`**（Daemon `5.04 MiB` + 单转发 ≤ `1.82 MiB`）
   * **16 路高并发多窗口**（4 宿主 × 4 窗口，`1,029.91 MiB` 语料）：合计 **`34.87 MiB`**（线性增量仅约 `1.8 MiB / 路`，对比减少 **9.8×**）
2. **内存尖峰受控与长会话断点续读**：`rsvu` 采用流式 `ByteOffset` 断点续读 + **前缀冻结滑窗** + `TopicKey` 跨窗口归并，配合 SQLite `sqlite3_hard_heap_limit64`（32 MiB 硬上限）与折半重试；在 `1,029.91 MiB` 语料全量冷建库（已含 `custom_tool_call*`、`list`/`str_json` 与 64 KiB 截断存储）时峰值内存受控在 **`37.08 MiB`**（对比旧版 `934.08 MiB` 降低 **25.2×**）；向 **`14.01 MiB` 已建库长会话**尾部追加一轮交互仅需 **`74.15 ms` / `11.25 MiB`**（对比旧版全量重解析 `2,320.79 ms` / `146.45 MiB`，**31.3× 更快**）。同时需注意：**单写者冷建库耗时（`189.79 s` vs `27.92 s`）、新增 `19.99 MiB` 超长会话首导耗时（`3,181.63 ms` vs `2,483.34 ms`）与 `S1_search` 低频词 P50（`78.61 ms` vs `41.35 ms`）高于/慢于多核旧版**（详见下文第 2 节与「已知局限」）。
3. **跨项目缓存雪崩**：旧版以全局索引文件修改时间判断缓存失效，其他项目的写入会触发当前项目缓存失效。`rsvu` 将作用域严格收敛到规范化的 `(RepoId, WorktreeId)`，缓存绑定 `(ProjectVersion, RuleVersion)`，无关项目写入 **0 次重载**，2×/5× 无关历史扩充下 Hook 扫描行数恒定为 `18` 行。
4. **误注入与反向提醒**：通过说话人/引用/否定/恢复生命周期识别 + 证据链原文锚点，`rsvu` 消除了 13 类已知旧版误判，在 `110` 例非空库分层负样本上达到 **`0.0%` 误注入率**与 **`100%` 显式决策 Top-5 召回**。

---

## 实测 Benchmark vs `déjà vu v0.25.5`

所有基准均在 **Apple M1 Pro / 32 GiB / macOS 27.2.1 (`arm64`)** 上隔离沙箱实测，`rsvu` 使用 `--release --locked` 构建；**所有基准脚本与语料生成器均完全开源可复现**，数据归档于 [`baselines/`](baselines/) 与 [`scripts/bench/`](scripts/bench/)。

### 1. 公开冻结等价语料 & 质量红线

> **口径**：语料为仓库内置公开冻结集 [`fixtures/frozen/v1`](fixtures/frozen/v1)；4 路并发数据源自 [`drs210_stage4_closure_summary.json`](baselines/stage4/drs210_stage4_closure_summary.json)，冻结等价检索数据源自 [`drs207_stage3_acceptance_summary.json`](baselines/stage3/drs207_stage3_acceptance_summary.json)。与 PR #20 之前的历史快照相比，本次刷新在相同并发机器环境下双方均出现约 5–15% 同向环境波动，全部 15 项 Stage 3 门禁与 5 项 Stage 4 硬红线保持 `100%` 通过。

| 场景 | `rsvu` P50 / P95 | `rsvu` 峰值内存 | `deja v0.25.5` P50 / P95 | `deja` 峰值内存 | 改善幅度 |
| --- | ---: | ---: | ---: | ---: | --- |
| `S1_search` 普通搜索 (`N=20`) | 13.98 / 16.16 ms | 3.24 MiB | 32.78 / 37.87 ms | 17.27 MiB | P50 延迟 2.3×，内存 5.3× |
| `S2_hook_cold` 冷钩子 (`N=20`) | 13.06 / 16.92 ms | 2.80 MiB | 60.78 / 67.75 ms | 20.34 MiB | P50 延迟 4.7×，内存 7.3× |
| `S2_hook_warm` 热钩子 (`N=20`) | 14.09 / 22.14 ms | 1.92 MiB | 66.91 / 75.72 ms | 19.72 MiB | P50 延迟 4.7×，内存 10.3× |
| `S4_incr_append` 增量追加 (`N=20`) | 46.67 / 49.04 ms | 21.14 MiB | 263.15 / 288.30 ms | 75.20 MiB | P50 延迟 5.6×，内存 3.6× |
| **4 路四宿主并发 MCP**（1 核 + 4 转发） | — | **12.21 MiB**（Daemon 5.04 + 单转发 ≤ 1.82） | — | — | 日常 4 端并行 |

* **召回与误注入硬红线**：显式确认决策 Top-5 召回 `39/39`（**`100.0%`**）；总正样本 `43/43`；旧版已知误判消除 `13/13`；`110` 例非空库分层负样本误注入 **`0/110` (`0.0%`)**（`deja v0.25.5` 同集为 `2/110` = `1.82%`）；热查询阶段 DB+WAL 磁盘写入 **`0 B`**。

### 2. 公开可复现 402 会话（`1,029.91 MiB` `synth_v2` 统计校准 Coding Agent 语料）大库对比

> **口径、校准依据与一键复现**：由 [`run_synthetic_scale_bench.py`](scripts/bench/run_synthetic_scale_bench.py) 经 [`synth/`](scripts/bench/synth/) 在 `/tmp` 确定性生成（`402` 份合成 Codex JSONL，总计 `1,029.91 MiB`、已全量解析消息 `43,963` 条（`42.69 msg/MiB`）、工具调用 `29,243` 次（`28.39 action/MiB`）、`224` 条决策，覆盖 `134` 个隔离 git 仓库，`seed=20261216`）。语料结构与分布（`P50=574.4 KiB / P90=3.85 MiB / P95=8.54 MiB`）严格依据脱敏后的只读比例配置 [`calibration_profile.json`](scripts/bench/synth/calibration_profile.json) 与 [`schema_skeleton.json`](scripts/bench/synth/schema_skeleton.json) 生成（零绝对规模数、零真实文本/路径），并通过 `17/20` 项软门禁（`G1=True / G4=True / soft_mean=0.925`）。所有查询词（`S1_search`、`S1_highfreq`、`S2`）均由目标仓语料按确定性文档频率规则自动筛选，零硬编码凑分词。
>
> **同口径测量说明**：下文 8 项查询、钩子与增量更新场景严格每组 **`N=20`** 次独立测量；凡经共享 Daemon 执行的 IPC 场景，**`rsvu` 内存与 CPU 均按 `CLI + 共享 Daemon` 合并计入**（其中共享 Daemon 可同时服务全机多个并发窗口，不按连接数线性倍增）。首次 ~1 GiB 全量冷建库作为初始化观测（`N=1`，可用 `--runs-cold-build K` 重复）单独列出。完整数据见 [`synthetic_realistic_report.md`](baselines/synthetic_scale/synthetic_realistic_report.md) 与 [`synthetic_realistic_summary.json`](baselines/synthetic_scale/synthetic_realistic_summary.json)。
>
> ```bash
> python3 scripts/bench/run_synthetic_scale_bench.py
> ```

#### 初始化成本：首次全量冷建库（`N=1` 观测）

| 场景 | `rsvu` 耗时 | `rsvu` 峰值内存 & 磁盘产物 | `deja v0.25.5` 耗时 | `deja` 峰值内存 & 磁盘产物 | 权衡说明 |
| --- | ---: | ---: | ---: | ---: | --- |
| 首次全量建库 (`402` 会话 / `1,029.91 MiB`, `N=1`) | 189.79 s | **37.08 MiB**（DB `459.82 MiB`，总索引 `38.47 MiB`） | **27.92 s** | 934.08 MiB（索引 `147.81 MiB` / `experience.gob` `13.98 MiB`） | **旧版多核建库快 6.8×**；`rsvu` 单写者峰值低 **25.2×**（含 PR #20 5 索引 `5.31 MiB` / `1.16%`，全量含 `custom_tool_call*` 解析） |

#### 日常工作负载：查询、钩子、增量与 16 路并发（每组 `N=20`，IPC 含共享 Daemon）

| 场景 | `rsvu` P50 / P95 | `rsvu` 同口径峰值内存 | `deja v0.25.5` P50 / P95 | `deja` 峰值内存 | 备注（含优势与劣势场景） |
| --- | ---: | ---: | ---: | ---: | --- |
| `S1_search` 目标仓低频技术词 (`anchor_*`, `N=20`, IPC) | 78.61 / 83.53 ms | **21.13 MiB**（CLI `2.00` + Daemon `19.14`） | **41.35 / 44.50 ms** | 23.69 MiB | **旧版精确检索 P50 快 1.9×**，`rsvu` 内存略低（`21.13` vs `23.69 MiB`） |
| `S1_highfreq` 高频通用词 (`keep`/`report` 等, `N=20`, IPC) | **57.36 / 67.14 ms**（`0` 超时） | **21.14 MiB**（CLI `2.02` + Daemon `19.14`） | 660.79 / 1,337.35 ms | 133.63 MiB | P50 快 **11.5×**、P95 快 **19.9×**、内存低 **6.3×**；极端密度超时风险见 `DRS-219` |
| `S2_hook_cold` 冷钩子 (`N=20`, 独立进程) | **12.46 / 13.42 ms** | **2.86 MiB** | 131.26 / 137.67 ms | 130.49 MiB | P50 快 **10.5×**，内存低 **45.6×**（`items P50=5.0`） |
| `S2_hook_warm` 热钩子 (`N=20`, IPC) | **11.54 / 12.64 ms** | **21.09 MiB**（CLI `1.97` + Daemon `19.14`） | 104.50 / 108.44 ms | 42.05 MiB | P50 快 **9.1×**，合并内存低 **2.0×**（`items P50=5.0`） |
| `S3_cross_project` 跨项目隔离 (`N=20`, IPC) | **12.02 / 13.48 ms**（0 重载） | **21.08 MiB**（CLI `1.99` + Daemon `19.13`） | 133.38 / 138.48 ms | 129.59 MiB | P50 快 **11.1×**，内存低 **6.1×**，无关项目写入 **0 次缓存重载** |
| `S4a_tail_append` `14.01 MiB` 长会话尾部追加 (`N=20`) | **74.15 / 98.99 ms** | **11.25 MiB** | 2,320.79 / 2,371.44 ms | 146.45 MiB | **`rsvu` 31.3× 更快**，内存低 **13.0×**（`ByteOffset` 断点续读） |
| `S4b_new_session` 新增 `0.99 MiB` 会话 (`N=20`) | **149.76 / 157.92 ms** | **12.13 MiB** | 969.16 / 1,094.03 ms | 131.50 MiB | **`rsvu` 快 6.5×**，内存低 **10.8×** |
| `S4c_new_long_session` 新增 `19.99 MiB` 长会话首导 (`N=20`) | 3,181.63 / 3,328.90 ms | **23.25 MiB** | **2,483.34 / 2,536.63 ms** | 157.85 MiB | **旧版快 1.3×**（`rsvu` 单写者需全量脱敏、FTS5 与滑窗建库），`rsvu` 峰值低 **6.8×** |
| **16 路并发 MCP**（4 宿主 × 4 窗口，30s） | —（空闲 CPU `0.0%`） | **34.87 MiB**（Daemon `5.97` + 单转发 ≤ `1.81`） | —（空闲 CPU `0.0%`） | **341.76 MiB**（单路 ≤ `22.66`） | **并发驻留低 9.8×** |

* **PR #20 复合索引写入与空间开销对照**：在 120 会话（`~196.6 MiB` DB）A/B 实测（`N=20`）中，新增的 5 条复合索引使总索引占用由 `3.83 MiB` 增至 `4.54 MiB`（`+0.66 MiB`，占全量 `1,029.91 MiB` `synth_v2` 语料库 `459.82 MiB` DB 的 `5.31 MiB / 1.16%`）；`S4a` P50 耗时从 `127.32 ms` 变为 `125.74 ms`，`S4b` 从 `408.05 ms` 变为 `393.79 ms`（事务内读取加速抵消了索引维护开销）。

### 3. 公开可复现多宿主（Claude Code / Cursor / OpenCode）统计校准对比

> **口径、校准依据与一键复现**：由 [`run_multihost_scale_bench.py`](scripts/bench/run_multihost_scale_bench.py) 经 [`synth_hosts/`](scripts/bench/synth_hosts/) 严格依据三宿主脱敏只读比例配置与去计数骨架（`claude_calibration_profile.json`、`cursor_calibration_profile.json`、`opencode_calibration_profile.json`）在 `/tmp` 生成：Claude Code `256.01 MiB`（`172` 会话 / `32` 仓，`43,528` 消息 / `11,435` 动作，`tool_result` 绑定率 `100%`）、Cursor `128.08 MiB`（`124` Composers / `26` 仓，`240,959` 消息 / `152,141` 动作，`WAL` 模式）、OpenCode `64.00 MiB`（`266` 会话 / `16` 仓，`53,804` 消息 / `32,790` 动作，`WAL` 模式），`seed=20260417`。由 macOS 内核 `proc_pid_rusage(RUSAGE_INFO_V4)` 实测子毫秒 CPU、生命周期高水位物理足迹 `ri_lifetime_max_phys_footprint`（含共享 Daemon 请求期间高水位峰值）、`ri_logical_writes`（规避 SQLite WAL 复用页截断清零假象）与 `ri_diskio_byteswritten`；`S0_cold_build` 独立以 `N=1` 初始化观测报告（不伪造 P50/P95 分位，可用 `--runs-cold-build K` 重复），日常工作负载（`S1`/`S2`/`S4`）严格每组 `N=20`，IPC 严格按 `CLI + 共享 Daemon` 同口径计入，并校验 `cache_reloads_by_project` / `experience_rows_scanned`（`S2_hook_warm` 命中后单次增量严格为 `0 / 0`），完整数据归档于 [`multihost_realistic_report.md`](baselines/multihost_scale/multihost_realistic_report.md) 与 [`multihost_realistic_summary.json`](baselines/multihost_scale/multihost_realistic_summary.json)。
>
> **诚实边界说明 (V1 Scope Boundaries)**：
> * **Claude Code 批导入（`DRS-214`）**：V1 暂未提供目录级 `ingest-claude-dir`，`S0` 冷建库按单文件循环调用 172 次 `rsvu ingest-claude` 实测汇总；`S4_incremental` 为单文件增量，仅调用 1 次。
> * **OpenCode v2 Schema（`DRS-212`）**：`rsvu` V1 `ingest-opencode` 适配 OpenCode v1 表结构（`project`/`session`/`message`/`part`），OpenCode v2（`session_v2`/`session_message`/`session_part`）已在 `DRS-212` 跟踪；本评测从本地实库提取统计分布并在 v1 共享 Schema 上执行双工具同库对比（实测中同步定位并已于 `DRS-224` / PR #25 修复 OpenCode 批入库未带 `session_id` 的 `O(N^2)` 全表扫描缺陷）。
>
> ```bash
> python3 scripts/bench/run_multihost_scale_bench.py
> ```

| 宿主与规模 | 场景 | `rsvu` P50 / P95（`S0` 单次） | `rsvu` 同口径峰值内存 | `deja v0.25.5` P50 / P95（`S0` 单次） | `deja` 峰值内存 | 备注（含优势、劣势、内核逻辑写盘与审计） |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| **Claude Code** (`256.01 MiB` / `172` sess) | `S0_cold_build` (`N=1`) | 137.53 s | **23.80 MiB**（DB `390.23 MiB`） | **20.11 s** | 1,096.31 MiB（索引 `363.42 MiB`） | `rsvu` 峰值低 **46.1×**；172 次 CLI 调用慢于旧版 |
| **Claude Code** (`256.01 MiB`) | `S1_search` (`N=20`, IPC) | 60.59 / **68.15 ms** | **16.33 MiB**（CLI `2.05` + Daemon `14.28`） | **38.37** / 785.38 ms | 96.95 MiB | 旧版 P50 快 `1.6×`；`rsvu` P95 快 **11.5×**、内存低 **5.9×**、`0 B` 写盘 |
| **Claude Code** (`256.01 MiB`) | `S2_hook_cold` (`N=20`) | **10.75 / 12.36 ms** | **3.00 MiB** | 1,728.23 / 1,764.79 ms | 1,028.08 MiB | **`rsvu` P50 快 160.8×，内存低 342.7×**（`items P50=5.0`，审计 `1 / 13`） |
| **Claude Code** (`256.01 MiB`) | `S2_hook_warm` (`N=20`, IPC) | **9.60 / 11.85 ms** | **16.28 MiB** | 1,180.76 / 1,196.23 ms | 155.45 MiB | **`rsvu` P50 快 123.0×，内存低 9.5×**（预热 `1/13`、热命中 `0 / 0`） |
| **Claude Code** (`256.01 MiB`) | `S4_incremental` (`N=20`) | **146.35 / 198.05 ms** | **13.14 MiB** | 8,261.89 / 9,792.17 ms | 1,747.67 MiB | **`rsvu` 快 56.5×，内存低 133.0×**，内核逻辑写盘低 **1,297.3×**（`362.1 KiB` vs `458.76 MiB`） |
| **Cursor** (`128.08 MiB` / `124` sess) | `S0_cold_build` (`N=1`) | 74.66 s | **54.80 MiB**（DB `480.08 MiB`） | **5.89 s** | 322.58 MiB（索引 `59.22 MiB`） | `rsvu` 峰值低 **5.9×**（24.1 万条全量入库） |
| **Cursor** (`128.08 MiB`) | `S1_search` (`N=20`, IPC) | **85.14 / 97.98 ms** | **13.06 MiB** | 141.70 / 146.12 ms | 29.59 MiB | **`rsvu` P50 快 1.7×，内存低 2.3×**（`0 B` 写盘） |
| **Cursor** (`128.08 MiB`) | `S2_hook_cold` (`N=20`) | **11.98 / 12.97 ms** | **3.22 MiB** | 87.61 / 90.19 ms | 60.39 MiB | **`rsvu` P50 快 7.3×，内存低 18.8×**（`items P50=2.0`，审计 `1 / 8`） |
| **Cursor** (`128.08 MiB`) | `S2_hook_warm` (`N=20`, IPC) | **10.04 / 11.65 ms** | **13.00 MiB** | 70.92 / 73.16 ms | 38.61 MiB | **`rsvu` P50 快 7.1×，内存低 3.0×**（预热 `1/8`、热命中 `0 / 0`） |
| **Cursor** (`128.08 MiB`) | `S4_incremental` (`N=20`) | 4,994.67 / 5,079.46 ms | **79.50 MiB** | **1,651.46 / 1,789.94 ms** | 120.23 MiB | `rsvu` 内存低 `1.5×`，全表 KV 对账慢 `3.0×` 且逻辑写盘更高（`199.35` vs `36.12 MiB/次`） |
| **OpenCode** (`64.00 MiB` / `266` sess) | `S0_cold_build` (`N=1`) | 48.92 s | **30.94 MiB**（DB `235.61 MiB`） | **7.91 s** | 285.61 MiB（索引 `85.47 MiB`） | `rsvu` 峰值低 **9.2×**（含 `DRS-224` 索引查表优化） |
| **OpenCode** (`64.00 MiB`) | `S1_search` (`N=20`, IPC) | **53.95 / 63.03 ms** | **13.17 MiB** | 103.44 / 107.75 ms | 30.52 MiB | **`rsvu` P50 快 1.9×，内存低 2.3×**（`0 B` 写盘） |
| **OpenCode** (`64.00 MiB`) | `S2_hook_cold` (`N=20`) | **12.44 / 14.04 ms** | **3.19 MiB** | 229.22 / 259.27 ms | 103.78 MiB | **`rsvu` P50 快 18.4×，内存低 32.6×**（`items P50=5.0`，审计 `1 / 25`） |
| **OpenCode** (`64.00 MiB`) | `S2_hook_warm` (`N=20`, IPC) | **10.10 / 11.32 ms** | **13.16 MiB** | 60.42 / 66.97 ms | 20.59 MiB | **`rsvu` P50 快 6.0×，内存低 1.6×**（预热 `1/25`、热命中 `0 / 0`） |
| **OpenCode** (`64.00 MiB`) | `S4_incremental` (`N=20`) | 6,908.33 / 7,005.91 ms | **29.75 MiB** | **2,868.52 / 3,321.37 ms** | 327.91 MiB | `rsvu` 内存低 **11.0×**，全表 `part` 对账慢 `2.4×` 且逻辑写盘高 `1.9×`（`144.04` vs `75.58 MiB/次`） |

---

## 架构概览

```mermaid
flowchart LR
    C["Codex / Cursor / Claude Code / OpenCode"] -->|"stdio JSON-RPC"| F["rsvu mcp-stdio (零 Tokio / poll(2) / <= 2 MiB)"]
    H["rsvu hook-* / CLI (hook-codex / hook-cursor / hook-claude / hook-opencode)"] -->|"Unix Socket IPC (限时 fail-open)"| D["rsvu daemon (单实例 + 升级排空锁)"]
    F -->|"Unix Socket 帧透传"| D
    FS["macOS FSEvents + 防抖合并"] --> D
    D -->|"单写者串行队列"| DB["SQLite WAL (1 写 + 2 读 + FTS5 + 32 MiB 硬上限)"]
    EXT["外部活跃 WAL (Cursor state.vscdb / OpenCode)"] -.->|"短事务只读分页同步"| D
```

---

## 支持的客户端与能力矩阵

| 客户端 | 历史源适配器 | Hook 入口 | MCP 接入 | 切换管理 (`rsvu cutover`) |
| --- | --- | --- | --- | --- |
| **Codex** | `ingest-codex` / `ingest-codex-dir` (JSONL) | `hook-codex` (`UserPromptSubmit`) | `rsvu mcp-stdio` (`config.toml`) | 支持备份、无损改写、保留第三方配置与 Hook、回退 |
| **Cursor** | `ingest-cursor` (外部活跃 WAL `state.vscdb`) | `hook-cursor` (`beforeSubmitPrompt` 等) | `rsvu mcp-stdio` (`mcp.json`) | 支持备份、单钩互斥、保留第三方配置、回退 |
| **Claude Code** | `ingest-claude` (JSONL) | `hook-claude` (`UserPromptSubmit` / `PreToolUse` / `PostToolUse`) | `rsvu mcp-stdio` (`settings.json`) | 支持备份、单钩互斥、保留第三方配置、回退 |
| **OpenCode** | `ingest-opencode` (SQLite / JSONL) | `hook-opencode` (事件桥接) | `rsvu mcp-stdio` (`opencode.json`) | 支持备份、清理旧 `plugins/deja.js`、回退 |

* **提供的 4 个 MCP 工具**：
  * `rsvu_search`：项目作用域内全文检索历史经验与决策（支持显式 `allow_cross_project` / `target_cwds`）。
  * `rsvu_project_context`：获取排序后的项目有效决策、未锚定冲突与上下文提醒。
  * `rsvu_read_evidence`：按 `(host, source_id, session_id, evidence_offset)` 深读脱敏后的原始对话与 Coding Actions。
  * `rsvu_hook_prompt`：按固定字符预算评估并格式化提示注入内容。

---

## 快速开始（新用户）

### 1. 环境要求、预编译安装与源码编译

* **系统**：macOS（arm64 已全套实测；其他类 Unix 平台可编译但 FSEvents 与 `footprint` 遥测针对 macOS）
* **Rust 工具链**：`1.100.1`（见 [`rust-toolchain.toml`](rust-toolchain.toml)，2024 edition）

```bash
# 方式 A：使用预编译安装脚本（校验 SHA256SUMS 后原子安装到 ~/.local/bin/rsvu 并自检）
./scripts/release/install.sh

# 方式 B：本地构建可验证 GitHub Release 产物与 SHA256SUMS（macOS arm64）
./scripts/release/build_macos_release.sh --out-dir ./dist
# 同时提供 Homebrew Formula 骨架：packaging/homebrew/rsvu.rb

# 方式 C：直接从源码构建安装
cargo build --release --locked
# 产出单二进制：./target/release/rsvu（约 6.0 MiB）
install -m 0755 target/release/rsvu ~/.local/bin/rsvu
```

### 2. 一键体检与零配置初始化（推荐）

```bash
# 运行 6 项全面诊断体检（宿主源、存储隔离、隐私迁移锁、Daemon footprint、四端单钩子、SQLite 堆上限）
rsvu doctor

# 预览或执行全新安装一键初始化（--skip-sync 可跳过首次四宿主同步；--clients 指定端）
rsvu setup --dry-run
rsvu setup
```

<details>
<summary>手动分步初始化参考（可选，适合自定义目录与调优）</summary>

```bash
DB=~/.local/share/rsvu/rsvu.db
RT=~/.local/state/rsvu

# 初始化数据库并运行 C 分配器 SQLITE_NOMEM 回滚自检
rsvu init-db --db "$DB"
rsvu self-check --db "$DB" --verify-nomem-guard

# 如无旧版 deja 规则，可显式迁移空规则集以解锁写入门禁
rsvu migrate-legacy-policy --db "$DB"

# 导入四宿主历史会话（或单独使用 ingest-codex-dir / ingest-claude-dir）
rsvu sync --db "$DB" --require-migrated-policy

# 启动共享守护进程（支持 --auto-discover-sources 四宿主 FSEvents + 外部 WAL 轮询）
rsvu daemon --db "$DB" --runtime-dir "$RT" --require-migrated-policy --auto-discover-sources
```

</details>

### 3. 本地检索、交互浏览与笔记管理

```bash
# Agent Skill 与人类友好检索（--framed 带防注入安全参考帧；--json 输出结构化数据）
rsvu recall "sqlite wal" --framed --limit 8
rsvu recall "cargo test" --all --harness codex --since 30d --framed

# 按字节偏移或轮次浏览脱敏会话原文与 Coding Actions
rsvu show <SESSION_ID> --turn 0 --limit 20 --framed

# 统计索引分布与隐私策略状态（零正文与零凭据输出）
rsvu stats --project

# 写入/列出用户确认的项目或全局备忘（自动脱敏并立即失效缓存）
rsvu note "合并前必须零警告通过 cargo test --workspace --locked" --topic rule:merge-check
rsvu note list

# 底层 JSON 检索与证据坐标追溯
rsvu search --runtime-dir "$RT" --cwd "$(pwd)" --host codex --session dev-1 --query "sqlite wal"
rsvu read-evidence --runtime-dir "$RT" --cwd "$(pwd)" --host codex --session dev-1 \
  --target-host codex --target-source <SOURCE_ID> --target-session <SESSION_ID> --offset <OFFSET>
```

> Agent Skill 从 `deja recall` 切换至 `rsvu recall --framed` 的完整模板与参数映射见 [docs/agent-skill-migration.md](docs/agent-skill-migration.md)。

---

## 从 `déjà vu` 迁移与一键回退

`rsvu` **强制隔离数据目录**，绝不修改、覆盖或反写 `~/.config/deja`、`~/.local/share/deja` 或 `~/.cache/deja*`。

### 一键迁移向导（推荐）

```bash
# 1. 先运行体检与迁移预演（--dry-run 零磁盘写入）
rsvu doctor
rsvu setup --from-deja --dry-run

# 2. 一键完成隔离校验 → 建库 → 迁移隐私策略 → 导入旧版笔记 → 四宿主同步 → 客户端原子切流
rsvu setup --from-deja

# 3. 切流后健康体检（含运行中 Daemon 内存占用核验）
rsvu doctor --require-daemon

# 4. 随时一键逐字节无损回退至 déjà vu（保留原始 SHA-256 校验）
rsvu setup --rollback
```

<details>
<summary>分步底层命令参考（适合单端微调与脚本编排）</summary>

```bash
DB=~/.local/share/rsvu/rsvu.db
RT=~/.local/state/rsvu
BIN="$(command -v rsvu)"

rsvu check-isolation --db "$DB" --runtime-dir "$RT"
rsvu inventory-legacy
rsvu migrate-legacy-policy --db "$DB"
rsvu import-legacy-assets --db "$DB" --legacy-data-dir ~/.local/share/deja --require-migrated-policy
rsvu sync --db "$DB" --require-migrated-policy

rsvu cutover backup --client codex --client-dir ~/.codex --backup-dir "$RT/backups/codex"
rsvu cutover apply  --client codex --client-dir ~/.codex --backup-dir "$RT/backups/codex" \
  --db "$DB" --runtime-dir "$RT" --rsvu-bin "$BIN"
rsvu cutover check-single-hook --client codex --client-dir ~/.codex --expect-mode rsvu

rsvu cutover rollback --client codex --client-dir ~/.codex --backup-dir "$RT/backups/codex"
rsvu cutover check-single-hook --client codex --client-dir ~/.codex --expect-mode legacy
```

</details>

* **孤儿历史只读兜底**：针对原始日志已删除、仅存留在旧版 `sessions.bin` 中的会话，可使用 [`scripts/migration/legacy_readonly_query.sh`](scripts/migration/legacy_readonly_query.sh) 在 APFS CoW 临时沙箱中只读查询旧版 `deja`，零污染风险。

---

## 已知局限与架构权衡

1. **首次全量建库较慢且 SQLite DB 体积大于轻量索引**：为守住单写者有界内存（`< 32 MiB` SQLite 硬堆上限）并保留脱敏正文 + 动作明细 + 全量 FTS5 倒排以支持毫秒级 `read-evidence` 追溯，`1,029.91 MiB` 语料全量冷建库（已于 `DRS-222` 补齐 `custom_tool_call*`、`list` / `str_json` 容器解析及 64 KiB 首尾安全截断）需 **`189.79 s`**（`deja` 多核并发为 `27.92 s`），且 `rsvu.db` 占 **`459.82 MiB`**（对比 `deja` 索引目录 `147.81 MiB`），换取了建库峰值低 **25.2×**（`37.08 MiB` vs `934.08 MiB`）。
2. **首次导入全新 ~20 MiB 超长会话耗时略高于多核旧版**：`rsvu` 的 `ByteOffset` 优势主要体现在「已建库长会话的尾部追加」（`14.01 MiB` 追加一轮仅 `74.15 ms` / `11.25 MiB`）；若是一次性全量解析并写入此前从未入库的 **`19.99 MiB` 全新超长会话（`S4c`）**，`rsvu` 单写者耗时 **`3,181.63 ms`**（慢于多核并行的 `deja` `2,483.34 ms`），但峰值内存仍低 **6.8×**（`23.25 MiB` vs `157.85 MiB`）。
3. **长尾场景下 `S1_search` 延迟与高频通用词超时风险**：
   * 在全量开启 `custom_tool_call*`（含 `list` 与 64 KiB 截断存储）后的 `synth_v2` 下，`S1_search` 目标仓低频词 P50 为 `78.61 ms`（慢于 `deja` 的 `41.35 ms`，但合并内存 `21.13 MiB` 仍略低于 `23.69 MiB`）。
   * [`SCOPED_FTS_SEARCH_SQL`](crates/rsvu-experience/src/search.rs#L86-L107) 对 `fts_messages` 全局倒排表执行 `ORDER BY bm25(fts_messages) ASC LIMIT 64`，在 `44k` 消息口径下 `S1_highfreq` P50 为 `57.36 ms`（`0` 超时），但在 `20 万+` 极端命中密度下仍存在触发 3 秒 `ipc_timeout` 降级的风险（Linear `DRS-219` 跟踪优化中）。
4. **单条工具输出落库上限与合成基准（`v2`）方法边界**：[`codex_stage.rs`](crates/rsvu-ingest/src/codex_stage.rs) 在对完整工具输出先执行路径排除扫描后，会按 64 KiB 首尾保留上限截断落库（`evidence_offset` 仍精确指向 JSONL 原文偏移）。`v2` 生成器通过只读比例配置 [`calibration_profile.json`](scripts/bench/synth/calibration_profile.json) 与结构骨架 [`schema_skeleton.json`](scripts/bench/synth/schema_skeleton.json) 对齐长尾分布、消息字节分布及工具容器比例，并通过确定性规则自动筛选查询词；其中 `deja` 产出的 `experience.gob` 为 `13.98 MiB`（在长期多仓库日常积累产生数百 MiB `experience.gob` 的真实重度环境中，旧版并发驻留与重解析开销会更高）。高保真重尾语料也在实测中提前暴露了 `rsvu search` 曾因未截断大正文而在 IPC 超过 512 KiB 失败的缺陷，已于 `DRS-221`（PR #22）修复。
5. **外部 SQLite 宿主增量对账开销与多宿主导入边界**：针对 Cursor `state.vscdb` 与 OpenCode `opencode.db`，即使仅新增 4 轮消息（`upserted P50 = 4.0 / 5.0`），V1 `sync_external_sqlite_source` 仍需分页扫读并核对外部全部主键指纹与依赖元数据（内核观测到单次事务写回 `199.35 MiB` / `144.04 MiB` 逻辑写盘，高于 `deja` 的 `36.12 MiB` / `75.58 MiB`），因此在 `128 MiB` Cursor / `64 MiB` OpenCode 的 `S4_incremental` 上分别耗时 `4.99 s` / `6.91 s`（峰值内存 `79.50 MiB` / `29.75 MiB`，低 `1.5×` / `11.0×`），慢于 `deja` 基于 `rowid > max_r` 的轻量增量（`1.65 s` / `2.87 s`，后续可转为外部 WAL 增量游标+按需变更校验）；相比之下 JSONL 原生续读的 Claude Code 在保留 `--source-id` 与 inode 时 `S4_incremental` 仅需 `146.35 ms`、内核逻辑写盘仅 `362.1 KiB`（快 `56.5×`、内存低 `133.0×`、写盘低 `1,297.3×`）。此外 `ingest-claude` 目前为单文件入口（`DRS-214` 跟踪 `ingest-claude-dir`），`ingest-opencode` 当前主要适配 v1 Schema（`DRS-212` 跟踪 OpenCode v2 `session_v2` 兼容）。

---

## 当前边界与 V1.1 路线图

V1 已完成高性能共享核心、四端适配器与安全切换底座，以下日常体验增强项规划在 **V1.1** 补齐：

* **V1 当前边界**：
  * `rsvu daemon` 当前内置 `--watch-codex-dir` FSEvents 监听；Cursor / Claude Code / OpenCode 目前通过各自 `ingest-*` 命令按文件/DB 入库，暂未开启全端零配置后台轮询。
  * OpenCode v2.5.1+ 已将内部表结构升级至 `session_v2` / `session_message` / `session_part`，V1 `ingest-opencode` 主要适配 v1 表结构（v2 兼容为 V1.1 优先事项）。
  * CLI 当前以机器可读 JSON 输出为主，尚无类 `deja recall --framed` / `show` / `stats` / `note` 的人类友好命令，也暂未提供 `rsvu setup` / `doctor` 一键向导与预编译分发包。
  * 原始目录已被删除的旧库会话默认不迁入 `rsvu.db`（由只读 CoW 脚本兜底）。
* **V1.1 路线图**：
  * **OpenCode v2 Schema 兼容**：自动探测 `session` / `session_v2` 表结构并保持短事务只读同步。
  * **四宿主自动发现与后台增量同步**：新增 `rsvu sync` / `ingest-claude-dir`，并扩展 `rsvu daemon` 支持多端 FSEvents + 外部 WAL 定时轮询。
  * **交互 CLI 与一键上手**：新增 `rsvu recall` / `show` / `stats` / `note` 命令集、`rsvu setup` / `doctor` 迁移向导与 macOS 预编译分发。

---

## 设计决策记录（ADR）与 Workspace 结构

* **架构决策记录（ADR）**：
  * [ADR-0001：项目定名 `rsvu`](docs/adr/0001-project-naming.md)
  * [ADR-0002：Rust 渐进重构方法论与 Agent 执行规范](docs/adr/0002-rust-rewrite-methodology.md)

| Crate | 职责 |
| --- | --- |
| [`rsvu-core`](crates/rsvu-core) | 纯安全领域 Newtype（`RepoId`、`WorktreeId`、`ByteOffset` 等）、结构化错误枚举与仓库作用域解析 |
| [`rsvu-sqlite-ffi`](crates/rsvu-sqlite-ffi) | 隔离的 C FFI 边界：`sqlite3_hard_heap_limit64`、`soft_heap_limit64` 与自定义 FTS5 分词器回调 |
| [`rsvu-storage`](crates/rsvu-storage) | 纯安全 SQLite WAL 存储引擎、`1W+2R` 池、外部活跃 WAL 只读同步器与 `SQLITE_NOMEM` 缩批恢复 |
| [`rsvu-ingest`](crates/rsvu-ingest) | 多宿主解析器、流式 JSONL 增量续读、Aho-Corasick 预筛脱敏、`rsvu_code_zh` 分词与旧库只读盘点 |
| [`rsvu-experience`](crates/rsvu-experience) | 前缀冻结滑窗提取、`TopicKey` 跨窗口归并、决策生命周期与 `hook-prompt` 缓存审计 |
| [`rsvu-ipc`](crates/rsvu-ipc) | 零 Tokio Unix Domain Socket 协议、升级排空锁与基于 `poll(2)` 的 `mcp-stdio` 薄转发器 |
| [`rsvu-daemon`](crates/rsvu-daemon) | 单实例守护进程、macOS FSEvents 防抖合并器、单写者调度队列与 MCP 工具调度 |
| [`rsvu-cli`](crates/rsvu-cli) | 单二进制入口分流、`cutover` 切换/回退、迁移门控与 CLI 子命令实现 |
| [`rsvu-bench-m0`](crates/rsvu-bench-m0) | 脱敏等价性对照组与滑窗参数标定工具 |

本地开发需零警告通过全部静态与测试门禁（遵循 [`AGENTS.md`](AGENTS.md)）：

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --locked
cargo test --workspace --locked
cargo test --workspace --release --locked
```

---

## 致谢与许可证

* 灵感与行为基线致敬 [`vshulcz/deja-vu`](https://github.com/vshulcz/deja-vu)。
* 本项目基于 [MIT License](LICENSE) 开源。
