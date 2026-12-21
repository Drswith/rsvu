# rsvu

> **Rust-powered local coding memory for AI agents** — 对标并致敬 [`vshulcz/deja-vu`](https://github.com/vshulcz/deja-vu)（对照基线 `v0.25.5`）的本地编程记忆系统。

`rsvu`（`rs` + `vu`）从本机 Coding Agent 的历史会话中增量提取观察线索、踩坑与用户显式确认规则，在用户提交提示时按相关性注入非权威参考摘要，并通过 MCP 工具按原始字节偏移追溯证据。全栈采用纯安全 Rust 业务逻辑 + 隔离 SQLite FTS5 WAL 边界，单二进制交付（约 `6.0 MiB`）、**默认零 LLM 模型推理**、macOS 优先。

---

## 为什么做 `rsvu`？

在多窗口、多客户端并行的 Coding Agent 日常负载下，本地记忆系统主要面临四类工程问题：

1. **多客户端并发内存膨胀**：传统架构下每个 `stdio` MCP 实例各自加载索引与运行时；在 402 会话（`1,029.91 MiB` `synth_v2` 高保真统计校准）规模下，**16 路并发（4 客户端 × 4 窗口）** 时旧版驻留达 **`341.76 MiB`**（在真实多月历史 `experience.gob` 更大时可进一步膨胀）。`rsvu` 将前端拆分为零 Tokio、基于 `poll(2)` 的超薄 `mcp-stdio` 转发进程（单进程 `<= 1.81 MiB`），全部客户端共享单一 `rsvu daemon`（空闲期 `5.97 MiB`；活跃查询期合并约 `~21.1 MiB`，不随窗口数线性倍增）：
   * **4 路四宿主并发**（Codex / Cursor / Claude Code / OpenCode，冻结基线）：合计 **`12.21 MiB`**（Daemon `5.04 MiB` + 单转发 ≤ `1.82 MiB`）
   * **16 路高并发多窗口**（4 宿主 × 4 窗口，`1,029.91 MiB` 语料）：合计 **`34.87 MiB`**（线性增量仅约 `1.8 MiB / 路`，对比减少 **9.8×**）
2. **内存尖峰受控与长会话断点续读**：`rsvu` 采用流式 `ByteOffset` 断点续读 + **前缀冻结滑窗** + `TopicKey` 跨窗口归并，配合 SQLite `sqlite3_hard_heap_limit64`（32 MiB 硬上限）与折半重试；在 `1,029.91 MiB` 语料全量冷建库（已含 `custom_tool_call*`、`list`/`str_json` 与 64 KiB 截断存储）时峰值内存受控在 **`37.08 MiB`**（对比旧版 `934.08 MiB` 降低 **25.2×**）；向 **`14.01 MiB` 已建库长会话**尾部追加一轮交互仅需 **`74.15 ms` / `11.25 MiB`**（对比旧版全量重解析 `2,320.79 ms` / `146.45 MiB`，**31.3× 更快**）。同时需注意：**单写者冷建库耗时（`189.79 s` vs `27.92 s`）、新增 `19.99 MiB` 超长会话首导耗时（`3,181.63 ms` vs `2,483.34 ms`）与 `S1_search` 低频词 P50（`78.61 ms` vs `41.35 ms`）高于/慢于多核旧版**（详见下文第 2 节与「已知局限」）。
3. **跨项目缓存雪崩**：旧版以全局索引文件修改时间判断缓存失效，其他项目的写入会触发当前项目缓存失效。`rsvu` 将作用域严格收敛到规范化的 `(RepoId, WorktreeId)`，缓存绑定 `(ProjectVersion, RuleVersion)`，无关项目写入 **0 次重载**，2×/5× 无关历史扩充下 Hook 扫描行数恒定为 `18` 行。
4. **防误权威化、观察与确认分层（`[OBSERVED]` vs `[CONFIRMED]`）**：
   * 从会话自动提取的线索一律降级呈现为带日期的非权威历史观察（`[OBSERVED YYYY-MM-DD]` / `[OBSERVED AVOID YYYY-MM-DD]` / `[CAUTION YYYY-MM-DD]`），并显式提示宿主 Agent **作为参考数据先与当前工作区源码核对**；犹豫/推迟（如“倾向于…周会再定”）不提取，带时间窗或过渡条件的说法自动降级并在过期后降权，文件重命名后通过工作区代码符号指纹自动迁移并标注 `[migrated: old -> new]`。
   * **`[CONFIRMED RULE]` / `[CONFIRMED AVOID]` 授予权严格归还用户**：仅通过用户显式 `rsvu note` 或 `rsvu promote <DECISION_ID_OR_TOPIC> [--state confirmed|rejected]`（及导入的旧版人工笔记）才会持久化为确认规则或抗重算否决墓碑。
   * 在公开冻结状态机回归集 `fixtures/frozen/v1`（显式标签与生命周期不变量测试集，**非**开放自然语言会话真实召回率）上保持 `39/39` 显式状态机命中与 `0/110` 分层负样本零误注入；开放口语记忆效用与零 LLM 词汇边界由去主场裁判化的 [`scripts/bench/utility_v3`](scripts/bench/utility_v3) 独立评测并如实披露（见第 4 节与「已知局限」第 6 条）。

---

## 实测 Benchmark vs `déjà vu v0.25.5`

所有系统级性能基准均在 **Apple M1 Pro / 32 GiB / macOS 27.2.1 (`arm64`)** 上隔离沙箱实测，`rsvu` 使用 `--release --locked` 构建；**所有基准脚本、防泄漏门禁与语料生成器均开源可复现**，数据归档于 [`baselines/`](baselines/) 与 [`scripts/bench/`](scripts/bench/)。

### 1. 公开冻结状态机回归集（`fixtures/frozen/v1`）延迟、内存与状态机红线

> **诚实口径声明**：[`fixtures/frozen/v1`](fixtures/frozen/v1) 采用带显式标记词与 `rule:/sym:/cfg:` 前缀的受控语料，用于验证状态机生命周期（采纳/推翻/恢复/引用否定）与热路径延迟/内存不退化，**不得将其 `39/39 (100%)` 状态机回归通过率等同于开放自然语言对话的召回率**。4 路并发数据源自 [`drs210_stage4_closure_summary.json`](baselines/stage4/drs210_stage4_closure_summary.json)，冻结等价检索数据源自 [`drs207_stage3_acceptance_summary.json`](baselines/stage3/drs207_stage3_acceptance_summary.json)。

| 场景 | `rsvu` P50 / P95 | `rsvu` 峰值内存 | `deja v0.25.5` P50 / P95 | `deja` 峰值内存 | 改善幅度 |
| --- | ---: | ---: | ---: | ---: | --- |
| `S1_search` 普通搜索 (`N=20`) | 13.98 / 16.16 ms | 3.24 MiB | 32.78 / 37.87 ms | 17.27 MiB | P50 延迟 2.3×，内存 5.3× |
| `S2_hook_cold` 冷钩子 (`N=20`) | 13.06 / 16.92 ms | 2.80 MiB | 60.78 / 67.75 ms | 20.34 MiB | P50 延迟 4.7×，内存 7.3× |
| `S2_hook_warm` 热钩子 (`N=20`) | 14.09 / 22.14 ms | 1.92 MiB | 66.91 / 75.72 ms | 19.72 MiB | P50 延迟 4.7×，内存 10.3× |
| `S4_incr_append` 增量追加 (`N=20`) | 46.67 / 49.04 ms | 21.14 MiB | 263.15 / 288.30 ms | 75.20 MiB | P50 延迟 5.6×，内存 3.6× |
| **4 路四宿主并发 MCP**（1 核 + 4 转发） | — | **12.21 MiB**（Daemon 5.04 + 单转发 ≤ 1.82） | — | — | 日常 4 端并行 |

* **冻结状态机回归红线**（仅代表受控状态机回归集）：显式确认状态机用例 `39/39`；总正样本 `43/43`；旧版已知误判回归 `13/13`；`110` 例非空库分层负样本误注入 **`0/110` (`0.0%`)**；热查询阶段 DB+WAL 磁盘写入 **`0 B`**。

### 2. 公开可复现 402 会话（`1,029.91 MiB` `synth_v2` 统计校准容量压测语料）大库对比

> **口径、校准依据与一键复现**：由 [`run_synthetic_scale_bench.py`](scripts/bench/run_synthetic_scale_bench.py) 经 [`synth/`](scripts/bench/synth/) 在 `/tmp` 确定性生成（`402` 份合成 Codex JSONL，总计 `1,029.91 MiB`、已全量解析消息 `43,963` 条、工具调用 `29,243` 次、`134` 个隔离 git 仓库，`seed=20261216`）。本轨道专用于测量 **~1 GiB 容量下的 I/O、内存水位与延迟扩展性**（其中 `S2` 仅测量 Hook 路径开销与返回条数，不作为语义召回准确率指标）。完整数据见 [`synthetic_realistic_report.md`](baselines/synthetic_scale/synthetic_realistic_report.md) 与 [`synthetic_realistic_summary.json`](baselines/synthetic_scale/synthetic_realistic_summary.json)。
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
| `S2_hook_cold` 冷钩子 (`N=20`, 独立进程) | **12.46 / 13.42 ms** | **2.86 MiB** | 131.26 / 137.67 ms | 130.49 MiB | P50 快 **10.5×**，内存低 **45.6×** |
| `S2_hook_warm` 热钩子 (`N=20`, IPC) | **11.54 / 12.64 ms** | **21.09 MiB**（CLI `1.97` + Daemon `19.14`） | 104.50 / 108.44 ms | 42.05 MiB | P50 快 **9.1×**，合并内存低 **2.0×** |
| `S3_cross_project` 跨项目隔离 (`N=20`, IPC) | **12.02 / 13.48 ms**（0 重载） | **21.08 MiB**（CLI `1.99` + Daemon `19.13`） | 133.38 / 138.48 ms | 129.59 MiB | P50 快 **11.1×**，内存低 **6.1×**，无关项目写入 **0 次缓存重载** |
| `S4a_tail_append` `14.01 MiB` 长会话尾部追加 (`N=20`) | **74.15 / 98.99 ms** | **11.25 MiB** | 2,320.79 / 2,371.44 ms | 146.45 MiB | **`rsvu` 31.3× 更快**，内存低 **13.0×**（`ByteOffset` 断点续读） |
| `S4b_new_session` 新增 `0.99 MiB` 会话 (`N=20`) | **149.76 / 157.92 ms** | **12.13 MiB** | 969.16 / 1,094.03 ms | 131.50 MiB | **`rsvu` 快 6.5×**，内存低 **10.8×** |
| `S4c_new_long_session` 新增 `19.99 MiB` 长会话首导 (`N=20`) | 3,181.63 / 3,328.90 ms | **23.25 MiB** | **2,483.34 / 2,536.63 ms** | 157.85 MiB | **旧版快 1.3×**（`rsvu` 单写者需全量脱敏、FTS5 与滑窗建库），`rsvu` 峰值低 **6.8×** |
| **16 路并发 MCP**（4 宿主 × 4 窗口，30s） | —（空闲 CPU `0.0%`） | **34.87 MiB**（Daemon `5.97` + 单转发 ≤ `1.81`） | —（空闲 CPU `0.0%`） | **341.76 MiB**（单路 ≤ `22.66`） | **并发驻留低 9.8×** |

### 3. 公开可复现多宿主（Claude Code / Cursor / OpenCode）统计校准对比

> **口径与一键复现**：由 [`run_multihost_scale_bench.py`](scripts/bench/run_multihost_scale_bench.py) 经 [`synth_hosts/`](scripts/bench/synth_hosts/) 生成：Claude Code `256.01 MiB`（`172` 会话 / `32` 仓）、Cursor `128.08 MiB`（`124` Composers / `26` 仓）、OpenCode `64.00 MiB`（`266` 会话 / `16` 仓），`seed=20260417`，完整数据归档于 [`multihost_realistic_report.md`](baselines/multihost_scale/multihost_realistic_report.md) 与 [`multihost_realistic_summary.json`](baselines/multihost_scale/multihost_realistic_summary.json)。
>
> ```bash
> python3 scripts/bench/run_multihost_scale_bench.py
> ```

| 宿主与规模 | 场景 | `rsvu` P50 / P95（`S0` 单次） | `rsvu` 同口径峰值内存 | `deja v0.25.5` P50 / P95（`S0` 单次） | `deja` 峰值内存 | 备注（含优势、劣势、内核逻辑写盘与审计） |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| **Claude Code** (`256.01 MiB` / `172` sess) | `S0_cold_build` (`N=1`) | 137.53 s | **23.80 MiB**（DB `390.23 MiB`） | **20.11 s** | 1,096.31 MiB（索引 `363.42 MiB`） | `rsvu` 峰值低 **46.1×**；单文件循环导入慢于旧版 |
| **Claude Code** (`256.01 MiB`) | `S1_search` (`N=20`, IPC) | 60.59 / **68.15 ms** | **16.33 MiB**（CLI `2.05` + Daemon `14.28`） | **38.37** / 785.38 ms | 96.95 MiB | 旧版 P50 快 `1.6×`；`rsvu` P95 快 **11.5×**、内存低 **5.9×**、`0 B` 写盘 |
| **Claude Code** (`256.01 MiB`) | `S2_hook_cold` (`N=20`) | **10.75 / 12.36 ms** | **3.00 MiB** | 1,728.23 / 1,764.79 ms | 1,028.08 MiB | **`rsvu` P50 快 160.8×，内存低 342.7×** |
| **Claude Code** (`256.01 MiB`) | `S2_hook_warm` (`N=20`, IPC) | **9.60 / 11.85 ms** | **16.28 MiB** | 1,180.76 / 1,196.23 ms | 155.45 MiB | **`rsvu` P50 快 123.0×，内存低 9.5×** |
| **Claude Code** (`256.01 MiB`) | `S4_incremental` (`N=20`) | **146.35 / 198.05 ms** | **13.14 MiB** | 8,261.89 / 9,792.17 ms | 1,747.67 MiB | **`rsvu` 快 56.5×，内存低 133.0×**，逻辑写盘低 **1,297.3×** |
| **Cursor** (`128.08 MiB` / `124` sess) | `S0_cold_build` (`N=1`) | 74.66 s | **54.80 MiB**（DB `480.08 MiB`） | **5.89 s** | 322.58 MiB（索引 `59.22 MiB`） | `rsvu` 峰值低 **5.9×**（24.1 万条全量入库） |
| **Cursor** (`128.08 MiB`) | `S1_search` (`N=20`, IPC) | **85.14 / 97.98 ms** | **13.06 MiB** | 141.70 / 146.12 ms | 29.59 MiB | **`rsvu` P50 快 1.7×，内存低 2.3×**（`0 B` 写盘） |
| **Cursor** (`128.08 MiB`) | `S2_hook_cold` (`N=20`) | **11.98 / 12.97 ms** | **3.22 MiB** | 87.61 / 90.19 ms | 60.39 MiB | **`rsvu` P50 快 7.3×，内存低 18.8×** |
| **Cursor** (`128.08 MiB`) | `S2_hook_warm` (`N=20`, IPC) | **10.04 / 11.65 ms** | **13.00 MiB** | 70.92 / 73.16 ms | 38.61 MiB | **`rsvu` P50 快 7.1×，内存低 3.0×** |
| **Cursor** (`128.08 MiB`) | `S4_incremental` (`N=20`) | 4,994.67 / 5,079.46 ms | **79.50 MiB** | **1,651.46 / 1,789.94 ms** | 120.23 MiB | `rsvu` 内存低 `1.5×`，全表 KV 对账慢 `3.0×` |
| **OpenCode** (`64.00 MiB` / `266` sess) | `S0_cold_build` (`N=1`) | 48.92 s | **30.94 MiB**（DB `235.61 MiB`） | **7.91 s** | 285.61 MiB（索引 `85.47 MiB`） | `rsvu` 峰值低 **9.2×** |
| **OpenCode** (`64.00 MiB`) | `S1_search` (`N=20`, IPC) | **53.95 / 63.03 ms** | **13.17 MiB** | 103.44 / 107.75 ms | 30.52 MiB | **`rsvu` P50 快 1.9×，内存低 2.3×**（`0 B` 写盘） |
| **OpenCode** (`64.00 MiB`) | `S2_hook_cold` (`N=20`) | **12.44 / 14.04 ms** | **3.19 MiB** | 229.22 / 259.27 ms | 103.78 MiB | **`rsvu` P50 快 18.4×，内存低 32.6×** |
| **OpenCode** (`64.00 MiB`) | `S2_hook_warm` (`N=20`, IPC) | **10.10 / 11.32 ms** | **13.16 MiB** | 60.42 / 66.97 ms | 20.59 MiB | **`rsvu` P50 快 6.0×，内存低 1.6×** |
| **OpenCode** (`64.00 MiB`) | `S4_incremental` (`N=20`) | 6,908.33 / 7,005.91 ms | **29.75 MiB** | **2,868.52 / 3,321.37 ms** | 327.91 MiB | `rsvu` 内存低 **11.0×**，全表 `part` 对账慢 `2.4×` |

### 4. 去主场裁判化记忆效用评测（`scripts/bench/utility_v3`）与防泄漏门禁

* **系统中立判卷与防泄漏 CI 硬门禁（`DRS-289`）**：[`scripts/bench/utility_v3`](scripts/bench/utility_v3) 移除了综合分中的 `Decision` 类型专属权重、`[CONFIRMED RULE]` 标签极性豁免及历史排障描述词极性偏置，由 Linter 强制所有探针断言 `min_tier == "any"` 且公文词占比 `0.0%`，并原生对齐 `deja v0.25.5` 真实 `` - **repo** `sess-id` · date `` / `[note]` / `[experience]` 头部与页脚 `deja:<id>` 证据回读；[`check_literal_leakage.py`](scripts/bench/check_literal_leakage.py)（已接入 [`.github/workflows/ci.yml`](.github/workflows/ci.yml)）将 `rsvu-experience` 生产代码中文字符串字面量压降至 `722 <= 725`，并以 SHA-256 哈希零明文阻断全部 OOD 个案词与盲测语料长字面量重合。
* **多变体改述稳定性、未见留出集与零遍历重命名性能**：
  * **12 组种子回归时间线（17 探针）**：`rsvu-ipc` / `rsvu-db` 综合效用分 **`95.42 / 100`**（同时间线中立口径下对照 `deja v0.25.5` 参考基线 `49.82 / 100`），**`0.0%` 记忆毒化率**、**`0.0%` 同锚点只改注释误打扰率**；纯跨词汇症状提问（`SCEN-08`）诚实保持被动静默（`0.00 / MISS`）与主动 `Recall@5` `100.0%`。
  * **多变体改述方差（`8` 探针 × `3` 种句式重放）**：`evaluate_paraphrase_variance` 平均方差 **`0.0000`**（最差变体平均召回 `1.0000`）。
  * **未见领域自然表达与反误报留出集（`HOLD-01..06`，6 场景 8 探针）**：综合效用分 **`94.58 / 100`**（可见 Hook 召回 `100.0%`，记忆毒化率 `0.0%`，误打扰率 `0.0%`）。
  * **零目录遍历 Hook 路径重命名迁移**：Hook 热路径仅按需读取当前提问显式提及的至多 `4` 个相对路径文件并在内存比对唯一符号指纹（`300 × 100 KB` 源码文件 + `150` 条已删除锚点决策压测下 Release P50 仅 **`1.01 ms`** / P95 **`1.05 ms`**；详见 [`rsvu_v3_baseline_report.md`](baselines/utility_v3/rsvu_v3_baseline_report.md)）。

---

## 架构概览

```mermaid
flowchart LR
    C["Codex / Cursor / Claude Code / OpenCode / Grok CLI"] -->|"stdio JSON-RPC"| F["rsvu mcp-stdio (零 Tokio / poll(2) / <= 2 MiB)"]
    H["rsvu hook-* / CLI"] -->|"Unix Socket IPC (限时 fail-open)"| D["rsvu daemon (单实例 + 升级排空锁)"]
    F -->|"Unix Socket 帧透传"| D
    FS["macOS FSEvents + 防抖合并"] --> D
    D -->|"单写者串行队列"| DB["SQLite WAL (1 写 + 2 读 + FTS5 + 32 MiB 硬上限)"]
    EXT["外部活跃 WAL (Cursor state.vscdb / OpenCode v1&v2)"] -.->|"短事务只读分页同步"| D
```

---

## 支持的客户端与能力矩阵

| 客户端 | 历史源适配器 | Hook 入口 | MCP 接入 | 切换与围栏式 Guidance (`rsvu install` / `cutover`) |
| --- | --- | --- | --- | --- |
| **Codex** | `ingest-codex` / `ingest-codex-dir` (JSONL) | `hook-codex` (`UserPromptSubmit`) | `rsvu mcp-stdio` (`config.toml`) | 备份、无损改写、`AGENTS.md` 围栏 Guidance、逐字节回退 |
| **Cursor** | `ingest-cursor` (外部活跃 WAL `state.vscdb`) | `hook-cursor` (`beforeSubmitPrompt` 等) | `rsvu mcp-stdio` (`mcp.json`) | 备份、单钩互斥、`.mdc` 围栏 Guidance、逐字节回退 |
| **Claude Code** | `ingest-claude` / `ingest-claude-dir` (JSONL) | `hook-claude` (`UserPromptSubmit` / `PreToolUse` / `PostToolUse`) | `rsvu mcp-stdio` (`settings.json`) | 备份、单钩互斥、`CLAUDE.md` 围栏 Guidance、逐字节回退 |
| **OpenCode** | `ingest-opencode` (SQLite v1 & `session_v2` / JSONL) | `hook-opencode` (事件桥接) | `rsvu mcp-stdio` (`opencode.json`) | 备份、清理旧插件、`AGENTS.md` 围栏 Guidance、逐字节回退 |
| **Grok CLI** | 共享多端历史检索与备注 | `hook-grok` (`hooks.json`) | `rsvu mcp-stdio` (`user-settings.json`) | 备份、状态栏清理、`GROK.md` 围栏 Guidance、逐字节回退 |

* **提供的 6 个 MCP 工具**：
  * `rsvu_recall`：面向 Agent 的结构化历史经验与原话上下文召回（支持 `--harness`、`--since`、跨项目过滤与后续定稿补尾）。
  * `rsvu_note`：显式持久化用户确认规则/禁令（`polarity: adopt|abandon`）或将已观察决策升格/否决（`promote_decision_id` + `state: confirmed|rejected`）。
  * `rsvu_search`：项目作用域内底层全文检索历史消息、动作与决策。
  * `rsvu_project_context`：获取排序后的项目观察线索、确认规则与未锚定冲突。
  * `rsvu_read_evidence`：按 `(host, source_id, session_id, evidence_offset)` 深读脱敏后的原始对话与 Coding Actions。
  * `rsvu_hook_prompt`：按固定字符预算评估并格式化非权威参考注入内容。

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

# 方式 C：直接从源码构建安装
cargo build --release --locked
install -m 0755 target/release/rsvu ~/.local/bin/rsvu
```

### 2. 一键体检与零配置初始化（推荐）

```bash
# 运行全面诊断体检（宿主源、存储隔离、隐私迁移锁、Daemon footprint、客户端单钩子、SQLite 堆上限）
rsvu doctor

# 预览或执行全新安装一键初始化（包含五端围栏式非权威 Guidance，可用 --no-guidance 关闭）
rsvu setup --dry-run
rsvu setup
```

### 3. 本地检索、观察升格（`promote`）与用户确认笔记（`note`）

```bash
# Agent 与人类友好检索（--framed 带防注入安全参考帧；--json 输出结构化数据）
rsvu recall "sqlite wal" --framed --limit 8
rsvu recall "cargo test" --all --harness codex --since 30d --framed

# 按字节偏移或轮次浏览脱敏会话原文与 Coding Actions
rsvu show <SESSION_ID> --turn 0 --limit 20 --framed

# 统计索引分布与隐私策略状态（零正文与零凭据输出）
rsvu stats --project

# 写入/列出用户显式确认的项目或全局规则/禁令（仅用户确认项才会渲染为 [CONFIRMED RULE/AVOID]）
rsvu note "合并前必须零警告通过 cargo test --workspace --locked" --topic rule:merge-check
rsvu note "禁止在请求热路径持有全局阻塞锁" --topic path:src/server.rs --polarity abandon
rsvu note list

# 将自动观察到的候选决策（[OBSERVED ...]）显式升格为确认规则，或标记为 rejected 永久静默（抗滑窗重算）
rsvu promote <DECISION_ID_OR_TOPIC> --state confirmed
rsvu promote <DECISION_ID_OR_TOPIC> --state rejected
```

---

## 从 `déjà vu` 迁移与一键回退

`rsvu` **强制隔离数据目录**，绝不修改、覆盖或反写 `~/.config/deja`、`~/.local/share/deja` 或 `~/.cache/deja*`。

```bash
# 1. 先运行体检与迁移预演（--dry-run 零磁盘写入）
rsvu doctor
rsvu setup --from-deja --dry-run

# 2. 一键完成隔离校验 → 建库 → 迁移隐私策略 → 导入旧版笔记 → 多宿主同步 → 客户端原子切流
rsvu setup --from-deja

# 3. 切流后健康体检（含运行中 Daemon 内存占用核验）
rsvu doctor --require-daemon

# 4. 随时一键逐字节无损回退至 déjà vu（含围栏 Guidance 干净剥离与原始 SHA-256 校验）
rsvu setup --rollback
```

* **孤儿历史只读兜底**：针对原始日志已删除、仅存留在旧版 `sessions.bin` 中的会话，可使用 [`scripts/migration/legacy_readonly_query.sh`](scripts/migration/legacy_readonly_query.sh) 在 APFS CoW 临时沙箱中只读查询旧版 `deja`，零污染风险。

---

## 已知局限与架构权衡

1. **首次全量建库较慢且 SQLite DB 体积大于轻量索引**：为守住单写者有界内存（`< 32 MiB` SQLite 硬堆上限）并保留脱敏正文 + 动作明细 + 全量 FTS5 倒排以支持毫秒级 `read-evidence` 追溯，`1,029.91 MiB` 语料全量冷建库需 **`189.79 s`**（`deja` 多核并发为 `27.92 s`），且 `rsvu.db` 占 **`459.82 MiB`**（对比 `deja` 索引目录 `147.81 MiB`），换取了建库峰值低 **25.2×**（`37.08 MiB` vs `934.08 MiB`）。
2. **首次导入全新 ~20 MiB 超长会话耗时略高于多核旧版**：`rsvu` 的 `ByteOffset` 优势主要体现在「已建库长会话的尾部追加」（`14.01 MiB` 追加一轮仅 `74.15 ms` / `11.25 MiB`）；若是一次性全量解析此前从未入库的 **`19.99 MiB` 全新超长会话（`S4c`）**，`rsvu` 单写者耗时 **`3,181.63 ms`**（慢于多核并行的 `deja` `2,483.34 ms`），但峰值内存仍低 **6.8×**（`23.25 MiB` vs `157.85 MiB`）。
3. **长尾场景下 `S1_search` 延迟与高频通用词超时风险**：在 `synth_v2` 下，`S1_search` 目标仓低频词 P50 为 `78.61 ms`（慢于 `deja` 的 `41.35 ms`）；在 `20 万+` 极端高频词命中密度下仍存在触发 3 秒 `ipc_timeout` 降级的风险（Linear `DRS-219` 跟踪优化中）。
4. **单条工具输出落库上限**：[`codex_stage.rs`](crates/rsvu-ingest/src/codex_stage.rs) 在对完整工具输出先执行路径排除扫描后，按 64 KiB 首尾保留上限截断落库（`evidence_offset` 仍精确指向 JSONL 原文偏移）。
5. **外部 SQLite 宿主增量对账开销**：针对 Cursor `state.vscdb` 与 OpenCode `opencode.db`（支持 v1 与 `session_v2`），`sync_external_sqlite_source` 需分页核对外部主键指纹，在 `128 MiB` Cursor / `64 MiB` OpenCode 的 `S4_incremental` 上耗时 `4.99 s` / `6.91 s`（慢于 `deja` 的 `1.65 s` / `2.87 s`，但内存峰值更低）。
6. **零 LLM 确定性提取与词汇重叠排序的物理边界**：由于默认不加载嵌入模型或本地小语言模型，自动观察提取依赖结构化句法/模态线索，被动 `hook-prompt` 相关性依赖锚点（含路径+符号指纹重命名迁移）与词元重叠。当用户提问与历史记录之间既无共享路径/符号锚点、又完全使用无重叠实词的症状描述（如“偶发掉线被踢回登录页”对应“刷新令牌互斥 Promise”）时，被动 Hook 会保持静默而不会跨语义鸿沟联想，需由宿主 Agent 按需调用 `rsvu_recall` / `rsvu_search` 主动检索。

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
| [`rsvu-experience`](crates/rsvu-experience) | 前缀冻结滑窗提取、模态/期限降级、用户确认/升格（`note`/`promote`）、重命名指纹迁移与 `hook-prompt` 缓存审计 |
| [`rsvu-ipc`](crates/rsvu-ipc) | 零 Tokio Unix Domain Socket 协议、升级排空锁与基于 `poll(2)` 的 `mcp-stdio` 薄转发器 |
| [`rsvu-daemon`](crates/rsvu-daemon) | 单实例守护进程、macOS FSEvents 防抖合并器、单写者调度队列与 6 个 MCP 工具调度 |
| [`rsvu-cli`](crates/rsvu-cli) | 单二进制入口分流、五端 `install`/`cutover` 切换与围栏 Guidance、`promote`/`note`/`recall` 子命令实现 |
| [`rsvu-bench-m0`](crates/rsvu-bench-m0) | 脱敏等价性对照组与滑窗参数标定工具 |

本地开发需零警告通过全部静态、测试与防泄漏门禁（遵循 [`AGENTS.md`](AGENTS.md)）：

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --locked
cargo test --workspace --locked
cargo test --workspace --release --locked
python3 -m unittest discover -s scripts/bench/utility_v3 -p "test_*.py"
python3 scripts/bench/check_literal_leakage.py --self-test
```

---

## 致谢与许可证

* 灵感与行为基线致敬 [`vshulcz/deja-vu`](https://github.com/vshulcz/deja-vu)。
* 本项目基于 [MIT License](LICENSE) 开源。
