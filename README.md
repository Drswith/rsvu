# rsvu

> **Rust-powered local coding memory for AI agents** — 对标并致敬 [`vshulcz/deja-vu`](https://github.com/vshulcz/deja-vu)（对照基线 `v0.25.5`）的本地编程记忆系统。

`rsvu`（`rs` + `vu`）从本机 Coding Agent 的历史会话中增量提取决策、踩坑与上下文线索，在用户提交提示时自动注入高置信度提醒，并通过 MCP 工具按原始字节偏移追溯证据。全栈采用纯安全 Rust 业务逻辑 + 隔离 SQLite FTS5 WAL 边界，单二进制交付（`6.0 MiB`）、**默认零 LLM 模型推理**、macOS 优先。

---

## 为什么做 `rsvu`？

在多窗口、多客户端并行的 Coding Agent 日常负载下，本地记忆系统主要面临四类瓶颈：

1. **多客户端并发内存膨胀**：传统架构下每个 `stdio` MCP 实例各自加载索引与运行时；在 2,500 会话高逼真规模下，**16 路并发（4 客户端 × 4 窗口）** 时旧版驻留达 **`586.82 MiB`**（随真实历史决策增长可进一步膨胀）。`rsvu` 将前端拆分为零 Tokio、基于 `poll(2)` 的超薄 `mcp-stdio` 转发进程（单进程 `<= 1.86 MiB`），全部客户端共享单一 `rsvu daemon`（`5.95 MiB`）：
   * **4 路四宿主并发**（Codex / Cursor / Claude Code / OpenCode）：合计 **`12.21 MiB`**（Daemon `5.04 MiB` + 单转发 ≤ `1.82 MiB`）
   * **16 路高并发多窗口**（4 宿主 × 4 窗口）：合计 **`35.22 MiB`**（线性增量仅约 `1.8 MiB / 路`，对比减少 **16.7×**）
2. **内存尖峰受控与流式增量入库**：`rsvu` 采用流式 `ByteOffset` 断点续读 + **前缀冻结滑窗** + `TopicKey` 跨窗口归并，配合 SQLite `sqlite3_hard_heap_limit64`（32 MiB 硬上限）与折半重试；在 `798.46 MiB` 语料全量建库时，峰值内存仅 **`20.27 MiB`**（对比旧版 `1,477.52 MiB`，降低 **72.9×**）；向 **`14.37 MiB` 超长会话**尾部追加一轮交互仅需 **`65.56 ms` / `8.83 MiB`**（对比旧版全量重解析 `1,285.90 ms` / `166.09 MiB`，**19.6× 更快**）。
3. **跨项目缓存雪崩**：旧版以全局索引文件修改时间判断缓存失效，其他项目的写入会触发当前项目缓存失效。`rsvu` 将作用域严格收敛到规范化的 `(RepoId, WorktreeId)`，缓存绑定 `(ProjectVersion, RuleVersion)`，无关项目写入 **0 次重载**，2×/5× 无关历史扩充下 Hook 扫描行数恒定为 `18` 行。
4. **误注入与反向提醒**：通过说话人/引用/否定/恢复生命周期识别 + 证据链原文锚点，`rsvu` 消除了 13 类已知旧版误判，在 `110` 例非空库分层负样本上达到 **`0.0%` 误注入率**与 **`100%` 显式决策 Top-5 召回**。

---

## 实测 Benchmark vs `déjà vu v0.25.5`

所有基准均在 **Apple M1 Pro / 32 GiB / macOS 27.2.1 (`arm64`)** 上隔离沙箱实测，`rsvu` 使用 `--release --locked` 构建；**所有基准脚本与语料生成器均完全开源可复现**，数据归档于 [`baselines/`](baselines/) 与 [`scripts/bench/`](scripts/bench/)。

### 1. 公开冻结等价语料 & 质量红线

> **口径**：语料为仓库内置公开冻结集 [`fixtures/frozen/v1`](fixtures/frozen/v1)；4 路并发数据源自 [`drs210_stage4_closure_summary.json`](baselines/stage4/drs210_stage4_closure_summary.json)，冻结等价检索数据源自 [`drs207_stage3_acceptance_summary.json`](baselines/stage3/drs207_stage3_acceptance_summary.json)。

| 场景 | `rsvu` P50 / P95 | `rsvu` 峰值内存 | `deja v0.25.5` P50 / P95 | `deja` 峰值内存 | 改善幅度 |
| --- | ---: | ---: | ---: | ---: | --- |
| `S1_search` 普通搜索 (`N=20`) | 13.98 / 16.16 ms | 3.24 MiB | 32.78 / 37.87 ms | 17.27 MiB | P50 延迟 2.3×，内存 5.3× |
| `S2_hook_cold` 冷钩子 (`N=20`) | 13.06 / 16.92 ms | 2.80 MiB | 60.78 / 67.75 ms | 20.34 MiB | P50 延迟 4.7×，内存 7.3× |
| `S2_hook_warm` 热钩子 (`N=20`) | 14.09 / 22.14 ms | 1.92 MiB | 66.91 / 75.72 ms | 19.72 MiB | P50 延迟 4.7×，内存 10.3× |
| `S4_incr_append` 增量追加 (`N=20`) | 46.67 / 49.04 ms | 21.14 MiB | 263.15 / 288.30 ms | 75.20 MiB | P50 延迟 5.6×，内存 3.6× |
| **4 路四宿主并发 MCP**（1 核 + 4 转发） | — | **12.21 MiB**（Daemon 5.04 + 单转发 ≤ 1.82） | — | — | 日常 4 端并行 |

* **召回与误注入硬红线**：显式确认决策 Top-5 召回 `39/39`（**`100.0%`**）；总正样本 `43/43`；旧版已知误判消除 `13/13`；`110` 例非空库分层负样本误注入 **`0/110` (`0.0%`)**（`deja v0.25.5` 同集为 `2/110` = `1.82%`）；热查询阶段 DB+WAL 磁盘写入 **`0 B`**。

### 2. 公开可复现 2,500 会话（`798.46 MiB` 高逼真 Coding Agent 语料）大库对比

> **口径与一键复现**：由 [`run_synthetic_scale_bench.py`](scripts/bench/run_synthetic_scale_bench.py) 在 `/tmp` 确定性生成（`2,500` 份含错误堆栈、`apply_patch`  diff、测试输出与中文/英文决策的合成 Codex JSONL，其中含 `50` 份长会话，总计 `798.46 MiB`、`212,826` 消息、`152,790` 工具调用，覆盖 `30` 个隔离 git 仓库与 `6,000` 个源码路径，`seed=42`），双方 **100% 完整入库**（`2,500 / 2,500`），采用高精度 `perf_counter()` 计时与 `/usr/bin/time -l` / `footprint -j` 采集内存。报告见 [`synthetic_realistic_report.md`](baselines/synthetic_scale/synthetic_realistic_report.md) 与 [`synthetic_realistic_summary.json`](baselines/synthetic_scale/synthetic_realistic_summary.json)。
>
> ```bash
> python3 scripts/bench/run_synthetic_scale_bench.py
> ```

| 场景 | `rsvu` P50 / P95 | `rsvu` 峰值内存 | `deja v0.25.5` P50 / P95 | `deja` 峰值内存 | 备注 |
| --- | ---: | ---: | ---: | ---: | --- |
| 首次全量建库 (`2,500` 会话 / `798.46 MiB`) | 320.97 s | **20.27 MiB**（DB `1,267.93 MiB`） | 50.46 s | 1,477.52 MiB（索引 `233.79 MiB` / `experience.gob` `10.1 MiB`） | `rsvu` 严格有界单写者全量 FTS5+动作建库（峰值低 **72.9×**），`deja` 多核并发 |
| `S1_search` 普通搜索 (`N=20`) | **63.92 / 123.69 ms** | **2.09 MiB** | 270.45 / 480.18 ms | 96.34 MiB | P50 延迟 **4.2×**，内存 **46.0×** |
| `S2_hook_cold` 冷钩子 (`N=20`) | **11.51 / 13.54 ms** | **2.91 MiB** | 103.02 / 105.31 ms | 94.92 MiB | P50 延迟 **9.0×**，内存 **32.7×** |
| `S2_hook_warm` 热钩子 (`N=20`) | **10.54 / 12.57 ms** | **1.99 MiB** | 82.23 / 86.60 ms | 49.14 MiB | P50 延迟 **7.8×**，内存 **24.8×** |
| `S3_cross_project` 跨项目隔离 (`N=20`) | **10.68 / 12.17 ms**（0 重载） | **1.99 MiB** | 103.38 / 107.52 ms | 94.28 MiB | P50 延迟 **9.7×**，内存 **47.5×** |
| `S4a_tail_append` `14.37 MiB` 长会话尾部追加 (`N=5`) | **65.56 / 68.43 ms** | **8.83 MiB** | 1,285.90 / 1,347.33 ms | 166.09 MiB | **19.6× 更快**，内存 **18.8×**（`ByteOffset` 断点续读 + 滑窗局部重算） |
| `S4b_new_session` 新增 `1.0 MiB` 会话 (`N=5`) | **346.44 / 352.49 ms** | **11.19 MiB** | 795.12 / 822.73 ms | 124.41 MiB | **2.3× 更快**，内存 **11.1×** |
| **16 路并发 MCP**（4 宿主 × 4 窗口，30s） | —（空闲 CPU `0.0%`） | **35.22 MiB**（Daemon `5.95` + 单转发 ≤ `1.86`） | —（空闲 CPU `0.0%`） | **586.82 MiB**（单路 ≤ `39.53`） | **内存 16.7×** |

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

### 1. 环境要求与源码编译

* **系统**：macOS（arm64 已全套实测；其他类 Unix 平台可编译但 FSEvents 与 `footprint` 遥测针对 macOS）
* **Rust 工具链**：`1.100.1`（见 [`rust-toolchain.toml`](rust-toolchain.toml)，2024 edition）

```bash
cargo build --release --locked
# 产出单二进制：./target/release/rsvu（约 6.0 MiB）
# 可选安装到 PATH：
install -m 0755 target/release/rsvu ~/.local/bin/rsvu
```

### 2. 初始化独立数据库与入库

```bash
DB=~/.local/share/rsvu/rsvu.db
RT=~/.local/state/rsvu

# 初始化数据库并运行 C 分配器 SQLITE_NOMEM 回滚自检
rsvu init-db --db "$DB"
rsvu self-check --db "$DB" --verify-nomem-guard

# 如无旧版 deja 规则，可显式迁移空规则集以解锁写入门禁
rsvu migrate-legacy-policy --db "$DB"

# 导入 Codex 历史会话目录（离线分段模式）
rsvu ingest-codex-dir --db "$DB" --dir ~/.codex/sessions --mode offline --require-migrated-policy

# 启动共享守护进程（baseline 内存档：16 MiB 页缓存 / 32 MiB 硬上限）
rsvu daemon --db "$DB" --runtime-dir "$RT" --require-migrated-policy --watch-codex-dir ~/.codex/sessions
```

### 3. 本地检索与证据追溯

```bash
# 搜索当前仓库相关决策与会话（JSON 输出）
rsvu search --runtime-dir "$RT" --cwd "$(pwd)" --host codex --session dev-1 --query "sqlite wal"

# 追溯证据原文
rsvu read-evidence --runtime-dir "$RT" --cwd "$(pwd)" --host codex --source-id <SOURCE_ID> --session <SESSION_ID> --evidence-offset <OFFSET>
```

---

## 从 `déjà vu` 迁移与一键回退

`rsvu` **强制隔离数据目录**，绝不修改、覆盖或反写 `~/.config/deja`、`~/.local/share/deja` 或 `~/.cache/deja*`。

```bash
DB=~/.local/share/rsvu/rsvu.db
RT=~/.local/state/rsvu
BIN="$(command -v rsvu)"

# 1. 核验存储物理隔离（若路径重叠会 fail-closed 拒绝继续）
rsvu check-isolation --db "$DB" --runtime-dir "$RT"

# 2. 只读盘点旧库资产（可恢复会话、无源文件的孤儿会话、个人笔记与排除规则）
rsvu inventory-legacy

# 3. 先行迁移排除规则与已遗忘会话墓碑（未迁移前拒绝入库和切换）
rsvu migrate-legacy-policy --db "$DB"

# 4. 导入旧版 notes.jsonl 与仓库记忆文件（存在时导入）
rsvu import-legacy-assets --db "$DB" --legacy-data-dir ~/.local/share/deja --require-migrated-policy

# 5. 构建 rsvu 本地索引（按需导入 Codex / Cursor / Claude / OpenCode）
rsvu ingest-codex-dir --db "$DB" --dir ~/.codex/sessions --require-migrated-policy

# 6. 单客户端备份 → 切换 → 单钩子互斥核验（支持 codex | cursor | claude-code | opencode）
rsvu cutover backup --client codex --client-dir ~/.codex --backup-dir "$RT/backups/codex"
rsvu cutover apply  --client codex --client-dir ~/.codex --backup-dir "$RT/backups/codex" \
  --db "$DB" --runtime-dir "$RT" --rsvu-bin "$BIN"
rsvu cutover check-single-hook --client codex --client-dir ~/.codex --expect-mode rsvu

# 7. 随时一键逐字节回退至 déjà vu
rsvu cutover rollback --client codex --client-dir ~/.codex --backup-dir "$RT/backups/codex"
rsvu cutover check-single-hook --client codex --client-dir ~/.codex --expect-mode legacy
```

* **孤儿历史只读兜底**：针对原始日志已删除、仅存留在旧版 `sessions.bin` 中的会话，可使用 [`scripts/migration/legacy_readonly_query.sh`](scripts/migration/legacy_readonly_query.sh) 在 APFS CoW 临时沙箱中只读查询旧版 `deja`，零污染风险。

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
