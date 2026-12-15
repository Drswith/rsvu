本文件定义 `rsvu`（用 Rust 重构 `déjà vu` 本地记忆系统，对照基线 `v0.25.5`）的强制工程守则与编码 Agent 执行协议，适用于所有人工提交及 Codex、Claude Code、Cursor、OpenCode 等 Agent 任务。

本守则结合 `DRS-193`（第三版定稿方案）、Vercel Turborepo 渐进迁移复盘、Microsoft Pragmatic Rust Guidelines（`M-RUST-SHAPED`）、Rust API Guidelines、Apollo Rust Best Practices，以及按本地 I/O 与检索负载裁剪后的 Google `migrate-to-rust` 工作流制定。

---

## 1. 架构红线与外部契约（Hard Architecture Invariants）

1. **单二进制尽早分流与进程内存预算**
   * `rsvu` 保持单二进制交付，在 `main` 入口最前端按子命令/模式分流。
   * `stdio` MCP 薄转发分支**严禁**初始化 Tokio 异步运行时、正则自动机或 SQLite 连接；仅允许使用标准库同步原语、`UnixStream` 与 `poll(2)`（优先经安全封装库调用）收发 JSON-RPC 行帧，单转发进程 macOS `physical footprint` 预算控制在 `1.5–2 MiB`。
2. **显式请求上下文与作用域隔离**
   * 所有 IPC、CLI 与 Hook 请求必须显式携带工作目录、宿主标识与会话 ID，**严禁**使用核心守护进程自身的 `current_dir()` 推断所属项目。
   * 默认检索严格限制在当前 `(RepoId, WorktreeId)` 作用域内（同仓 Worktree 仅共享显式确认的仓库级决策，局部会话与算法候选隔离），跨项目查询必须显式指定。
3. **宿主保护与快速失败降级**
   * 共享服务不可用、锁竞争或超时时，`hook-prompt` 必须在宿主超时前立即返回空上下文，**严禁**在单次 Hook 调用内触发全量建库；CLI 与 MCP 返回可诊断的结构化错误。
4. **独立目录与隐私脱敏红线**
   * 新旧系统使用完全独立的数据目录，**严禁**覆盖、修改或反写旧版 `déjà vu` 索引库。
   * 任何历史记录落盘前必须先执行路径排除与脱敏管线；日志与诊断输出仅允许记录计数、耗时和错误类别，**严禁**输出原始会话正文或敏感凭据。

---

## 2. Workspace 安全边界与模块规模（Safety & Module Boundaries）

1. **纯安全核心与底层 FFI 物理隔离**
   * **纯安全业务层**（领域类型、JSONL 流式解析、`aho-corasick + RegexSet` 脱敏、经验提取、主题归并、缓存与版本校验）：必须在 Crate 或顶层模块根部声明 `#![forbid(unsafe_code)]`。
   * **系统与 SQLite FFI 边界层**：
     * OS 级调用（`poll(2)`、文件锁、`O_NONBLOCK`）优先采用 `rustix` 等成熟安全封装，避免手写裸 `libc` `unsafe`。
     * 确需 C FFI 的位置（仅限 `sqlite3_hard_heap_limit64`、`sqlite3_soft_heap_limit64` 设置回读与自定义 FTS5 Tokenizer 注册回调）必须收敛在独立边界子模块中，启用 `#![deny(unsafe_code)]` 与 `#[deny(clippy::undocumented_unsafe_blocks)]`。
     * 每个局部 `#[allow(unsafe_code)]` 块上方必须写明 `// SAFETY:` 注释，逐条说明前置不变量、指针有效性、生命周期与线程安全依据。
2. **单文件规模上限**
   * 单个 `.rs` 源文件目标控制在 `≤ 400` 行（硬上限 `500` 行，不含独立测试夹具）；超出时必须按职责拆分子模块，禁止将解析、SQLite 事务与归并逻辑堆砌进巨型单文件。

---

## 3. 惯用 Rust 设计规范（`M-RUST-SHAPED`）

1. **对外保行为契约，对内重塑数据所有权**
   * 禁止将 Go 版的整库序列化对象或全局可变字典直译为 `Arc<Mutex<GlobalState>>`。
   * 解析与索引管线必须按批次流式推进，优先短生命周期借用（`&str` / `&[u8]`），避免驻留整库对象和长生命周期大文本副本。
2. **强类型领域标识（Newtype）与 *Parse, Don't Validate***
   * 跨模块签名禁止裸传 `String`、`i64`、`u64`、`usize` 表达业务 ID、序号或游标。必须定义并使用强类型 Newtype：
     `RepoId`、`WorktreeId`、`SourceId`、`SessionId`、`MessageId`、`ByteOffset`、`TurnSeq`、`ProjectVersion`、`TopicKey`、`RuleVersion`、`QueryFingerprint`。
   * 目录作用域在入口一次性规范化解析：由 `git-common-dir` 派生 `RepoId`、工作树根目录派生 `WorktreeId`、Monorepo 子目录提取相对路径作为加权项；非 Git 目录回退为同值；路径无法解析或无权限时拒绝扩大召回范围。
3. **可判别错误枚举与零 Panic 生产路径**
   * 库模块使用 `thiserror` 定义结构化错误枚举，显式区分可恢复状态（如 `SqliteBusy`、`SqliteNoMem`、`IncompleteLine`、`ProtocolMismatch`、`Cancelled`），禁止用不透明字符串吞掉错误类别。
   * 非测试代码强制开启以下 Clippy 门禁：
     `clippy::unwrap_used = "deny"`、`clippy::expect_used = "deny"`、`clippy::panic = "deny"`、`clippy::todo = "deny"`、`clippy::dbg_macro = "deny"`。
   * 转发进程将 `stdin`/`stdout` 设为非阻塞时，向 `stderr` 写退出诊断日志必须处理 `WouldBlock` 重试，防范宿主令 `stdout` 与 `stderr` 共享同一内核 Open File Description 导致日志截断。

---

## 4. 验证熔炉：差分测试、`proptest` 与只读真值（Verification Crucible）

1. **禁止同义反复测试（No Tautological Oracles）**
   * 严禁在测试代码中调用或复制被测实现逻辑来生成“预期输出”。
   * 合法的测试预期真值仅限三类：(1) `DRS-194` 冻结的 `déjà vu v0.25.5` 基线输出；(2) 人工独立标注的正负样本与旧版已知误判断言清单；(3) 跨尺度与跨路径状态不变量。
2. **基准数据与验收阈值严格只读**
   * 阶段 0 冻结的输入快照、SHA-256 校验清单、已知误判断言及 `≥ 100` 例非空库分层负样本目录对实现任务**严格只读**。
   * **严禁**修改冻结样本、篡改预期断言、放宽召回/性能阈值、添加 `#[ignore]` 或通过关闭经验提取/返回空结果换取测试通过。
3. **三类核心路径强制接入** `proptest` **属性测试**
   * **流式续读分块不变量**：对任意合法或尾部半行截断的 JSONL 字节流，按随机步长（`1..=4096` 字节）分块输入续读器，最终落库消息集合与 `ByteOffset` 游标必须与一次性整文件读取严格一致。
   * **分词器安全与 UTF-8 边界不变量**：对任意随机 UTF-8 字符串（含双字中文、中英混排、`snake_case`、`camelCase`、文件路径、Emoji 及控制字符），自定义 FTS5 分词器必须零 Panic，且输出的所有字节偏移区间严格位于原串合法 UTF-8 字符边界上。
   * **前缀冻结滑窗等价不变量**：在未触发超预算降级的前提下，对随机生成的多轮候选追加、方案放弃与恢复序列，“前缀冻结 + 尾部滑窗重算 + 跨窗口 `TopicKey` 归并”产出的生效决策集合必须与全量重算完全一致。
4. **故障注入与复杂度不变量必测**
   * 必须包含人工注入 `SQLITE_NOMEM` 后的事务回滚与缩批重试单测、事务中途崩溃后的重放幂等测试，以及 2x/5x 无关历史扩充下的零全库扫描审计测试。

---

## 5. 裁剪版 `migrate-to-rust` Agent 执行协议（Agent Workflow）

1. **标准四步执行循环**
   * **Step 1 · 契约与边界核对**：动手前阅读当前子任务说明、关联 Schema 与只读测试清单，明确哪些行为必须与 `v0.25.5` 等价、哪些属于登记在册的旧版误判修复。
   * **Step 2 · 最小垂直切片与尽早实装（Vercel 准则）**：从阶段 1 起即产出真实 `--release` 单二进制，在隔离临时目录中通过真实子进程调用验证打包、macOS 链接与 SQLite 编译特性（FTS5、`SQLITE_ENABLE_MEMORY_MANAGEMENT`），不等到全部写完再测交付链路。
   * **Step 3 · 有上限的自愈循环（Bounded** `test_heal`**，最多 5 轮）**：当编译、属性测试或新旧差分测试失败时，定位**首个分叉点**（样本标识、预期值、实际值、分叉模块），执行最小针对性修复并记录本轮失败摘要。同一问题连续尝试满 **5 轮**仍未收敛时，必须**立即熔断停止**，保留复现命令与分叉报告请求人工介入，严禁循环盲改或弱化断言。
   * **Step 4 · 同口径性能与审计度量（**`parity & measure`**）**：功能与差分全部通过后，使用 `--release --locked` 构建按 `DRS-193` 第 6 节方法测量（每组 `≥ 20` 次），如实记录耗时中位数/P95、`physical footprint` 峰值、CPU 时间、磁盘写入量及 `cache_reloads_by_project` / `experience_rows_scanned` 审计计数。
2. **针对** `rsvu` **的显式裁剪项（无需执行）**
   * **不强推** `SoA` **/ 手工** `SIMD`：`rsvu` 属于磁盘 I/O、文本脱敏与 SQLite 事务工作负载，不为凑形式把清晰的业务结构改写为 `Struct-of-Arrays` 或手写 SIMD 内核。
   * **不使用浮点近似容差 $\epsilon$**：文本脱敏结果、版本号、扫描行计数与原始证据定位均按确定性契约精确断言（Top-5 弱置信度候选仅在证据相关性等价时允许小幅换位）。
   * **首轮不强制 LLVM PGO 与 HTML 海报**：阶段 1–2 不引入 `llvm-profdata` 双阶段构建，遥测结果以结构化 JSON / Markdown 表格归档即可。
   * **保留阶段人工准出门禁**：每个阶段完成后必须核对验收清单并由人工确认准出，禁止跨阶段无停顿自动改写生产客户端配置。

---

## 6. 工具链锁定与 CI 静态门禁（Toolchain & CI Gates）

仓库根目录必须维护 `rust-toolchain.toml` 并提交 `Cargo.lock`。所有公共核心类型与提取/分词入口需提供可编译的 `rustdoc` 示例。

每次提交及子任务准出前，必须零警告通过以下全部门禁命令：

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
cargo test --workspace --release --locked
cargo doc --workspace --no-deps --locked
```

每次子任务完成报告必须明确列出：

1. 实际运行通过的验证命令、属性测试与差分样本统计；
2. 任何与旧版 `v0.25.5` 的行为差异说明及对应断言依据；
3. `--release` 构建下的延迟（中位数 / P95）、内存峰值与读取审计计数；
4. 剩余风险、未决事项及回退至旧版配置的操作验证。
