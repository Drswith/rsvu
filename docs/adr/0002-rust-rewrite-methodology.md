# ADR-0002：Rust 渐进重构方法论与 Agent 执行规范

- **状态**：已采纳（2026-12-15）
- **背景**：为确保从 Go (`déjà vu v0.25.5`) 向 Rust (`rsvu`) 重构时兼顾行为可验证性、代码惯用性（idiomatic Rust）与资源硬指标，结合业界成熟复盘与本项目的本地 I/O + SQLite 检索特征，制定本工程方法论。

---

## 1. 核心参考基准

| 参考资料 | 采纳要素 |
| --- | --- |
| **Vercel · [Turborepo Go → Rust 迁移复盘](https://vercel.com/blog/finishing-turborepos-migration-from-go-to-rust)** | 先保行为契约与差分对比、早打通真实构建发布链路、再逐步扩大模块迁移范围 |
| **Microsoft · [Pragmatic Rust Guidelines](https://microsoft.github.io/rust-guidelines/)** (`M-RUST-SHAPED`) | 对外兼容行为，对内按所有权、强类型 Newtype、错误枚举与生命周期重塑数据结构；严禁同义反复测试 |
| **Rust API Guidelines & Apollo Rust Handbook** | 显式类型区分 ID/游标、集中处理边界错误、Clippy 零警告门禁 |
| **Google · [`migrate-to-rust` Workflow](https://github.com/google/skills/blob/main/skills/developers/migrate-to-rust/SKILL.md)** | 「契约核对 → 最小垂直切片 → 有上限自愈循环 → 同口径测量」四步闭环（针对本项目裁剪掉不必要的 SoA/SIMD 与首轮 PGO） |

---

## 2. 七项关键迁移原则

1. **先把动机量化为可验收指标**
   - 明确区分语言运行时开销与数据结构/架构瓶颈（例如整库 Gob 编解码与全局 mtime 失效 vs 流式 `ByteOffset` 与 SQLite WAL 作用域失效），将内存、延迟与扫描行数落成红线。
2. **优先选择边界清晰的最小垂直切片**
   - 从单一历史源（Codex JSONL）→ SQLite FTS5 → 前缀冻结滑窗提取 → `hook-prompt` 闭环起步，再扩展共享 `daemon` 与多宿主适配器。
3. **尽早产出真实 Release 单二进制**
   - 从第一阶段起即在隔离环境中验证静态链接、SQLite C 编译特性（FTS5、`SQLITE_ENABLE_MEMORY_MANAGEMENT`）与回退路径，避免最后集成阶段暴露打包问题。
4. **把旧版行为冻结为可执行差分基线**
   - 冻结公开正负样本、SHA-256 校验与已知误判断言清单；发现旧版 bug 时登记为明确的行为变更，不把历史缺陷固化为兼容包袱；严禁复制被测逻辑生成“预期输出”。
5. **保持外部契约，重塑内部所有权 (`M-RUST-SHAPED`)**
   - 不将 Go 版全局可变状态直译为 `Arc<Mutex<GlobalState>>`；使用 `RepoId` / `WorktreeId` / `ByteOffset` / `TurnSeq` / `TopicKey` 等强类型 Newtype，优先短生命周期借用与流式分批处理。
6. **物理隔离安全核心与底层 FFI 边界**
   - 业务与解析核心声明 `#![forbid(unsafe_code)]`；OS 系统调用优先走 `rustix`；确需 C FFI（如 `sqlite3_hard_heap_limit64` 与自定义 FTS5 分词器）收敛至独立 crate，并逐块附带 `// SAFETY:` 证明。
7. **全链路静态门禁与可回退交付**
   - 每次提交前必须零警告通过 `cargo fmt`、`cargo clippy -D warnings`、`cargo doc -D warnings` 与 debug/release `cargo test`；新旧数据目录严格物理隔离，支持逐客户端一键回退。

---

## 3. 编码 Agent 执行协议摘要

面向参与本仓库开发的编码 Agent，将上述原则落地为标准约束（完整细则见仓库根目录 [`AGENTS.md`](../../AGENTS.md)）：

- 每次改动前先核对契约、Schema 与只读基准；
- 同类故障修复连续尝试最多 5 轮即熔断汇报，严禁通过删减测试或放宽阈值绕过门禁；
- 所有性能结论必须在 `--release --locked` 下多次采样，如实披露口径、样本数与回退验证。
