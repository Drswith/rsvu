# ADR-0001：项目定名 `rsvu`

- **状态**：已采纳（2026-12-14）
- **背景**：重构本地 Coding Agent 记忆系统 [`vshulcz/deja-vu`](https://github.com/vshulcz/deja-vu)（Go 实现），需确定具备辨识度、继承原项目语义且适合作为 CLI / Rust crate / GitHub 仓库名的名称。

---

## 1. 原项目命名溯源

`deja-vu` 源自法语 **déjà vu**（字面意为「已经见过」*already seen*，发音 `/de.ʒa.vy/`）：
- **déjà**：已经、曾经
- **vu**：看见（法语动词 *voir* 的过去分词）

这与工具的核心设计高度契合——不是在对话中凭空生成记忆，而是从本地磁盘已保存的历史会话中唤醒「曾经见过」的上下文、决策与解决方案（*"Fix it in Codex, and Claude Code remembers"*）。

---

## 2. 生态查重与易混淆项目排查

在定名前对 GitHub、crates.io 及原项目 Issues 进行了排查：

| 候选 / 相关项目 | 技术栈 | 与本项目关系 |
| --- | --- | --- |
| `vshulcz/deja-vu` | Go | 原项目（当前重构行为基线 `v0.25.5`） |
| `Auspicus/dejavu-rs` | Rust | 音频指纹识别算法重写，与 Agent Memory 无关 |
| `jnchen/code_dejavu` | Rust + Tauri + SvelteKit | 会话管理桌面应用，非原项目增量记忆引擎重构 |
| `maisonnat/the-crab-engram` | Rust | Engram 的 Rust 重写，非 `deja-vu` |

当时开源生态中尚无公开的 `deja-vu` Rust 重构实现。

---

## 3. 候选方案对比

| 候选名 | 构词与语义 | Rust 辨识度 | 原项目传承 | CLI 简洁度 | 综合评估 |
| --- | --- | --- | --- | --- | --- |
| **`rsvu`** | `rs`（Rust）+ `vu`（看见/既视感） | 高 | 高 | 4 字符，无重音、易输入 | **采纳**：直指 `deja-vu` 的 Rust 重构版，简洁不冗长 |
| `revu` | 法语 *revu*（再次见到） | 低 | 高 | 4 字符 | 若作为完全独立品牌更佳，但技术栈辨识度弱 |
| `deja-rs` | `deja` + `-rs` 后缀 | 高 | 极高 | 7 字符 | 略显常规后缀化 |
| `deja-vu-rs` | 直译后缀 | 高 | 极高 | 10 字符 | 命令与包名偏长，且 `dejavu-rs` 在生态中已被占用 |
| `souvenir` | 法语「记忆/回忆」 | 低 | 中 | 8 字符 | 偏独立新品牌，弱化了与 `deja-vu` 的直系关系 |

---

## 4. 最终决策

统一使用 **`rsvu`** 作为 GitHub 仓库名、Cargo Workspace 前缀与单二进制 CLI 命令名（*Rust-powered agent memory*）。
