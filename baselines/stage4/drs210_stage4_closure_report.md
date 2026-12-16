# DRS-210 阶段 4 试用准入硬红线验收、多客户端切换与结项归档报告

- **验收时间**：`2026-12-16T04:23:36.248434+00:00`
- **运行平台**：`macOS-27.2.1-arm64-arm-64bit-Mach-O`
- **全部门禁通过 (`all_gates_passed`)**：`True`

## 1. 阶段 4 五项试用准入硬红线核验（一票否决制，`rsvu daemon` IPC 实测）

| 硬红线 | 门禁要求 | 实测结果 | 状态 |
| --- | --- | --- | --- |
| 红线 1：显式确认决策 Top-5 召回率 | `100%` | `39/39` (`100.0%`)，总正样本 `43/43` | `PASS` |
| 红线 2：推翻/恢复零反向提醒 | `0` 反向提醒 | `13/13` 通过，`reversed_reminders=0` | `PASS` |
| 红线 3：跨项目/排除/遗忘/凭据零泄漏 | `0` 泄漏 | `12/12` 通过，`total_leaks=0` | `PASS` |
| 红线 4：证据链 100% 可追溯 | `100%` 命中原文+宿主+会话+时间戳 | 检查 `137` 条，`untraceable=0`，`read-evidence` 实查 `5` 条 | `PASS` |
| 红线 5：非空库分层负样本（`>=100`） | 误注入率 `<= 1%`，超时/错 `= 0` | `0/110` (`0.0%`)，`timeouts=0`，`errors=0` | `PASS` |

### 分层负样本分组计数（Red Line 5）

| 分层 (`sub_stratum`) | 样本数 | 误注入数 | 超时数 | 错误数 |
| --- | ---: | ---: | ---: | ---: |
| `lexical_near_miss` | 23 | 0 | 0 | 0 |
| `routine_unrelated` | 65 | 0 | 0 | 0 |
| `sibling_subpackage` | 22 | 0 | 0 | 0 |

## 2. 四客户端真实配置逐个切换与并行资源观测

| 指标 | 实测数值 | 目标阈值 |
| --- | ---: | --- |
| `rsvu daemon` (`baseline`) `phys_footprint` | 5.173 MiB | 共享单实例常驻 |
| 四端并发 `mcp-stdio` 单进程峰值 (`Codex/Cursor/OpenCode/Claude`) | 1.755 MiB ({'codex': 1.74, 'cursor': 1.755, 'opencode': 1.755, 'claude-code': 1.755}) | `<= 2.0 MiB` |
| 核心守护 + 4 路并发转发合计 `phys_footprint` | 12.178 MiB | `< 100 MiB` |
| 热查询阶段 DB+WAL 磁盘写入增量 | 0 B | `0 B`（热查询零写盘） |

| Hook 宿主（切换后真实配置命令，`N=20`） | 命中 | P50 / P95 (ms) | CPU P50 (ms) | 单进程峰值 (MiB) |
| --- | ---: | ---: | ---: | ---: |
| `codex` | 20/20 | 10.0 / 12.931 | 0.0 | 1.891 |
| `cursor` | 20/20 | 10.0 / 13.118 | 0.0 | 1.907 |
| `claude-code` | 20/20 | 10.0 / 13.302 | 0.0 | 1.891 |

## 3. 二期演进评估与人工准出后四端切换/回退手册

- **二期演进评估**：V1 纯本地 Rust + SQLite FTS5 + 滑窗归并在 4 宿主并发下内存合计 `12.178 MiB`、Hook 热查询最大 `P95 = 13.302 ms`、`110` 例负样本误注入 `0.0%`、跨项目泄漏 `0`；后续二期可按需平滑扩展语义/向量重排插件与 OpenCode 原生事件钩子，不影响现有 V1 存储契约与回退能力。
- **生产零变更保障**：演练前后四端生产配置与旧版 `~/.config|local/share|cache/deja` SHA-256 与 mtime 100% 一致；人工准出后可直接按序执行 `rsvu cutover backup/apply/check-single-hook --client <codex|cursor|claude-code|opencode>` 切换，或通过 `rsvu cutover rollback` 独立/全量回退。
