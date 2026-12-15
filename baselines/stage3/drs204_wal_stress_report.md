# DRS-204 外部活跃 WAL 数据库短事务只读分批同步压测报告

- **验收时间**：`2026-12-15T21:18:34Z`
- **总门禁状态**：`all_gates_passed=True`
- **运行平台**：`macOS-27.2.1-arm64-arm-64bit-Mach-O` (`arm64`)
- **冻结真值目录 SHA-256**：`unchanged=True` (`053431bbe41378f5b8ab1887c614497ebf5c025e3822198137459b7622b850cd`)

## 1. 活跃并发写入与 Checkpoint 实测汇总（`--release --locked`）

- **外部活跃 WAL 库规模**：`550.609 MiB`（`577355776 B`，共 `144500` 条记录，含 `4000` 条并发高频写入 + 每 `500` 条周期 WAL checkpoint）
- **漏读 / 重复 / 宿主写锁错误**：`missing=0`、`duplicate=0`、`writer_busy_errors=0`

| 指标 | 实测值 |
| --- | ---: |
| 外部单批读事务耗时 (P50 / P95 / Max) | 6.473 / 7.203 / 7.882 ms（共 `322` 次） |
| 宿主独立写入基线耗时 (P50 / P95) | 0.017 / 0.027 ms |
| 并发同步期间宿主写入耗时 (P50 / P95) | 0.016 / 0.026 ms |
| 宿主 `-wal` 峰值 / `TRUNCATE` 回收后体积 | 3.933 MiB / 0 B |
| SQLite 堆峰值 / `hard_heap_limit64` | 22.001 / 32.0 MiB |

## 2. 门禁核对

- [x] `ext_db_ge_500_mib` = `True`
- [x] `zero_missing_rows` = `True`
- [x] `zero_duplicate_rows` = `True`
- [x] `zero_writer_busy_errors` = `True`
- [x] `external_tx_p95_lt_50ms` = `True`
- [x] `wal_reclaimed_after_checkpoint` = `True`
- [x] `heap_within_hard_limit` = `True`
- [x] `frozen_sha_unchanged` = `True`
