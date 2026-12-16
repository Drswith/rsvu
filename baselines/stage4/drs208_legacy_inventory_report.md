# DRS-208 Stage 4.1 Legacy Asset Inventory & Privacy Migration Acceptance Report

- Generated: `2026-12-16T02:25:57.393338+00:00`
- All gates passed: `True`

## 1. Real Machine Legacy Store Inventory (APFS CoW Clone, Live Store Read-Only)

| Metric | Value |
| --- | ---: |
| Total indexed sessions (`DJSESS01`) | 7078 |
| Recoverable sessions (raw source on disk) | 6802 |
| Orphan sessions (log-less, retained via CoW readonly fallback) | 276 |
| Personal notes (`notes.jsonl`) | 4 |
| Exclusion rules migrated | 1 |
| Tombstones migrated | 0 |
| `inventory-legacy` latency p50 / p95 (ms, N=20) | 40.0 / 70.0 |
| `inventory-legacy` peak footprint max (MiB) | 10.985 |

## 2. Orphan Sessions Breakdown by Harness

| Harness | Orphan Count |
| --- | ---: |
| `antigravity` | 1 |
| `codex` | 1 |
| `opencode` | 274 |

## 3. Acceptance Gates

| Gate | Result |
| --- | --- |
| `live_legacy_unchanged` | `PASS` |
| `cow_clone_inputs_unchanged` | `PASS` |
| `isolation_positive_passed` | `PASS` |
| `isolation_overlap_fail_closed` | `PASS` |
| `policy_migrated_locked` | `PASS` |
| `persisted_rules_match` | `PASS` |
| `persisted_tombstones_match` | `PASS` |
| `legacy_notes_imported_when_present` | `PASS` |
| `readonly_fallback_script_ok` | `PASS` |
