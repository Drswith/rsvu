# DRS-209 Stage 4.2 Canary Cutover & Verified Rollback Rehearsal Report

- Generated: `2026-12-16T03:53:52.098948+00:00`
- All gates passed: `True`

## 1. Real Codex Session Segmented Build & Sandbox Canary Telemetry

| Metric | Observed Value | Budget / Contract |
| --- | ---: | --- |
| Real `~/.codex/sessions` discovered | 388 | Read-only source |
| Selected segmented build batch | 12 files | `segment_turns=32` |
| Skipped unresolvable scopes (deleted workdirs) | 0 | Fail-closed scope guard |
| Ingest peak memory footprint | 14.891 MiB | `< 200 MiB` |
| SQLite `hard_heap_limit64` | 33554432 B | Verified via `self-check` |
| `hook-codex` latency p50 / p95 (N=20) | 10.0 / 10.0 ms | Warm IPC query |
| `hook-codex` decision hit count | 20 / 20 | `100%` |
| `daemon` physical footprint | 5.035 MiB | Resident daemon |
| `mcp-stdio` physical footprint | 1.755 MiB | `1.5–2 MiB` budget |
| Max `cache_reloads_by_project` (total / warm delta) | 0 / 0 | `0` cache reloads on warm path |

## 2. Acceptance Gates

| Gate | Result |
| --- | --- |
| `live_codex_configs_unchanged` | `PASS` |
| `live_legacy_store_unchanged` | `PASS` |
| `cow_clone_unchanged` | `PASS` |
| `isolation_passed` | `PASS` |
| `privacy_migration_locked` | `PASS` |
| `ingest_codex_dir_under_200_mib` | `PASS` |
| `sqlite_hard_heap_limit_enforced` | `PASS` |
| `backup_manifest_created` | `PASS` |
| `cutover_apply_single_hook_rsvu` | `PASS` |
| `codex_toml_valid_and_non_deja_preserved` | `PASS` |
| `dual_hook_fail_closed_blocked` | `PASS` |
| `live_hook_codex_all_20_hits` | `PASS` |
| `warm_cache_reloads_delta_zero` | `PASS` |
| `live_mcp_stdio_recall_ok` | `PASS` |
| `mcp_stdio_footprint_under_2_mib` | `PASS` |
| `rollback_byte_exact_and_legacy_only` | `PASS` |
| `legacy_v0255_recall_ok` | `PASS` |

## 3. Manual Production Cutover & Rollback Runbook (Human Gate Approved Only)

```bash
# 1. Initialize isolated rsvu storage & migrate legacy privacy rules
rsvu check-isolation --db ~/.local/share/rsvu/rsvu.db --runtime-dir ~/.local/state/rsvu
rsvu migrate-legacy-policy --db ~/.local/share/rsvu/rsvu.db
rsvu ingest-codex-dir --db ~/.local/share/rsvu/rsvu.db --dir ~/.codex/sessions --require-migrated-policy

# 2. Backup Codex config & verify single-hook canary switch
rsvu cutover backup --client codex --client-dir ~/.codex --backup-dir ~/.local/state/rsvu/backups/codex
rsvu cutover apply --client codex --client-dir ~/.codex --backup-dir ~/.local/state/rsvu/backups/codex --db ~/.local/share/rsvu/rsvu.db --runtime-dir ~/.local/state/rsvu --rsvu-bin $(command -v rsvu)
rsvu cutover check-single-hook --client codex --client-dir ~/.codex --expect-mode rsvu

# 3. Instant verified one-click rollback to deja v0.25.5
rsvu cutover rollback --client codex --client-dir ~/.codex --backup-dir ~/.local/state/rsvu/backups/codex
rsvu cutover check-single-hook --client codex --client-dir ~/.codex --expect-mode legacy
```
