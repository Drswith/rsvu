# DRS-205 Single-Client Cursor / MCP / Hook `--release --locked` Report

- Generated at: `2026-12-15T21:51:50Z`
- MCP `rsvu_search` (N=30): P50 `0.488 ms`, P95 `0.66 ms` (< 80 ms)
- MCP `rsvu_read_evidence` (N=30): P50 `0.372 ms`, P95 `0.426 ms`
- CLI `rsvu search` E2E (N=25): P50 `7.969 ms`, P95 `8.539 ms` (< 80 ms)
- Peak Memory Footprint: daemon `5.297 MiB` + mcp-stdio `2.407 MiB` = `7.704 MiB` (< 50 MiB), CLI client `1.954 MiB`
- `hook-cursor` (`beforeSubmitPrompt`) -> MCP `rsvu_read_evidence` Parity: `True` (`8.012 ms`)
- All Gates Passed: `True`
