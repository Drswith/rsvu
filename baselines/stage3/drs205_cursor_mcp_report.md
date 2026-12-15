# DRS-205 Single-Client Cursor / MCP / Hook `--release --locked` Report

- Generated at: `2026-12-15T22:27:31Z`
- MCP `rsvu_search` (N=30): P50 `0.422 ms`, P95 `0.571 ms` (< 80 ms)
- MCP `rsvu_read_evidence` (N=30): P50 `0.314 ms`, P95 `0.414 ms`
- CLI `rsvu search` E2E (N=25): P50 `8.219 ms`, P95 `9.428 ms` (< 80 ms)
- `footprint -j` Peak Physical Footprint: daemon `5.329 MiB` (5587376 B) + mcp-stdio `1.985 MiB` (2081176 B <= 2 MiB) = `7.313 MiB` (< 50 MiB), CLI client `1.969 MiB`
- `hook-cursor` (`beforeSubmitPrompt`) -> MCP `rsvu_read_evidence` Parity: `True` (`7.798 ms`)
- All Gates Passed: `True`
