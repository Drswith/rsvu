# DRS-205 Single-Client Cursor / MCP / Hook `--release --locked` Report

- Generated at: `2026-12-15T22:07:12Z`
- MCP `rsvu_search` (N=30): P50 `0.4 ms`, P95 `0.564 ms` (< 80 ms)
- MCP `rsvu_read_evidence` (N=30): P50 `0.316 ms`, P95 `0.438 ms`
- CLI `rsvu search` E2E (N=25): P50 `8.133 ms`, P95 `8.775 ms` (< 80 ms)
- `footprint -j` Peak Physical Footprint: daemon `5.485 MiB` (5751216 B) + mcp-stdio `1.954 MiB` (2048408 B <= 2 MiB) = `7.438 MiB` (< 50 MiB), CLI client `1.969 MiB`
- `hook-cursor` (`beforeSubmitPrompt`) -> MCP `rsvu_read_evidence` Parity: `True` (`8.338 ms`)
- All Gates Passed: `True`
