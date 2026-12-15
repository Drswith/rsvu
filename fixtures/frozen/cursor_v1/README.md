# `fixtures/frozen/cursor_v1` — Independent Cursor Adapter, MCP & Hook Differential Corpus (`DRS-205`)

Strictly read-only frozen fixture corpus independent of Codex `fixtures/frozen/v1/`.

- `sources/cursor_dataset.json`: Deterministic `cursorDiskKV` phase-1 initial dataset and phase-2 incremental append, edit-update, deletion, exclusion (`.ssh`), and secret-redaction inputs.
- `oracles/mcp_protocol_cases.json`: Differential protocol test vectors for `rsvu_search`, `rsvu_project_context`, `rsvu_read_evidence`, `rsvu_hook_prompt`, unauthorized cross-project rejection, invalid params, and authorized cross-project lookup.
- `oracles/cursor_hook_cases.json`: Input/output differential contract cases for Cursor IDE hooks (`beforeSubmitPrompt`, `preToolUse`, `beforeShellExecution`, `postToolUse`, malformed JSON, missing cwd, timeout fail-open).
- `SHA256SUMS` & `manifest.sha256.json`: Cryptographic integrity manifest verified by `scripts/frozen/verify_frozen_cursor_v1.sh`.
