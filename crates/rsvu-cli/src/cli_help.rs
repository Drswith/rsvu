//! Safe `--help` / `-h` / `--version` / `-V` output for `rsvu`, `setup` / `install`, `doctor`, and `cutover`.

use std::ffi::OsString;
use std::io::{self, Write};
use std::process::ExitCode;

use rsvu_core::RsvuError;

use crate::cli_context::write_text_stdout;
use crate::query_cmds::has_flag;

pub(crate) const ROOT_USAGE: &str = "usage: rsvu <init-db|self-check|bench-fts|check-isolation|inventory-legacy|migrate-legacy-policy|import-legacy-assets|cutover|doctor|setup|install|ingest-codex|ingest-codex-dir|ingest-claude-dir|ingest-cursor|ingest-claude|ingest-opencode|sync|recall|show|stats|note|promote|query-project|search|read-evidence|forget-session|hook-prompt|hook-codex|hook-cursor|hook-claude|hook-opencode|hook-grok|daemon|mcp-stdio> [options]";

pub(crate) fn has_help_flag(flags: &[OsString]) -> bool {
    has_flag(flags, "--help") || has_flag(flags, "-h")
}

pub(crate) fn write_root_version() -> ExitCode {
    let text = concat!("rsvu ", env!("CARGO_PKG_VERSION"), "\n");
    let mut out = io::stdout().lock();
    let _ = out.write_all(text.as_bytes());
    let _ = out.flush();
    ExitCode::SUCCESS
}

pub(crate) fn write_root_help() -> ExitCode {
    let text = format!(
        "{ROOT_USAGE}\n\n\
         Run `rsvu <setup|install|doctor|cutover> --help` for detailed options.\n\
         Run `rsvu --version` (or `-V`) to print the binary version.\n\
         Note: passing `--help` or `-h` never mutates databases or client configs.\n"
    );
    let mut out = io::stdout().lock();
    let _ = out.write_all(text.as_bytes());
    let _ = out.flush();
    ExitCode::SUCCESS
}

pub(crate) fn write_setup_help_for_verb(verb: &str) -> Result<(), RsvuError> {
    write_text_stdout(&format!(
        "usage: rsvu {verb} [options]\n\n\
         One-command host hooks, MCP server, and Coding-Agent Guidance installer (`rsvu setup` / `rsvu install`).\n\
         Zero-side-effect help: exits immediately without modifying configs, DB, or daemon.\n\n\
         Modes:\n\
           --dry-run                    Preview isolation, legacy migration, sync, hooks, and guidance without writing\n\
           --rollback                   Restore backed-up client configs & guidance files (SHA-256 verified)\n\
           --from-deja                  Migrate legacy deja exclusion rules, tombstones, notes, and repo memory\n\
           --skip-sync                  Skip source discovery and ingestion during setup\n\
           --no-guidance                Skip installing/updating host agent guidance (CLAUDE.md / AGENTS.md / .mdc)\n\
           --json                       Emit machine-readable JSON report\n\n\
         Client & path options:\n\
           --clients <CSV|all>          Comma-separated clients: codex,cursor,claude-code,opencode,grok (or all)\n\
           --client <NAME>              Select a single client (repeatable; aliases: claude, grok-build)\n\
           --home-dir <ABS_DIR>         Sandbox or override home directory\n\
           --db <ABS_PATH>              Override rsvu SQLite database path\n\
           --runtime-dir <ABS_DIR>      Override daemon runtime directory\n\
           --socket <ABS_PATH>          Override daemon Unix socket path\n\
           --backup-root <ABS_DIR>      Override cutover backup root directory\n\
           --rsvu-bin <ABS_PATH>        Override rsvu binary path written into client configs\n\
           --project-cwd <ABS_DIR>      Default project working directory for MCP entries\n\
           --memory-profile <NAME>      baseline | expanded\n\
           --codex-client-dir <ABS_DIR> Override Codex client config dir\n\
           --cursor-client-dir <ABS_DIR> Override Cursor client config dir\n\
           --claude-client-dir <ABS_DIR> Override Claude Code client config dir\n\
           --opencode-client-dir <ABS_DIR> Override OpenCode client config dir\n\
           --grok-client-dir <ABS_DIR>  Override Grok Build client config dir\n\
           -h, --help                   Show this help message and exit 0\n"
    ))
}

pub(crate) fn write_doctor_help() -> Result<(), RsvuError> {
    write_text_stdout(
        "usage: rsvu doctor [options]\n\n\
         Read-only diagnostics for host discovery, storage isolation, privacy migration, daemon, and client hooks/guidance.\n\n\
         Options:\n\
           --home-dir <ABS_DIR>         Sandbox or override home directory\n\
           --db <ABS_PATH>              Override rsvu SQLite database path\n\
           --runtime-dir <ABS_DIR>      Override daemon runtime directory\n\
           --socket <ABS_PATH>          Override daemon Unix socket path\n\
           --backup-root <ABS_DIR>      Override cutover backup root directory\n\
           --require-daemon             Treat absent or unreachable daemon as a critical failure\n\
           --strict                     Fail non-zero if any warnings are reported\n\
           --verify-nomem-guard         Verify SQLite C allocator NOMEM rollback guard\n\
           --memory-profile <NAME>      baseline | expanded\n\
           --codex-client-dir <ABS_DIR> Override Codex client config dir\n\
           --cursor-client-dir <ABS_DIR> Override Cursor client config dir\n\
           --claude-client-dir <ABS_DIR> Override Claude Code client config dir\n\
           --opencode-client-dir <ABS_DIR> Override OpenCode client config dir\n\
           --grok-client-dir <ABS_DIR>  Override Grok Build client config dir\n\
           --json                       Emit machine-readable JSON report\n\
           -h, --help                   Show this help message and exit 0\n",
    )
}

pub(crate) fn write_cutover_help() -> Result<(), RsvuError> {
    write_text_stdout(
        "usage: rsvu cutover <backup|check-single-hook|apply|rollback> [options]\n\n\
         Atomic, SHA-256 verified per-client cutover and rollback.\n\n\
         Actions:\n\
           backup                       Back up managed files and write manifest.sha256.json\n\
           check-single-hook            Audit single-hook exclusivity (legacy vs rsvu)\n\
           apply                        Atomically switch client configs to rsvu\n\
           rollback                     Restore original client configs from verified backup\n\n\
         Common options:\n\
           --client <NAME>              codex | cursor | claude-code | opencode | grok (aliases: claude, grok-build)\n\
           --client-dir <ABS_DIR>       Target client configuration directory\n\
           --backup-dir <ABS_DIR>       Per-client backup directory\n\
           --db <ABS_PATH>              rsvu SQLite database path (apply)\n\
           --runtime-dir <ABS_DIR>      rsvu daemon runtime directory (apply)\n\
           --rsvu-bin <ABS_PATH>        rsvu executable path (apply)\n\
           --with-guidance              Include host agent guidance file in backup/apply\n\
           --overwrite-backup           Replace existing backup manifest (backup)\n\
           -h, --help                   Show this help message and exit 0\n",
    )
}
