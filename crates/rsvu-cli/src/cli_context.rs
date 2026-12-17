//! Shared explicit-context, fallback DB resolution, and safe IPC routing helpers (`DRS-213`).

use std::ffi::OsString;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use rusqlite::Connection;

use rsvu_core::{RsvuError, SessionId, resolve_scope};
use rsvu_ingest::fts5_code_zh_callback;
use rsvu_ipc::{IpcClient, RequestContext};
use rsvu_storage::{CustomTokenizer, open_readonly_query_connection_with_tokenizer};

use crate::ipc_cmds::{connect_and_hello, resolve_socket_path};
use crate::query_cmds::{is_boolean_flag, parse_path_flag, parse_str_flag};

pub(crate) enum IpcAttemptOutcome<T> {
    Connected(T),
    TransportUnavailable(RsvuError),
}

pub(crate) fn resolve_cli_cwd(flags: &[OsString]) -> Result<PathBuf, RsvuError> {
    let cwd = match parse_path_flag(flags, "--cwd") {
        Some(p) => p,
        None => std::env::current_dir().map_err(|e| RsvuError::ScopeUnresolvable {
            path: PathBuf::from("."),
            reason: e.kind().to_string(),
        })?,
    };
    if !cwd.is_absolute() {
        return Err(RsvuError::InvalidDomainValue {
            field: "--cwd",
            reason: "--cwd must be an absolute path".to_owned(),
        });
    }
    let _ = resolve_scope(&cwd)?;
    Ok(cwd)
}

pub(crate) fn build_cli_request_context(
    flags: &[OsString],
    cwd: PathBuf,
) -> Result<RequestContext, RsvuError> {
    let host = parse_str_flag(flags, "--host")
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| "cli".to_owned());
    let session_id = match parse_str_flag(flags, "--session") {
        Some(raw) => SessionId::parse(&raw)?,
        None => SessionId::parse(&format!("cli-{}", std::process::id()))?,
    };
    Ok(RequestContext {
        cwd,
        host,
        session_id,
    })
}

pub(crate) fn has_explicit_ipc_target(flags: &[OsString]) -> bool {
    parse_path_flag(flags, "--socket").is_some()
        || parse_path_flag(flags, "--runtime-dir").is_some()
}

pub(crate) fn should_prefer_direct_db(flags: &[OsString]) -> bool {
    parse_path_flag(flags, "--db").is_some() && !has_explicit_ipc_target(flags)
}

pub(crate) fn resolve_fallback_db_path(flags: &[OsString]) -> Option<PathBuf> {
    if let Some(explicit) = parse_path_flag(flags, "--db") {
        return Some(explicit);
    }
    if let Some(env_db) = std::env::var_os("RSVU_DB").filter(|v| !v.is_empty()) {
        let p = PathBuf::from(env_db);
        if p.is_file() {
            return Some(p);
        }
    }
    if let Some(xdg) = std::env::var_os("XDG_DATA_HOME").filter(|v| !v.is_empty()) {
        let p = PathBuf::from(xdg).join("rsvu/rsvu.db");
        if p.is_file() {
            return Some(p);
        }
    }
    if let Some(home) = std::env::var_os("HOME").filter(|v| !v.is_empty()) {
        let p = crate::setup_paths::default_rsvu_db_under_home(&PathBuf::from(home));
        if p.is_file() {
            return Some(p);
        }
    }
    None
}

pub(crate) fn try_connect_cli_ipc(
    flags: &[OsString],
) -> Result<IpcAttemptOutcome<IpcClient>, RsvuError> {
    let socket_path = resolve_socket_path(flags)?;
    if !socket_path.exists() {
        return Ok(IpcAttemptOutcome::TransportUnavailable(
            RsvuError::Storage {
                category: "ipc_socket_missing",
                detail: "daemon socket does not exist".to_owned(),
            },
        ));
    }
    match connect_and_hello(flags) {
        Ok(client) => Ok(IpcAttemptOutcome::Connected(client)),
        Err(err) if is_ipc_transport_unavailable(&err) => {
            Ok(IpcAttemptOutcome::TransportUnavailable(err))
        }
        Err(err) => Err(err),
    }
}

pub(crate) fn allow_db_fallback(flags: &[OsString]) -> bool {
    !has_explicit_ipc_target(flags) || parse_path_flag(flags, "--db").is_some()
}

pub(crate) fn open_readonly_with_fts_tokenizer(db_path: &Path) -> Result<Connection, RsvuError> {
    if !db_path.is_file() {
        return Err(RsvuError::Storage {
            category: "db_missing",
            detail: format!("database does not exist at {}", db_path.display()),
        });
    }
    open_readonly_query_connection_with_tokenizer(
        db_path,
        4096,
        500,
        Some(CustomTokenizer {
            name: "rsvu_code_zh",
            callback: fts5_code_zh_callback,
        }),
    )
}

pub(crate) fn is_ipc_transport_unavailable(err: &RsvuError) -> bool {
    matches!(
        err,
        RsvuError::Storage {
            category: "ipc_connect" | "ipc_socket_missing",
            ..
        }
    )
}

pub(crate) fn current_unix_secs() -> i64 {
    i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_secs()),
    )
    .unwrap_or(0)
}

pub(crate) fn write_text_stdout(text: &str) -> Result<(), RsvuError> {
    let mut out = io::stdout().lock();
    out.write_all(text.as_bytes())
        .map_err(|e| RsvuError::Storage {
            category: "stdout_write",
            detail: e.kind().to_string(),
        })
}

pub(crate) fn parse_u32_flag(args: &[OsString], flag: &str) -> Option<u32> {
    parse_str_flag(args, flag).and_then(|s| s.parse::<u32>().ok())
}

pub(crate) fn parse_u64_flag(args: &[OsString], flag: &str) -> Option<u64> {
    parse_str_flag(args, flag).and_then(|s| s.parse::<u64>().ok())
}

pub(crate) fn parse_positional_args(args: &[OsString]) -> Result<Vec<String>, RsvuError> {
    let mut out = Vec::new();
    let mut i = 0_usize;
    let mut rest_are_positional = false;
    while i < args.len() {
        let Some(tok) = args[i].to_str() else {
            return Err(RsvuError::InvalidDomainValue {
                field: "args",
                reason: "CLI argument must be valid UTF-8".to_owned(),
            });
        };
        if rest_are_positional {
            out.push(tok.to_owned());
            i += 1;
            continue;
        }
        if tok == "--" {
            rest_are_positional = true;
            i += 1;
            continue;
        }
        if is_boolean_flag(tok) {
            i += 1;
        } else if tok.starts_with("--") {
            i += 2;
        } else {
            out.push(tok.to_owned());
            i += 1;
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn positional_scanner_skips_boolean_and_value_flags() -> Result<(), RsvuError> {
        let args: Vec<OsString> = [
            "cargo test",
            "--framed",
            "--harness",
            "codex",
            "--limit",
            "10",
            "--",
            "--literal",
        ]
        .into_iter()
        .map(OsString::from)
        .collect();
        let pos = parse_positional_args(&args)?;
        assert_eq!(pos, vec!["cargo test".to_owned(), "--literal".to_owned()]);
        Ok(())
    }

    #[test]
    fn flag_scanner_stops_at_positional_delimiter() {
        use crate::query_cmds::{has_flag, parse_path_flag, parse_str_flag};
        let args: Vec<OsString> = [
            "--cwd",
            "/tmp/repo",
            "--",
            "literal",
            "--all",
            "--global",
            "--db",
            "/tmp/other.db",
            "--host",
            "other",
        ]
        .into_iter()
        .map(OsString::from)
        .collect();
        assert_eq!(
            parse_path_flag(&args, "--cwd"),
            Some(PathBuf::from("/tmp/repo"))
        );
        assert_eq!(parse_path_flag(&args, "--db"), None);
        assert_eq!(parse_str_flag(&args, "--host"), None);
        assert!(!has_flag(&args, "--all"));
        assert!(!has_flag(&args, "--global"));
    }
}
