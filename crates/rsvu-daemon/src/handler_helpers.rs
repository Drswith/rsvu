//! Protocol version negotiation, sanitized error mapping, and slow-query test hook helpers.

use rsvu_core::RsvuError;
use rsvu_ipc::{IpcError, IpcErrorCode, IpcResponse, RequestContext, SearchScopeMode};
use rsvu_storage::{StoragePool, read_privacy_migration_state};

use crate::config::DaemonConfig;

pub(crate) fn handle_server_policy_info(config: &DaemonConfig, pool: &StoragePool) -> IpcResponse {
    let db_path = std::fs::canonicalize(&config.db_path)
        .unwrap_or_else(|_| config.db_path.clone())
        .to_string_lossy()
        .into_owned();
    let policy_migrated = pool
        .with_reader(read_privacy_migration_state)
        .map(|s| s.policy_migrated)
        .unwrap_or(false);
    IpcResponse::ServerPolicyInfo {
        db_path,
        require_migrated_policy: config.require_migrated_policy,
        policy_migrated,
    }
}

pub(crate) fn handle_hello(
    server_version: &str,
    min_supported: u32,
    max_supported: u32,
    client_min: u32,
    client_max: u32,
) -> IpcResponse {
    if max_supported < min_supported || client_max < min_supported || client_min > max_supported {
        return IpcResponse::Error(IpcError {
            code: IpcErrorCode::ProtocolMismatch,
            message: format!(
                "supported protocol {min_supported}..={max_supported}, client requested {client_min}..={client_max}"
            ),
        });
    }
    IpcResponse::HelloAck {
        server_version: server_version.to_owned(),
        protocol_version: max_supported.min(client_max),
        server_pid: std::process::id(),
    }
}

pub(crate) fn run_slow_query_hook(
    conn: &rusqlite::Connection,
    steps: Option<u64>,
    query: &str,
) -> Result<(), RsvuError> {
    if let Some(steps_u64) = steps
        && query == "__rsvu_test_slow_query__"
    {
        let mut st = conn
            .prepare(
                "WITH RECURSIVE cnt(x) AS (
                     SELECT 1
                     UNION ALL
                     SELECT x + 1 FROM cnt WHERE x < ?1
                 )
                 SELECT SUM(x) FROM cnt",
            )
            .map_err(|e| RsvuError::Storage {
                category: "slow_hook_prep",
                detail: e.to_string(),
            })?;
        let steps_i64 = i64::try_from(steps_u64).unwrap_or(i64::MAX);
        let _: Option<i64> = st.query_row([steps_i64], |r| r.get(0)).map_err(|e| {
            if matches!(
                e,
                rusqlite::Error::SqliteFailure(
                    rusqlite::ffi::Error {
                        code: rusqlite::ErrorCode::OperationInterrupted,
                        ..
                    },
                    _
                )
            ) {
                RsvuError::Cancelled
            } else {
                RsvuError::Storage {
                    category: "slow_hook_exec",
                    detail: e.to_string(),
                }
            }
        })?;
    }
    Ok(())
}

pub(crate) const fn error_tag(code: IpcErrorCode) -> &'static str {
    match code {
        IpcErrorCode::MissingContext => "missing_context",
        IpcErrorCode::UnauthorizedCrossProject => "unauthorized_cross_project",
        IpcErrorCode::ProtocolMismatch => "protocol_mismatch",
        IpcErrorCode::PayloadTooLarge => "payload_too_large",
        IpcErrorCode::QueueFull => "queue_full",
        IpcErrorCode::Draining => "draining",
        IpcErrorCode::Cancelled => "cancelled",
        IpcErrorCode::Busy => "busy",
        IpcErrorCode::InvalidRequest => "invalid_request",
        IpcErrorCode::NotFound => "not_found",
        IpcErrorCode::Internal => "internal",
    }
}

pub(crate) fn map_rsvu_error(err: RsvuError) -> IpcError {
    match err {
        RsvuError::Cancelled => IpcError {
            code: IpcErrorCode::Cancelled,
            message: "request cancelled".to_owned(),
        },
        RsvuError::SqliteBusy => IpcError {
            code: IpcErrorCode::Busy,
            message: "reader pool busy".to_owned(),
        },
        RsvuError::ScopeAccessDenied { .. } | RsvuError::ScopeUnresolvable { .. } => IpcError {
            code: IpcErrorCode::MissingContext,
            message: "target cwd could not be safely resolved".to_owned(),
        },
        RsvuError::InvalidDomainValue { field, .. } => IpcError {
            code: IpcErrorCode::InvalidRequest,
            message: format!("invalid domain field '{field}'"),
        },
        RsvuError::UnauthorizedCrossProject { .. } => IpcError {
            code: IpcErrorCode::UnauthorizedCrossProject,
            message: "cross-project access denied without explicit authorization".to_owned(),
        },
        RsvuError::NotFound { resource } => IpcError {
            code: IpcErrorCode::NotFound,
            message: format!("requested {resource} was not found"),
        },
        RsvuError::ProtocolMismatch { .. } => IpcError {
            code: IpcErrorCode::ProtocolMismatch,
            message: "IPC protocol version incompatible".to_owned(),
        },
        RsvuError::Storage {
            category: "privacy_excluded",
            ..
        } => IpcError {
            code: IpcErrorCode::InvalidRequest,
            message: "note rejected by active privacy exclusion policy".to_owned(),
        },
        _ => IpcError {
            code: IpcErrorCode::Internal,
            message: "internal daemon error".to_owned(),
        },
    }
}

pub(crate) fn authorize_scope_cwds(
    allow_cross_project_queries: bool,
    ctx: &RequestContext,
    scope_mode: &SearchScopeMode,
) -> Result<Vec<std::path::PathBuf>, IpcError> {
    match scope_mode {
        SearchScopeMode::CurrentProject => Ok(vec![ctx.cwd.clone()]),
        SearchScopeMode::CrossProject {
            allow_cross_project,
            target_cwds,
        } => {
            if !allow_cross_project_queries || !*allow_cross_project {
                return Err(IpcError {
                    code: IpcErrorCode::UnauthorizedCrossProject,
                    message:
                        "cross-project search requires explicit server and request authorization"
                            .to_owned(),
                });
            }
            if target_cwds.is_empty() || target_cwds.iter().any(|p| !p.is_absolute()) {
                return Err(IpcError {
                    code: IpcErrorCode::InvalidRequest,
                    message: "cross-project search requires non-empty absolute target_cwds"
                        .to_owned(),
                });
            }
            Ok(target_cwds.clone())
        }
    }
}
