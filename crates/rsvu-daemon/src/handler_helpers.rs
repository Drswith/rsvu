//! Protocol version negotiation, sanitized error mapping, and slow-query test hook helpers.

use rsvu_core::RsvuError;
use rsvu_ipc::{
    IPC_PROTOCOL_VERSION, IpcError, IpcErrorCode, IpcResponse, MIN_COMPAT_PROTOCOL_VERSION,
};

pub(crate) fn handle_hello(min_protocol: u32, max_protocol: u32) -> IpcResponse {
    if max_protocol < MIN_COMPAT_PROTOCOL_VERSION || min_protocol > IPC_PROTOCOL_VERSION {
        return IpcResponse::Error(IpcError {
            code: IpcErrorCode::ProtocolMismatch,
            message: format!(
                "supported protocol {MIN_COMPAT_PROTOCOL_VERSION}..={IPC_PROTOCOL_VERSION}, client requested {min_protocol}..={max_protocol}"
            ),
        });
    }
    IpcResponse::HelloAck {
        server_version: env!("CARGO_PKG_VERSION").to_owned(),
        protocol_version: IPC_PROTOCOL_VERSION.min(max_protocol),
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
        RsvuError::ProtocolMismatch { .. } => IpcError {
            code: IpcErrorCode::ProtocolMismatch,
            message: "IPC protocol version incompatible".to_owned(),
        },
        _ => IpcError {
            code: IpcErrorCode::Internal,
            message: "internal daemon error".to_owned(),
        },
    }
}
