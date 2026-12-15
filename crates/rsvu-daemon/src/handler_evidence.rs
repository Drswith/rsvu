//! Scoped, cancellable evidence deep-read IPC handler (`DRS-205`).

use std::sync::atomic::Ordering;
use std::time::Duration;

use rsvu_core::{ByteOffset, RsvuError, SessionId, SourceId, resolve_scope};
use rsvu_experience::{EvidenceReadRequest, read_evidence_with_conn};
use rsvu_ipc::{IpcError, IpcErrorCode, IpcResponse, IpcResponseEnvelope, RequestContext};

use crate::config::SanitizedLogRecord;
use crate::handler::HandlerState;
use crate::handler_helpers::{error_tag, map_rsvu_error, run_slow_query_hook};
use crate::inflight::InFlightEntry;

pub(crate) struct ReadEvidenceArgs {
    pub ctx: RequestContext,
    pub host: String,
    pub source_id: String,
    pub session_id: SessionId,
    pub evidence_offset: u64,
    pub context_before: usize,
    pub context_after: usize,
    pub max_chars: usize,
    pub allow_cross_project: bool,
}

impl HandlerState {
    pub(crate) fn handle_read_evidence(
        &self,
        args: ReadEvidenceArgs,
        entry: &InFlightEntry,
    ) -> IpcResponse {
        if let Err(err) = args.ctx.validate() {
            self.metrics
                .requests_rejected
                .fetch_add(1, Ordering::Relaxed);
            return IpcResponse::Error(err);
        }
        if args.allow_cross_project && !self.config.allow_cross_project_queries {
            self.metrics
                .requests_rejected
                .fetch_add(1, Ordering::Relaxed);
            return IpcResponse::Error(IpcError {
                code: IpcErrorCode::UnauthorizedCrossProject,
                message: "cross-project evidence read requires explicit server authorization"
                    .to_owned(),
            });
        }
        if let Err(err) = resolve_scope(&args.ctx.cwd) {
            self.metrics
                .requests_rejected
                .fetch_add(1, Ordering::Relaxed);
            return IpcResponse::Error(map_rsvu_error(err));
        }
        if args.host.trim().is_empty() {
            self.metrics
                .requests_rejected
                .fetch_add(1, Ordering::Relaxed);
            return IpcResponse::Error(IpcError {
                code: IpcErrorCode::InvalidRequest,
                message: "evidence host must be non-empty".to_owned(),
            });
        }
        let source_id = match SourceId::parse(&args.source_id) {
            Ok(s) => s,
            Err(err) => {
                self.metrics
                    .requests_rejected
                    .fetch_add(1, Ordering::Relaxed);
                return IpcResponse::Error(map_rsvu_error(err));
            }
        };

        self.metrics.reads_started.fetch_add(1, Ordering::Relaxed);
        let read_res = self.pool.with_reader_cancellable(
            &entry.cancel,
            Duration::from_millis(self.config.read_timeout_ms),
            |handle| entry.attach_interrupt(handle),
            || entry.detach_interrupt(),
            |conn| {
                run_slow_query_hook(conn, self.config.test_slow_query_steps, "")?;
                let req = EvidenceReadRequest {
                    cwd: args.ctx.cwd.clone(),
                    host: args.host.clone(),
                    source_id,
                    session_id: args.session_id.clone(),
                    evidence_offset: ByteOffset::new(args.evidence_offset),
                    context_before: args.context_before.min(10),
                    context_after: args.context_after.min(10),
                    max_chars: args.max_chars.clamp(128, 32_000),
                    allow_cross_project: args.allow_cross_project,
                };
                let resp = read_evidence_with_conn(conn, &req)?;
                serde_json::to_value(resp).map_err(|e| RsvuError::Storage {
                    category: "encode_evidence",
                    detail: e.to_string(),
                })
            },
        );
        match read_res {
            Ok(data) => IpcResponse::Evidence { data },
            Err(RsvuError::Cancelled) => {
                self.metrics.reads_cancelled.fetch_add(1, Ordering::Relaxed);
                IpcResponse::Error(map_rsvu_error(RsvuError::Cancelled))
            }
            Err(err) => IpcResponse::Error(map_rsvu_error(err)),
        }
    }

    pub(crate) fn wrap_and_audit(
        &self,
        request_id: u64,
        started: std::time::Instant,
        payload: IpcResponse,
    ) -> IpcResponseEnvelope {
        let env = IpcResponseEnvelope {
            request_id,
            payload,
        };
        let encoded_len = serde_json::to_vec(&env).map_or(usize::MAX, |v| v.len() + 1);
        let final_env = if encoded_len > self.config.max_response_bytes {
            self.metrics
                .requests_rejected
                .fetch_add(1, Ordering::Relaxed);
            IpcResponseEnvelope {
                request_id,
                payload: IpcResponse::Error(IpcError {
                    code: IpcErrorCode::PayloadTooLarge,
                    message: format!(
                        "response size ({encoded_len} bytes) exceeds limit ({} bytes)",
                        self.config.max_response_bytes
                    ),
                }),
            }
        } else {
            env
        };
        let err_code = match &final_env.payload {
            IpcResponse::Error(e) => Some(error_tag(e.code)),
            _ => None,
        };
        self.logs.record(SanitizedLogRecord {
            event: "ipc_request",
            count: u64::try_from(encoded_len).unwrap_or(u64::MAX),
            elapsed_us: u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX),
            error_code: err_code,
        });
        final_env
    }
}
