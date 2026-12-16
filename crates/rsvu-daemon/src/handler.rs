//! Explicit-context, project-isolated IPC request execution over the bounded reader pool.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use rsvu_core::{RsvuError, TurnSeq, resolve_scope};
use rsvu_experience::{
    IngestExtractMode, ProjectExperienceEngine, ProjectQueryRequest, QueryMode,
    ScopedSearchRequest, search_project_with_conn,
};
use rsvu_ipc::{
    IpcError, IpcErrorCode, IpcRequest, IpcResponse, IpcResponseEnvelope, RequestContext,
    SearchScopeMode,
};
use rsvu_storage::StoragePool;

use crate::config::{DaemonConfig, DaemonMetrics, SanitizedLogSink};
use crate::handler_evidence::ReadEvidenceArgs;
use crate::handler_helpers::{handle_hello, map_rsvu_error, run_slow_query_hook};
use crate::inflight::InFlightEntry;
use crate::writer_queue::{ForgetOutcome, IngestJob, WriterQueueHandle};

#[derive(Clone)]
pub(crate) struct HandlerState {
    pub config: Arc<DaemonConfig>,
    pub pool: Arc<StoragePool>,
    pub engine: Arc<ProjectExperienceEngine>,
    pub writer: WriterQueueHandle,
    pub metrics: Arc<DaemonMetrics>,
    pub logs: SanitizedLogSink,
}

impl HandlerState {
    pub fn handle_request(
        &self,
        request_id: u64,
        req: IpcRequest,
        entry: &InFlightEntry,
    ) -> IpcResponseEnvelope {
        let started = Instant::now();
        let resp = match req {
            IpcRequest::Hello {
                min_protocol,
                max_protocol,
                ..
            } => handle_hello(
                &self.config.server_version,
                self.config.min_protocol_version,
                self.config.max_protocol_version,
                min_protocol,
                max_protocol,
            ),
            IpcRequest::Ping => IpcResponse::Pong {
                server_pid: std::process::id(),
                events_received: self.metrics.events_received.load(Ordering::Relaxed),
                batches_flushed: self.metrics.batches_flushed.load(Ordering::Relaxed),
                writes_completed: self.metrics.writes_completed.load(Ordering::Relaxed),
            },
            IpcRequest::HookPrompt {
                ctx,
                prompt,
                max_items,
                max_context_chars,
                include_global_rules,
                scope_mode,
            } => self.handle_query(
                ctx,
                prompt,
                QueryMode::HookPrompt,
                max_items,
                max_context_chars,
                include_global_rules,
                scope_mode,
                entry,
            ),
            IpcRequest::QueryProject {
                ctx,
                prompt,
                mode,
                max_items,
                max_context_chars,
                include_global_rules,
            } => {
                let qm = match mode.as_str() {
                    "hook" => QueryMode::HookPrompt,
                    "search" => QueryMode::ActiveQuery,
                    _ => {
                        return self.wrap_and_audit(
                            request_id,
                            started,
                            IpcResponse::Error(IpcError {
                                code: IpcErrorCode::InvalidRequest,
                                message: "query mode must be 'hook' or 'search'".to_owned(),
                            }),
                        );
                    }
                };
                self.handle_query(
                    ctx,
                    prompt,
                    qm,
                    max_items,
                    max_context_chars,
                    include_global_rules,
                    SearchScopeMode::CurrentProject,
                    entry,
                )
            }
            IpcRequest::Search {
                ctx,
                query,
                limit,
                include_global_rules,
                scope_mode,
            } => self.handle_search(ctx, query, limit, include_global_rules, scope_mode, entry),
            IpcRequest::IngestHint {
                ctx,
                file_path,
                source_id,
                mode,
            } => self.handle_ingest_hint(ctx, file_path, source_id, mode),
            IpcRequest::ForgetSession { ctx, source_id } => self.handle_forget(ctx, source_id),
            IpcRequest::ReadEvidence {
                ctx,
                host,
                source_id,
                session_id,
                evidence_offset,
                context_before,
                context_after,
                max_chars,
                allow_cross_project,
            } => self.handle_read_evidence(
                ReadEvidenceArgs {
                    ctx,
                    host,
                    source_id,
                    session_id,
                    evidence_offset,
                    context_before,
                    context_after,
                    max_chars,
                    allow_cross_project,
                },
                entry,
            ),
            IpcRequest::Cancel { .. } => IpcResponse::CancelAck,
            IpcRequest::DrainAndStop { .. } => IpcResponse::DrainAck,
            IpcRequest::ServerPolicyInfo => {
                crate::handler_helpers::handle_server_policy_info(&self.config, &self.pool)
            }
            IpcRequest::AttachMcpSession { ctx } => {
                if let Err(err) = ctx.validate() {
                    IpcResponse::Error(err)
                } else {
                    IpcResponse::McpSessionAttached {
                        server_version: self.config.server_version.clone(),
                        protocol_version: self.config.max_protocol_version,
                    }
                }
            }
            IpcRequest::McpProxy { ctx, .. } => {
                if let Err(err) = ctx.validate() {
                    IpcResponse::Error(err)
                } else {
                    IpcResponse::Error(IpcError {
                        code: IpcErrorCode::InvalidRequest,
                        message: "McpProxy method dispatch is activated in Stage 2.2".to_owned(),
                    })
                }
            }
        };
        self.wrap_and_audit(request_id, started, resp)
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn handle_query(
        &self,
        ctx: RequestContext,
        prompt: String,
        mode: QueryMode,
        max_items: usize,
        max_context_chars: usize,
        include_global_rules: bool,
        scope_mode: SearchScopeMode,
        entry: &InFlightEntry,
    ) -> IpcResponse {
        if let Err(err) = ctx.validate() {
            self.metrics
                .requests_rejected
                .fetch_add(1, Ordering::Relaxed);
            return IpcResponse::Error(err);
        }
        let target_cwds = match self.authorize_scope_cwds(&ctx, &scope_mode) {
            Ok(cwds) => cwds,
            Err(err) => {
                self.metrics
                    .requests_rejected
                    .fetch_add(1, Ordering::Relaxed);
                return IpcResponse::Error(err);
            }
        };
        for cwd in &target_cwds {
            if let Err(err) = resolve_scope(cwd) {
                self.metrics
                    .requests_rejected
                    .fetch_add(1, Ordering::Relaxed);
                return IpcResponse::Error(map_rsvu_error(err));
            }
        }

        self.metrics.reads_started.fetch_add(1, Ordering::Relaxed);
        let read_res = self.pool.with_reader_cancellable(
            &entry.cancel,
            Duration::from_millis(self.config.read_timeout_ms),
            |handle| entry.attach_interrupt(handle),
            || entry.detach_interrupt(),
            |conn| {
                run_slow_query_hook(conn, self.config.test_slow_query_steps, &prompt)?;
                if target_cwds.len() == 1 {
                    let req = ProjectQueryRequest {
                        cwd: target_cwds[0].clone(),
                        host: ctx.host.clone(),
                        session_id: ctx.session_id.clone(),
                        prompt,
                        mode,
                        max_items: max_items.max(1),
                        max_context_chars: max_context_chars.max(64),
                        include_global_rules,
                    };
                    let (resp, req_audit) =
                        self.engine.query_project_with_conn_audited(conn, &req)?;
                    Ok((
                        serde_json::to_value(&resp).ok(),
                        serde_json::to_value(&req_audit).ok(),
                    ))
                } else {
                    let mut list = Vec::with_capacity(target_cwds.len());
                    for cwd in &target_cwds {
                        let req = ProjectQueryRequest {
                            cwd: cwd.clone(),
                            host: ctx.host.clone(),
                            session_id: ctx.session_id.clone(),
                            prompt: prompt.clone(),
                            mode,
                            max_items: max_items.max(1),
                            max_context_chars: max_context_chars.max(64),
                            include_global_rules,
                        };
                        let (resp, _) = self.engine.query_project_with_conn_audited(conn, &req)?;
                        list.push(resp);
                    }
                    Ok((serde_json::to_value(list).ok(), None))
                }
            },
        );
        match read_res {
            Ok((Some(data), audit)) => IpcResponse::HookPrompt { data, audit },
            Ok((None, _)) => IpcResponse::Error(IpcError {
                code: IpcErrorCode::Internal,
                message: "failed to encode hook response".to_owned(),
            }),
            Err(RsvuError::Cancelled) => {
                self.metrics.reads_cancelled.fetch_add(1, Ordering::Relaxed);
                IpcResponse::Error(map_rsvu_error(RsvuError::Cancelled))
            }
            Err(err) => IpcResponse::Error(map_rsvu_error(err)),
        }
    }

    pub(crate) fn handle_search(
        &self,
        ctx: RequestContext,
        query: String,
        limit: usize,
        include_global_rules: bool,
        scope_mode: SearchScopeMode,
        entry: &InFlightEntry,
    ) -> IpcResponse {
        if let Err(err) = ctx.validate() {
            self.metrics
                .requests_rejected
                .fetch_add(1, Ordering::Relaxed);
            return IpcResponse::Error(err);
        }
        let target_cwds = match self.authorize_scope_cwds(&ctx, &scope_mode) {
            Ok(cwds) => cwds,
            Err(err) => {
                self.metrics
                    .requests_rejected
                    .fetch_add(1, Ordering::Relaxed);
                return IpcResponse::Error(err);
            }
        };
        for cwd in &target_cwds {
            if let Err(err) = resolve_scope(cwd) {
                self.metrics
                    .requests_rejected
                    .fetch_add(1, Ordering::Relaxed);
                return IpcResponse::Error(map_rsvu_error(err));
            }
        }

        self.metrics.reads_started.fetch_add(1, Ordering::Relaxed);
        let read_res = self.pool.with_reader_cancellable(
            &entry.cancel,
            Duration::from_millis(self.config.read_timeout_ms),
            |handle| entry.attach_interrupt(handle),
            || entry.detach_interrupt(),
            |conn| {
                run_slow_query_hook(conn, self.config.test_slow_query_steps, &query)?;
                if target_cwds.len() == 1 {
                    let resp = search_project_with_conn(
                        conn,
                        &ScopedSearchRequest {
                            cwd: target_cwds[0].clone(),
                            host: ctx.host.clone(),
                            session_id: ctx.session_id.clone(),
                            query,
                            limit: limit.max(1),
                            include_global_rules,
                        },
                    )?;
                    Ok((
                        serde_json::to_value(resp).unwrap_or(serde_json::Value::Null),
                        None,
                    ))
                } else {
                    let mut per_project = Vec::with_capacity(target_cwds.len());
                    for cwd in &target_cwds {
                        let resp = search_project_with_conn(
                            conn,
                            &ScopedSearchRequest {
                                cwd: cwd.clone(),
                                host: ctx.host.clone(),
                                session_id: ctx.session_id.clone(),
                                query: query.clone(),
                                limit: limit.max(1),
                                include_global_rules,
                            },
                        )?;
                        per_project.push(resp);
                    }
                    Ok((
                        serde_json::to_value(per_project).unwrap_or(serde_json::Value::Null),
                        None,
                    ))
                }
            },
        );
        match read_res {
            Ok((data, project_version)) => IpcResponse::Search {
                data,
                project_version,
            },
            Err(RsvuError::Cancelled) => {
                self.metrics.reads_cancelled.fetch_add(1, Ordering::Relaxed);
                IpcResponse::Error(map_rsvu_error(RsvuError::Cancelled))
            }
            Err(err) => IpcResponse::Error(map_rsvu_error(err)),
        }
    }

    fn handle_ingest_hint(
        &self,
        ctx: RequestContext,
        file_path: std::path::PathBuf,
        source_id: String,
        mode: String,
    ) -> IpcResponse {
        if let Err(err) = ctx.validate() {
            self.metrics
                .requests_rejected
                .fetch_add(1, Ordering::Relaxed);
            return IpcResponse::Error(err);
        }
        if !matches!(
            ctx.host.as_str(),
            "codex" | "cursor" | "claude-code" | "opencode"
        ) {
            self.metrics
                .requests_rejected
                .fetch_add(1, Ordering::Relaxed);
            return IpcResponse::Error(IpcError {
                code: IpcErrorCode::InvalidRequest,
                message: "daemon ingest supports host='codex', 'cursor', 'claude-code', or 'opencode' only".to_owned(),
            });
        }
        if !file_path.is_absolute() {
            self.metrics
                .requests_rejected
                .fetch_add(1, Ordering::Relaxed);
            return IpcResponse::Error(IpcError {
                code: IpcErrorCode::InvalidRequest,
                message: "IngestHint file_path must be absolute".to_owned(),
            });
        }
        let extract_mode = match mode.as_str() {
            "online" => IngestExtractMode::OnlineAppend,
            "offline" => IngestExtractMode::OfflineCatchup { segment_turns: 32 },
            "rebuild" => IngestExtractMode::PrefixPenetratingRecompute {
                from_turn: TurnSeq::new(0),
            },
            _ => {
                self.metrics
                    .requests_rejected
                    .fetch_add(1, Ordering::Relaxed);
                return IpcResponse::Error(IpcError {
                    code: IpcErrorCode::InvalidRequest,
                    message: "ingest mode must be 'online', 'offline', or 'rebuild'".to_owned(),
                });
            }
        };
        match self.writer.enqueue_ingest_sync(IngestJob {
            path: file_path,
            host: ctx.host,
            source_id,
            default_workdir: Some(ctx.cwd),
            path_prefix_remap: None,
            extract_mode,
            reply: None,
        }) {
            Ok((committed_messages, committed_offset)) => IpcResponse::IngestAck {
                committed_messages,
                committed_offset,
            },
            Err(err) => IpcResponse::Error(map_rsvu_error(err)),
        }
    }

    fn handle_forget(&self, ctx: RequestContext, source_id: String) -> IpcResponse {
        if let Err(err) = ctx.validate() {
            self.metrics
                .requests_rejected
                .fetch_add(1, Ordering::Relaxed);
            return IpcResponse::Error(err);
        }
        let scope = match resolve_scope(&ctx.cwd) {
            Ok(s) => s,
            Err(err) => {
                self.metrics
                    .requests_rejected
                    .fetch_add(1, Ordering::Relaxed);
                return IpcResponse::Error(map_rsvu_error(err));
            }
        };
        match self.writer.enqueue_forget_sync(
            ctx.host,
            source_id,
            ctx.session_id,
            scope.repo_id,
            scope.worktree_id,
        ) {
            Ok(ForgetOutcome::Purged(purged_messages)) => {
                IpcResponse::ForgetAck { purged_messages }
            }
            Ok(ForgetOutcome::UnauthorizedCrossProject) => {
                self.metrics
                    .requests_rejected
                    .fetch_add(1, Ordering::Relaxed);
                IpcResponse::Error(IpcError {
                    code: IpcErrorCode::UnauthorizedCrossProject,
                    message: "cannot forget session owned by a different repository/worktree"
                        .to_owned(),
                })
            }
            Err(err) => IpcResponse::Error(map_rsvu_error(err)),
        }
    }

    fn authorize_scope_cwds(
        &self,
        ctx: &RequestContext,
        scope_mode: &SearchScopeMode,
    ) -> Result<Vec<std::path::PathBuf>, IpcError> {
        match scope_mode {
            SearchScopeMode::CurrentProject => Ok(vec![ctx.cwd.clone()]),
            SearchScopeMode::CrossProject {
                allow_cross_project,
                target_cwds,
            } => {
                if !self.config.allow_cross_project_queries || !*allow_cross_project {
                    return Err(IpcError {
                        code: IpcErrorCode::UnauthorizedCrossProject,
                        message: "cross-project search requires explicit server and request authorization".to_owned(),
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
}
