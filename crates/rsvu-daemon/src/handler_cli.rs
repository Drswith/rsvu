//! Daemon IPC handlers for `recall`, `show`, `stats`, `note`, and `promote` commands (`DRS-213` / `DRS-289`).

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rsvu_core::{ByteOffset, RsvuError, TurnSeq, resolve_scope};
use rsvu_experience::{
    CandidatePolarity, NoteListRequest, NoteScopeKind, NoteWriteRequest, PromoteDecisionRequest,
    PromoteTargetState, RecallQueryRequest, SessionShowRequest, collect_index_stats_with_conn,
    list_confirmed_notes_with_conn, parse_note_topic_key, read_session_turns_with_conn,
};
use rsvu_ipc::{
    IpcError, IpcErrorCode, IpcResponse, NoteListIpcRequest, NoteWriteIpcRequest, RecallIpcRequest,
    RequestContext, ShowSessionIpcRequest,
};

use crate::handler::HandlerState;
use crate::handler_helpers::{map_rsvu_error, run_slow_query_hook};
use crate::inflight::InFlightEntry;
use crate::writer_queue::NoteWriteAction;

impl HandlerState {
    pub(crate) fn handle_recall(
        &self,
        req: RecallIpcRequest,
        entry: &InFlightEntry,
    ) -> IpcResponse {
        if let Err(err) = req.ctx.validate() {
            self.metrics
                .requests_rejected
                .fetch_add(1, Ordering::Relaxed);
            return IpcResponse::Error(err);
        }
        if req.allow_cross_project && !self.config.allow_cross_project_queries {
            self.metrics
                .requests_rejected
                .fetch_add(1, Ordering::Relaxed);
            return IpcResponse::Error(IpcError {
                code: IpcErrorCode::UnauthorizedCrossProject,
                message: "cross-project recall requires explicit server authorization".to_owned(),
            });
        }
        if let Err(err) = resolve_scope(&req.ctx.cwd) {
            self.metrics
                .requests_rejected
                .fetch_add(1, Ordering::Relaxed);
            return IpcResponse::Error(map_rsvu_error(err));
        }

        self.metrics.reads_started.fetch_add(1, Ordering::Relaxed);
        let read_res = self.pool.with_reader_cancellable(
            &entry.cancel,
            Duration::from_millis(self.config.read_timeout_ms),
            |handle| entry.attach_interrupt(handle),
            || entry.detach_interrupt(),
            |conn| {
                run_slow_query_hook(conn, self.config.test_slow_query_steps, &req.query)?;
                let recall_req = RecallQueryRequest {
                    cwd: req.ctx.cwd.clone(),
                    host: req.ctx.host.clone(),
                    session_id: req.ctx.session_id.clone(),
                    query: req.query.clone(),
                    limit: req.limit.clamp(1, 100),
                    offset: req.offset,
                    include_global_rules: req.include_global_rules,
                    allow_cross_project: req.allow_cross_project,
                    harness_filter: req.harness_filter.clone(),
                    since_unix: req.since_unix,
                };
                let (resp, audit) = self.engine.recall_with_conn_audited(conn, &recall_req)?;
                let data = serde_json::to_value(resp).map_err(|e| RsvuError::Storage {
                    category: "encode_recall",
                    detail: e.to_string(),
                })?;
                let audit_val = serde_json::to_value(audit).ok();
                Ok((data, audit_val))
            },
        );
        match read_res {
            Ok((data, audit)) => IpcResponse::Recall { data, audit },
            Err(RsvuError::Cancelled) => {
                self.metrics.reads_cancelled.fetch_add(1, Ordering::Relaxed);
                IpcResponse::Error(map_rsvu_error(RsvuError::Cancelled))
            }
            Err(err) => IpcResponse::Error(map_rsvu_error(err)),
        }
    }

    pub(crate) fn handle_show_session(
        &self,
        req: ShowSessionIpcRequest,
        entry: &InFlightEntry,
    ) -> IpcResponse {
        if let Err(err) = req.ctx.validate() {
            self.metrics
                .requests_rejected
                .fetch_add(1, Ordering::Relaxed);
            return IpcResponse::Error(err);
        }
        if req.allow_cross_project && !self.config.allow_cross_project_queries {
            self.metrics
                .requests_rejected
                .fetch_add(1, Ordering::Relaxed);
            return IpcResponse::Error(IpcError {
                code: IpcErrorCode::UnauthorizedCrossProject,
                message: "cross-project session inspection requires explicit server authorization"
                    .to_owned(),
            });
        }
        if let Err(err) = resolve_scope(&req.ctx.cwd) {
            self.metrics
                .requests_rejected
                .fetch_add(1, Ordering::Relaxed);
            return IpcResponse::Error(map_rsvu_error(err));
        }

        self.metrics.reads_started.fetch_add(1, Ordering::Relaxed);
        let read_res = self.pool.with_reader_cancellable(
            &entry.cancel,
            Duration::from_millis(self.config.read_timeout_ms),
            |handle| entry.attach_interrupt(handle),
            || entry.detach_interrupt(),
            |conn| {
                run_slow_query_hook(conn, self.config.test_slow_query_steps, "")?;
                let show_req = SessionShowRequest {
                    cwd: req.ctx.cwd.clone(),
                    session_query: req.session_query.clone(),
                    harness_filter: req.harness_filter.clone(),
                    from_turn: req.from_turn.map(TurnSeq::new),
                    from_offset: req.from_offset.map(ByteOffset::new),
                    limit: req.limit.clamp(1, 200),
                    max_chars: req.max_chars.clamp(128, 64_000),
                    allow_cross_project: req.allow_cross_project,
                };
                let resp = read_session_turns_with_conn(conn, &show_req)?;
                serde_json::to_value(resp).map_err(|e| RsvuError::Storage {
                    category: "encode_show",
                    detail: e.to_string(),
                })
            },
        );
        match read_res {
            Ok(data) => IpcResponse::SessionShow { data },
            Err(RsvuError::Cancelled) => {
                self.metrics.reads_cancelled.fetch_add(1, Ordering::Relaxed);
                IpcResponse::Error(map_rsvu_error(RsvuError::Cancelled))
            }
            Err(err) => IpcResponse::Error(map_rsvu_error(err)),
        }
    }

    pub(crate) fn handle_stats(
        &self,
        ctx: RequestContext,
        project_only: bool,
        entry: &InFlightEntry,
    ) -> IpcResponse {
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
        let now_unix = current_unix_secs();

        self.metrics.reads_started.fetch_add(1, Ordering::Relaxed);
        let read_res = self.pool.with_reader_cancellable(
            &entry.cancel,
            Duration::from_millis(self.config.read_timeout_ms),
            |handle| entry.attach_interrupt(handle),
            || entry.detach_interrupt(),
            |conn| {
                let target_scope = project_only.then_some(&scope);
                let rep = collect_index_stats_with_conn(
                    conn,
                    &self.config.db_path,
                    target_scope,
                    now_unix,
                )?;
                serde_json::to_value(rep).map_err(|e| RsvuError::Storage {
                    category: "encode_stats",
                    detail: e.to_string(),
                })
            },
        );
        match read_res {
            Ok(data) => IpcResponse::Stats { data },
            Err(RsvuError::Cancelled) => {
                self.metrics.reads_cancelled.fetch_add(1, Ordering::Relaxed);
                IpcResponse::Error(map_rsvu_error(RsvuError::Cancelled))
            }
            Err(err) => IpcResponse::Error(map_rsvu_error(err)),
        }
    }

    pub(crate) fn handle_note_write(&self, req: NoteWriteIpcRequest) -> IpcResponse {
        self.handle_note_write_cancellable(req, None)
    }

    pub(crate) fn handle_note_write_cancellable(
        &self,
        req: NoteWriteIpcRequest,
        cancel: Option<&Arc<AtomicBool>>,
    ) -> IpcResponse {
        if cancel.is_some_and(|c| c.load(Ordering::Acquire)) {
            self.metrics.reads_cancelled.fetch_add(1, Ordering::Relaxed);
            return IpcResponse::Error(map_rsvu_error(RsvuError::Cancelled));
        }
        if let Err(err) = req.ctx.validate() {
            self.metrics
                .requests_rejected
                .fetch_add(1, Ordering::Relaxed);
            return IpcResponse::Error(err);
        }
        if let Err(err) = resolve_scope(&req.ctx.cwd) {
            self.metrics
                .requests_rejected
                .fetch_add(1, Ordering::Relaxed);
            return IpcResponse::Error(map_rsvu_error(err));
        }

        let polarity = match req
            .polarity
            .as_deref()
            .map(|s| s.trim().to_ascii_lowercase())
            .as_deref()
        {
            None => None,
            Some("adopt") => Some(CandidatePolarity::Adopt),
            Some("abandon") => Some(CandidatePolarity::Abandon),
            Some(_) => {
                self.metrics
                    .requests_rejected
                    .fetch_add(1, Ordering::Relaxed);
                return IpcResponse::Error(IpcError {
                    code: IpcErrorCode::InvalidRequest,
                    message: "note polarity must be 'adopt' or 'abandon'".to_owned(),
                });
            }
        };

        let action = if let Some(target) = req
            .promote_target
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let target_state = match req.state.as_deref() {
                None => PromoteTargetState::Confirmed,
                Some(raw) => match PromoteTargetState::parse_str(raw) {
                    Ok(st) => st,
                    Err(err) => return IpcResponse::Error(map_rsvu_error(err)),
                },
            };
            NoteWriteAction::Promote(PromoteDecisionRequest {
                cwd: req.ctx.cwd,
                target: target.to_owned(),
                target_state,
                polarity_override: polarity,
            })
        } else {
            if matches!(req.state.as_deref(), Some(s) if s.eq_ignore_ascii_case("rejected")) {
                return IpcResponse::Error(IpcError {
                    code: IpcErrorCode::InvalidRequest,
                    message: "state='rejected' requires promote_target / promote_decision_id"
                        .to_owned(),
                });
            }
            let scope_kind = match req.scope_kind.as_str() {
                "repo" => NoteScopeKind::Repo,
                "worktree" => NoteScopeKind::Worktree,
                "global" => NoteScopeKind::Global,
                _ => {
                    self.metrics
                        .requests_rejected
                        .fetch_add(1, Ordering::Relaxed);
                    return IpcResponse::Error(IpcError {
                        code: IpcErrorCode::InvalidRequest,
                        message: "note scope_kind must be 'repo', 'worktree', or 'global'"
                            .to_owned(),
                    });
                }
            };
            let topic_key = match req
                .topic_key
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                Some(raw) => match parse_note_topic_key(raw) {
                    Ok(k) => Some(k),
                    Err(err) => return IpcResponse::Error(map_rsvu_error(err)),
                },
                None => None,
            };
            NoteWriteAction::WriteNote {
                req: NoteWriteRequest {
                    cwd: req.ctx.cwd,
                    scope_kind,
                    title: req.title,
                    text: req.text,
                    topic_key,
                },
                polarity: polarity.unwrap_or(CandidatePolarity::Adopt),
            }
        };

        let effective_ts = req.created_at.unwrap_or_else(current_unix_secs);
        match self
            .writer
            .enqueue_note_action_cancellable(action, effective_ts, cancel.cloned())
        {
            Ok(data) => IpcResponse::NoteWrite { data },
            Err(err) => IpcResponse::Error(map_rsvu_error(err)),
        }
    }

    pub(crate) fn handle_note_list(
        &self,
        req: NoteListIpcRequest,
        entry: &InFlightEntry,
    ) -> IpcResponse {
        if let Err(err) = req.ctx.validate() {
            self.metrics
                .requests_rejected
                .fetch_add(1, Ordering::Relaxed);
            return IpcResponse::Error(err);
        }
        if let Err(err) = resolve_scope(&req.ctx.cwd) {
            self.metrics
                .requests_rejected
                .fetch_add(1, Ordering::Relaxed);
            return IpcResponse::Error(map_rsvu_error(err));
        }

        self.metrics.reads_started.fetch_add(1, Ordering::Relaxed);
        let read_res = self.pool.with_reader_cancellable(
            &entry.cancel,
            Duration::from_millis(self.config.read_timeout_ms),
            |handle| entry.attach_interrupt(handle),
            || entry.detach_interrupt(),
            |conn| {
                let list_req = NoteListRequest {
                    cwd: req.ctx.cwd.clone(),
                    include_global: req.include_global,
                    global_only: req.global_only,
                    limit: req.limit.clamp(1, 200),
                };
                let notes = list_confirmed_notes_with_conn(conn, &list_req)?;
                serde_json::to_value(notes).map_err(|e| RsvuError::Storage {
                    category: "encode_note_list",
                    detail: e.to_string(),
                })
            },
        );
        match read_res {
            Ok(data) => IpcResponse::NoteList { data },
            Err(RsvuError::Cancelled) => {
                self.metrics.reads_cancelled.fetch_add(1, Ordering::Relaxed);
                IpcResponse::Error(map_rsvu_error(RsvuError::Cancelled))
            }
            Err(err) => IpcResponse::Error(map_rsvu_error(err)),
        }
    }
}

fn current_unix_secs() -> i64 {
    i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_secs()),
    )
    .unwrap_or(0)
}
