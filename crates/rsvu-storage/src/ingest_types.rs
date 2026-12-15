//! Strongly typed staging records, resume state, and commit audit types for incremental ingest.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use rsvu_core::{ByteOffset, MessageId, RepoId, SessionId, TurnSeq, WorktreeId};

/// Sanitized session metadata staged before transactional persistence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StagedSession {
    /// Conversation session identifier.
    pub session_id: SessionId,
    /// Target repository identity.
    pub repo_id: RepoId,
    /// Target worktree identity.
    pub worktree_id: WorktreeId,
    /// Optional Monorepo relative subpath.
    pub subpath: Option<String>,
    /// Unix timestamp in seconds.
    pub timestamp: i64,
}

/// Sanitized message ready for idempotent SQLite + FTS5 persistence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StagedMessage {
    /// Conversation session identifier.
    pub session_id: SessionId,
    /// Stable message identifier within the session.
    pub message_id: MessageId,
    /// Target repository identity.
    pub repo_id: RepoId,
    /// Target worktree identity.
    pub worktree_id: WorktreeId,
    /// Optional Monorepo relative subpath.
    pub subpath: Option<String>,
    /// Monotonic turn sequence within the session.
    pub turn_seq: TurnSeq,
    /// Normalized speaker role (`user`, `assistant`, `tool`, `system`).
    pub role: String,
    /// Unix timestamp in seconds.
    pub created_at: i64,
    /// Starting byte offset of this JSONL line in the source file.
    pub byte_offset: ByteOffset,
    /// Exact byte length of this JSONL line (including newline).
    pub byte_len: u64,
    /// SHA-256 hex digest over normalized `(role, turn_seq, redacted_content)`.
    pub content_hash: String,
    /// Redacted message body indexed into `fts_messages`.
    pub redacted_content: String,
    /// Compact deterministic summary for Stage 1.3 candidate extraction.
    pub summary: String,
}

/// Sanitized coding action (file edit or shell execution) associated with a turn.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StagedAction {
    /// Conversation session identifier.
    pub session_id: SessionId,
    /// Stable action identifier within the session (e.g., `call_id`).
    pub action_id: String,
    /// Target repository identity.
    pub repo_id: RepoId,
    /// Target worktree identity.
    pub worktree_id: WorktreeId,
    /// Turn sequence in which the action occurred.
    pub turn_seq: TurnSeq,
    /// Action category (`edit`, `command`).
    pub action_kind: String,
    /// Optional repository-relative path touched.
    pub rel_path: Option<String>,
    /// Optional redacted command name executed.
    pub command_name: Option<String>,
    /// Optional process exit code.
    pub exit_code: Option<i32>,
    /// Whether the edit was subsequently reverted.
    pub reverted: bool,
    /// Byte offset of the supporting JSONL record.
    pub evidence_offset: ByteOffset,
    /// Unix timestamp in seconds.
    pub created_at: i64,
}

/// Cross-batch exit-code update linking a `function_call_output` back to an earlier action.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActionExitUpdate {
    /// Conversation session identifier.
    pub session_id: SessionId,
    /// Target `action_id` (`call_id`).
    pub action_id: String,
    /// Observed exit code.
    pub exit_code: i32,
}

/// Established per-session scope, working directory, turn counter, and exclusion state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PersistedSessionState {
    /// Repository identity (`RepoId`) established for this session.
    pub repo_id: String,
    /// Worktree identity (`WorktreeId`) established for this session.
    pub worktree_id: String,
    /// Optional Monorepo subpath of this session's scope.
    pub subpath: Option<String>,
    /// Whether this session's directory was a Git worktree.
    pub is_git: bool,
    /// Optional absolute working directory path for relative action exclusion.
    pub workdir: Option<String>,
    /// Highest `turn_seq` observed for this session.
    pub turn_seq: u32,
    /// True when this session has been excluded by privacy/unresolvable-cwd rules.
    pub excluded: bool,
}

/// Exact parser stream state atomically persisted alongside `source_progress.byte_offset`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PersistedIngestState {
    /// Snapshot schema version (must equal `CODEX_PARSER_VERSION`).
    pub state_schema: u32,
    /// Active session identifier at the committed cursor offset.
    pub active_session_id: String,
    /// Active repository identity (`RepoId`) at the committed cursor offset.
    pub active_repo_id: String,
    /// Active worktree identity (`WorktreeId`) at the committed cursor offset.
    pub active_worktree_id: String,
    /// Optional Monorepo subpath of the active scope.
    pub active_subpath: Option<String>,
    /// Whether the active directory was a Git worktree.
    pub active_is_git: bool,
    /// Optional resolved active session working directory path for relative action path exclusion.
    pub active_workdir: Option<String>,
    /// Active `turn_seq` counter at the committed cursor offset.
    pub active_turn_seq: u32,
    /// True when the active session/cwd is excluded by privacy rules so subsequent records skip safely.
    pub active_excluded: bool,
    /// Established per-session contexts keyed by `session_id` for interleaved re-entry.
    pub sessions: BTreeMap<String, PersistedSessionState>,
    /// SHA-256 hex digest of the active `ExclusionPolicy` rules when this cursor was committed.
    pub exclusion_fingerprint: String,
    /// Scoped `<session_id>\x1f<call_id>` keys for excluded calls whose outputs must be suppressed.
    pub excluded_call_ids: Vec<String>,
    /// Resolved `IngestOptions.default_workdir` path persisted alongside the cursor.
    pub default_workdir: Option<String>,
    /// Whether `default_workdir` was excluded by `ExclusionPolicy` at cursor commit time.
    pub default_excluded: bool,
    /// True while a multi-batch full reconciliation is still awaiting final stale-row purge.
    pub reconciling: bool,
}

/// Stored progress cursor for a single upstream history source.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceCursor {
    /// File identity (`unix:dev:ino` or canonical path digest).
    pub file_identity: String,
    /// Last durably committed complete-line byte offset.
    pub byte_offset: ByteOffset,
    /// SHA-256 hex digest of the exact prefix `[0..byte_offset)`.
    pub fingerprint: String,
    /// Parser version that produced the stored rows.
    pub parser_version: u32,
    /// Serialized [`PersistedIngestState`] stored in `source_progress.db_cursor`.
    pub db_cursor: Option<String>,
}

/// Active session and turn state restored when continuing an append-only source mid-stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceResumeState {
    /// Active session identifier most recently recorded for this source.
    pub session_id: SessionId,
    /// Resolved repository identity for the active session.
    pub repo_id: RepoId,
    /// Resolved worktree identity for the active session.
    pub worktree_id: WorktreeId,
    /// Optional Monorepo subpath.
    pub subpath: Option<String>,
    /// Highest `turn_seq` persisted so far in the active session (0 if no messages yet).
    pub last_turn_seq: u32,
}

/// Borrowed batch payload passed to [`crate::commit_source_batch`].
#[derive(Debug, Clone, Copy)]
pub struct SourceBatch<'a> {
    /// Session metadata lines encountered in this batch.
    pub sessions: &'a [StagedSession],
    /// Sanitized messages to UPSERT.
    pub messages: &'a [StagedMessage],
    /// Sanitized coding actions to UPSERT.
    pub actions: &'a [StagedAction],
    /// Cross-batch action exit codes to backfill.
    pub action_exit_updates: &'a [ActionExitUpdate],
    /// Durable progress cursor representing `[0..new_cursor.byte_offset)`.
    pub new_cursor: &'a SourceCursor,
    /// Current Unix timestamp in seconds.
    pub now_unix: i64,
    /// When `true`, purges any stored rows for `(host, source_id)` absent from this batch.
    pub reconcile_full_source: bool,
}

/// Audit counters returned by an incremental or reconciliation commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct IngestCommitReport {
    /// Number of new or modified messages written.
    pub messages_upserted: usize,
    /// Number of identical messages skipped without touching FTS5 or versions.
    pub messages_unchanged: usize,
    /// Number of stale messages purged due to truncation or edit reconciliation.
    pub messages_deleted: usize,
    /// Number of coding actions inserted or updated.
    pub actions_upserted: usize,
    /// Number of `(repo_id, worktree_id)` local versions incremented.
    pub scopes_version_bumped: usize,
}
