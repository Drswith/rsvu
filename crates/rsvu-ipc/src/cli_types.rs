//! Typed IPC request payloads for human & Agent Skill CLI commands (`recall`, `show`, `stats`, `note`, `promote`, `DRS-213` / `DRS-289`).

use serde::{Deserialize, Serialize};

use crate::protocol::RequestContext;

/// IPC payload for `rsvu recall`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecallIpcRequest {
    /// Explicit caller context (`cwd`, `host`, `session_id`).
    pub ctx: RequestContext,
    /// Query text (may be empty for recent/confirmed overview).
    pub query: String,
    /// Page size (`>= 1`).
    pub limit: usize,
    /// Pagination offset (`0`-based).
    #[serde(default)]
    pub offset: usize,
    /// Include `scope_kind = 'global'` confirmed rules.
    #[serde(default)]
    pub include_global_rules: bool,
    /// Explicit cross-project recall opt-in (default `false`).
    #[serde(default)]
    pub allow_cross_project: bool,
    /// Optional harness/host filter.
    #[serde(default)]
    pub harness_filter: Option<String>,
    /// Optional inclusive lower-bound Unix timestamp (seconds).
    #[serde(default)]
    pub since_unix: Option<i64>,
}

/// IPC payload for `rsvu show <session_id>`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShowSessionIpcRequest {
    /// Explicit caller context.
    pub ctx: RequestContext,
    /// Exact session ID or unambiguous prefix.
    pub session_query: String,
    /// Optional harness/host filter.
    #[serde(default)]
    pub harness_filter: Option<String>,
    /// Optional inclusive starting turn sequence (`--turn`).
    #[serde(default)]
    pub from_turn: Option<u32>,
    /// Optional inclusive starting byte/evidence offset (`--offset`).
    #[serde(default)]
    pub from_offset: Option<u64>,
    /// Maximum messages to return.
    pub limit: usize,
    /// Total character budget across message bodies.
    pub max_chars: usize,
    /// Explicit cross-project read opt-in (default `false`).
    #[serde(default)]
    pub allow_cross_project: bool,
}

/// IPC payload for writing a confirmed note (`rsvu note`) or promoting/rejecting an observation (`rsvu promote`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NoteWriteIpcRequest {
    /// Explicit caller context.
    pub ctx: RequestContext,
    /// Target tier (`"repo"`, `"worktree"`, or `"global"`).
    pub scope_kind: String,
    /// Optional short title prefix.
    #[serde(default)]
    pub title: Option<String>,
    /// Note content to redact and persist (empty when `promote_target` is set).
    #[serde(default)]
    pub text: String,
    /// Optional topic anchor string.
    #[serde(default)]
    pub topic_key: Option<String>,
    /// Optional explicit polarity (`"adopt"` or `"abandon"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub polarity: Option<String>,
    /// Optional promotion/rejection disposition (`"confirmed"` or `"rejected"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<String>,
    /// Optional existing `decision_id` or `topic_key` to promote or revoke.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub promote_target: Option<String>,
    /// Optional explicit Unix timestamp override for deterministic replay testing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_at: Option<i64>,
}

/// IPC payload for listing active confirmed notes (`rsvu note list`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NoteListIpcRequest {
    /// Explicit caller context.
    pub ctx: RequestContext,
    /// Include `global` rules alongside project notes.
    #[serde(default)]
    pub include_global: bool,
    /// Only return `global` rules.
    #[serde(default)]
    pub global_only: bool,
    /// Maximum notes to return.
    pub limit: usize,
}
