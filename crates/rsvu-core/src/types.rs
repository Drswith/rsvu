//! Strong domain newtypes enforcing *Parse, Don't Validate* across module boundaries.
//!
//! # Examples
//! ```
//! use rsvu_core::{AnchorKind, ByteOffset, RepoId, RsvuError, SessionId, TopicKey, WorktreeId};
//! # fn main() -> Result<(), RsvuError> {
//! let repo = RepoId::parse("repo-alpha")?;
//! let wt = WorktreeId::parse("wt-main")?;
//! let sess = SessionId::parse("sess-01")?;
//! assert_eq!(repo.as_str(), "repo-alpha");
//! assert_eq!(wt.as_str(), "wt-main");
//! assert_eq!(sess.as_str(), "sess-01");
//! assert!(RepoId::parse("   ").is_err());
//! assert_eq!(ByteOffset::new(64).as_u64(), 64);
//! assert_eq!(
//!     TopicKey::new(AnchorKind::Command, "cargo test")?.as_str(),
//!     "cmd:cargo test"
//! );
//! # Ok(())
//! # }
//! ```

use serde::{Deserialize, Serialize};
use std::fmt;

use crate::{RsvuError, sha256_parts};

macro_rules! define_non_empty_id {
    ($(#[$meta:meta])* $name:ident, $field_label:literal) => {
        $(#[$meta])*
        #[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
        pub struct $name(String);

        impl $name {
            /// Parses and validates a non-empty trimmed identifier.
            pub fn parse(raw: &str) -> Result<Self, RsvuError> {
                let trimmed = raw.trim();
                if trimmed.is_empty() {
                    return Err(RsvuError::InvalidDomainValue {
                        field: $field_label,
                        reason: "identifier cannot be empty".to_owned(),
                    });
                }
                Ok(Self(trimmed.to_owned()))
            }

            /// Borrows the underlying canonical identifier string.
            #[must_use]
            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }
    };
}

define_non_empty_id!(
    /// Canonical repository identity derived from `git-common-dir` (or directory fallback).
    RepoId,
    "RepoId"
);
define_non_empty_id!(
    /// Canonical worktree identity derived from the worktree root directory.
    WorktreeId,
    "WorktreeId"
);
define_non_empty_id!(
    /// Upstream history source identifier (file identity or external DB identifier).
    SourceId,
    "SourceId"
);
define_non_empty_id!(
    /// Agent conversation session identifier.
    SessionId,
    "SessionId"
);
define_non_empty_id!(
    /// Stable message identifier within a session.
    MessageId,
    "MessageId"
);

/// Exact byte offset cursor into an append-only JSONL history file.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ByteOffset(u64);

impl ByteOffset {
    /// Creates a byte offset cursor.
    #[must_use]
    pub const fn new(offset: u64) -> Self {
        Self(offset)
    }

    /// Returns the raw `u64` byte position.
    #[must_use]
    pub const fn as_u64(self) -> u64 {
        self.0
    }

    /// Converts to signed 64-bit integer for SQLite binding.
    pub fn to_sqlite_i64(self) -> Result<i64, RsvuError> {
        i64::try_from(self.0).map_err(|_| RsvuError::InvalidDomainValue {
            field: "ByteOffset",
            reason: "offset exceeds i64::MAX".to_owned(),
        })
    }

    /// Reconstructs from a SQLite `INTEGER` column, rejecting negative values.
    pub fn from_sqlite_i64(raw: i64) -> Result<Self, RsvuError> {
        u64::try_from(raw)
            .map(Self)
            .map_err(|_| RsvuError::InvalidDomainValue {
                field: "ByteOffset",
                reason: format!("negative offset {raw}"),
            })
    }
}

/// Zero-based or one-based monotonic turn sequence number within a session.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct TurnSeq(u32);

impl TurnSeq {
    /// Wraps a `u32` turn sequence number.
    #[must_use]
    pub const fn new(seq: u32) -> Self {
        Self(seq)
    }

    /// Returns the raw `u32` sequence number.
    #[must_use]
    pub const fn as_u32(self) -> u32 {
        self.0
    }

    /// Computes the sliding window start sequence (`saturating_sub`).
    ///
    /// # Examples
    /// ```
    /// use rsvu_core::TurnSeq;
    /// assert_eq!(TurnSeq::new(25).window_start(10), TurnSeq::new(15));
    /// assert_eq!(TurnSeq::new(4).window_start(10), TurnSeq::new(0));
    /// ```
    #[must_use]
    pub const fn window_start(self, recent_turns: u32) -> Self {
        Self(self.0.saturating_sub(recent_turns))
    }

    /// Converts to `i64` for SQLite parameter binding.
    #[must_use]
    pub fn to_sqlite_i64(self) -> i64 {
        i64::from(self.0)
    }

    /// Parses from a SQLite `INTEGER` column.
    pub fn from_sqlite_i64(raw: i64) -> Result<Self, RsvuError> {
        u32::try_from(raw)
            .map(Self)
            .map_err(|_| RsvuError::InvalidDomainValue {
                field: "TurnSeq",
                reason: format!("out-of-range turn sequence {raw}"),
            })
    }
}

/// Version identifier for redaction, candidate extraction, or merge rules.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct RuleVersion(u32);

impl RuleVersion {
    /// Creates a non-zero rule version.
    ///
    /// # Examples
    /// ```
    /// use rsvu_core::{RuleVersion, RsvuError};
    /// # fn main() -> Result<(), RsvuError> {
    /// assert_eq!(RuleVersion::new(1)?.as_u32(), 1);
    /// assert!(RuleVersion::new(0).is_err());
    /// # Ok(())
    /// # }
    /// ```
    pub fn new(version: u32) -> Result<Self, RsvuError> {
        if version == 0 {
            return Err(RsvuError::InvalidDomainValue {
                field: "RuleVersion",
                reason: "rule version must be >= 1".to_owned(),
            });
        }
        Ok(Self(version))
    }

    /// Returns the raw `u32` version number.
    #[must_use]
    pub const fn as_u32(self) -> u32 {
        self.0
    }
}

/// Composite project cache version combining shared repo rules and local worktree state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ProjectVersion {
    /// Incremented only when repo-wide shared confirmed decisions change.
    pub shared: u64,
    /// Incremented only when visible local worktree messages/candidates change.
    pub local: u64,
}

impl ProjectVersion {
    /// Initial zeroed composite version for an untouched project scope.
    #[must_use]
    pub const fn initial() -> Self {
        Self {
            shared: 0,
            local: 0,
        }
    }
}

/// Deterministic structural anchor categories permitted to form a `TopicKey`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum AnchorKind {
    /// Explicit user/system rule identifier.
    RuleId,
    /// Repository-relative file path.
    RelPath,
    /// Configuration key or environment variable name.
    ConfigKey,
    /// Code symbol (function, type, module path).
    Symbol,
    /// CLI command name.
    Command,
    /// Explicit error code identifier (`err:E_...`, `err:SQLITE_NOMEM`).
    ErrorCode,
}

impl AnchorKind {
    const fn prefix(self) -> &'static str {
        match self {
            Self::RuleId => "rule",
            Self::RelPath => "path",
            Self::ConfigKey => "cfg",
            Self::Symbol => "sym",
            Self::Command => "cmd",
            Self::ErrorCode => "err",
        }
    }
}

/// Deterministic topic merge key restricted to structural anchors (Stage 1 boundary).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct TopicKey(String);

impl TopicKey {
    /// Builds a normalized `TopicKey` from a structural anchor kind and target identifier.
    ///
    /// # Examples
    /// ```
    /// use rsvu_core::{AnchorKind, RsvuError, TopicKey};
    /// # fn main() -> Result<(), RsvuError> {
    /// let key = TopicKey::new(AnchorKind::RelPath, "./src\\order/status.rs")?;
    /// assert_eq!(key.as_str(), "path:src/order/status.rs");
    /// # Ok(())
    /// # }
    /// ```
    pub fn new(kind: AnchorKind, target: &str) -> Result<Self, RsvuError> {
        let trimmed = target.trim();
        let normalized = if kind == AnchorKind::RelPath {
            trimmed
                .replace('\\', "/")
                .trim_start_matches("./")
                .to_owned()
        } else {
            trimmed.to_owned()
        };
        if normalized.is_empty() {
            return Err(RsvuError::InvalidDomainValue {
                field: "TopicKey",
                reason: "anchor target cannot be empty".to_owned(),
            });
        }
        Ok(Self(format!("{}:{normalized}", kind.prefix())))
    }

    /// Reconstructs a previously persisted `TopicKey` from SQLite storage.
    pub fn from_persisted(raw: &str) -> Result<Self, RsvuError> {
        let valid_prefix = ["rule:", "path:", "cfg:", "sym:", "cmd:", "err:"]
            .iter()
            .any(|p| raw.starts_with(p) && raw.len() > p.len());
        if !valid_prefix {
            return Err(RsvuError::InvalidDomainValue {
                field: "TopicKey",
                reason: format!("missing or invalid anchor prefix in '{raw}'"),
            });
        }
        Ok(Self(raw.to_owned()))
    }

    /// Returns the canonical prefixed topic key string.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Cache key fingerprint incorporating scope, Monorepo subpath, and normalized query parameters.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct QueryFingerprint(String);

impl QueryFingerprint {
    /// Computes a deterministic SHA-256 fingerprint over scope, optional Monorepo subpath, and query.
    #[must_use]
    pub fn compute(
        repo_id: &RepoId,
        worktree_id: &WorktreeId,
        subpath: Option<&str>,
        normalized_query: &str,
    ) -> Self {
        let sub = subpath.unwrap_or("");
        let hex = sha256_parts(&[
            repo_id.as_str().as_bytes(),
            b"\x1f",
            worktree_id.as_str().as_bytes(),
            b"\x1f",
            sub.as_bytes(),
            b"\x1f",
            normalized_query.trim().as_bytes(),
        ]);
        Self(hex)
    }

    /// Returns the 64-character hex digest string.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn domain_types_reject_invalid_inputs() -> Result<(), RsvuError> {
        assert!(RepoId::parse("").is_err());
        assert!(WorktreeId::parse(" \t\n").is_err());
        assert!(SourceId::parse("").is_err());
        assert!(SessionId::parse("   ").is_err());
        assert!(MessageId::parse("").is_err());

        assert!(ByteOffset::from_sqlite_i64(-1).is_err());
        assert_eq!(ByteOffset::new(512).to_sqlite_i64()?, 512);
        assert!(ByteOffset::new(u64::MAX).to_sqlite_i64().is_err());

        assert!(TurnSeq::from_sqlite_i64(-1).is_err());
        assert!(TurnSeq::from_sqlite_i64(i64::from(u32::MAX) + 1).is_err());

        assert!(RuleVersion::new(0).is_err());
        assert_eq!(RuleVersion::new(2)?.as_u32(), 2);

        assert!(TopicKey::new(AnchorKind::RelPath, "./").is_err());
        assert!(TopicKey::from_persisted("bad:value").is_err());
        assert!(TopicKey::from_persisted("path:").is_err());
        assert_eq!(
            TopicKey::from_persisted("sym:StoragePool")?.as_str(),
            "sym:StoragePool"
        );
        Ok(())
    }

    #[test]
    fn query_fingerprint_is_sensitive_to_scope_subpath_and_query() -> Result<(), RsvuError> {
        let r = RepoId::parse("repo-1")?;
        let w = WorktreeId::parse("wt-1")?;
        let fp1 = QueryFingerprint::compute(&r, &w, Some("crates/a"), "wal mode");
        let fp2 = QueryFingerprint::compute(&r, &w, Some("crates/b"), "wal mode");
        let fp3 = QueryFingerprint::compute(&r, &w, Some("crates/a"), "busy timeout");
        let fp4 = QueryFingerprint::compute(&r, &w, Some("crates/a"), "  wal mode ");
        assert_ne!(fp1, fp2);
        assert_ne!(fp1, fp3);
        assert_eq!(fp1, fp4);
        assert_eq!(fp1.as_str().len(), 64);
        Ok(())
    }
}
