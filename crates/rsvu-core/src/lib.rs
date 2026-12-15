//! Pure safe domain types, structured error definitions, and repository/worktree scope resolution.
#![forbid(unsafe_code)]

use sha2::{Digest, Sha256};

pub mod error;
pub mod scope;
pub mod types;

pub use error::RsvuError;
pub use scope::{ResolvedScope, resolve_scope};
pub use types::{
    AnchorKind, ByteOffset, MessageId, ProjectVersion, QueryFingerprint, RepoId, RuleVersion,
    SessionId, SourceId, TopicKey, TurnSeq, WorktreeId,
};

/// Computes a lowercase hex SHA-256 digest over concatenated byte slices.
pub fn sha256_parts(parts: &[&[u8]]) -> String {
    const LUT: &[u8; 16] = b"0123456789abcdef";
    let mut hasher = Sha256::new();
    for part in parts {
        hasher.update(part);
    }
    let digest = hasher.finalize();
    let mut out = String::with_capacity(digest.len() * 2);
    for b in digest {
        out.push(char::from(LUT[usize::from(b >> 4)]));
        out.push(char::from(LUT[usize::from(b & 0x0f)]));
    }
    out
}
