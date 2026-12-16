//! SQLite connection memory budget and startup self-check report types.

use serde::{Deserialize, Serialize};

use rsvu_core::RsvuError;
use rsvu_sqlite_ffi::HeapLimitSnapshot;

use crate::schema::GlobalPolicyVersions;

/// Named SQLite connection page-cache and heap-limit calibration profiles (`DRS-207`).
///
/// # Examples
/// ```
/// use rsvu_storage::MemoryBudgetProfile;
///
/// let expanded = MemoryBudgetProfile::parse("expanded")?;
/// assert_eq!(expanded.as_str(), "expanded");
/// let budget = expanded.budget();
/// budget.validate()?;
/// assert_eq!(budget.reader_count, 3);
/// assert_eq!(budget.hard_heap_limit_bytes, 44 * 1024 * 1024);
/// # Ok::<(), rsvu_core::RsvuError>(())
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum MemoryBudgetProfile {
    /// Stage 1/2 baseline: `1W (8 MiB) + 2R (4 MiB each) = 16 MiB` page cache, `32 MiB` hard limit.
    #[default]
    Baseline,
    /// Stage 3 expanded multi-host ceiling: `1W (16 MiB) + 3R (4 MiB each) = 28 MiB` cache, `44 MiB` hard limit.
    Expanded,
}

impl MemoryBudgetProfile {
    /// Parses `"baseline"` or `"expanded"` (case-sensitive canonical CLI/config values).
    pub fn parse(raw: &str) -> Result<Self, RsvuError> {
        match raw {
            "baseline" => Ok(Self::Baseline),
            "expanded" => Ok(Self::Expanded),
            other => Err(RsvuError::InvalidDomainValue {
                field: "--memory-profile",
                reason: format!("unknown memory profile '{other}', expected baseline|expanded"),
            }),
        }
    }

    /// Canonical lowercase profile identifier.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Baseline => "baseline",
            Self::Expanded => "expanded",
        }
    }

    /// Resolves the validated [`MemoryBudget`] corresponding to this profile.
    #[must_use]
    pub const fn budget(self) -> MemoryBudget {
        match self {
            Self::Baseline => MemoryBudget {
                writer_cache_kib: 8192,
                reader_count: 2,
                reader_cache_kib: 4096,
                soft_heap_limit_bytes: 22 * 1024 * 1024,
                hard_heap_limit_bytes: 32 * 1024 * 1024,
            },
            Self::Expanded => MemoryBudget::expanded_ceiling(),
        }
    }
}

/// Explicit connection and memory budget enforcing `total_page_cache <= 70% * hard_heap_limit`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryBudget {
    /// Writer page cache limit in KiB (`PRAGMA cache_size = -writer_cache_kib`).
    pub writer_cache_kib: u32,
    /// Number of read-only connections in the reader pool (including external source readers).
    pub reader_count: usize,
    /// Per-reader page cache limit in KiB (`PRAGMA cache_size = -reader_cache_kib`).
    pub reader_cache_kib: u32,
    /// Process-wide `sqlite3_soft_heap_limit64` in bytes.
    pub soft_heap_limit_bytes: u64,
    /// Process-wide `sqlite3_hard_heap_limit64` in bytes.
    pub hard_heap_limit_bytes: u64,
}

impl Default for MemoryBudget {
    /// Stage 1 baseline: 1W (8 MiB) + 2R (4 MiB each) = 16 MiB cache, 22 MiB soft, 32 MiB hard.
    fn default() -> Self {
        Self {
            writer_cache_kib: 8192,
            reader_count: 2,
            reader_cache_kib: 4096,
            soft_heap_limit_bytes: 22 * 1024 * 1024,
            hard_heap_limit_bytes: 32 * 1024 * 1024,
        }
    }
}

impl MemoryBudget {
    /// Expanded Stage 2 ceiling: 1W (16 MiB) + 3R (4 MiB each) = 28 MiB cache, 44 MiB hard limit.
    #[must_use]
    pub const fn expanded_ceiling() -> Self {
        Self {
            writer_cache_kib: 16384,
            reader_count: 3,
            reader_cache_kib: 4096,
            soft_heap_limit_bytes: 32 * 1024 * 1024,
            hard_heap_limit_bytes: 44 * 1024 * 1024,
        }
    }

    /// Total configured page cache across writer and all readers in bytes.
    #[must_use]
    pub fn total_page_cache_bytes(&self) -> u64 {
        let writer_bytes = u64::from(self.writer_cache_kib) * 1024;
        let readers_bytes = (self.reader_count as u64) * u64::from(self.reader_cache_kib) * 1024;
        writer_bytes + readers_bytes
    }

    /// Validates connection counts, soft/hard ordering, and the 70% FTS5 headroom rule.
    pub fn validate(&self) -> Result<(), RsvuError> {
        if self.reader_count == 0 {
            return Err(RsvuError::InvalidMemoryBudget(
                "reader_count must be >= 1".to_owned(),
            ));
        }
        let cache_bytes = self.total_page_cache_bytes();
        if cache_bytes == 0 || self.soft_heap_limit_bytes < cache_bytes {
            return Err(RsvuError::InvalidMemoryBudget(format!(
                "soft_heap_limit_bytes ({}) must be >= total_page_cache_bytes ({cache_bytes})",
                self.soft_heap_limit_bytes
            )));
        }
        if self.soft_heap_limit_bytes > self.hard_heap_limit_bytes {
            return Err(RsvuError::InvalidMemoryBudget(
                "soft_heap_limit_bytes cannot exceed hard_heap_limit_bytes".to_owned(),
            ));
        }
        if cache_bytes.saturating_mul(10) > self.hard_heap_limit_bytes.saturating_mul(7) {
            return Err(RsvuError::InvalidMemoryBudget(format!(
                "page cache total ({cache_bytes} B) exceeds 70% of hard_heap_limit_bytes ({} B)",
                self.hard_heap_limit_bytes
            )));
        }
        Ok(())
    }
}

/// Verified startup diagnostic snapshot confirming PRAGMAs, compile flags, and heap limits.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SelfCheckReport {
    /// Active schema version.
    pub schema_version: u32,
    /// Confirmed WAL journal mode (`"wal"`).
    pub journal_mode: String,
    /// Read-back writer `PRAGMA cache_size`.
    pub writer_cache_size_pragma: i64,
    /// Read-back reader `PRAGMA cache_size`.
    pub reader_cache_size_pragma: i64,
    /// Number of pooled read-only connections verified during self-check.
    pub verified_reader_count: usize,
    /// Read-back `PRAGMA mmap_size` (must be `0`).
    pub mmap_size_pragma: i64,
    /// Read-back `PRAGMA temp_store` (must be `1` for `FILE`).
    pub temp_store_pragma: i64,
    /// Confirmed `ENABLE_FTS5` compile option.
    pub fts5_enabled: bool,
    /// Confirmed `ENABLE_MEMORY_MANAGEMENT` compile option.
    pub memory_management_enabled: bool,
    /// Read-back SQLite global heap limits and allocator usage.
    pub heap: HeapLimitSnapshot,
    /// Active global policy versions.
    pub policy_versions: GlobalPolicyVersions,
}

pub(crate) struct WriterInvariants {
    pub(crate) schema_version: u32,
    pub(crate) journal_mode: String,
    pub(crate) writer_cache: i64,
    pub(crate) mmap_size: i64,
    pub(crate) temp_store: i64,
    pub(crate) fts5_enabled: bool,
    pub(crate) memory_management_enabled: bool,
    pub(crate) policy_versions: GlobalPolicyVersions,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn budget_rejects_cache_exceeding_70_percent_of_hard_limit() {
        let bad = MemoryBudget {
            writer_cache_kib: 16384,
            reader_count: 3,
            reader_cache_kib: 4096,
            soft_heap_limit_bytes: 28 * 1024 * 1024,
            hard_heap_limit_bytes: 32 * 1024 * 1024,
        };
        assert!(matches!(
            bad.validate(),
            Err(RsvuError::InvalidMemoryBudget(_))
        ));
        assert!(MemoryBudget::default().validate().is_ok());
        assert!(MemoryBudget::expanded_ceiling().validate().is_ok());
    }

    #[test]
    fn profile_parses_and_validates_cleanly() {
        assert!(matches!(
            MemoryBudgetProfile::parse("baseline"),
            Ok(MemoryBudgetProfile::Baseline)
        ));
        assert!(matches!(
            MemoryBudgetProfile::parse("expanded"),
            Ok(MemoryBudgetProfile::Expanded)
        ));
        assert!(MemoryBudgetProfile::parse("invalid").is_err());
        assert_eq!(
            MemoryBudgetProfile::Baseline.budget(),
            MemoryBudget::default()
        );
        assert_eq!(
            MemoryBudgetProfile::Expanded.budget(),
            MemoryBudget::expanded_ceiling()
        );
        assert!(MemoryBudgetProfile::Baseline.budget().validate().is_ok());
        assert!(MemoryBudgetProfile::Expanded.budget().validate().is_ok());
    }
}
