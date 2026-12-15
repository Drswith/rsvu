//! Pre-ingestion path and source exclusion policy (`AGENTS.md` §1.4).

use std::fs;
use std::path::{Component, Path, PathBuf};

/// Outcome of evaluating a history source, working directory, or referenced path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExclusionDecision {
    /// Source and path context are permitted for ingestion after redaction.
    Allow,
    /// Content must be skipped prior to persistence; only rule ID is logged.
    Excluded {
        /// Identifier of the matching exclusion rule.
        rule_id: String,
    },
}

/// Configurable pre-ingestion exclusion policy covering sensitive directories and path prefixes.
#[derive(Debug, Clone, Default)]
pub struct ExclusionPolicy {
    excluded_prefixes: Vec<(String, PathBuf)>,
    excluded_components: Vec<(String, String)>,
}

impl ExclusionPolicy {
    /// Standard default policy blocking `.ssh`, `.gnupg`, `.aws`, `.private`, `secrets`, and `private-keys`.
    ///
    /// # Examples
    /// ```
    /// use std::path::Path;
    /// use rsvu_ingest::{ExclusionDecision, ExclusionPolicy};
    /// let policy = ExclusionPolicy::with_standard_defaults();
    /// assert_eq!(
    ///     policy.evaluate(Path::new("/tmp/codex/s1.jsonl"), Some(Path::new("/Users/dev/.ssh"))),
    ///     ExclusionDecision::Excluded { rule_id: "comp:.ssh".to_owned() }
    /// );
    /// ```
    #[must_use]
    pub fn with_standard_defaults() -> Self {
        let mut policy = Self::default();
        for comp in [
            ".ssh",
            ".gnupg",
            ".aws",
            ".private",
            "secrets",
            "private-keys",
        ] {
            policy.add_excluded_component(format!("comp:{comp}"), comp);
        }
        policy
    }

    /// Registers an excluded directory prefix (stores both lexical and canonicalized forms if resolvable).
    pub fn add_excluded_prefix(&mut self, rule_id: impl Into<String>, prefix: impl Into<PathBuf>) {
        let id = rule_id.into();
        let path = prefix.into();
        if let Ok(canon) = fs::canonicalize(&path)
            && canon != path
        {
            self.excluded_prefixes.push((id.clone(), canon));
        }
        self.excluded_prefixes.push((id, path));
    }

    /// Registers an excluded path directory component name.
    pub fn add_excluded_component(
        &mut self,
        rule_id: impl Into<String>,
        component: impl Into<String>,
    ) {
        self.excluded_components
            .push((rule_id.into(), component.into()));
    }

    /// Deterministic SHA-256 hex digest over sorted exclusion rules for cursor invalidation.
    #[must_use]
    pub fn policy_fingerprint(&self) -> String {
        use sha2::{Digest, Sha256};

        let mut prefixes: Vec<(&str, String)> = self
            .excluded_prefixes
            .iter()
            .map(|(id, p)| (id.as_str(), p.to_string_lossy().into_owned()))
            .collect();
        prefixes.sort();
        let mut comps: Vec<(&str, &str)> = self
            .excluded_components
            .iter()
            .map(|(id, c)| (id.as_str(), c.as_str()))
            .collect();
        comps.sort();

        let mut hasher = Sha256::new();
        hasher.update((prefixes.len() as u64).to_le_bytes());
        for (id, p) in prefixes {
            hasher.update((id.len() as u64).to_le_bytes());
            hasher.update(id.as_bytes());
            hasher.update((p.len() as u64).to_le_bytes());
            hasher.update(p.as_bytes());
        }
        hasher.update((comps.len() as u64).to_le_bytes());
        for (id, c) in comps {
            hasher.update((id.len() as u64).to_le_bytes());
            hasher.update(id.as_bytes());
            hasher.update((c.len() as u64).to_le_bytes());
            hasher.update(c.as_bytes());
        }
        crate::codex_parser::hex_digest(hasher)
    }

    /// Evaluates both the history source path and optional session working directory (with symlink resolution).
    #[must_use]
    pub fn evaluate(&self, source_path: &Path, session_cwd: Option<&Path>) -> ExclusionDecision {
        if !source_path.as_os_str().is_empty()
            && let Some(id) = self.match_path_with_base(source_path, None)
        {
            return ExclusionDecision::Excluded { rule_id: id };
        }
        if let Some(cwd) = session_cwd
            && !cwd.as_os_str().is_empty()
            && let Some(id) = self.match_path_with_base(cwd, None)
        {
            return ExclusionDecision::Excluded { rule_id: id };
        }
        ExclusionDecision::Allow
    }

    /// Evaluates a single action or referenced path using an explicit session `base_dir` for relative resolution.
    ///
    /// Never falls back to the process working directory (`AGENTS.md` §1.2).
    #[must_use]
    pub fn evaluate_path_with_base(&self, path: &Path, base_dir: Option<&Path>) -> Option<String> {
        if path.as_os_str().is_empty() {
            return None;
        }
        self.match_path_with_base(path, base_dir)
    }

    /// Checks whether a message body or command argument references a path matching an excluded rule,
    /// resolving any symlink targets relative to `base_dir` (including single-component names like `alias`).
    #[must_use]
    pub fn contains_excluded_path_reference_with_base(
        &self,
        text: &str,
        base_dir: Option<&Path>,
    ) -> Option<String> {
        let has_sep = text.contains('/') || text.contains('\\');
        if !has_sep && base_dir.is_none() {
            return None;
        }
        for token in text.split(|c: char| {
            c.is_whitespace() || matches!(c, '"' | '\'' | '`' | ',' | ';' | '(' | ')' | '[' | ']')
        }) {
            if token.is_empty() {
                continue;
            }
            let normalized = token.replace('\\', "/");
            if token.contains('/') || token.contains('\\') {
                if let Some(rule_id) = self.match_path_with_base(Path::new(&normalized), base_dir) {
                    return Some(rule_id);
                }
            } else {
                if let Some(base) = base_dir.filter(|b| b.is_absolute()) {
                    // Single-component token (e.g., `cat alias` where `alias -> ../.ssh`).
                    let candidate = base.join(&normalized);
                    if fs::symlink_metadata(&candidate).is_ok()
                        && let Some(rule_id) = self.match_path_with_base(&candidate, None)
                    {
                        return Some(rule_id);
                    }
                }
                if let Some(rule_id) = self.match_lexical(Path::new(&normalized)) {
                    return Some(rule_id);
                }
            }
        }
        None
    }

    /// Lexical-only path reference scan when no session working directory is available.
    #[must_use]
    pub fn contains_excluded_path_reference(&self, text: &str) -> Option<String> {
        self.contains_excluded_path_reference_with_base(text, None)
    }

    fn match_path_with_base(&self, path: &Path, base_dir: Option<&Path>) -> Option<String> {
        if let Some(id) = self.match_lexical(path) {
            return Some(id);
        }
        // Only canonicalize when the path is absolute or anchored to an explicit absolute `base_dir`.
        let anchored: PathBuf = if path.is_absolute() {
            path.to_path_buf()
        } else {
            base_dir.filter(|b| b.is_absolute())?.join(path)
        };
        if let Some(id) = self.match_lexical(&anchored) {
            return Some(id);
        }
        if let Some(canon) = resolve_nearest_canonical(&anchored)
            && let Some(id) = self.match_lexical(&canon)
        {
            return Some(id);
        }
        None
    }

    fn match_lexical(&self, path: &Path) -> Option<String> {
        for (rule_id, prefix) in &self.excluded_prefixes {
            if path.starts_with(prefix) {
                return Some(rule_id.clone());
            }
        }
        for comp in path.components() {
            if let Component::Normal(os) = comp {
                let name = os.to_string_lossy();
                for (rule_id, blocked) in &self.excluded_components {
                    if name.eq_ignore_ascii_case(blocked) {
                        return Some(rule_id.clone());
                    }
                }
            }
        }
        None
    }
}

fn resolve_nearest_canonical(path: &Path) -> Option<PathBuf> {
    if let Ok(c) = fs::canonicalize(path) {
        return Some(c);
    }
    let mut cur = path;
    let mut suffix_parts = Vec::new();
    while let Some(parent) = cur.parent() {
        if let Some(name) = cur.file_name() {
            suffix_parts.push(name.to_os_string());
        }
        if let Ok(mut base) = fs::canonicalize(parent) {
            for part in suffix_parts.iter().rev() {
                base.push(part);
            }
            return Some(base);
        }
        cur = parent;
    }
    None
}
