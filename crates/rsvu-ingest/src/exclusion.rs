//! Pre-ingestion path and source exclusion policy (`AGENTS.md` §1.4).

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

    /// Registers an excluded canonical directory prefix.
    pub fn add_excluded_prefix(&mut self, rule_id: impl Into<String>, prefix: impl Into<PathBuf>) {
        self.excluded_prefixes.push((rule_id.into(), prefix.into()));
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

    /// Evaluates both the history source path and optional session working directory.
    #[must_use]
    pub fn evaluate(&self, source_path: &Path, session_cwd: Option<&Path>) -> ExclusionDecision {
        if let Some(id) = self.match_path(source_path) {
            return ExclusionDecision::Excluded { rule_id: id };
        }
        if let Some(cwd) = session_cwd
            && let Some(id) = self.match_path(cwd)
        {
            return ExclusionDecision::Excluded { rule_id: id };
        }
        ExclusionDecision::Allow
    }

    /// Checks whether a message body or action argument references a path matching an excluded directory.
    #[must_use]
    pub fn contains_excluded_path_reference(&self, text: &str) -> Option<String> {
        if !text.contains('/') && !text.contains('\\') {
            return None;
        }
        for token in text.split(|c: char| {
            c.is_whitespace() || matches!(c, '"' | '\'' | '`' | ',' | ';' | '(' | ')' | '[' | ']')
        }) {
            if !token.contains('/') && !token.contains('\\') {
                continue;
            }
            let normalized = token.replace('\\', "/");
            if let Some(rule_id) = self.match_path(Path::new(&normalized)) {
                return Some(rule_id);
            }
        }
        None
    }

    fn match_path(&self, path: &Path) -> Option<String> {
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
