//! Two-tier `aho-corasick + RegexSet` prefiltered secret redaction pipeline (`DRS-193` §1).

use aho_corasick::{AhoCorasick, AhoCorasickBuilder};
use regex::{Regex, RegexSet};
use std::borrow::Cow;

use rsvu_core::RsvuError;

/// Summary counts from redaction without exposing any raw text or matched credentials.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct RedactionStats {
    /// Whether the `AhoCorasick` literal prefilter fired on this input.
    pub prefilter_hit: bool,
    /// Number of distinct regex rules that matched and replaced spans.
    pub rules_applied: usize,
}

struct CompiledRule {
    replacement: String,
    regex: Regex,
}

/// Linear-time secret redactor separating literal-anchored rules from unconditional fallback rules.
pub struct Redactor {
    ac_prefilter: AhoCorasick,
    prefiltered_set: RegexSet,
    prefiltered_rules: Vec<CompiledRule>,
    always_rules: Vec<CompiledRule>,
}

struct RuleSpec {
    name: &'static str,
    required_literals: &'static [&'static str],
    pattern: &'static str,
}

const DEFAULT_RULES: &[RuleSpec] = &[
    RuleSpec {
        name: "RSVU_CANARY",
        required_literals: &["RSVU_CANARY_SECRET_"],
        pattern: r"(?:(?:sk|ghp|gho|ghu|ghs|ghr|AKIA|ASIA)[_-])?RSVU_CANARY_SECRET_[A-Za-z0-9_\-]{6,}",
    },
    RuleSpec {
        name: "PEM_PRIVATE_KEY",
        required_literals: &["-----BEGIN "],
        pattern: r"(?s)-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----.*?-----END [A-Z0-9 ]*PRIVATE KEY-----",
    },
    RuleSpec {
        name: "GITHUB_TOKEN",
        required_literals: &["ghp_", "gho_", "ghu_", "ghs_", "ghr_", "github_pat_"],
        pattern: r"\b(?:gh[pousr]_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{22,})\b",
    },
    RuleSpec {
        name: "ANTHROPIC_KEY",
        required_literals: &["sk-ant-"],
        pattern: r"\bsk-ant-[A-Za-z0-9_\-]{16,}\b",
    },
    RuleSpec {
        name: "OPENAI_OR_SK_KEY",
        required_literals: &["sk-"],
        pattern: r"\bsk-[A-Za-z0-9_\-]{20,}\b",
    },
    RuleSpec {
        name: "AWS_ACCESS_KEY",
        required_literals: &["AKIA", "ASIA"],
        pattern: r"\b(?:AKIA|ASIA)[0-9A-Z]{16}\b",
    },
    RuleSpec {
        name: "SLACK_TOKEN",
        required_literals: &["xoxb-", "xoxp-", "xoxa-", "xoxr-"],
        pattern: r"\bxox[bpar]-[A-Za-z0-9\-]{16,}\b",
    },
    RuleSpec {
        name: "JWT_TOKEN",
        required_literals: &["eyJ"],
        pattern: r"\beyJ[A-Za-z0-9_\-]{10,}\.eyJ[A-Za-z0-9_\-]{10,}\.[A-Za-z0-9_\-]{10,}\b",
    },
    RuleSpec {
        name: "BEARER_AUTH",
        required_literals: &["bearer"],
        pattern: r"(?i)\bbearer\s+[A-Za-z0-9_\-\.~+/]+=*",
    },
    RuleSpec {
        name: "URL_USERINFO",
        required_literals: &["://"],
        pattern: r"://[^/\s:@]+:[^/\s@]+@",
    },
    // Unconditional fallback rule (`required_literals` empty -> always executed).
    RuleSpec {
        name: "GENERIC_SECRET_ASSIGN",
        required_literals: &[],
        pattern: r#"(?i)(?:\\?['"])?\b(?:api[_-]?key|secret[_-]?key|access[_-]?token|password|passwd)\b(?:\\?['"])?\s*[:=]\s*(?:\\"(?:\\\\\\"|\\\\|\\[^"\\]|[^"\\\r\n]){12,}\\"|\\'(?:\\\\\\'|\\\\|\\[^'\\]|[^'\\\r\n]){12,}\\'|"(?:\\.|[^"\\\r\n]){12,}"|'(?:\\.|[^'\\\r\n]){12,}'|[A-Za-z0-9_\-\./+]{12,})"#,
    },
];

impl Redactor {
    /// Compiles the standard `rsvu` prefiltered + fallback redaction pipeline.
    ///
    /// # Examples
    /// ```
    /// use rsvu_ingest::Redactor;
    /// # fn main() -> Result<(), rsvu_core::RsvuError> {
    /// let redactor = Redactor::new_default()?;
    /// let (clean, stats) = redactor.redact("token is ghp_1234567890abcdefghijklmnop");
    /// assert!(stats.prefilter_hit);
    /// assert!(!clean.contains("ghp_1234567890"));
    /// assert!(clean.contains("[REDACTED:GITHUB_TOKEN]"));
    /// # Ok(())
    /// # }
    /// ```
    pub fn new_default() -> Result<Self, RsvuError> {
        let mut literals: Vec<&str> = Vec::new();
        let mut pre_patterns: Vec<&str> = Vec::new();
        let mut prefiltered_rules: Vec<CompiledRule> = Vec::new();
        let mut always_rules: Vec<CompiledRule> = Vec::new();

        for spec in DEFAULT_RULES {
            let compiled = Regex::new(spec.pattern).map_err(|e| RsvuError::Storage {
                category: "redact_compile",
                detail: e.to_string(),
            })?;
            let replacement = if spec.name == "URL_USERINFO" {
                "://[REDACTED:URL_USERINFO]@".to_owned()
            } else {
                format!("[REDACTED:{}]", spec.name)
            };
            let entry = CompiledRule {
                replacement,
                regex: compiled,
            };

            if spec.required_literals.is_empty() {
                always_rules.push(entry);
            } else {
                literals.extend_from_slice(spec.required_literals);
                pre_patterns.push(spec.pattern);
                prefiltered_rules.push(entry);
            }
        }

        let ac_prefilter = AhoCorasickBuilder::new()
            .ascii_case_insensitive(true)
            .build(&literals)
            .map_err(|e| RsvuError::Storage {
                category: "ac_compile",
                detail: e.to_string(),
            })?;

        let prefiltered_set = RegexSet::new(&pre_patterns).map_err(|e| RsvuError::Storage {
            category: "regexset_compile",
            detail: e.to_string(),
        })?;

        Ok(Self {
            ac_prefilter,
            prefiltered_set,
            prefiltered_rules,
            always_rules,
        })
    }

    /// Redacts sensitive credentials in `input`, avoiding heap allocation when clean.
    #[must_use]
    pub fn redact<'a>(&self, input: &'a str) -> (Cow<'a, str>, RedactionStats) {
        let mut current = Cow::Borrowed(input);
        let mut stats = RedactionStats::default();

        if self.ac_prefilter.is_match(current.as_ref()) {
            stats.prefilter_hit = true;
            // Note: earlier rules can alter text and hide literals/matches or reveal none; check
            // initial RegexSet matches, applying each candidate rule sequentially in rule order.
            let matched = self.prefiltered_set.matches(current.as_ref());
            for idx in matched.iter() {
                if let Some(rule) = self.prefiltered_rules.get(idx)
                    && let Cow::Owned(replaced) = rule
                        .regex
                        .replace_all(current.as_ref(), rule.replacement.as_str())
                {
                    current = Cow::Owned(replaced);
                    stats.rules_applied += 1;
                }
            }
        }

        for rule in &self.always_rules {
            if let Cow::Owned(replaced) = rule
                .regex
                .replace_all(current.as_ref(), rule.replacement.as_str())
            {
                current = Cow::Owned(replaced);
                stats.rules_applied += 1;
            }
        }

        (current, stats)
    }

    /// Reference sequential execution (bypassing `AhoCorasick` skip) for differential parity tests.
    #[must_use]
    pub fn redact_unfiltered_reference(&self, input: &str) -> String {
        let mut out = input.to_owned();
        for rule in &self.prefiltered_rules {
            if let Cow::Owned(next) = rule.regex.replace_all(&out, rule.replacement.as_str()) {
                out = next;
            }
        }
        for rule in &self.always_rules {
            if let Cow::Owned(next) = rule.regex.replace_all(&out, rule.replacement.as_str()) {
                out = next;
            }
        }
        out
    }
}
