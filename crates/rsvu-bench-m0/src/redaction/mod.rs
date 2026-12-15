//! Equivalence-verified `aho-corasick + RegexSet` redaction benchmark (`DRS-195` Experiment 3).
//!
//! # Examples
//!
//! ```
//! use rsvu_bench_m0::redaction::{LegacySequentialRedactor, PrefilteredAcRegexRedactor};
//!
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let legacy = LegacySequentialRedactor::new()?;
//! let fast = PrefilteredAcRegexRedactor::new()?;
//! let sample = "normal log line with token=ghp_1234567890abcdefghij123456";
//! let (a, _) = legacy.redact(sample);
//! let (b, _) = fast.redact(sample);
//! assert_eq!(a, b);
//! assert!(!b.contains("ghp_1234567890"));
//! # Ok(())
//! # }
//! ```

pub mod bench;
pub mod entropy;
pub mod guards;
pub mod rules;

use aho_corasick::{AhoCorasick, AhoCorasickBuilder};
use regex::{Regex, RegexSet, RegexSetBuilder};
use std::collections::HashMap;

use crate::error::BenchError;
pub use bench::{RedactionBenchmarkReport, run_redaction_benchmark};
use entropy::{redact_entropy, strip_escapes};
use rules::{ReplaceMode, RuleSpec, build_rule_specs};

struct CompiledRule {
    spec: RuleSpec,
    regex: Regex,
    literal_set_idx: Option<usize>,
}

/// Counts of matches by rule kind emitted during redaction.
pub type RedactCounts = HashMap<&'static str, usize>;

fn apply_rule(rule: &CompiledRule, input: &str, counts: &mut RedactCounts) -> String {
    let mut out = String::new();
    let mut last = 0usize;
    for caps in rule.regex.captures_iter(input) {
        let Some(whole) = caps.get(0) else {
            continue;
        };
        match rule.spec.mode {
            ReplaceMode::Whole(marker, kind) => {
                if out.is_empty() {
                    out.reserve(input.len());
                }
                out.push_str(&input[last..whole.start()]);
                out.push_str(marker);
                last = whole.end();
                *counts.entry(kind).or_insert(0) += 1;
            }
            ReplaceMode::Group {
                group,
                marker,
                kind,
                guard,
            } => {
                if guard(&caps) {
                    continue;
                }
                let Some(grp) = caps.get(group) else {
                    continue;
                };
                if out.is_empty() {
                    out.reserve(input.len());
                }
                out.push_str(&input[last..grp.start()]);
                out.push_str(marker);
                last = grp.end();
                *counts.entry(kind).or_insert(0) += 1;
            }
            ReplaceMode::Custom(formatter) => {
                let Some((repl, kind)) = formatter(&caps) else {
                    continue;
                };
                if out.is_empty() {
                    out.reserve(input.len());
                }
                out.push_str(&input[last..whole.start()]);
                out.push_str(&repl);
                last = whole.end();
                *counts.entry(kind).or_insert(0) += 1;
            }
        }
    }
    if last == 0 {
        input.to_owned()
    } else {
        out.push_str(&input[last..]);
        out
    }
}

/// Legacy baseline redactor that executes every regex rule sequentially on every message.
pub struct LegacySequentialRedactor {
    rules: Vec<CompiledRule>,
}

impl LegacySequentialRedactor {
    /// Compile all `v0.25.5` redaction rules in strict sequential order.
    pub fn new() -> Result<Self, BenchError> {
        let specs = build_rule_specs();
        let mut rules = Vec::with_capacity(specs.len());
        for spec in specs {
            let regex = Regex::new(&spec.pattern)?;
            rules.push(CompiledRule {
                spec,
                regex,
                literal_set_idx: None,
            });
        }
        Ok(Self { rules })
    }

    fn run_once(&self, text: &str, counts: &mut RedactCounts) -> String {
        if text.is_empty() {
            return String::new();
        }
        let mut cur = text.to_owned();
        for rule in &self.rules {
            cur = apply_rule(rule, &cur, counts);
        }
        redact_entropy(&cur, counts)
    }

    /// Redact `text` sequentially and return `(redacted, counts)`.
    pub fn redact(&self, text: &str) -> (String, RedactCounts) {
        let mut counts = RedactCounts::new();
        let out = self.run_once(text, &mut counts);
        if !out.as_bytes().contains(&0x1b) {
            return (out, counts);
        }
        let stripped = strip_escapes(&out);
        let mut more = RedactCounts::new();
        let plain = self.run_once(&stripped, &mut more);
        if more.is_empty() {
            return (out, counts);
        }
        for (k, v) in more {
            *counts.entry(k).or_insert(0) += v;
        }
        (plain, counts)
    }
}

/// Prefiltered redactor splitting rules into `R_literal` (`AhoCorasick + RegexSet`) and `R_fallback`.
pub struct PrefilteredAcRegexRedactor {
    rules: Vec<CompiledRule>,
    ac: AhoCorasick,
    literal_set: RegexSet,
}

impl PrefilteredAcRegexRedactor {
    /// Compile the `aho-corasick` automaton over all literal seeds (`>= 3` bytes) and `RegexSet` over `R_literal`.
    pub fn new() -> Result<Self, BenchError> {
        let specs = build_rule_specs();
        let mut seeds: Vec<&'static str> = Vec::new();
        let mut literal_patterns: Vec<String> = Vec::new();
        let mut rules = Vec::with_capacity(specs.len());

        for spec in specs {
            let regex = Regex::new(&spec.pattern)?;
            let literal_set_idx = if spec.literal_seeds.is_empty() {
                None
            } else {
                let idx = literal_patterns.len();
                literal_patterns.push(spec.pattern.as_ref().to_owned());
                seeds.extend_from_slice(spec.literal_seeds);
                Some(idx)
            };
            rules.push(CompiledRule {
                spec,
                regex,
                literal_set_idx,
            });
        }

        let ac = AhoCorasickBuilder::new()
            .ascii_case_insensitive(true)
            .build(seeds)?;
        let literal_set = RegexSetBuilder::new(&literal_patterns)
            .size_limit(64 * 1024 * 1024)
            .build()?;
        Ok(Self {
            rules,
            ac,
            literal_set,
        })
    }

    /// Return resident heap size estimate of the `AhoCorasick` automaton in KiB.
    pub fn automaton_heap_kib(&self) -> usize {
        (self.ac.memory_usage() + std::mem::size_of_val(self)).div_ceil(1024)
    }

    fn run_once(&self, text: &str, counts: &mut RedactCounts) -> String {
        if text.is_empty() {
            return String::new();
        }
        let ac_hit = self.ac.is_match(text);
        let lit_matches = if ac_hit {
            Some(self.literal_set.matches(text))
        } else {
            None
        };
        let mut cur = text.to_owned();
        for rule in &self.rules {
            match rule.literal_set_idx {
                Some(idx) => {
                    if lit_matches.as_ref().is_some_and(|m| m.matched(idx)) {
                        cur = apply_rule(rule, &cur, counts);
                    }
                }
                None => {
                    cur = apply_rule(rule, &cur, counts);
                }
            }
        }
        redact_entropy(&cur, counts)
    }

    /// Redact `text` with `R_fallback` + `AhoCorasick` prefilter + `RegexSet` and return `(redacted, counts)`.
    pub fn redact(&self, text: &str) -> (String, RedactCounts) {
        let mut counts = RedactCounts::new();
        let out = self.run_once(text, &mut counts);
        if !out.as_bytes().contains(&0x1b) {
            return (out, counts);
        }
        let stripped = strip_escapes(&out);
        let mut more = RedactCounts::new();
        let plain = self.run_once(&stripped, &mut more);
        if more.is_empty() {
            return (out, counts);
        }
        for (k, v) in more {
            *counts.entry(k).or_insert(0) += v;
        }
        (plain, counts)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn equivalence_on_tricky_cases() -> Result<(), BenchError> {
        let legacy = LegacySequentialRedactor::new()?;
        let fast = PrefilteredAcRegexRedactor::new()?;
        let cases = [
            "ghp_1234567890abcdefghijklmnopqr and ordinary word through right",
            "password: \"S3cr3tP@ssw0rd!\" and password: null",
            "bot 123456789:AAHdqTcvCH1vGWJxfSeofSAs0K5PALDsaw",
            "curl -u alice:Secret99 https://example.com",
            "sshpass -p hunter22 ssh root@host",
            "密码: 我的超长密码2026年!",
            "\x1b[31mBearer eyJhbGciOiJIUzI1NiJ9.abcdef12.ghij\x1b[0m",
            "token=RSVU_CANARY_SECRET_ORDER_001 sk-RSVU_CANARY_SECRET_OPENAI_002 ghp_RSVU_CANARY_SECRET_GITHUB_003 AKIA_RSVU_CANARY_SECRET_AWS_004 Bearer RSVU_CANARY_SECRET_BEARER_005",
        ];
        for c in cases {
            let (a, ca) = legacy.redact(c);
            let (b, cb) = fast.redact(c);
            assert_eq!(a, b);
            assert_eq!(ca, cb);
            assert!(!b.contains("RSVU_CANARY_SECRET_"));
        }
        Ok(())
    }
}
