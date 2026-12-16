//! Glob/project/tombstone matching and persistent `ExclusionPolicy` loading (`DRS-208`).

use rsvu_core::RsvuError;
use rsvu_storage::{
    ExclusionRuleKind, StoragePool, load_forgotten_sessions, load_persisted_exclusion_rules,
    read_privacy_migration_state,
};
use rusqlite::Connection;

use crate::ExclusionPolicy;

/// Loads effective pre-ingestion exclusion & forgotten-session policy from defaults + SQLite.
///
/// When `require_migrated == true`, refuses to proceed unless legacy privacy migration has locked
/// `privacy_migration_state.policy_migrated = 1` (`DRS-208` pre-import hard gate).
pub fn load_effective_exclusion_policy(
    pool: &StoragePool,
    require_migrated: bool,
) -> Result<ExclusionPolicy, RsvuError> {
    pool.with_reader(|conn| load_effective_exclusion_policy_on_conn(conn, require_migrated))
}

/// Loads effective exclusion policy using an active SQLite connection or open write transaction.
pub fn load_effective_exclusion_policy_on_conn(
    conn: &Connection,
    require_migrated: bool,
) -> Result<ExclusionPolicy, RsvuError> {
    let state = read_privacy_migration_state(conn)?;
    let rules = load_persisted_exclusion_rules(conn)?;
    let tombstones = load_forgotten_sessions(conn)?;

    if require_migrated && !state.policy_migrated {
        return Err(RsvuError::Storage {
            category: "privacy_policy_not_migrated",
            detail: "privacy policy migration must complete (`rsvu migrate-legacy-policy`) before importing production sources".to_owned(),
        });
    }

    let mut policy = ExclusionPolicy::with_standard_defaults();
    for r in rules {
        match r.rule_kind {
            ExclusionRuleKind::Prefix => policy.add_excluded_prefix(r.rule_id, r.pattern),
            ExclusionRuleKind::Component => policy.add_excluded_component(r.rule_id, r.pattern),
            ExclusionRuleKind::Glob => policy.add_excluded_glob(r.rule_id, r.pattern),
            ExclusionRuleKind::Harness => policy.add_excluded_harness(r.pattern),
            ExclusionRuleKind::Project => policy.add_excluded_project(r.rule_id, r.pattern),
        }
    }
    for t in tombstones {
        policy.add_forgotten_session(t.host, t.session_id);
    }
    Ok(policy)
}

pub(crate) fn matches_glob_anywhere(pattern_raw: &str, path_raw: &str) -> bool {
    if path_raw.is_empty() || pattern_raw.trim().is_empty() {
        return false;
    }
    let pat = pattern_raw.replace('\\', "/");
    let text = path_raw.replace('\\', "/");
    if glob_match(&pat, &text) {
        return true;
    }
    let decoded = decode_cwd_segments(&text);
    if decoded != text && glob_match(&pat, &decoded) {
        return true;
    }
    let lit = pat.trim_matches('*');
    if !lit.is_empty() && !lit.contains('*') && !lit.contains('?') {
        return text.contains(lit) || decoded.contains(lit);
    }
    false
}

pub(crate) fn matches_project_rule(rule_pattern: &str, path_raw: &str) -> bool {
    let trimmed = rule_pattern.trim().replace('\\', "/");
    if trimmed.is_empty() {
        return false;
    }
    if trimmed.contains('*') || trimmed.contains('?') {
        return matches_glob_anywhere(&trimmed, path_raw);
    }
    let norm_path = path_raw.replace('\\', "/");
    let decoded = decode_cwd_segments(&norm_path);
    if trimmed.contains('/') {
        let trimmed_clean = trimmed.trim_end_matches('/');
        return norm_path == trimmed_clean
            || norm_path.starts_with(&format!("{trimmed_clean}/"))
            || decoded == trimmed_clean
            || decoded.starts_with(&format!("{trimmed_clean}/"));
    }
    norm_path
        .split('/')
        .chain(decoded.split('/'))
        .any(|seg| !seg.is_empty() && seg.eq_ignore_ascii_case(&trimmed))
}

/// Decodes dash-encoded Claude/OMP session directory segments (`-.claude-jobs-tmp` -> `/.claude/jobs/tmp`).
fn decode_cwd_segments(s: &str) -> String {
    if !s.contains("/-") && !s.starts_with('-') {
        return s.to_owned();
    }
    let mut parts: Vec<String> = Vec::new();
    for (idx, seg) in s.split('/').enumerate() {
        if let Some(rest) = seg.strip_prefix('-')
            && idx > 0
        {
            parts.push(rest.replace("--", "/.").replace('-', "/"));
        } else {
            parts.push(seg.to_owned());
        }
    }
    parts.join("/")
}

fn glob_match(pat: &str, text: &str) -> bool {
    let p: Vec<char> = pat.chars().collect();
    let t: Vec<char> = text.chars().collect();
    let (mut pi, mut ti) = (0_usize, 0_usize);
    let (mut star_p, mut star_t) = (None, 0_usize);

    while ti < t.len() {
        if pi < p.len() && (p[pi] == '?' || p[pi].eq_ignore_ascii_case(&t[ti])) {
            pi += 1;
            ti += 1;
        } else if pi < p.len() && p[pi] == '*' {
            star_p = Some(pi);
            star_t = ti;
            pi += 1;
        } else if let Some(sp) = star_p {
            pi = sp + 1;
            star_t += 1;
            ti = star_t;
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == '*' {
        pi += 1;
    }
    pi == p.len()
}
