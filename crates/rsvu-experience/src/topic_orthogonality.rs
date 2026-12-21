//! Same-file (`path:`) orthogonal rule coexistence checks and subtopic overlap evaluators (`DRS-289`).

use std::collections::HashSet;

use crate::query_cache::decode_stored_summary_polarity;
use crate::rank_format::extract_specific_terms;
pub(crate) use crate::topic_orthogonality_notes::{
    PRESERVE_MANUAL_NOTES_SQL, reset_and_load_active_notes_for_topic,
    should_newer_note_supersede_older_note,
};
use crate::topic_store::StoredCandidateRow;

/// Maximum coexisting active confirmed rules retained on a single `path:` file anchor.
pub(crate) const MAX_COEXISTING_PATH_RULES: usize = 8;

const WHOLESALE_REVERSAL_MARKERS: &[&str] = &[
    "正式推翻",
    "正式取代",
    "取代旧",
    "推翻旧",
    "切换为方案",
    "revert to",
    "never mind",
    "switch back",
];

const EXPLICIT_OVERRIDE_MARKERS: &[&str] = &[
    "取代",
    "推翻",
    "改为",
    "改用",
    "换用",
    "替换",
    "切换",
    "切到",
    "迁移",
    "恢复使用",
    "正式恢复",
    "明确恢复",
    "彻底删",
    "已下线",
    "废弃",
    "不再使用",
    "停止使用",
    "revert to",
    "never mind",
    "switch back",
    "switch to ",
    "change to ",
    "swap to ",
    "migrate to ",
    "move to ",
    "instead of",
    "replace ",
    "supersede",
    "override",
];

/// Returns true when a manual note on `topic_str` should supersede an older auto-extracted
/// rule on the same topic, allowing orthogonal file-level constraints to coexist while replacing
/// blanket file-wide claims that carry no subtopic terms.
#[must_use]
pub(crate) fn should_note_supersede_auto_rule(
    topic_str: &str,
    note_summary: &str,
    auto_claim: &str,
) -> bool {
    let (_, clean_note) = decode_stored_summary_polarity(note_summary.to_owned());
    let Some(rel_path) = topic_str.strip_prefix("path:") else {
        return true;
    };
    if is_wholesale_reversal_claim(&clean_note)
        || !has_specific_non_path_terms(rel_path, auto_claim)
    {
        return true;
    }
    if is_explicit_override_claim(&clean_note) {
        return !has_specific_non_path_terms(rel_path, &clean_note)
            || shares_any_non_path_subtopic(rel_path, auto_claim, &clean_note);
    }
    shares_strong_non_path_subtopic(rel_path, auto_claim, &clean_note)
}

/// Returns true when `cand` explicitly supersedes a manual note on `topic_str`.
pub(crate) fn should_supersede_note_on_topic(
    topic_str: &str,
    note_summary: &str,
    cand: &StoredCandidateRow,
) -> bool {
    let (_, clean_note) = decode_stored_summary_polarity(note_summary.to_owned());
    let Some(rel_path) = topic_str.strip_prefix("path:") else {
        return true;
    };
    if is_wholesale_reversal_claim(&cand.claim_text) {
        return true;
    }
    is_explicit_override_claim(&cand.claim_text)
        && (!has_specific_non_path_terms(rel_path, &cand.claim_text)
            || shares_any_non_path_subtopic(rel_path, &clean_note, &cand.claim_text))
}

/// Selects indices in `existing_heads` that `cand` supersedes on `topic_str`, preserving orthogonal
/// rules and orthogonal bans on the same `path:` file without single-word accidental clobbering.
pub(crate) fn select_superseded_slot_indices(
    topic_str: &str,
    existing_heads: &[&StoredCandidateRow],
    cand: &StoredCandidateRow,
) -> Vec<usize> {
    let Some(rel_path) = topic_str.strip_prefix("path:") else {
        return (0..existing_heads.len()).collect();
    };
    if existing_heads.is_empty() {
        return Vec::new();
    }

    let cand_has_override = is_explicit_override_claim(&cand.claim_text);
    let subtopic_matches: Vec<usize> = existing_heads
        .iter()
        .enumerate()
        .filter_map(|(idx, prev)| {
            let allow_single_overlap = prev.polarity != cand.polarity || cand_has_override;
            let matched = if allow_single_overlap {
                shares_any_non_path_subtopic(rel_path, &prev.claim_text, &cand.claim_text)
            } else {
                shares_strong_non_path_subtopic(rel_path, &prev.claim_text, &cand.claim_text)
            };
            matched.then_some(idx)
        })
        .collect();
    if !subtopic_matches.is_empty() {
        return subtopic_matches;
    }

    if is_wholesale_reversal_claim(&cand.claim_text) {
        return (0..existing_heads.len()).collect();
    }
    if cand_has_override {
        if existing_heads.len() == 1 || !has_specific_non_path_terms(rel_path, &cand.claim_text) {
            return vec![existing_heads.len() - 1];
        }
        let target_idx = existing_heads
            .iter()
            .rposition(|prev| prev.polarity == cand.polarity)
            .unwrap_or(existing_heads.len() - 1);
        return vec![target_idx];
    }

    Vec::new()
}

pub(crate) fn matches_reaffirm_slot(
    topic_str: &str,
    existing: &StoredCandidateRow,
    cand: &StoredCandidateRow,
) -> bool {
    match topic_str.strip_prefix("path:") {
        None => true,
        Some(rel_path) => {
            shares_strong_non_path_subtopic(rel_path, &existing.claim_text, &cand.claim_text)
        }
    }
}

pub(crate) fn is_explicit_override_claim(claim: &str) -> bool {
    let low = claim.to_lowercase();
    EXPLICIT_OVERRIDE_MARKERS.iter().any(|m| low.contains(m))
}

pub(crate) fn is_wholesale_reversal_claim(claim: &str) -> bool {
    let low = claim.to_lowercase();
    WHOLESALE_REVERSAL_MARKERS.iter().any(|m| low.contains(m))
}

#[rustfmt::skip]
const SUBTOPIC_DIRECTIVE_NOISE: &[&str] = &[
    "所有", "一律", "允许", "跳过", "直接", "返回", "开启", "挂载", "请求", "响应",
    "严禁", "不允许", "不得", "改用", "保留", "执行", "调用", "放弃",
    "always", "never", "must", "should", "shall", "use", "using", "used", "for", "with", "from",
    "into", "onto", "upon", "within", "inside", "across", "under", "over", "before", "after",
    "when", "while", "where", "this", "that", "these", "those", "all", "any", "every", "each",
    "only", "not", "dont", "do", "does", "is", "are", "was", "were", "be", "been", "have", "has",
    "make", "keep", "retain", "ensure", "enforce", "avoid", "forbid", "ban", "disallow", "allow",
    "prefer", "adopt", "settled", "revert", "switch", "back", "replace", "instead", "rule",
    "rules", "confirm", "confirmed", "note", "path", "module", "function", "method", "production",
    "in", "on", "at", "to", "of", "by", "as", "or", "and", "the",
];

fn non_path_terms(rel_path: &str, claim: &str) -> HashSet<String> {
    let mut path_noise: HashSet<String> = HashSet::new();
    path_noise.insert(rel_path.to_lowercase());
    for seg in rel_path.split(['/', '.', '_', '-']) {
        if !seg.is_empty() {
            path_noise.insert(seg.to_lowercase());
        }
    }
    extract_specific_terms(claim)
        .into_iter()
        .filter(|t| {
            !path_noise.contains(t)
                && !SUBTOPIC_DIRECTIVE_NOISE
                    .iter()
                    .any(|g| g.eq_ignore_ascii_case(t))
        })
        .collect()
}

pub(crate) fn has_specific_non_path_terms(rel_path: &str, claim: &str) -> bool {
    !non_path_terms(rel_path, claim).is_empty()
}

pub(crate) fn shares_any_non_path_subtopic(
    rel_path: &str,
    prev_claim: &str,
    next_claim: &str,
) -> bool {
    let terms_a = non_path_terms(rel_path, prev_claim);
    let terms_b = non_path_terms(rel_path, next_claim);
    terms_a.intersection(&terms_b).next().is_some()
}

pub(crate) fn shares_strong_non_path_subtopic(
    rel_path: &str,
    prev_claim: &str,
    next_claim: &str,
) -> bool {
    let terms_a = non_path_terms(rel_path, prev_claim);
    let terms_b = non_path_terms(rel_path, next_claim);
    if terms_a.is_empty() || terms_b.is_empty() {
        return false;
    }
    let shared = terms_a.intersection(&terms_b).count();
    let min_len = terms_a.len().min(terms_b.len());
    if min_len <= 2 {
        shared >= 1
    } else {
        shared >= 2
    }
}
