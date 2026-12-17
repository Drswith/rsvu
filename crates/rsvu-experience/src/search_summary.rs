//! UTF-8 boundary-preserving search summary truncation helper (`DRS-221`).

use std::collections::HashSet;

/// Maximum UTF-8 byte length kept inline in [`crate::search::SearchHit::summary_text`] (`DRS-221`).
pub(crate) const MAX_SEARCH_SUMMARY_BYTES: usize = 2_048;

const TRUNC_MARKER: &str = "[...truncated...]";

fn floor_char_boundary(s: &str, mut idx: usize) -> usize {
    idx = idx.min(s.len());
    while idx > 0 && !s.is_char_boundary(idx) {
        idx -= 1;
    }
    idx
}

fn ceil_char_boundary(s: &str, mut idx: usize) -> usize {
    idx = idx.min(s.len());
    while idx < s.len() && !s.is_char_boundary(idx) {
        idx += 1;
    }
    idx
}

fn find_earliest_query_offset(
    body: &str,
    query: &str,
    query_terms: &HashSet<String>,
) -> Option<usize> {
    let mut best: Option<usize> = None;
    let mut consider = |pos: usize| {
        if body.is_char_boundary(pos) {
            best = Some(best.map_or(pos, |cur| cur.min(pos)));
        }
    };
    let trimmed = query.trim();
    if !trimmed.is_empty()
        && let Some(pos) = body.find(trimmed)
    {
        consider(pos);
    }
    let has_ascii = (trimmed.is_ascii() && !trimmed.is_empty())
        || query_terms.iter().any(|t| t.is_ascii() && !t.is_empty());
    let ascii_low = if has_ascii {
        Some(body.to_ascii_lowercase())
    } else {
        None
    };
    if trimmed.is_ascii()
        && !trimmed.is_empty()
        && let Some(ref hay) = ascii_low
        && let Some(pos) = hay.find(&trimmed.to_ascii_lowercase())
    {
        consider(pos);
    }
    for term in query_terms {
        if term.is_empty() {
            continue;
        }
        if term.is_ascii() {
            if let Some(ref hay) = ascii_low
                && let Some(pos) = hay.find(&term.to_ascii_lowercase())
            {
                consider(pos);
            }
        } else if let Some(pos) = body.find(term.as_str()) {
            consider(pos);
        }
    }
    best
}

/// Bounds [`crate::search::SearchHit::summary_text`] to `<= max_bytes` on UTF-8 boundaries,
/// centering around the earliest query match when deep in a long message (`DRS-221`).
pub(crate) fn bound_search_summary(
    body: &str,
    query: &str,
    query_terms: &HashSet<String>,
    max_bytes: usize,
) -> String {
    if body.len() <= max_bytes || max_bytes < TRUNC_MARKER.len() * 2 + 8 {
        return body.to_owned();
    }
    let match_pos = find_earliest_query_offset(body, query, query_terms);
    let prefix_space = TRUNC_MARKER.len() + 1;
    let suffix_space = TRUNC_MARKER.len() + 1;
    let lead_limit = (max_bytes * 3) / 4;

    if match_pos.is_none_or(|p| p < lead_limit) {
        let end = floor_char_boundary(body, max_bytes.saturating_sub(suffix_space));
        return format!("{} {TRUNC_MARKER}", body[..end].trim_end());
    }

    let pos = match_pos.unwrap_or(0);
    let inner_budget = max_bytes.saturating_sub(prefix_space + suffix_space);
    let raw_start = pos.saturating_sub(inner_budget / 4);
    let (mut start, mut end) = if raw_start.saturating_add(inner_budget) >= body.len() {
        let tail_budget = max_bytes.saturating_sub(prefix_space);
        (
            ceil_char_boundary(body, body.len().saturating_sub(tail_budget)),
            body.len(),
        )
    } else {
        let s = ceil_char_boundary(body, raw_start);
        let e = floor_char_boundary(body, s.saturating_add(inner_budget));
        (s, e)
    };
    if start >= end {
        start = floor_char_boundary(body, pos);
        end = floor_char_boundary(body, start.saturating_add(inner_budget).min(body.len()));
    }
    let slice = body[start..end].trim();
    match (start > 0, end < body.len()) {
        (true, true) => format!("{TRUNC_MARKER} {slice} {TRUNC_MARKER}"),
        (true, false) => format!("{TRUNC_MARKER} {slice}"),
        (false, true) => format!("{slice} {TRUNC_MARKER}"),
        (false, false) => slice.to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bound_search_summary_preserves_short_and_slices_utf8_around_deep_match() {
        let short = "short rule summary";
        let mut terms = HashSet::new();
        terms.insert("deep_target_token".to_owned());
        assert_eq!(bound_search_summary(short, "rule", &terms, 256), short);

        let prefix = "测试中文prefix边界".repeat(250);
        let suffix = "后续日志内容".repeat(250);
        let body = format!("{prefix} deep_target_token {suffix}");
        let bounded = bound_search_summary(&body, "deep_target_token", &terms, 256);
        assert!(bounded.len() <= 256, "len={} > 256", bounded.len());
        assert!(bounded.contains("deep_target_token"));
        assert!(bounded.starts_with(TRUNC_MARKER));
        assert!(bounded.ends_with(TRUNC_MARKER));

        let zh_only = "中文日志信息".repeat(400);
        let zh_bounded = bound_search_summary(&zh_only, "不存在的词", &HashSet::new(), 120);
        assert!(zh_bounded.len() <= 120);
        assert!(zh_bounded.ends_with(TRUNC_MARKER));
    }
}
