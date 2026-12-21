//! Calendar/relative deadline parsing and post-expiry decay predicates (`DRS-289`).

use crate::recall_format::{SECS_PER_DAY, civil_from_days, days_from_civil, parse_iso_date_utc};

const TRANSITIONAL_CONDITION_MARKERS: &[&str] = &[
    "发版前",
    "上线前",
    "迁移期",
    "过渡期",
    "暂时先",
    "先临时",
    "临时先",
    "阶段性",
    "for now",
    "temporarily ",
    "until ",
    "during migration",
];

/// Parses an explicit or relative deadline from `text` anchored to `created_at` (UTC Unix seconds).
#[must_use]
pub(crate) fn parse_temporal_expiry_unix(text: &str, created_at: i64) -> Option<i64> {
    let lower = text.to_lowercase();
    let base_ts = created_at.max(0);

    for tok in lower.split(|c: char| !(c.is_ascii_digit() || c == '-' || c == '/')) {
        if tok.len() >= 8
            && let Some(day_start) = parse_iso_date_utc(tok)
        {
            return Some(day_start.saturating_add(SECS_PER_DAY - 1));
        }
    }

    if base_ts > 0
        && let Some(md_ts) = parse_cjk_month_day_expiry(&lower, base_ts)
    {
        return Some(md_ts);
    }

    if let Some(rel_delta) = parse_relative_duration_secs(&lower) {
        return Some(base_ts.saturating_add(rel_delta));
    }

    let has_cjk_day = lower.char_indices().any(|(i, ch)| {
        ch == '今'
            && lower[i + ch.len_utf8()..]
                .chars()
                .next()
                .is_some_and(|n| matches!(n, '天' | '晚' | '日'))
    });
    if has_cjk_day || lower.contains("today") || lower.contains("tonight") {
        return Some(base_ts.saturating_add(SECS_PER_DAY));
    }

    let has_cjk_week = lower.char_indices().any(|(i, ch)| {
        ch == '周'
            && lower[..i]
                .chars()
                .last()
                .is_some_and(|p| matches!(p, '本' | '这' | '下'))
    });
    if has_cjk_week || lower.contains("this week") {
        return Some(base_ts.saturating_add(7 * SECS_PER_DAY));
    }

    let has_cjk_month = lower.contains("月底")
        || lower
            .char_indices()
            .any(|(i, ch)| ch == '月' && (lower[..i].ends_with('本') || lower.contains("再切回")));
    if has_cjk_month || lower.contains("this month") || lower.contains("end of month") {
        return Some(base_ts.saturating_add(31 * SECS_PER_DAY));
    }
    None
}

fn parse_cjk_month_day_expiry(lower: &str, base_ts: i64) -> Option<i64> {
    let (year, _, _) = civil_from_days(base_ts.div_euclid(SECS_PER_DAY));
    for (m_pos, _) in lower.match_indices('月') {
        let before = &lower[..m_pos];
        let m_digits: String = before
            .chars()
            .rev()
            .take_while(|c| c.is_ascii_digit())
            .collect::<String>()
            .chars()
            .rev()
            .collect();
        let after = &lower[m_pos + '月'.len_utf8()..];
        let d_digits: String = after.chars().take_while(|c| c.is_ascii_digit()).collect();
        if !m_digits.is_empty()
            && !d_digits.is_empty()
            && let (Ok(m), Ok(d)) = (m_digits.parse::<u32>(), d_digits.parse::<u32>())
            && (1..=12).contains(&m)
            && (1..=31).contains(&d)
        {
            let rest = &after[d_digits.len()..];
            if rest.starts_with(['日', '号']) {
                return days_from_civil(year, m, d)
                    .checked_mul(SECS_PER_DAY)
                    .map(|s| s.saturating_add(SECS_PER_DAY - 1));
            }
        }
    }
    None
}

fn parse_relative_duration_secs(lower: &str) -> Option<i64> {
    for (pos, _) in lower.match_indices('内') {
        let before = &lower[..pos];
        if let Some((unit_bytes, mult)) = if before.ends_with(['天', '日']) {
            Some(('天'.len_utf8(), SECS_PER_DAY))
        } else if before.ends_with('周') {
            Some(('周'.len_utf8(), 7 * SECS_PER_DAY))
        } else if before.ends_with("小时") {
            Some(("小时".len(), 3_600))
        } else {
            None
        } {
            let digits: String = before[..before.len() - unit_bytes]
                .trim_end()
                .chars()
                .rev()
                .take_while(|c| c.is_ascii_digit())
                .collect::<String>()
                .chars()
                .rev()
                .collect();
            if let Ok(n) = digits.parse::<i64>()
                && (1..=365).contains(&n)
            {
                return n.checked_mul(mult);
            }
        }
    }
    for (unit, mult) in [(" days", SECS_PER_DAY), (" weeks", 7 * SECS_PER_DAY)] {
        if let Some(pos) = lower.find(unit) {
            let digits: String = lower[..pos]
                .trim_end()
                .chars()
                .rev()
                .take_while(|c| c.is_ascii_digit())
                .collect::<String>()
                .chars()
                .rev()
                .collect();
            if let Ok(n) = digits.parse::<i64>()
                && (1..=365).contains(&n)
            {
                return n.checked_mul(mult);
            }
        }
    }
    None
}

/// Returns true strictly when a time/condition-bounded item's parsed deadline has passed `reference_now`
/// (or, for undated transitional markers, after 14 days have elapsed in project history).
#[must_use]
pub(crate) fn has_expired_temporal_bound(text: &str, created_at: i64, reference_now: i64) -> bool {
    if reference_now <= created_at {
        return false;
    }
    if let Some(expiry_ts) = parse_temporal_expiry_unix(text, created_at) {
        return reference_now > expiry_ts;
    }
    is_time_or_condition_bounded(text)
        && reference_now.saturating_sub(created_at) > 14 * SECS_PER_DAY
}

/// Returns true when a directive is bounded to a temporary time window or transitional expiry condition.
#[must_use]
pub(crate) fn is_time_or_condition_bounded(text: &str) -> bool {
    let lower = text.to_lowercase();
    if TRANSITIONAL_CONDITION_MARKERS
        .iter()
        .any(|m| lower.contains(m))
        || parse_temporal_expiry_unix(text, 1_767_225_600).is_some()
        || lower.contains("就删")
        || lower.contains("再切回")
    {
        return true;
    }
    for (pos, ch) in lower.char_indices() {
        if matches!(ch, '等' | '待') {
            let after = &lower[pos + ch.len_utf8()..];
            let clause = after
                .split(['。', '；', ';', '\n', '\r'])
                .next()
                .unwrap_or(after);
            if ["跑完", "切完", "上线后", "稳定后", "下线后", "完成后"]
                .iter()
                .any(|c| clause.contains(c))
            {
                return true;
            }
        }
    }
    false
}
