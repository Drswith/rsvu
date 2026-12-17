//! UTC trailing-month windowing and human-readable formatter for `rsvu stats` (`DRS-213`).

use crate::recall_format::civil_from_days;
use crate::stats_store::IndexStatsReport;

const SECS_PER_DAY: i64 = 86_400;

pub(crate) fn trailing_12_months(now_unix: i64) -> Vec<String> {
    let ts = now_unix.max(0);
    let (cur_year, cur_month, _) = civil_from_days(ts.div_euclid(SECS_PER_DAY));
    let cur_total_months = cur_year * 12 + i64::from(cur_month) - 1;
    let mut out = Vec::with_capacity(12);
    for offset in (0..12_i64).rev() {
        let m_idx = cur_total_months - offset;
        let y = m_idx.div_euclid(12);
        let m = m_idx.rem_euclid(12) + 1;
        out.push(format!("{y:04}-{m:02}"));
    }
    out
}

/// Formats an [`IndexStatsReport`] as human-readable terminal text without exposing raw content.
#[must_use]
pub fn format_stats_human(report: &IndexStatsReport) -> String {
    let mut out = String::new();
    let scope_label = match (&report.repo_id, &report.worktree_id) {
        (Some(r), Some(w)) => format!("project ({}/{})", r.as_str(), w.as_str()),
        _ => "all-indexed".to_owned(),
    };
    out.push_str(&format!("rsvu stats (scope: {scope_label})\n"));
    out.push_str(&format!(
        "Totals: sessions={}, messages={}, actions={}, decisions_active={} (confirmed={}, inferred={}, global={})\n",
        report.total_sessions,
        report.total_messages,
        report.total_actions,
        report.total_decisions_active,
        report.confirmed_decisions_active,
        report.inferred_decisions_active,
        report.global_decisions_active,
    ));
    out.push_str(&format!(
        "Storage: db={:.2} MiB, wal={:.2} MiB, shm={:.2} KiB\n",
        report.storage.db_bytes as f64 / (1024.0 * 1024.0),
        report.storage.wal_bytes as f64 / (1024.0 * 1024.0),
        report.storage.shm_bytes as f64 / 1024.0,
    ));
    out.push_str(&format!(
        "Privacy: policy_version={}, migrated={}, exclusion_rules={}, forgotten_sessions={}\n",
        report.privacy.privacy_policy_version,
        report.privacy.policy_migrated,
        report.privacy.exclusion_rules_count,
        report.privacy.forgotten_sessions_count,
    ));
    if !report.by_host.is_empty() {
        out.push_str("By Host:\n");
        for h in &report.by_host {
            out.push_str(&format!(
                "  - {}: sessions={}, messages={}, actions={}\n",
                h.host, h.sessions, h.messages, h.actions
            ));
        }
    }
    out.push_str("Last 12 Months Activity (UTC):\n");
    for m in &report.last_12_months {
        out.push_str(&format!(
            "  - {}: sessions={}, messages={}\n",
            m.month, m.sessions, m.messages
        ));
    }
    out
}
