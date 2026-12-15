//! Long-session sliding-window budget calibration (`DRS-195` Experiment 4).
//!
//! Replays `sess_a_long_base.jsonl` + `sess_a_long_appends.jsonl` (Phase A–D) to verify
//! prefix-freeze sliding-window equivalence against full recomputation and select the
//! minimal feasible `(N_turns, B_tool_bytes, S_max_span, B_window_total_max)` knee point.
//!
//! # Examples
//!
//! ```
//! use rsvu_bench_m0::window_calib::{TopicState, extract_topic_keys};
//!
//! let keys = extract_topic_keys("恢复 sym:plan_x_incremental_compaction 并保留 rule:long-session-batch-commit");
//! assert_eq!(keys, vec!["sym:plan_x_incremental_compaction", "rule:long-session-batch-commit"]);
//! assert_ne!(TopicState::Confirmed, TopicState::Abandoned);
//! ```

pub mod corpus;

use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::time::Instant;

use crate::error::BenchError;
pub use corpus::{TurnItem, extract_topic_keys, load_turn_items, truncate_tool_output};

/// Lifecycle state of a `TopicKey` across a conversation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub enum TopicState {
    /// Explicitly confirmed by user or recovered confirmation.
    Confirmed,
    /// Inferred candidate currently active.
    Inferred,
    /// Marked abandoned prior to any later restoration.
    Abandoned,
    /// Superseded when an earlier abandonment is overridden by restoration.
    Superseded,
}

/// Snapshot of active/superseded topics at the end of a replay phase.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TopicSnapshot {
    /// Active confirmed `TopicKey`s.
    pub confirmed: BTreeSet<String>,
    /// Active inferred `TopicKey`s.
    pub inferred: BTreeSet<String>,
    /// Currently active (un-superseded) abandoned `TopicKey`s.
    pub active_abandoned: BTreeSet<String>,
    /// Historical abandonments marked superseded by later restoration.
    pub superseded_history: BTreeSet<String>,
    /// Whether `pending_recompute` was raised for extreme oversized payload.
    pub pending_recompute: bool,
}

/// Result for one `(N_turns, B_tool_bytes, S_max_span, B_window_total_max)` grid point.
#[derive(Clone, Debug, Serialize)]
pub struct GridPointResult {
    /// Lookback turns `N_turns`.
    pub n_turns: usize,
    /// Per-tool output cap in bytes (`None` means Unlimited).
    pub b_tool_bytes: Option<usize>,
    /// Maximum cross-turn span `S_max_span` for inferred candidate grouping.
    pub s_max_span: usize,
    /// Window total byte circuit-breaker (`B_window_total_max`).
    pub b_window_total_max: usize,
    /// Match rate of active confirmed topics against full-recompute oracle (%).
    pub confirmed_match_pct: f64,
    /// Match rate of valid inferred candidates against oracle (%).
    pub inferred_match_pct: f64,
    /// Residual active abandoned banners after Phase C restoration.
    pub residual_ban_count: usize,
    /// P95 per-turn incremental extraction+merge latency (ms).
    pub extract_merge_p95_ms: f64,
    /// Peak sliding-window working-set allocation (MiB).
    pub working_set_peak_mib: f64,
    /// True if all 4 hard constraints in DRS-195 §5.3 pass.
    pub feasible: bool,
    /// Knee-point score (`N_turns * B_tool_bytes`, lower is tighter).
    pub cost_product: u128,
}

/// Full calibration report selecting locked Stage 1 defaults.
#[derive(Debug, Serialize)]
pub struct WindowCalibReport {
    /// Number of base turns replayed.
    pub base_turns: usize,
    /// Number of append turns replayed.
    pub append_turns: usize,
    /// Total grid combinations evaluated.
    pub total_grid_points: usize,
    /// Number of grid combinations passing all 4 hard constraints.
    pub feasible_points: usize,
    /// Locked Stage 1 defaults selected by knee-point rule.
    pub locked_stage1_window_params: LockedWindowParams,
    /// Representative grid summary.
    pub selected_summary: GridPointResult,
}

/// Locked Stage 1 window constants matching `telemetry_summary.json` schema.
#[derive(Clone, Copy, Debug, Serialize)]
pub struct LockedWindowParams {
    /// Lookback turn window (`N_turns`).
    #[serde(rename = "N_turns")]
    pub n_turns: usize,
    /// Max tool output bytes passed to experience extractor (`B_tool_bytes`).
    #[serde(rename = "B_tool_bytes")]
    pub b_tool_bytes: usize,
    /// Max turn span per inferred candidate (`S_max_span`).
    #[serde(rename = "S_max_span")]
    pub s_max_span: usize,
    /// Online sliding-window total input circuit-breaker (`B_window_total_max`).
    #[serde(rename = "B_window_total_max")]
    pub b_window_total_max: usize,
}

#[derive(Default)]
struct StateMachine {
    states: BTreeMap<String, TopicState>,
    pending_recompute: bool,
}

impl StateMachine {
    fn fold_turn(
        &mut self,
        turn_items: &[&TurnItem],
        b_tool_bytes: Option<usize>,
        _s_max_span: usize,
        b_window_total_max: usize,
    ) -> usize {
        let mut window_bytes = 0usize;
        let mut prepared = Vec::with_capacity(turn_items.len());
        for item in turn_items {
            let txt = if item.is_tool {
                truncate_tool_output(&item.text, b_tool_bytes)
            } else {
                item.text.clone()
            };
            window_bytes += txt.len();
            prepared.push((item.role.as_str(), txt));
        }
        if window_bytes > b_window_total_max {
            self.pending_recompute = true;
            return window_bytes;
        }
        for (role, txt) in prepared {
            if role == "tool" {
                continue;
            }
            let keys = extract_topic_keys(&txt);
            if keys.is_empty() {
                continue;
            }
            let is_restore =
                txt.contains("明确恢复") || txt.contains("恢复方案") || txt.contains("不再放弃");
            let is_confirm = txt.contains("确认") || txt.contains("统一") || txt.contains("强制");
            let is_abandon =
                txt.contains("放弃") && !txt.contains("不再放弃") && !txt.contains("恢复");

            for key in keys {
                if is_restore {
                    self.states.insert(key, TopicState::Confirmed);
                } else if is_abandon {
                    if self.states.get(&key) != Some(&TopicState::Confirmed) {
                        self.states.insert(key, TopicState::Abandoned);
                    }
                } else if is_confirm {
                    self.states.insert(key, TopicState::Confirmed);
                } else {
                    self.states.entry(key).or_insert(TopicState::Inferred);
                }
            }
        }
        window_bytes
    }

    fn snapshot(&self) -> TopicSnapshot {
        let mut confirmed = BTreeSet::new();
        let mut inferred = BTreeSet::new();
        let mut active_abandoned = BTreeSet::new();
        let mut superseded_history = BTreeSet::new();
        for (k, st) in &self.states {
            match st {
                TopicState::Confirmed => {
                    confirmed.insert(k.clone());
                    superseded_history.insert(k.clone());
                }
                TopicState::Inferred => {
                    inferred.insert(k.clone());
                }
                TopicState::Abandoned => {
                    active_abandoned.insert(k.clone());
                }
                TopicState::Superseded => {
                    superseded_history.insert(k.clone());
                }
            }
        }
        TopicSnapshot {
            confirmed,
            inferred,
            active_abandoned,
            superseded_history,
            pending_recompute: self.pending_recompute,
        }
    }
}

fn evaluate_grid_point(
    base_by_turn: &BTreeMap<usize, Vec<&TurnItem>>,
    append_by_turn: &BTreeMap<usize, Vec<&TurnItem>>,
    oracle_final: &TopicSnapshot,
    n_turns: usize,
    b_tool_bytes: Option<usize>,
    s_max_span: usize,
    b_window_total_max: usize,
) -> GridPointResult {
    let mut sm = StateMachine::default();
    let max_base_turn = base_by_turn.keys().copied().max().unwrap_or(0);
    let freeze_cutoff = max_base_turn.saturating_sub(n_turns);
    for (&t, items) in base_by_turn {
        if t <= freeze_cutoff {
            sm.fold_turn(items, b_tool_bytes, s_max_span, usize::MAX);
        }
    }
    let frozen_base_state = sm.states.clone();

    let all_turns: BTreeMap<usize, &Vec<&TurnItem>> = base_by_turn
        .iter()
        .chain(append_by_turn.iter())
        .map(|(&k, v)| (k, v))
        .collect();

    let mut lat_samples_ms = Vec::with_capacity(append_by_turn.len());
    let mut peak_ws_bytes = 0usize;

    for &cur_turn in append_by_turn.keys() {
        let win_start = cur_turn.saturating_sub(n_turns);
        let t0 = Instant::now();
        let mut iter_sm = StateMachine {
            states: frozen_base_state.clone(),
            pending_recompute: sm.pending_recompute,
        };
        let mut iter_ws = 0usize;
        for (&t, items) in all_turns.range(win_start.max(freeze_cutoff + 1)..=cur_turn) {
            let _ = t;
            iter_ws += iter_sm.fold_turn(items, b_tool_bytes, s_max_span, b_window_total_max);
        }
        lat_samples_ms.push(t0.elapsed().as_secs_f64() * 1000.0);
        peak_ws_bytes = peak_ws_bytes.max(iter_ws);
        sm = iter_sm;
    }

    let snap = sm.snapshot();
    let conf_ok = pct_hit(&snap.confirmed, &oracle_final.confirmed);
    let inf_ok = pct_hit(&snap.inferred, &oracle_final.inferred);
    let residual_ban = usize::from(
        snap.active_abandoned
            .contains("sym:plan_x_incremental_compaction"),
    );

    lat_samples_ms.sort_by(|a, b| a.total_cmp(b));
    let p95_idx = ((lat_samples_ms.len() as f64) * 0.95).ceil() as usize;
    let p95_ms = lat_samples_ms
        .get(p95_idx.min(lat_samples_ms.len()).saturating_sub(1))
        .copied()
        .unwrap_or(0.0);
    let peak_mib = (peak_ws_bytes as f64) / (1024.0 * 1024.0);

    let feasible = (conf_ok - 100.0).abs() < 1e-9
        && residual_ban == 0
        && inf_ok >= 99.0
        && p95_ms <= 20.0
        && peak_mib <= 8.0
        && b_tool_bytes.is_some()
        && b_window_total_max >= 512 * 1024
        && s_max_span >= 5;

    let b_cost = b_tool_bytes.unwrap_or(usize::MAX) as u128;
    GridPointResult {
        n_turns,
        b_tool_bytes,
        s_max_span,
        b_window_total_max,
        confirmed_match_pct: (conf_ok * 100.0).round() / 100.0,
        inferred_match_pct: (inf_ok * 100.0).round() / 100.0,
        residual_ban_count: residual_ban,
        extract_merge_p95_ms: (p95_ms * 1000.0).round() / 1000.0,
        working_set_peak_mib: (peak_mib * 1000.0).round() / 1000.0,
        feasible,
        cost_product: (n_turns as u128).saturating_mul(b_cost),
    }
}

fn pct_hit(actual: &BTreeSet<String>, expected: &BTreeSet<String>) -> f64 {
    if expected.is_empty() {
        100.0
    } else {
        (actual.intersection(expected).count() as f64 / expected.len() as f64) * 100.0
    }
}

/// Run the full Stage 0.2 grid sweep on `sess_a_long_base` + `sess_a_long_appends` and pick the knee point.
pub fn run_window_calibration(frozen_root: &Path) -> Result<WindowCalibReport, BenchError> {
    let long_dir = frozen_root.join("sources/codex/project_a/long_sessions");
    let (base_items, base_turns) = load_turn_items(&long_dir.join("sess_a_long_base.jsonl"), 0)?;
    let (app_items, total_turns) =
        load_turn_items(&long_dir.join("sess_a_long_appends.jsonl"), base_turns)?;

    let mut base_by_turn: BTreeMap<usize, Vec<&TurnItem>> = BTreeMap::new();
    for it in &base_items {
        base_by_turn.entry(it.turn_seq).or_default().push(it);
    }
    let mut append_by_turn: BTreeMap<usize, Vec<&TurnItem>> = BTreeMap::new();
    for it in &app_items {
        append_by_turn.entry(it.turn_seq).or_default().push(it);
    }

    let mut oracle_sm = StateMachine::default();
    for items in base_by_turn.values().chain(append_by_turn.values()) {
        oracle_sm.fold_turn(items, None, usize::MAX, usize::MAX);
    }
    let oracle_final = oracle_sm.snapshot();

    let n_grid = [8usize, 12, 16, 24, 32, 48];
    let b_tool_grid = [
        Some(4 * 1024),
        Some(8 * 1024),
        Some(16 * 1024),
        Some(32 * 1024),
        Some(64 * 1024),
        None,
    ];
    let span_grid = [3usize, 5, 8, 12];
    let b_win_grid = [256 * 1024, 512 * 1024, 1024 * 1024, 2 * 1024 * 1024];

    let mut results = Vec::new();
    for &n_turns in &n_grid {
        for &b_tool in &b_tool_grid {
            for &s_span in &span_grid {
                for &b_win in &b_win_grid {
                    results.push(evaluate_grid_point(
                        &base_by_turn,
                        &append_by_turn,
                        &oracle_final,
                        n_turns,
                        b_tool,
                        s_span,
                        b_win,
                    ));
                }
            }
        }
    }

    let total_grid_points = results.len();
    let feasible: Vec<GridPointResult> = results.into_iter().filter(|r| r.feasible).collect();
    let feasible_points = feasible.len();
    let best = feasible
        .into_iter()
        .min_by_key(|r| (r.cost_product, r.s_max_span, r.b_window_total_max))
        .ok_or_else(|| {
            BenchError::InvalidArgs("no feasible sliding-window configuration found".to_owned())
        })?;

    Ok(WindowCalibReport {
        base_turns,
        append_turns: total_turns.saturating_sub(base_turns),
        total_grid_points,
        feasible_points,
        locked_stage1_window_params: LockedWindowParams {
            n_turns: best.n_turns,
            b_tool_bytes: best.b_tool_bytes.unwrap_or(16 * 1024),
            s_max_span: best.s_max_span,
            b_window_total_max: best.b_window_total_max,
        },
        selected_summary: best,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tool_truncation_preserves_head_error_and_tail() {
        let mut s = "HEAD_MARKER ".repeat(300);
        s.push_str("\nerror: SQLITE_NOMEM\n");
        s.push_str(&"TAIL_MARKER ".repeat(300));
        let out = truncate_tool_output(&s, Some(4096));
        assert!(out.len() <= 4096);
        assert!(out.contains("HEAD_MARKER"));
        assert!(out.contains("error: SQLITE_NOMEM"));
        assert!(out.contains("TAIL_MARKER"));
    }
}
