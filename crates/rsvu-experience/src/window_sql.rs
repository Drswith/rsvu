//! Scoped SQLite readers, orphan reconcilers, and version-bump helpers for sliding-window transactions.

use rusqlite::{Connection, OptionalExtension, params};
use std::collections::{BTreeMap, BTreeSet};

use rsvu_core::{
    ByteOffset, MessageId, RepoId, RsvuError, SessionId, SourceId, TurnSeq, WorktreeId,
};

use crate::analyzer::{TurnActionInput, TurnInput};
use crate::model::{IngestExtractMode, WindowBudget, WindowExtractReport};
use crate::topic_merge::{map_tx_err, reconcile_affected_topics_in_tx};

#[allow(clippy::too_many_arguments)]
pub(crate) fn compute_window_start_seq(
    tx: &Connection,
    host: &str,
    source_id: &SourceId,
    session_id: &SessionId,
    repo_id: &RepoId,
    worktree_id: &WorktreeId,
    latest_seq: TurnSeq,
    appended_min_seq: TurnSeq,
    mode: IngestExtractMode,
    budget: WindowBudget,
) -> Result<TurnSeq, RsvuError> {
    let pending: i64 = tx
        .query_row(
            "SELECT COALESCE(pending_recompute, 0) FROM sessions
             WHERE host = ?1 AND source_id = ?2 AND session_id = ?3",
            params![host, source_id.as_str(), session_id.as_str()],
            |r| r.get(0),
        )
        .optional()
        .map_err(map_tx_err)?
        .unwrap_or(0);

    if pending == 1 && matches!(mode, IngestExtractMode::PrefixPenetratingRecompute { .. }) {
        return Ok(TurnSeq::new(0));
    }

    let span = budget.max_candidate_span_turns;
    let action_horizon = budget.effective_action_horizon_turns();
    let mut start = match mode {
        IngestExtractMode::PrefixPenetratingRecompute { from_turn } => {
            from_turn.window_start(action_horizon)
        }
        IngestExtractMode::OfflineCatchup { .. } => appended_min_seq.window_start(span),
        IngestExtractMode::OnlineAppend => {
            let lookback = budget.effective_lookback_turns();
            appended_min_seq
                .window_start(span)
                .min(latest_seq.window_start(lookback))
        }
    };

    let retry_floor = appended_min_seq.window_start(action_horizon);
    if retry_floor < start {
        let (src_s, sid_s, rep_s, wt_s) = (
            source_id.as_str(),
            session_id.as_str(),
            repo_id.as_str(),
            worktree_id.as_str(),
        );
        let (lo_i64, hi_i64) = (retry_floor.to_sqlite_i64(), start.to_sqlite_i64());
        let prior_cmd_sql = "SELECT MIN(seq) FROM (
            SELECT MIN(turn_seq) AS seq FROM experience_candidates
             WHERE host=?1 AND source_id=?2 AND session_id=?3 AND repo_id=?4 AND worktree_id=?5
               AND turn_seq>=?6 AND turn_seq<?7 AND topic_key LIKE 'cmd:%'
            UNION ALL
            SELECT MIN(turn_seq) AS seq FROM actions
             WHERE host=?1 AND source_id=?2 AND session_id=?3 AND repo_id=?4 AND worktree_id=?5
               AND turn_seq>=?6 AND turn_seq<?7 AND action_kind='command' AND COALESCE(exit_code,0)!=0)";
        let cmd_prior_min: Option<i64> = tx
            .query_row(
                prior_cmd_sql,
                params![host, src_s, sid_s, rep_s, wt_s, lo_i64, hi_i64],
                |r| r.get(0),
            )
            .optional()
            .map_err(map_tx_err)?
            .flatten();
        if let Some(cmd_raw) = cmd_prior_min {
            let cmd_seq = TurnSeq::from_sqlite_i64(cmd_raw)?;
            if cmd_seq < start {
                start = cmd_seq.window_start(span);
            }
        }
    }

    loop {
        if start.as_u32() == 0 {
            break;
        }
        let cur_i64 = start.to_sqlite_i64();
        let straddling_sql = "SELECT MIN(turn_seq) FROM experience_candidates
            WHERE host=?1 AND source_id=?2 AND session_id=?3 AND repo_id=?4 AND worktree_id=?5
              AND turn_seq<?6 AND end_turn_seq>=?6";
        let straddling_min: Option<i64> = tx
            .query_row(
                straddling_sql,
                params![
                    host,
                    source_id.as_str(),
                    session_id.as_str(),
                    repo_id.as_str(),
                    worktree_id.as_str(),
                    cur_i64
                ],
                |r| r.get(0),
            )
            .optional()
            .map_err(map_tx_err)?
            .flatten();

        let Some(earlier_raw) = straddling_min else {
            break;
        };
        let earlier = TurnSeq::from_sqlite_i64(earlier_raw)?;
        if earlier >= start {
            break;
        }
        start = earlier.window_start(span);
    }

    Ok(start)
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn load_window_turns(
    tx: &Connection,
    host: &str,
    source_id: &SourceId,
    session_id: &SessionId,
    repo_id: &RepoId,
    worktree_id: &WorktreeId,
    window_start: TurnSeq,
    load_to_inclusive: Option<TurnSeq>,
) -> Result<Vec<TurnInput>, RsvuError> {
    let max_seq_i64 = load_to_inclusive
        .map(TurnSeq::to_sqlite_i64)
        .unwrap_or(i64::MAX);
    let mut actions_by_seq: BTreeMap<u32, Vec<TurnActionInput>> = BTreeMap::new();
    {
        let mut act_stmt = tx
            .prepare(
                "SELECT turn_seq, action_id, action_kind, rel_path, command_name,
                        exit_code, reverted, evidence_offset, created_at
                 FROM actions
                 WHERE host = ?1 AND source_id = ?2 AND session_id = ?3
                   AND repo_id = ?4 AND worktree_id = ?5
                   AND turn_seq >= ?6 AND turn_seq <= ?7
                 ORDER BY turn_seq ASC, id ASC",
            )
            .map_err(map_tx_err)?;
        let rows = act_stmt
            .query_map(
                params![
                    host,
                    source_id.as_str(),
                    session_id.as_str(),
                    repo_id.as_str(),
                    worktree_id.as_str(),
                    window_start.to_sqlite_i64(),
                    max_seq_i64
                ],
                |r| {
                    Ok((
                        r.get::<_, i64>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, Option<String>>(3)?,
                        r.get::<_, Option<String>>(4)?,
                        r.get::<_, Option<i32>>(5)?,
                        r.get::<_, i64>(6)? != 0,
                        r.get::<_, i64>(7)?,
                        r.get::<_, i64>(8)?,
                    ))
                },
            )
            .map_err(map_tx_err)?;
        for item in rows {
            let (raw_seq, aid, kind, rel, cmd, code, rev, off, ts) = item.map_err(map_tx_err)?;
            let seq = TurnSeq::from_sqlite_i64(raw_seq)?;
            actions_by_seq
                .entry(seq.as_u32())
                .or_default()
                .push(TurnActionInput {
                    turn_seq: seq,
                    action_id: aid,
                    action_kind: kind,
                    rel_path: rel,
                    command_name: cmd,
                    exit_code: code,
                    reverted: rev,
                    evidence_offset: ByteOffset::from_sqlite_i64(off)?,
                    created_at: ts,
                });
        }
    }

    let mut msg_stmt = tx
        .prepare(
            "SELECT message_id, turn_seq, role, redacted_content, byte_offset, created_at
             FROM messages
             WHERE host = ?1 AND source_id = ?2 AND session_id = ?3
               AND repo_id = ?4 AND worktree_id = ?5
               AND turn_seq >= ?6 AND turn_seq <= ?7
             ORDER BY turn_seq ASC, byte_offset ASC",
        )
        .map_err(map_tx_err)?;
    let msg_rows = msg_stmt
        .query_map(
            params![
                host,
                source_id.as_str(),
                session_id.as_str(),
                repo_id.as_str(),
                worktree_id.as_str(),
                window_start.to_sqlite_i64(),
                max_seq_i64
            ],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, i64>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, i64>(4)?,
                    r.get::<_, i64>(5)?,
                ))
            },
        )
        .map_err(map_tx_err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(map_tx_err)?;
    drop(msg_stmt);

    let mut turns = Vec::with_capacity(msg_rows.len());
    for (mid, raw_seq, role, redacted, raw_off, ts) in msg_rows {
        let seq = TurnSeq::from_sqlite_i64(raw_seq)?;
        let turn_acts = actions_by_seq.remove(&seq.as_u32()).unwrap_or_default();
        turns.push(TurnInput {
            message_id: MessageId::parse(&mid)?,
            turn_seq: seq,
            role,
            redacted_content: redacted,
            byte_offset: ByteOffset::from_sqlite_i64(raw_off)?,
            created_at: ts,
            actions: turn_acts,
        });
    }

    for (seq_u32, acts) in actions_by_seq {
        if let Some(first) = acts.first() {
            turns.push(TurnInput {
                message_id: MessageId::parse(&format!("act-{seq_u32}-{}", first.action_id))?,
                turn_seq: TurnSeq::new(seq_u32),
                role: "tool".to_owned(),
                redacted_content: String::new(),
                byte_offset: first.evidence_offset,
                created_at: first.created_at,
                actions: acts,
            });
        }
    }
    turns.sort_by_key(|t| (t.turn_seq, t.byte_offset));
    Ok(turns)
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn collect_tail_topics(
    tx: &Connection,
    host: &str,
    source_id: &SourceId,
    session_id: &SessionId,
    repo_id: &RepoId,
    worktree_id: &WorktreeId,
    window_start: TurnSeq,
    window_end_inclusive: Option<TurnSeq>,
) -> Result<BTreeSet<Option<String>>, RsvuError> {
    let max_seq_i64 = window_end_inclusive
        .map(TurnSeq::to_sqlite_i64)
        .unwrap_or(i64::MAX);
    let mut pre_stmt = tx
        .prepare(
            "SELECT topic_key FROM experience_candidates
             WHERE host = ?1 AND source_id = ?2 AND session_id = ?3
               AND repo_id = ?4 AND worktree_id = ?5
               AND turn_seq >= ?6 AND turn_seq <= ?7",
        )
        .map_err(map_tx_err)?;
    let rows = pre_stmt
        .query_map(
            params![
                host,
                source_id.as_str(),
                session_id.as_str(),
                repo_id.as_str(),
                worktree_id.as_str(),
                window_start.to_sqlite_i64(),
                max_seq_i64
            ],
            |r| r.get::<_, Option<String>>(0),
        )
        .map_err(map_tx_err)?;
    let mut out = BTreeSet::new();
    for tk in rows {
        out.insert(tk.map_err(map_tx_err)?);
    }
    Ok(out)
}

pub(crate) fn collect_source_candidate_topics(
    tx: &Connection,
    host: &str,
    source_id: &SourceId,
) -> Result<Vec<(String, String, Option<String>)>, RsvuError> {
    let mut st = tx
        .prepare(
            "SELECT DISTINCT repo_id, worktree_id, topic_key FROM experience_candidates
             WHERE host = ?1 AND source_id = ?2",
        )
        .map_err(map_tx_err)?;
    let rows = st
        .query_map(params![host, source_id.as_str()], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?))
        })
        .map_err(map_tx_err)?;
    rows.collect::<Result<Vec<_>, _>>().map_err(map_tx_err)
}

/// Collects candidate topics only across explicit `(session_id, lo_seq, hi_seq)` turn windows.
pub(crate) fn collect_turn_window_candidate_topics(
    tx: &Connection,
    host: &str,
    source_id: &SourceId,
    turn_windows: &[(String, u32, u32)],
) -> Result<Vec<(String, String, Option<String>)>, RsvuError> {
    if turn_windows.is_empty() {
        return Ok(Vec::new());
    }
    let mut seen: BTreeSet<(String, String, Option<String>)> = BTreeSet::new();
    let mut st = tx
        .prepare_cached(
            "SELECT DISTINCT repo_id, worktree_id, topic_key FROM experience_candidates
             WHERE host = ?1 AND source_id = ?2 AND session_id = ?3
               AND turn_seq >= ?4 AND turn_seq <= ?5",
        )
        .map_err(map_tx_err)?;
    for (sid, lo, hi) in turn_windows {
        let rows = st
            .query_map(
                params![
                    host,
                    source_id.as_str(),
                    sid,
                    i64::from(*lo),
                    i64::from(*hi)
                ],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .map_err(map_tx_err)?;
        for r in rows {
            seen.insert(r.map_err(map_tx_err)?);
        }
    }
    Ok(seen.into_iter().collect())
}

pub(crate) fn collect_source_sessions(
    tx: &Connection,
    host: &str,
    source_id: &SourceId,
) -> Result<Vec<(RepoId, WorktreeId, SessionId)>, RsvuError> {
    let mut st = tx
        .prepare(
            "SELECT repo_id, worktree_id, session_id FROM sessions
             WHERE host = ?1 AND source_id = ?2",
        )
        .map_err(map_tx_err)?;
    let rows = st
        .query_map(params![host, source_id.as_str()], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
            ))
        })
        .map_err(map_tx_err)?;
    let mut out = Vec::new();
    for r in rows {
        let (rp, wt, sid) = r.map_err(map_tx_err)?;
        out.push((
            RepoId::parse(&rp)?,
            WorktreeId::parse(&wt)?,
            SessionId::parse(&sid)?,
        ));
    }
    Ok(out)
}

pub(crate) fn reconcile_orphaned_topics_in_tx(
    tx: &Connection,
    pre_topics: &[(String, String, Option<String>)],
    shared_bumped: &mut BTreeSet<String>,
    local_bumped: &mut BTreeSet<(String, String)>,
) -> Result<(), RsvuError> {
    let mut grouped: BTreeMap<(String, String), BTreeSet<Option<String>>> = BTreeMap::new();
    for (r, w, tk) in pre_topics {
        grouped
            .entry((r.clone(), w.clone()))
            .or_default()
            .insert(tk.clone());
    }
    for ((r_str, w_str), topics) in grouped {
        let r_id = RepoId::parse(&r_str)?;
        let w_id = WorktreeId::parse(&w_str)?;
        let (sh, wts, _) = reconcile_affected_topics_in_tx(tx, &r_id, &w_id, &topics)?;
        if sh {
            shared_bumped.insert(r_str.clone());
        }
        for mwt in wts {
            local_bumped.insert((r_str.clone(), mwt));
        }
    }
    tx.execute(
        "DELETE FROM decisions
         WHERE NOT EXISTS (
             SELECT 1 FROM decision_evidence e WHERE e.decision_id = decisions.decision_id
         )",
        [],
    )
    .map_err(map_tx_err)?;
    Ok(())
}

pub(crate) fn push_touched_session(
    list: &mut Vec<(RepoId, WorktreeId, SessionId, TurnSeq)>,
    repo_id: &RepoId,
    worktree_id: &WorktreeId,
    session_id: &SessionId,
    turn_seq: TurnSeq,
) {
    if let Some(entry) = list
        .iter_mut()
        .find(|(r, w, s, _)| r == repo_id && w == worktree_id && s == session_id)
    {
        if turn_seq < entry.3 {
            entry.3 = turn_seq;
        }
    } else {
        list.push((
            repo_id.clone(),
            worktree_id.clone(),
            session_id.clone(),
            turn_seq,
        ));
    }
}

pub(crate) fn record_version_bumps(
    rep: &WindowExtractReport,
    repo_id: &RepoId,
    worktree_id: &WorktreeId,
    shared_bumped: &mut BTreeSet<String>,
    local_bumped: &mut BTreeSet<(String, String)>,
) {
    if rep.shared_version_bumped {
        shared_bumped.insert(repo_id.as_str().to_owned());
    }
    if rep.local_version_bumped {
        local_bumped.insert((repo_id.as_str().to_owned(), worktree_id.as_str().to_owned()));
    }
}

pub(crate) fn apply_version_bumps_in_tx(
    tx: &Connection,
    shared_bumped: &BTreeSet<String>,
    local_bumped: &BTreeSet<(String, String)>,
) -> Result<(), RsvuError> {
    for repo_str in shared_bumped {
        tx.execute(
            "INSERT INTO repo_versions (repo_id, shared_version) VALUES (?1, 1)
             ON CONFLICT(repo_id) DO UPDATE SET shared_version = shared_version + 1",
            params![repo_str],
        )
        .map_err(map_tx_err)?;
    }
    for (repo_str, wt_str) in local_bumped {
        tx.execute(
            "INSERT INTO worktree_versions (repo_id, worktree_id, local_version)
             VALUES (?1, ?2, 1)
             ON CONFLICT(repo_id, worktree_id) DO UPDATE SET local_version = local_version + 1",
            params![repo_str, wt_str],
        )
        .map_err(map_tx_err)?;
    }
    Ok(())
}
