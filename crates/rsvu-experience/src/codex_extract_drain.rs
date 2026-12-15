//! Segmented offline catch-up and EOF prefix recomputation drain helpers.

use std::collections::BTreeSet;

use rusqlite::{TransactionBehavior, params};

use rsvu_core::{RepoId, RsvuError, RuleVersion, SessionId, SourceId, TurnSeq, WorktreeId};
use rsvu_storage::StoragePool;

use crate::model::{IngestExtractMode, WindowBudget, WindowExtractReport};
use crate::topic_merge::map_tx_err;
use crate::window_sql::{apply_version_bumps_in_tx, record_version_bumps};
use crate::window_tx::{recompute_session_experience_in_tx, recompute_session_segment_in_tx};

/// Drains deferred (`pending_recompute = 1`) sessions in bounded `segment_turns` transactions,
/// and guarantees EOF `OfflineCatchup` / `PrefixPenetratingRecompute` calls still execute.
pub(crate) fn drain_deferred_sessions_segmented(
    pool: &StoragePool,
    host: &str,
    source_id: &SourceId,
    mode: IngestExtractMode,
    budget: WindowBudget,
    rule_version: RuleVersion,
    already_ran_prefix_batches: bool,
) -> Result<Vec<WindowExtractReport>, RsvuError> {
    let mut reports = Vec::new();
    match mode {
        IngestExtractMode::OnlineAppend => Ok(reports),
        IngestExtractMode::PrefixPenetratingRecompute { from_turn } => {
            if already_ran_prefix_batches {
                return Ok(reports);
            }
            let scopes = load_source_session_scopes(pool, host, source_id)?;
            if scopes.is_empty() {
                return Ok(reports);
            }
            pool.with_writer(|conn| {
                let tx = conn
                    .transaction_with_behavior(TransactionBehavior::Immediate)
                    .map_err(map_tx_err)?;
                let mut shared_bumped = BTreeSet::new();
                let mut local_bumped = BTreeSet::new();
                for (repo_id, worktree_id, session_id) in &scopes {
                    let rep = recompute_session_experience_in_tx(
                        &tx,
                        host,
                        source_id,
                        session_id,
                        repo_id,
                        worktree_id,
                        from_turn,
                        mode,
                        budget,
                        rule_version,
                    )?;
                    record_version_bumps(
                        &rep,
                        repo_id,
                        worktree_id,
                        &mut shared_bumped,
                        &mut local_bumped,
                    );
                    reports.push(rep);
                }
                apply_version_bumps_in_tx(&tx, &shared_bumped, &local_bumped)?;
                tx.commit().map_err(map_tx_err)?;
                Ok(())
            })?;
            Ok(reports)
        }
        IngestExtractMode::OfflineCatchup { segment_turns } => {
            let step = segment_turns.max(1);
            let pending_sids = load_pending_session_ids(pool, host, source_id)?;
            for sid in pending_sids {
                let scope_ranges = load_session_scope_turn_ranges(pool, host, source_id, &sid)?;
                if scope_ranges.is_empty() {
                    pool.with_writer(|conn| {
                        let tx = conn
                            .transaction_with_behavior(TransactionBehavior::Immediate)
                            .map_err(map_tx_err)?;
                        tx.execute(
                            "UPDATE sessions SET pending_recompute = 0
                             WHERE host = ?1 AND source_id = ?2 AND session_id = ?3",
                            params![host, source_id.as_str(), sid.as_str()],
                        )
                        .map_err(map_tx_err)?;
                        tx.commit().map_err(map_tx_err)?;
                        Ok(())
                    })?;
                    continue;
                }

                let mut segments: Vec<(RepoId, WorktreeId, TurnSeq, TurnSeq)> = Vec::new();
                for (repo_id, worktree_id, min_seq, max_seq) in scope_ranges {
                    let mut cur = min_seq.as_u32();
                    let max_u32 = max_seq.as_u32();
                    while cur <= max_u32 {
                        let end = cur.saturating_add(step - 1).min(max_u32);
                        segments.push((
                            repo_id.clone(),
                            worktree_id.clone(),
                            TurnSeq::new(cur),
                            TurnSeq::new(end),
                        ));
                        cur = end.saturating_add(1);
                        if end == u32::MAX {
                            break;
                        }
                    }
                }

                let total_segs = segments.len();
                for (idx, (repo_id, worktree_id, seg_start, seg_end)) in
                    segments.into_iter().enumerate()
                {
                    let is_last = idx + 1 == total_segs;
                    let rep = pool.with_writer(|conn| {
                        let tx = conn
                            .transaction_with_behavior(TransactionBehavior::Immediate)
                            .map_err(map_tx_err)?;
                        let rep = recompute_session_segment_in_tx(
                            &tx,
                            host,
                            source_id,
                            &sid,
                            &repo_id,
                            &worktree_id,
                            seg_start,
                            Some(seg_end),
                            is_last,
                            budget,
                            rule_version,
                        )?;
                        let mut shared_bumped = BTreeSet::new();
                        let mut local_bumped = BTreeSet::new();
                        record_version_bumps(
                            &rep,
                            &repo_id,
                            &worktree_id,
                            &mut shared_bumped,
                            &mut local_bumped,
                        );
                        apply_version_bumps_in_tx(&tx, &shared_bumped, &local_bumped)?;
                        tx.commit().map_err(map_tx_err)?;
                        Ok(rep)
                    })?;
                    reports.push(rep);
                }
            }
            Ok(reports)
        }
    }
}

fn load_pending_session_ids(
    pool: &StoragePool,
    host: &str,
    source_id: &SourceId,
) -> Result<Vec<SessionId>, RsvuError> {
    pool.with_reader(|conn| {
        let mut st = conn
            .prepare(
                "SELECT session_id FROM sessions
                 WHERE host = ?1 AND source_id = ?2 AND pending_recompute = 1
                 ORDER BY session_id ASC",
            )
            .map_err(map_tx_err)?;
        let rows = st
            .query_map(params![host, source_id.as_str()], |r| r.get::<_, String>(0))
            .map_err(map_tx_err)?;
        let mut out = Vec::new();
        for item in rows {
            out.push(SessionId::parse(&item.map_err(map_tx_err)?)?);
        }
        Ok(out)
    })
}

fn load_source_session_scopes(
    pool: &StoragePool,
    host: &str,
    source_id: &SourceId,
) -> Result<Vec<(RepoId, WorktreeId, SessionId)>, RsvuError> {
    let sql = "SELECT DISTINCT sc.repo_id, sc.worktree_id, s.session_id
         FROM sessions s
         JOIN (
             SELECT host, source_id, session_id, repo_id, worktree_id FROM messages
             UNION
             SELECT host, source_id, session_id, repo_id, worktree_id FROM actions
         ) sc ON sc.host = s.host AND sc.source_id = s.source_id AND sc.session_id = s.session_id
         WHERE s.host = ?1 AND s.source_id = ?2
         ORDER BY s.session_id ASC, sc.repo_id ASC, sc.worktree_id ASC";
    pool.with_reader(|conn| {
        let mut st = conn.prepare(sql).map_err(map_tx_err)?;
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
        for item in rows {
            let (rp, wt, sid) = item.map_err(map_tx_err)?;
            out.push((
                RepoId::parse(&rp)?,
                WorktreeId::parse(&wt)?,
                SessionId::parse(&sid)?,
            ));
        }
        Ok(out)
    })
}

fn load_session_scope_turn_ranges(
    pool: &StoragePool,
    host: &str,
    source_id: &SourceId,
    session_id: &SessionId,
) -> Result<Vec<(RepoId, WorktreeId, TurnSeq, TurnSeq)>, RsvuError> {
    pool.with_reader(|conn| {
        let mut st = conn
            .prepare(
                "SELECT repo_id, worktree_id, MIN(turn_seq), MAX(turn_seq)
                 FROM (
                     SELECT repo_id, worktree_id, turn_seq FROM messages
                      WHERE host = ?1 AND source_id = ?2 AND session_id = ?3
                     UNION ALL
                     SELECT repo_id, worktree_id, turn_seq FROM actions
                      WHERE host = ?1 AND source_id = ?2 AND session_id = ?3
                 )
                 GROUP BY repo_id, worktree_id
                 ORDER BY repo_id ASC, worktree_id ASC",
            )
            .map_err(map_tx_err)?;
        let rows = st
            .query_map(
                params![host, source_id.as_str(), session_id.as_str()],
                |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, i64>(2)?,
                        r.get::<_, i64>(3)?,
                    ))
                },
            )
            .map_err(map_tx_err)?;
        let mut out = Vec::new();
        for item in rows {
            let (rp, wt, min_r, max_r) = item.map_err(map_tx_err)?;
            out.push((
                RepoId::parse(&rp)?,
                WorktreeId::parse(&wt)?,
                TurnSeq::from_sqlite_i64(min_r)?,
                TurnSeq::from_sqlite_i64(max_r)?,
            ));
        }
        Ok(out)
    })
}
