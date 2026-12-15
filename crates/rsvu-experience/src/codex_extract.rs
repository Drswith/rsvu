//! Atomic single-transaction Codex JSONL ingestion + sliding-window extraction hook (`DRS-199`).

use rusqlite::{TransactionBehavior, params};
use std::collections::{BTreeSet, HashSet};
use std::path::Path;

use rsvu_core::{
    RepoId, ResolvedScope, RsvuError, RuleVersion, SessionId, SourceId, TurnSeq, WorktreeId,
};
use rsvu_ingest::{
    ExclusionPolicy, IngestCommitHook, IngestOptions, Redactor, ingest_codex_jsonl_file_with_hook,
};
use rsvu_storage::{
    IngestCommitReport, SourceBatch, SourceCursor, StoragePool, apply_purge_source_rows_in_tx,
};

use crate::model::{
    CodexExperienceIngestReport, DEFAULT_RULE_VERSION_NUM, IngestExtractMode, WindowBudget,
    WindowExtractReport,
};
use crate::topic_merge::map_tx_err;
use crate::window_sql::{
    apply_version_bumps_in_tx, collect_source_candidate_topics, reconcile_orphaned_topics_in_tx,
    record_version_bumps,
};
use crate::window_tx::{
    apply_ingest_and_experience_in_tx, recompute_session_experience_in_tx,
    recompute_session_segment_in_tx,
};

const CODEX_HOST: &str = "codex";

struct ExperienceCommitHook {
    mode: IngestExtractMode,
    budget: WindowBudget,
    rule_version: RuleVersion,
    windows: Vec<WindowExtractReport>,
}

impl IngestCommitHook for ExperienceCommitHook {
    fn commit_batch(
        &mut self,
        pool: &StoragePool,
        host: &str,
        source_id: &SourceId,
        batch: &SourceBatch<'_>,
    ) -> Result<IngestCommitReport, RsvuError> {
        let (ingest_report, mut reps) = pool.with_writer(|conn| {
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(map_tx_err)?;
            let out = apply_ingest_and_experience_in_tx(
                &tx,
                host,
                source_id,
                batch,
                self.mode,
                self.budget,
                self.rule_version,
            )?;
            tx.commit().map_err(map_tx_err)?;
            Ok(out)
        })?;
        self.windows.append(&mut reps);
        Ok(ingest_report)
    }

    fn purge_except(
        &mut self,
        pool: &StoragePool,
        host: &str,
        source_id: &SourceId,
        keep_sessions: &HashSet<String>,
        keep_messages: &HashSet<(String, String)>,
        keep_actions: &HashSet<(String, String)>,
        final_cursor: &SourceCursor,
        now_unix: i64,
    ) -> Result<(usize, usize), RsvuError> {
        pool.with_writer(|conn| {
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(map_tx_err)?;
            let pre_topics = collect_source_candidate_topics(&tx, host, source_id)?;
            let (deleted, mut local_bumped) = apply_purge_source_rows_in_tx(
                &tx,
                host,
                source_id,
                keep_sessions,
                keep_messages,
                keep_actions,
                final_cursor,
                now_unix,
                true,
            )?;
            let mut shared_bumped = BTreeSet::new();
            reconcile_orphaned_topics_in_tx(
                &tx,
                &pre_topics,
                &mut shared_bumped,
                &mut local_bumped,
            )?;
            apply_version_bumps_in_tx(&tx, &shared_bumped, &local_bumped)?;
            let bumped = local_bumped.len();
            tx.commit().map_err(map_tx_err)?;
            Ok((deleted, bumped))
        })
    }
}

/// Atomically ingests a Codex JSONL file and updates prefix-frozen candidates and merged decisions
/// inside the exact same SQLite commit transactions as `source_progress`.
#[allow(clippy::too_many_arguments)]
pub fn ingest_codex_file_and_extract(
    pool: &StoragePool,
    jsonl_path: &Path,
    source_id: &SourceId,
    default_scope: &ResolvedScope,
    exclusion: &ExclusionPolicy,
    redactor: &Redactor,
    now_unix: i64,
    options: &IngestOptions,
    mode: IngestExtractMode,
    budget: WindowBudget,
) -> Result<CodexExperienceIngestReport, RsvuError> {
    let mut effective_opts = options.clone();
    if let IngestExtractMode::OfflineCatchup { segment_turns } = mode {
        let seg = usize::try_from(segment_turns.max(1)).unwrap_or(32);
        effective_opts.batch_size = effective_opts.batch_size.clamp(1, seg);
    }

    let rule_version = RuleVersion::new(DEFAULT_RULE_VERSION_NUM)?;
    let mut hook = ExperienceCommitHook {
        mode,
        budget,
        rule_version,
        windows: Vec::new(),
    };

    let ingest = ingest_codex_jsonl_file_with_hook(
        pool,
        jsonl_path,
        source_id,
        default_scope,
        exclusion,
        redactor,
        now_unix,
        &effective_opts,
        &mut hook,
    )?;

    let ran_batches = !hook.windows.is_empty();
    let mut drained = drain_deferred_sessions_segmented(
        pool,
        CODEX_HOST,
        source_id,
        mode,
        budget,
        rule_version,
        ran_batches,
    )?;
    hook.windows.append(&mut drained);

    Ok(CodexExperienceIngestReport::from_outcome(
        &ingest,
        hook.windows,
    ))
}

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
