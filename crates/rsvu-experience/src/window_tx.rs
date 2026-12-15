//! Prefix-freeze sliding-window recomputation and single-transaction atomic commit (`DRS-199`).

use rusqlite::{OptionalExtension, Transaction, TransactionBehavior, params};
use std::collections::BTreeSet;

use rsvu_core::{
    RepoId, RsvuError, RuleVersion, SessionId, SourceId, TopicKey, TurnSeq, WorktreeId,
};
use rsvu_storage::{IngestCommitReport, SourceBatch, StoragePool, apply_source_batch_in_tx};

use crate::analyzer::analyze_turn_slice;
use crate::model::{
    DEFAULT_RULE_VERSION_NUM, IngestExtractMode, WindowBudget, WindowExtractReport,
};
use crate::topic_merge::{map_tx_err, reconcile_affected_topics_in_tx};
use crate::window_sql::{
    apply_version_bumps_in_tx, collect_source_candidate_topics, collect_source_sessions,
    collect_tail_topics, compute_window_start_seq, load_window_turns, push_touched_session,
    reconcile_orphaned_topics_in_tx, record_version_bumps,
};

/// Active Stage 1 extractor rule version constant (`RuleVersion(1)`).
pub const EXTRACTOR_RULE_VERSION: u32 = DEFAULT_RULE_VERSION_NUM;

/// Runs staging, prefix-frozen experience extraction, cross-window `TopicKey` merge, and
/// version bumps inside ONE caller-provided SQLite transaction.
pub(crate) fn apply_ingest_and_experience_in_tx(
    tx: &Transaction<'_>,
    host: &str,
    source_id: &SourceId,
    batch: &SourceBatch<'_>,
    mode: IngestExtractMode,
    budget: WindowBudget,
    rule_version: RuleVersion,
) -> Result<(IngestCommitReport, Vec<WindowExtractReport>), RsvuError> {
    let pre_topics = collect_source_candidate_topics(tx, host, source_id)?;
    let session_order = collect_source_sessions(tx, host, source_id)?;
    let (mut ingest_report, mut mutated_local_scopes) =
        apply_source_batch_in_tx(tx, host, source_id, batch, true)?;

    let mut touched_sessions: Vec<(RepoId, WorktreeId, SessionId, TurnSeq)> = Vec::new();
    for msg in batch.messages {
        push_touched_session(
            &mut touched_sessions,
            &msg.repo_id,
            &msg.worktree_id,
            &msg.session_id,
            msg.turn_seq,
        );
    }
    for act in batch.actions {
        push_touched_session(
            &mut touched_sessions,
            &act.repo_id,
            &act.worktree_id,
            &act.session_id,
            act.turn_seq,
        );
    }
    for upd in batch.action_exit_updates {
        if let Some((r, w, sid)) = session_order.iter().find(|(_, _, s)| s == &upd.session_id) {
            push_touched_session(&mut touched_sessions, r, w, sid, TurnSeq::new(0));
        }
    }

    let effective_mode = if batch.reconcile_full_source {
        for (r, w, sid) in &session_order {
            push_touched_session(&mut touched_sessions, r, w, sid, TurnSeq::new(0));
        }
        IngestExtractMode::PrefixPenetratingRecompute {
            from_turn: TurnSeq::new(0),
        }
    } else {
        mode
    };

    let mut shared_bumped_repos: BTreeSet<String> = BTreeSet::new();
    let mut reports = Vec::with_capacity(touched_sessions.len());

    for (repo_id, worktree_id, session_id, earliest_appended) in &touched_sessions {
        let mut rep = recompute_session_experience_in_tx(
            tx,
            host,
            source_id,
            session_id,
            repo_id,
            worktree_id,
            *earliest_appended,
            effective_mode,
            budget,
            rule_version,
        )?;
        record_version_bumps(
            &rep,
            repo_id,
            worktree_id,
            &mut shared_bumped_repos,
            &mut mutated_local_scopes,
        );
        if rep.local_version_bumped {
            mutated_local_scopes
                .insert((repo_id.as_str().to_owned(), worktree_id.as_str().to_owned()));
        } else if mutated_local_scopes
            .contains(&(repo_id.as_str().to_owned(), worktree_id.as_str().to_owned()))
        {
            rep.local_version_bumped = true;
        }
        reports.push(rep);
    }

    if (batch.reconcile_full_source || !pre_topics.is_empty()) && batch.reconcile_full_source {
        reconcile_orphaned_topics_in_tx(
            tx,
            &pre_topics,
            &mut shared_bumped_repos,
            &mut mutated_local_scopes,
        )?;
    }

    apply_version_bumps_in_tx(tx, &shared_bumped_repos, &mutated_local_scopes)?;
    ingest_report.scopes_version_bumped = mutated_local_scopes.len();

    Ok((ingest_report, reports))
}

/// Atomically commits messages, FTS5, actions, prefix-frozen experience candidates, cross-window
/// `TopicKey` merged decisions, `project_versions`, and `source_progress` in ONE transaction.
pub fn commit_ingest_and_experience_atomic(
    pool: &StoragePool,
    host: &str,
    source_id: &SourceId,
    batch: &SourceBatch<'_>,
    mode: IngestExtractMode,
    budget: WindowBudget,
) -> Result<(IngestCommitReport, Vec<WindowExtractReport>), RsvuError> {
    let rule_version = RuleVersion::new(EXTRACTOR_RULE_VERSION)?;

    pool.with_writer(|conn| {
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(map_tx_err)?;
        let res = apply_ingest_and_experience_in_tx(
            &tx,
            host,
            source_id,
            batch,
            mode,
            budget,
            rule_version,
        )?;
        tx.commit().map_err(map_tx_err)?;
        Ok(res)
    })
}

/// Executes prefix-freeze tail recomputation and cross-window `TopicKey` merge for one scoped session.
#[allow(clippy::too_many_arguments)]
pub fn recompute_session_experience_in_tx(
    tx: &Transaction<'_>,
    host: &str,
    source_id: &SourceId,
    session_id: &SessionId,
    repo_id: &RepoId,
    worktree_id: &WorktreeId,
    appended_min_seq: TurnSeq,
    mode: IngestExtractMode,
    budget: WindowBudget,
    rule_version: RuleVersion,
) -> Result<WindowExtractReport, RsvuError> {
    let raw_max_opt: Option<i64> = tx
        .query_row(
            "SELECT MAX(seq) FROM (
                SELECT MAX(turn_seq) AS seq FROM messages
                 WHERE host = ?1 AND source_id = ?2 AND session_id = ?3 AND repo_id = ?4 AND worktree_id = ?5
                UNION ALL
                SELECT MAX(turn_seq) AS seq FROM actions
                 WHERE host = ?1 AND source_id = ?2 AND session_id = ?3 AND repo_id = ?4 AND worktree_id = ?5
             )",
            params![
                host,
                source_id.as_str(),
                session_id.as_str(),
                repo_id.as_str(),
                worktree_id.as_str()
            ],
            |r| r.get(0),
        )
        .optional()
        .map_err(map_tx_err)?
        .flatten();

    let Some(raw_max) = raw_max_opt else {
        return Ok(WindowExtractReport::default());
    };
    let latest_seq = TurnSeq::from_sqlite_i64(raw_max)?;

    let window_start = compute_window_start_seq(
        tx,
        host,
        source_id,
        session_id,
        repo_id,
        worktree_id,
        latest_seq,
        appended_min_seq,
        mode,
        budget,
    )?;

    if mode == IngestExtractMode::OnlineAppend {
        let window_bytes: i64 = tx
            .query_row(
                "SELECT COALESCE(SUM(LENGTH(CAST(redacted_content AS BLOB))), 0) FROM messages
                 WHERE host = ?1 AND source_id = ?2 AND session_id = ?3
                   AND repo_id = ?4 AND worktree_id = ?5 AND turn_seq >= ?6",
                params![
                    host,
                    source_id.as_str(),
                    session_id.as_str(),
                    repo_id.as_str(),
                    worktree_id.as_str(),
                    window_start.to_sqlite_i64()
                ],
                |r| r.get(0),
            )
            .map_err(map_tx_err)?;
        if usize::try_from(window_bytes).unwrap_or(usize::MAX) > budget.max_online_window_bytes {
            tx.execute(
                "UPDATE sessions SET pending_recompute = 1
                 WHERE host = ?1 AND source_id = ?2 AND session_id = ?3",
                params![host, source_id.as_str(), session_id.as_str()],
            )
            .map_err(map_tx_err)?;
            return Ok(WindowExtractReport {
                window_start_seq: window_start.as_u32(),
                deferred_over_budget: true,
                ..WindowExtractReport::default()
            });
        }
    }

    let mut affected_topics = collect_tail_topics(
        tx,
        host,
        source_id,
        session_id,
        repo_id,
        worktree_id,
        window_start,
    )?;
    let candidates_deleted = tx
        .execute(
            "DELETE FROM experience_candidates
             WHERE host = ?1 AND source_id = ?2 AND session_id = ?3
               AND repo_id = ?4 AND worktree_id = ?5 AND turn_seq >= ?6",
            params![
                host,
                source_id.as_str(),
                session_id.as_str(),
                repo_id.as_str(),
                worktree_id.as_str(),
                window_start.to_sqlite_i64()
            ],
        )
        .map_err(map_tx_err)?;

    let load_from = window_start.window_start(budget.max_candidate_span_turns);
    let turns = load_window_turns(
        tx,
        host,
        source_id,
        session_id,
        repo_id,
        worktree_id,
        load_from,
    )?;
    let extracted = analyze_turn_slice(&turns, window_start, rule_version, budget);

    for cand in &extracted {
        affected_topics.insert(cand.topic_key.as_ref().map(|k| k.as_str().to_owned()));
        tx.execute(
            "INSERT INTO experience_candidates (
                repo_id, worktree_id, host, source_id, session_id,
                turn_seq, end_turn_seq, evidence_offset, rule_version,
                candidate_kind, status, confidence, topic_key, claim_text, created_at
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, 'active', ?11, ?12, ?13, ?14)
             ON CONFLICT(repo_id, worktree_id, host, source_id, session_id, evidence_offset, rule_version)
             DO UPDATE SET
                end_turn_seq = excluded.end_turn_seq,
                candidate_kind = excluded.candidate_kind,
                status = 'active',
                confidence = excluded.confidence,
                topic_key = excluded.topic_key,
                claim_text = excluded.claim_text",
            params![
                repo_id.as_str(),
                worktree_id.as_str(),
                host,
                source_id.as_str(),
                session_id.as_str(),
                cand.turn_seq.to_sqlite_i64(),
                cand.end_turn_seq.to_sqlite_i64(),
                cand.evidence_offset.to_sqlite_i64()?,
                i64::from(cand.rule_version.as_u32()),
                cand.polarity.encode_kind(cand.confirmation),
                i64::from(cand.confidence),
                cand.topic_key.as_ref().map(TopicKey::as_str),
                cand.claim_text,
                cand.created_at,
            ],
        )
        .map_err(map_tx_err)?;
    }

    if !matches!(mode, IngestExtractMode::OnlineAppend) || window_start.as_u32() == 0 {
        tx.execute(
            "UPDATE sessions SET pending_recompute = 0
             WHERE host = ?1 AND source_id = ?2 AND session_id = ?3",
            params![host, source_id.as_str(), session_id.as_str()],
        )
        .map_err(map_tx_err)?;
    }

    let (shared_changed, mutated_wts, reconciled_count) =
        reconcile_affected_topics_in_tx(tx, repo_id, worktree_id, &affected_topics)?;
    let local_changed = !mutated_wts.is_empty() || candidates_deleted > 0 || !extracted.is_empty();

    Ok(WindowExtractReport {
        window_start_seq: window_start.as_u32(),
        deferred_over_budget: false,
        candidates_deleted,
        candidates_inserted: extracted.len(),
        topics_reconciled: reconciled_count,
        shared_version_bumped: shared_changed,
        local_version_bumped: local_changed,
    })
}
