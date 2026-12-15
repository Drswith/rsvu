//! Codex JSONL file ingestion + segmented experience extraction entrypoints.

use rusqlite::{TransactionBehavior, params};
use std::collections::BTreeSet;
use std::path::Path;

use rsvu_core::{
    RepoId, ResolvedScope, RsvuError, RuleVersion, SessionId, SourceId, TurnSeq, WorktreeId,
};
use rsvu_ingest::{ExclusionPolicy, IngestOptions, Redactor, ingest_codex_jsonl_file_with_options};
use rsvu_storage::StoragePool;

use crate::model::{
    CodexExperienceIngestReport, DEFAULT_RULE_VERSION_NUM, IngestExtractMode, WindowBudget,
    WindowExtractReport,
};
use crate::topic_merge::map_tx_err;
use crate::window_sql::{
    apply_version_bumps_in_tx, infer_latest_window_anchor, reconcile_orphaned_topics_in_tx,
    record_version_bumps,
};
use crate::window_tx::recompute_session_experience_in_tx;

const CODEX_HOST: &str = "codex";

/// Ingests a Codex JSONL file and updates prefix-frozen experience candidates and merged decisions.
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
    let pre_topics = pool.with_reader(|r| {
        let mut st = r
            .prepare(
                "SELECT DISTINCT repo_id, worktree_id, topic_key FROM experience_candidates
                 WHERE host = ?1 AND source_id = ?2",
            )
            .map_err(map_tx_err)?;
        let rows = st
            .query_map(params![CODEX_HOST, source_id.as_str()], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            })
            .map_err(map_tx_err)?;
        rows.collect::<Result<Vec<(String, String, Option<String>)>, _>>()
            .map_err(map_tx_err)
    })?;

    let ingest = ingest_codex_jsonl_file_with_options(
        pool,
        jsonl_path,
        source_id,
        default_scope,
        exclusion,
        redactor,
        now_unix,
        options,
    )?;

    let rule_version = RuleVersion::new(DEFAULT_RULE_VERSION_NUM)?;
    let sessions = pool.with_reader(|r| {
        let mut st = r
            .prepare(
                "SELECT repo_id, worktree_id, session_id FROM sessions
                 WHERE host = ?1 AND source_id = ?2
                 ORDER BY started_at ASC, rowid ASC",
            )
            .map_err(map_tx_err)?;
        let rows = st
            .query_map(params![CODEX_HOST, source_id.as_str()], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                ))
            })
            .map_err(map_tx_err)?;
        let mut list = Vec::new();
        for item in rows {
            let (r_s, w_s, s_s) = item.map_err(map_tx_err)?;
            list.push((
                RepoId::parse(&r_s)?,
                WorktreeId::parse(&w_s)?,
                SessionId::parse(&s_s)?,
            ));
        }
        Ok(list)
    })?;

    let mut windows = Vec::with_capacity(sessions.len());
    let eff_mode = if ingest.reconciled {
        IngestExtractMode::PrefixPenetratingRecompute {
            from_turn: TurnSeq::new(0),
        }
    } else {
        mode
    };

    for (repo_id, worktree_id, session_id) in &sessions {
        let rep = match eff_mode {
            IngestExtractMode::OfflineCatchup { segment_turns } => run_segmented_catchup(
                pool,
                source_id,
                session_id,
                repo_id,
                worktree_id,
                segment_turns,
                budget,
                rule_version,
            )?,
            other => pool.with_writer(|conn| {
                let tx = conn
                    .transaction_with_behavior(TransactionBehavior::Immediate)
                    .map_err(map_tx_err)?;
                let min_seq =
                    infer_latest_window_anchor(&tx, CODEX_HOST, source_id, session_id, budget)?;
                let rep = recompute_session_experience_in_tx(
                    &tx,
                    CODEX_HOST,
                    source_id,
                    session_id,
                    repo_id,
                    worktree_id,
                    min_seq,
                    other,
                    budget,
                    rule_version,
                )?;
                let mut shared = BTreeSet::new();
                let mut local = BTreeSet::new();
                record_version_bumps(&rep, repo_id, worktree_id, &mut shared, &mut local);
                apply_version_bumps_in_tx(&tx, &shared, &local)?;
                tx.commit().map_err(map_tx_err)?;
                Ok(rep)
            })?,
        };
        windows.push(rep);
    }

    if (ingest.reconciled || ingest.excluded || ingest.commit.messages_deleted > 0)
        && !pre_topics.is_empty()
    {
        pool.with_writer(|conn| {
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(map_tx_err)?;
            let mut shared = BTreeSet::new();
            let mut local = BTreeSet::new();
            reconcile_orphaned_topics_in_tx(&tx, &pre_topics, &mut shared, &mut local)?;
            apply_version_bumps_in_tx(&tx, &shared, &local)?;
            tx.commit().map_err(map_tx_err)?;
            Ok(())
        })?;
    }

    Ok(CodexExperienceIngestReport::from_outcome(&ingest, windows))
}

#[allow(clippy::too_many_arguments)]
fn run_segmented_catchup(
    pool: &StoragePool,
    source_id: &SourceId,
    session_id: &SessionId,
    repo_id: &RepoId,
    worktree_id: &WorktreeId,
    segment_turns: u32,
    budget: WindowBudget,
    rule_version: RuleVersion,
) -> Result<WindowExtractReport, RsvuError> {
    pool.with_writer(|conn| {
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(map_tx_err)?;
        let rep = recompute_session_experience_in_tx(
            &tx,
            CODEX_HOST,
            source_id,
            session_id,
            repo_id,
            worktree_id,
            TurnSeq::new(0),
            IngestExtractMode::OfflineCatchup { segment_turns },
            budget,
            rule_version,
        )?;
        let mut shared = BTreeSet::new();
        let mut local = BTreeSet::new();
        record_version_bumps(&rep, repo_id, worktree_id, &mut shared, &mut local);
        apply_version_bumps_in_tx(&tx, &shared, &local)?;
        tx.commit().map_err(map_tx_err)?;
        Ok(rep)
    })
}
