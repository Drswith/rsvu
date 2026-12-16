//! Per-batch transactional apply and window recomputation helpers for OpenCode SQLite extraction (`DRS-206`).

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

use rusqlite::{Connection, OptionalExtension, params};

use rsvu_core::{
    MessageId, RepoId, RsvuError, RuleVersion, SessionId, SourceId, TurnSeq, WorktreeId,
};
use rsvu_ingest::{
    ExclusionPolicy, OPENCODE_HOST, OpencodeIngestOptions, OpencodeMessageMeta, Redactor,
    parse_opencode_part_json, stage_opencode_part,
};
use rsvu_storage::{
    ExternalRowChange, SqlKeyValue, StagedAction, StagedMessage, record_scope_path_in_tx,
    upsert_external_records_on_conn,
};

use crate::model::{IngestExtractMode, WindowBudget, WindowExtractReport};
use crate::opencode_extract_meta::compute_session_fp_on_conn;
use crate::opencode_extract_purge::{has_tombstone, purge_deleted_part, record_touched};
use crate::topic_merge::map_tx_err;
use crate::window_sql::{
    apply_version_bumps_in_tx, collect_turn_window_candidate_topics,
    reconcile_orphaned_topics_in_tx, record_version_bumps,
};
use crate::window_tx::recompute_session_experience_on_conn;

#[derive(Default)]
pub(crate) struct OpencodeBatchStats {
    pub(crate) messages_upserted: usize,
    pub(crate) messages_updated: usize,
    pub(crate) messages_deleted: usize,
    pub(crate) actions_upserted: usize,
    pub(crate) excluded_records: usize,
    pub(crate) windows: Vec<WindowExtractReport>,
}

enum MessageMetaLookup {
    Owned(OpencodeMessageMeta),
    Absent,
    Rejected,
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn apply_opencode_batch_on_conn(
    conn: &Connection,
    source_id: &SourceId,
    changes: &[ExternalRowChange],
    opts: &OpencodeIngestOptions,
    exclusion: &ExclusionPolicy,
    redactor: &Redactor,
    now_unix: i64,
    mode: IngestExtractMode,
    budget: WindowBudget,
    rule_version: RuleVersion,
) -> Result<OpencodeBatchStats, RsvuError> {
    let turn_windows =
        collect_batch_turn_windows(conn, source_id, changes, budget.max_candidate_span_turns)?;
    let pre_topics =
        collect_turn_window_candidate_topics(conn, OPENCODE_HOST, source_id, &turn_windows)?;
    let mut next_seq_cache: BTreeMap<String, u32> = BTreeMap::new();
    let mut staged_msgs: Vec<StagedMessage> = Vec::new();
    let mut staged_acts: Vec<StagedAction> = Vec::new();
    let mut staged_sids: BTreeSet<String> = BTreeSet::new();
    let mut scope_paths: BTreeMap<(RepoId, WorktreeId), PathBuf> = BTreeMap::new();
    let mut touched_sessions: BTreeMap<(RepoId, WorktreeId, SessionId), (TurnSeq, bool)> =
        BTreeMap::new();
    let mut shared_bumped = BTreeSet::new();
    let mut local_bumped = BTreeSet::new();
    let mut deleted_count = 0_usize;
    let mut excluded_count = 0_usize;
    let mut had_mutations_or_deletes = false;

    for ch in changes {
        match ch {
            ExternalRowChange::Upsert(row) | ExternalRowChange::Update(row) => {
                let SqlKeyValue::Text(ref part_id) = row.pk else {
                    continue;
                };
                match evaluate_upsert_row(
                    conn,
                    source_id,
                    part_id,
                    &row.fields,
                    &mut next_seq_cache,
                    opts,
                    exclusion,
                    redactor,
                    now_unix,
                )? {
                    RowOutcome::Staged(sid_str, msg, acts, dir_opt) => {
                        staged_sids.insert(sid_str);
                        if let Some(dir) = dir_opt {
                            scope_paths
                                .entry((msg.repo_id.clone(), msg.worktree_id.clone()))
                                .or_insert(dir);
                        }
                        staged_msgs.push(*msg);
                        staged_acts.extend(acts);
                    }
                    RowOutcome::Purge { sid, excluded } => {
                        if excluded {
                            excluded_count = excluded_count.saturating_add(1);
                        }
                        purge_deleted_part(
                            conn,
                            source_id,
                            sid,
                            part_id,
                            &mut deleted_count,
                            &mut had_mutations_or_deletes,
                            &mut touched_sessions,
                            &mut shared_bumped,
                            &mut local_bumped,
                        )?;
                    }
                }
            }
            ExternalRowChange::Delete(SqlKeyValue::Text(part_id)) => {
                purge_deleted_part(
                    conn,
                    source_id,
                    None,
                    part_id,
                    &mut deleted_count,
                    &mut had_mutations_or_deletes,
                    &mut touched_sessions,
                    &mut shared_bumped,
                    &mut local_bumped,
                )?;
            }
            ExternalRowChange::Delete(_) => {}
        }
    }

    let rec_delta = upsert_external_records_on_conn(
        conn,
        OPENCODE_HOST,
        source_id,
        &staged_msgs,
        &staged_acts,
    )?;
    for ((r, w), p) in scope_paths {
        record_scope_path_in_tx(conn, &r, &w, &p)?;
    }
    if rec_delta.messages_updated > 0 || !rec_delta.old_scopes.is_empty() {
        had_mutations_or_deletes = true;
    }
    for (r, w, s, seq, existing_mutated) in rec_delta.touched_sessions {
        record_touched(&mut touched_sessions, r, w, s, seq, existing_mutated);
    }

    let mut scope_exists = conn
        .prepare_cached(
            "SELECT 1 FROM opencode_session_scopes
             WHERE host = ?1 AND source_id = ?2 AND session_id = ?3 LIMIT 1",
        )
        .map_err(map_tx_err)?;
    for sid in staged_sids {
        let already_recorded = scope_exists
            .query_row(params![OPENCODE_HOST, source_id.as_str(), &sid], |_| Ok(()))
            .optional()
            .map_err(map_tx_err)?
            .is_some();
        if already_recorded {
            continue;
        }
        let fp = compute_session_fp_on_conn(conn, source_id, &sid, opts, exclusion)?;
        conn.execute(
            "INSERT OR IGNORE INTO opencode_session_scopes (host, source_id, session_id, scope_fingerprint)
             VALUES (?1, ?2, ?3, ?4)",
            params![OPENCODE_HOST, source_id.as_str(), sid, fp],
        )
        .map_err(map_tx_err)?;
    }

    for (r, w) in rec_delta.old_scopes {
        local_bumped.insert((r, w));
    }

    let mut batch_windows = Vec::with_capacity(touched_sessions.len());
    for ((repo_id, worktree_id, session_id), (from_seq, force_prefix)) in touched_sessions {
        let eff_mode = if force_prefix {
            IngestExtractMode::PrefixPenetratingRecompute {
                from_turn: from_seq,
            }
        } else {
            mode
        };
        let mut rep = recompute_session_experience_on_conn(
            conn,
            OPENCODE_HOST,
            source_id,
            &session_id,
            &repo_id,
            &worktree_id,
            from_seq,
            eff_mode,
            budget,
            rule_version,
        )?;
        if deleted_count > 0 {
            rep.local_version_bumped = true;
        }
        record_version_bumps(
            &rep,
            &repo_id,
            &worktree_id,
            &mut shared_bumped,
            &mut local_bumped,
        );
        batch_windows.push(rep);
    }

    if had_mutations_or_deletes {
        reconcile_orphaned_topics_in_tx(conn, &pre_topics, &mut shared_bumped, &mut local_bumped)?;
    }
    apply_version_bumps_in_tx(conn, &shared_bumped, &local_bumped)?;

    Ok(OpencodeBatchStats {
        messages_upserted: rec_delta.messages_upserted,
        messages_updated: rec_delta.messages_updated,
        messages_deleted: deleted_count,
        actions_upserted: rec_delta.actions_upserted,
        excluded_records: excluded_count,
        windows: batch_windows,
    })
}

enum RowOutcome {
    Staged(
        String,
        Box<StagedMessage>,
        Vec<StagedAction>,
        Option<PathBuf>,
    ),
    Purge {
        sid: Option<SessionId>,
        excluded: bool,
    },
}

#[allow(clippy::too_many_arguments)]
fn evaluate_upsert_row(
    conn: &Connection,
    source_id: &SourceId,
    part_id: &str,
    fields: &[Option<String>],
    next_seq_cache: &mut BTreeMap<String, u32>,
    opts: &OpencodeIngestOptions,
    exclusion: &ExclusionPolicy,
    redactor: &Redactor,
    now_unix: i64,
) -> Result<RowOutcome, RsvuError> {
    let Some(message_id) = fields.first().and_then(|v| v.as_deref()) else {
        return Ok(RowOutcome::Purge {
            sid: None,
            excluded: false,
        });
    };
    let Some(session_id_raw) = fields.get(1).and_then(|v| v.as_deref()) else {
        return Ok(RowOutcome::Purge {
            sid: None,
            excluded: false,
        });
    };
    let sid_opt = SessionId::parse(session_id_raw).ok();
    if has_tombstone(conn, source_id, "excluded_session", session_id_raw)? {
        return Ok(RowOutcome::Purge {
            sid: sid_opt,
            excluded: true,
        });
    }
    let owned_msg = match lookup_message_meta_checked(conn, source_id, message_id, session_id_raw)?
    {
        MessageMetaLookup::Owned(m) => Some(m),
        MessageMetaLookup::Absent => None,
        MessageMetaLookup::Rejected => {
            return Ok(RowOutcome::Purge {
                sid: sid_opt,
                excluded: true,
            });
        }
    };
    let time_raw = fields
        .get(2)
        .and_then(|v| v.as_deref())
        .and_then(|s| s.parse::<i64>().ok());
    let Some(data_json) = fields.get(3).and_then(|v| v.as_deref()) else {
        return Ok(RowOutcome::Purge {
            sid: sid_opt,
            excluded: false,
        });
    };
    let sess_wd = lookup_session_effective_workdir(conn, source_id, session_id_raw)?;
    let Some(parsed) = parse_opencode_part_json(
        part_id,
        message_id,
        session_id_raw,
        time_raw,
        data_json,
        owned_msg.as_ref(),
        sess_wd.as_deref(),
        now_unix,
    ) else {
        return Ok(RowOutcome::Purge {
            sid: sid_opt,
            excluded: false,
        });
    };
    let mid = MessageId::parse(&parsed.part_id)?;
    let turn_seq =
        resolve_fallback_turn_seq(conn, source_id, &parsed.session_id, &mid, next_seq_cache)?;
    let resolved_dir = parsed
        .workdir_hint
        .clone()
        .or_else(|| opts.default_workdir.clone());
    Ok(
        match stage_opencode_part(&parsed, opts, exclusion, redactor, turn_seq)? {
            Some((msg, acts)) => RowOutcome::Staged(
                parsed.session_id.as_str().to_owned(),
                Box::new(msg),
                acts,
                resolved_dir,
            ),
            None => RowOutcome::Purge {
                sid: Some(parsed.session_id),
                excluded: true,
            },
        },
    )
}

fn collect_batch_turn_windows(
    conn: &Connection,
    source_id: &SourceId,
    changes: &[ExternalRowChange],
    span_turns: u32,
) -> Result<Vec<(String, u32, u32)>, RsvuError> {
    let mut windows = Vec::new();
    let mut lookup_scoped = conn
        .prepare_cached(
            "SELECT turn_seq FROM messages
             WHERE host = ?1 AND source_id = ?2 AND session_id = ?3 AND message_id = ?4 LIMIT 1",
        )
        .map_err(map_tx_err)?;
    let mut lookup_fallback = conn
        .prepare_cached(
            "SELECT session_id, turn_seq FROM messages
             WHERE host = ?1 AND source_id = ?2 AND message_id = ?3 LIMIT 1",
        )
        .map_err(map_tx_err)?;
    let query_fallback = |stmt: &mut rusqlite::CachedStatement<'_>,
                          id: &str|
     -> Result<Option<(String, i64)>, RsvuError> {
        stmt.query_row(params![OPENCODE_HOST, source_id.as_str(), id], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })
        .optional()
        .map_err(map_tx_err)
    };
    for ch in changes {
        let (part_id, sid_opt) = match ch {
            ExternalRowChange::Upsert(row) | ExternalRowChange::Update(row) => match row.pk {
                SqlKeyValue::Text(ref id) => (
                    id.as_str(),
                    row.fields
                        .get(1)
                        .and_then(|v| v.as_deref())
                        .filter(|s| !s.trim().is_empty()),
                ),
                _ => continue,
            },
            ExternalRowChange::Delete(SqlKeyValue::Text(id)) => (id.as_str(), None),
            ExternalRowChange::Delete(_) => continue,
        };
        let found: Option<(String, i64)> = if let Some(sid) = sid_opt {
            lookup_scoped
                .query_row(
                    params![OPENCODE_HOST, source_id.as_str(), sid, part_id],
                    |r| Ok((sid.to_owned(), r.get(0)?)),
                )
                .optional()
                .map_err(map_tx_err)?
        } else {
            query_fallback(&mut lookup_fallback, part_id)?
        };
        if let Some((sid, seq_raw)) = found {
            let seq = u32::try_from(seq_raw.max(0)).unwrap_or(0);
            windows.push((
                sid,
                seq.saturating_sub(span_turns),
                seq.saturating_add(span_turns),
            ));
        }
    }
    Ok(windows)
}

fn lookup_message_meta_checked(
    conn: &Connection,
    source_id: &SourceId,
    message_id: &str,
    session_id: &str,
) -> Result<MessageMetaLookup, RsvuError> {
    if has_tombstone(conn, source_id, "excluded_message", message_id)? {
        return Ok(MessageMetaLookup::Rejected);
    }
    let mut st = conn
        .prepare_cached(
            "SELECT parent_id, role, workdir, created_at FROM opencode_stage_meta
             WHERE host = ?1 AND source_id = ?2 AND kind = 'message' AND key_id = ?3",
        )
        .map_err(map_tx_err)?;
    let row: Option<(String, String, Option<String>, Option<i64>)> = st
        .query_row(
            params![OPENCODE_HOST, source_id.as_str(), message_id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .optional()
        .map_err(map_tx_err)?;
    Ok(match row {
        None => MessageMetaLookup::Absent,
        Some((parent_id, _, _, _)) if parent_id != session_id => MessageMetaLookup::Rejected,
        Some((_, role, wd, created_at)) => MessageMetaLookup::Owned(OpencodeMessageMeta {
            message_id: message_id.to_owned(),
            session_id: session_id.to_owned(),
            role,
            workdir: wd.map(PathBuf::from),
            created_at,
        }),
    })
}

fn lookup_session_effective_workdir(
    conn: &Connection,
    source_id: &SourceId,
    session_id: &str,
) -> Result<Option<PathBuf>, RsvuError> {
    let mut st = conn
        .prepare_cached(
            "SELECT COALESCE(s.workdir, p.workdir)
             FROM opencode_stage_meta s
             LEFT JOIN opencode_stage_meta p
               ON p.host = s.host AND p.source_id = s.source_id
              AND p.kind = 'project' AND p.key_id = s.parent_id
             WHERE s.host = ?1 AND s.source_id = ?2 AND s.kind = 'session' AND s.key_id = ?3",
        )
        .map_err(map_tx_err)?;
    let wd: Option<Option<String>> = st
        .query_row(
            params![OPENCODE_HOST, source_id.as_str(), session_id],
            |r| r.get(0),
        )
        .optional()
        .map_err(map_tx_err)?;
    Ok(wd.flatten().map(PathBuf::from))
}

fn resolve_fallback_turn_seq(
    conn: &Connection,
    source_id: &SourceId,
    session_id: &SessionId,
    message_id: &MessageId,
    cache: &mut BTreeMap<String, u32>,
) -> Result<u32, RsvuError> {
    let existing: Option<i64> = conn
        .query_row(
            "SELECT turn_seq FROM messages
             WHERE host = ?1 AND source_id = ?2 AND session_id = ?3 AND message_id = ?4",
            params![
                OPENCODE_HOST,
                source_id.as_str(),
                session_id.as_str(),
                message_id.as_str()
            ],
            |r| r.get(0),
        )
        .optional()
        .map_err(map_tx_err)?;
    if let Some(raw) = existing {
        return Ok(u32::try_from(raw.max(0)).unwrap_or(0));
    }
    let next = match cache.get(session_id.as_str()).copied() {
        Some(v) => v,
        None => {
            let max_raw: Option<i64> = conn
                .query_row(
                    "SELECT MAX(turn_seq) FROM messages
                     WHERE host = ?1 AND source_id = ?2 AND session_id = ?3",
                    params![OPENCODE_HOST, source_id.as_str(), session_id.as_str()],
                    |r| r.get(0),
                )
                .optional()
                .map_err(map_tx_err)?
                .flatten();
            max_raw.map_or(0, |m| u32::try_from(m.max(-1) + 1).unwrap_or(0))
        }
    };
    cache.insert(session_id.as_str().to_owned(), next.saturating_add(1));
    Ok(next)
}
