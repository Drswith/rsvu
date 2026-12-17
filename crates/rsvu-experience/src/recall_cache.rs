//! Version-validated warm cache for project-scoped `rsvu recall` queries (`DRS-213`).

use std::collections::HashMap;
use std::sync::Mutex;

use rusqlite::Connection;

use rsvu_core::{QueryFingerprint, RsvuError, resolve_scope};
use rsvu_storage::GlobalPolicyVersions;
use rsvu_storage::schema::{read_global_versions, read_project_version};

use crate::model::{AuditMetrics, AuditSnapshot};
use crate::query_cache::CacheKey;
use crate::recall::{RecallQueryRequest, RecallResponse, recall_with_conn_internal};

const MAX_RECALL_CACHE_ENTRIES: usize = 128;

#[derive(Debug, Clone)]
pub(crate) struct CachedRecallEntry {
    policy_versions: GlobalPolicyVersions,
    response: RecallResponse,
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn recall_cached_with_conn(
    cache: &Mutex<HashMap<CacheKey, CachedRecallEntry>>,
    last_privacy_version: &Mutex<u64>,
    audit: &AuditMetrics,
    conn: &Connection,
    req: &RecallQueryRequest,
) -> Result<(RecallResponse, AuditSnapshot), RsvuError> {
    let scope = resolve_scope(&req.cwd)?;
    let audit_key = format!("{}:{}", scope.repo_id.as_str(), scope.worktree_id.as_str());

    if req.allow_cross_project {
        let (resp, rows_scanned) = recall_with_conn_internal(conn, req)?;
        audit.record_reload_and_scan(&audit_key, rows_scanned);
        let mut req_audit = AuditSnapshot::default();
        req_audit
            .cache_reloads_by_project
            .insert(audit_key.clone(), 1);
        req_audit
            .experience_rows_scanned
            .insert(audit_key, rows_scanned);
        return Ok((resp, req_audit));
    }

    let normalized_q = format!(
        "recall|glob={}|lim={}|off={}|har={}|since={}|q={}",
        req.include_global_rules,
        req.limit.max(1),
        req.offset,
        req.harness_filter.as_deref().unwrap_or(""),
        req.since_unix.map_or_else(String::new, |s| s.to_string()),
        req.query.trim(),
    );
    let q_fp = QueryFingerprint::compute(
        &scope.repo_id,
        &scope.worktree_id,
        scope.subpath.as_deref(),
        &normalized_q,
    );
    let global_ver = read_global_versions(conn)?;
    let proj_ver = read_project_version(conn, &scope.repo_id, &scope.worktree_id)?;

    if let Ok(mut last_pv) = last_privacy_version.lock() {
        if *last_pv != 0
            && global_ver.privacy_policy_version != *last_pv
            && let Ok(mut map) = cache.lock()
        {
            map.clear();
        }
        *last_pv = global_ver.privacy_policy_version;
    }

    let cache_key = CacheKey {
        repo_id: scope.repo_id.clone(),
        worktree_id: scope.worktree_id.clone(),
        project_version: proj_ver,
        query_fingerprint: q_fp,
    };

    if let Ok(map) = cache.lock()
        && let Some(hit) = map.get(&cache_key)
    {
        let global_ok = hit.policy_versions.privacy_policy_version
            == global_ver.privacy_policy_version
            && hit.policy_versions.extractor_rule_version == global_ver.extractor_rule_version
            && hit.policy_versions.fts_tokenizer_version == global_ver.fts_tokenizer_version
            && (!req.include_global_rules
                || hit.policy_versions.global_rule_version == global_ver.global_rule_version);
        if global_ok {
            let mut out = hit.response.clone();
            out.cache_hit = true;
            out.experience_rows_scanned = 0;
            return Ok((out, AuditSnapshot::default()));
        }
    }

    let (resp, rows_scanned) = recall_with_conn_internal(conn, req)?;
    audit.record_reload_and_scan(&audit_key, rows_scanned);
    let mut req_audit = AuditSnapshot::default();
    req_audit
        .cache_reloads_by_project
        .insert(audit_key.clone(), 1);
    req_audit
        .experience_rows_scanned
        .insert(audit_key, rows_scanned);

    if let Ok(mut map) = cache.lock() {
        map.retain(|k, _| {
            !(k.repo_id == scope.repo_id
                && k.worktree_id == scope.worktree_id
                && k.project_version != proj_ver)
        });
        if map.len() >= MAX_RECALL_CACHE_ENTRIES {
            map.clear();
        }
        map.insert(
            cache_key,
            CachedRecallEntry {
                policy_versions: global_ver,
                response: resp.clone(),
            },
        );
    }

    Ok((resp, req_audit))
}
