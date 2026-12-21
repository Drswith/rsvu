//! Relevance scoring, Monorepo suppression, zero-walk Hook rename remapping, and conflict pairing (`DRS-289`).

use std::collections::HashSet;
use std::path::Path;

use rsvu_core::{ProjectVersion, ResolvedScope};
use rsvu_ingest::tokenize_code_zh;
use rsvu_sqlite_ffi::Fts5TokenizeMode;

use crate::model::{
    ConfirmationState, HookFunnelStats, HookPromptResponse, ProjectQueryRequest, QueryMode,
    RecalledDecision, UnanchoredConflict,
};
use crate::promote_store::is_user_confirmed_decision;
use crate::rank_guards::{
    is_benign_non_logic_edit_prompt, is_stale_deleted_symbol_retention_rule_with_ctx,
};
use crate::rank_rename::{HookRenameContext, RenameMigration, detect_path_rename_migration_cached};
pub(crate) use crate::rank_render::extract_specific_terms;
use crate::rank_render::{format_hook_context, is_generic_term, shares_specific_domain_term};
use crate::rank_subject::{are_distinct_ascii_words, has_conflicting_entity_modifier};
use crate::stance_modality::is_scoped_exception_claim;

const MIN_HOOK_PROMPT_SCORE: i32 = 48;

pub(crate) fn rank_and_format_decisions(
    scope: &ResolvedScope,
    proj_ver: ProjectVersion,
    req: &ProjectQueryRequest,
    decisions: &[RecalledDecision],
) -> HookPromptResponse {
    let prompt_lower = req.prompt.to_lowercase();
    let mut funnel = HookFunnelStats {
        decisions_evaluated: decisions.len(),
        ..HookFunnelStats::default()
    };
    if req.mode == QueryMode::HookPrompt && is_benign_non_logic_edit_prompt(&prompt_lower) {
        return HookPromptResponse {
            repo_id: Some(scope.repo_id.clone()),
            worktree_id: Some(scope.worktree_id.clone()),
            project_version: proj_ver,
            cache_hit: false,
            items: Vec::new(),
            unanchored_conflicts: Vec::new(),
            formatted_context: String::new(),
            degraded_reason: None,
            funnel,
        };
    }
    let dir_scaffolding = extract_dir_scaffolding(&req.cwd, scope);
    let min_score = match req.mode {
        QueryMode::HookPrompt => MIN_HOOK_PROMPT_SCORE,
        QueryMode::ActiveQuery => 1,
    };

    let mut hook_rename_ctx = HookRenameContext::for_prompt(&req.cwd, scope, &req.prompt);
    let mut qualified: Vec<RecalledDecision> = Vec::new();
    for dec in decisions {
        let mut migration = match req.mode {
            QueryMode::HookPrompt => hook_rename_ctx.detect_hook_migration(dec),
            QueryMode::ActiveQuery => detect_path_rename_migration_cached(&req.cwd, scope, dec),
        };
        let s = score_decision_with_migration(
            &prompt_lower,
            &req.prompt,
            &dir_scaffolding,
            scope,
            dec,
            migration.as_ref(),
        );
        if s < min_score {
            funnel.below_threshold_filtered = funnel.below_threshold_filtered.saturating_add(1);
            continue;
        }
        if req.mode == QueryMode::HookPrompt
            && migration.is_none()
            && is_stale_deleted_symbol_retention_rule_with_ctx(
                &req.cwd,
                scope,
                dec,
                &mut hook_rename_ctx,
            )
        {
            if let Some(mig) = detect_path_rename_migration_cached(&req.cwd, scope, dec) {
                migration = Some(mig);
            } else {
                funnel.stale_guard_filtered = funnel.stale_guard_filtered.saturating_add(1);
                continue;
            }
        }
        let mut cloned = dec.clone();
        cloned.relevance_score = s;
        cloned.user_confirmed = is_user_confirmed_decision(dec);
        if let Some(mig) = migration
            && !cloned.summary_text.contains("[migrated:")
        {
            cloned.summary_text = format!(
                "[migrated: {} -> {}] {}",
                mig.old_path, mig.new_path, cloned.summary_text
            );
        }
        qualified.push(cloned);
    }

    let mut paired_ids: HashSet<String> = HashSet::new();
    let mut conflicts: Vec<UnanchoredConflict> = Vec::new();

    for i in 0..qualified.len() {
        for j in (i + 1)..qualified.len() {
            let a = &qualified[i];
            let b = &qualified[j];
            if a.topic_key.is_none()
                && b.topic_key.is_none()
                && a.polarity != b.polarity
                && !is_scoped_exception_claim(&a.summary_text)
                && !is_scoped_exception_claim(&b.summary_text)
                && !paired_ids.contains(&a.decision_id)
                && !paired_ids.contains(&b.decision_id)
                && shares_specific_domain_term(&a.summary_text, &b.summary_text)
            {
                paired_ids.insert(a.decision_id.clone());
                paired_ids.insert(b.decision_id.clone());
                conflicts.push(UnanchoredConflict {
                    side_a: a.clone(),
                    side_b: b.clone(),
                });
            }
        }
    }

    let mut items: Vec<RecalledDecision> = qualified
        .into_iter()
        .filter(|d| !paired_ids.contains(&d.decision_id))
        .collect();
    items.sort_by(|a, b| {
        b.relevance_score
            .cmp(&a.relevance_score)
            .then_with(|| b.evidence[0].created_at.cmp(&a.evidence[0].created_at))
            .then_with(|| a.decision_id.cmp(&b.decision_id))
    });
    let pre_limit_items = items.len();
    items.truncate(req.max_items);

    let (formatted_context, char_dropped) =
        format_hook_context(&items, &conflicts, req.max_context_chars);
    funnel.budget_truncated_items = pre_limit_items
        .saturating_sub(items.len())
        .saturating_add(char_dropped);

    HookPromptResponse {
        repo_id: Some(scope.repo_id.clone()),
        worktree_id: Some(scope.worktree_id.clone()),
        project_version: proj_ver,
        cache_hit: false,
        items,
        unanchored_conflicts: conflicts,
        formatted_context,
        degraded_reason: None,
        funnel,
    }
}

pub(crate) fn extract_dir_scaffolding(cwd: &Path, scope: &ResolvedScope) -> HashSet<String> {
    let mut set = HashSet::new();
    if let Some(sub) = &scope.subpath {
        for seg in sub.split(['/', '-', '_']) {
            if !seg.is_empty() {
                set.insert(seg.to_lowercase());
            }
        }
    }
    if let Some(name) = cwd.file_name().and_then(|s| s.to_str()) {
        for seg in name.split(['-', '_']) {
            if !seg.is_empty() {
                set.insert(seg.to_lowercase());
            }
        }
    }
    set
}

pub(crate) fn score_decision(
    prompt_lower: &str,
    raw_prompt: &str,
    dir_scaffolding: &HashSet<String>,
    scope: &ResolvedScope,
    dec: &RecalledDecision,
) -> i32 {
    score_decision_with_migration(prompt_lower, raw_prompt, dir_scaffolding, scope, dec, None)
}

pub(crate) fn score_decision_with_migration(
    prompt_lower: &str,
    raw_prompt: &str,
    dir_scaffolding: &HashSet<String>,
    scope: &ResolvedScope,
    dec: &RecalledDecision,
    migration: Option<&RenameMigration>,
) -> i32 {
    let mut score: i32 = 0;
    let mut direct_anchor_hit = false;
    let mut path_stem_opt: Option<String> = None;

    let effective_rel_path = migration.map(|m| m.new_path.as_str()).or_else(|| {
        dec.topic_key
            .as_ref()
            .and_then(|tk| tk.as_str().strip_prefix("path:"))
    });

    if let Some(tk) = &dec.topic_key {
        let raw = tk.as_str();
        let target = raw
            .split_once(':')
            .map(|(_, rest)| rest.to_lowercase())
            .unwrap_or_default();
        if let Some(eff_path) = effective_rel_path {
            let eff_lower = eff_path.to_lowercase();
            path_stem_opt = extract_file_stem(&eff_lower).map(str::to_owned);
            if prompt_lower.contains(&eff_lower) {
                score += if migration.is_some() { 54 } else { 60 };
                direct_anchor_hit = true;
            } else if eff_lower.ends_with('/') {
                let dir_base = eff_lower.trim_end_matches('/');
                let leaf = dir_base.rsplit_once('/').map_or(dir_base, |(_, d)| d);
                if leaf.len() >= 4
                    && !is_generic_term(leaf)
                    && !dir_scaffolding.contains(leaf)
                    && prompt_lower.contains(leaf)
                {
                    score += 48;
                    direct_anchor_hit = true;
                }
            } else if let Some(stem) = extract_file_stem(&eff_lower)
                && stem.len() >= 4
                && !is_generic_term(stem)
                && prompt_lower.contains(stem)
            {
                score += if migration.is_some() { 48 } else { 40 };
                direct_anchor_hit = true;
            }
        }
        if !direct_anchor_hit && !target.is_empty() && prompt_lower.contains(&target) {
            score += 60;
            direct_anchor_hit = true;
        } else if !direct_anchor_hit
            && let Some(stem) = extract_file_stem(&target)
            && stem.len() >= 4
            && !is_generic_term(stem)
            && prompt_lower.contains(stem)
        {
            score += 40;
            direct_anchor_hit = true;
        }
    }

    for tok in raw_prompt.split(|c: char| !c.is_ascii_alphanumeric() && c != '_') {
        if tok.len() >= 10
            && tok.chars().any(|c| c.is_ascii_lowercase())
            && tok.chars().filter(|c| c.is_ascii_uppercase()).count() >= 2
            && dec.summary_text.contains(tok)
        {
            score += 42;
            direct_anchor_hit = true;
            break;
        }
    }

    let summary_terms = extract_specific_terms(&dec.summary_text);
    let mut matched_spans: Vec<(usize, usize, String, bool)> = Vec::new();
    for tok in tokenize_code_zh(raw_prompt, Fts5TokenizeMode::Document) {
        if tok.term.chars().count() >= 2
            && !is_generic_term(&tok.term)
            && !tok.term.chars().all(|c| c.is_ascii_digit())
            && !dir_scaffolding.contains(&tok.term)
            && summary_terms.contains(&tok.term)
        {
            let is_ascii = tok.term.is_ascii();
            matched_spans.push((tok.start_byte, tok.end_byte, tok.term, is_ascii));
        }
    }
    matched_spans.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| b.1.cmp(&a.1)));
    let mut seen_terms: HashSet<String> = HashSet::new();
    let mut independent_spans = 0_usize;
    let mut last_kept_end: usize = 0;
    let mut last_kept_ascii = false;
    let mut has_any_kept = false;
    for (s, e, term, is_ascii) in matched_spans {
        let non_overlapping = if !has_any_kept {
            true
        } else if is_ascii && last_kept_ascii {
            are_distinct_ascii_words(raw_prompt, last_kept_end, s)
        } else {
            s >= last_kept_end
        };
        if non_overlapping && seen_terms.insert(term) {
            independent_spans += 1;
            last_kept_end = e;
            last_kept_ascii = is_ascii;
            has_any_kept = true;
        }
    }
    score += i32::try_from(independent_spans).unwrap_or(10) * 18;

    if independent_spans >= 2 && is_scoped_exception_claim(&dec.summary_text) {
        score += 18;
    }
    if dec.topic_key.is_none() && has_conflicting_entity_modifier(raw_prompt, &dec.summary_text) {
        score -= 48;
    }
    if !direct_anchor_hit
        && let Some(dec_stem) = path_stem_opt
        && prompt_mentions_other_source_file(prompt_lower, &dec_stem)
    {
        score -= 30;
    }
    if score > 0
        && let (Some(caller_sub), Some(rel_path)) = (scope.subpath.as_deref(), effective_rel_path)
    {
        if rel_path.starts_with(caller_sub) {
            score += 4;
        } else if rel_path.contains('/') {
            score -= if dec.confirmation == ConfirmationState::Inferred {
                45
            } else {
                15
            };
        }
    }
    if score > 0 && is_user_confirmed_decision(dec) {
        score += 10;
    }
    score
}

fn extract_file_stem(path_lower: &str) -> Option<&str> {
    if path_lower.ends_with('/') {
        return None;
    }
    let file = path_lower.rsplit_once('/').map_or(path_lower, |(_, f)| f);
    file.split_once('.').map(|(s, _)| s)
}

fn prompt_mentions_other_source_file(prompt_lower: &str, expected_stem: &str) -> bool {
    for raw in prompt_lower.split(|c: char| {
        c.is_whitespace() || matches!(c, '`' | '"' | '\'' | '，' | '。' | '（' | '）')
    }) {
        let tok = raw.trim_end_matches(['.', ',', ':', ';']);
        let Some((base, ext)) = tok.rsplit_once('.') else {
            continue;
        };
        if matches!(
            ext,
            "rs" | "ts" | "tsx" | "js" | "py" | "go" | "json" | "toml" | "md"
        ) {
            let stem = base.rsplit_once('/').map_or(base, |(_, f)| f);
            if !stem.is_empty() && stem != expected_stem {
                return true;
            }
        }
    }
    false
}
