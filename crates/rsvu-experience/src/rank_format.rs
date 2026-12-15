//! Relevance scoring, Monorepo suppression, unanchored conflict pairing, and `hook-prompt` formatting.

use std::collections::HashSet;

use rsvu_core::{ProjectVersion, ResolvedScope};
use rsvu_ingest::tokenize_code_zh;
use rsvu_sqlite_ffi::Fts5TokenizeMode;

use crate::model::{
    CandidatePolarity, ConfirmationState, HookPromptResponse, ProjectQueryRequest, QueryMode,
    RecalledDecision, UnanchoredConflict,
};

const MIN_HOOK_PROMPT_SCORE: i32 = 34;

const GENERIC_BOILERPLATE_TERMS: &[&str] = &[
    "status",
    "timeout",
    "retry",
    "test",
    "cargo",
    "error",
    "file",
    "code",
    "update",
    "fix",
    "add",
    "check",
    "table",
    "css",
    "cli",
    "状态",
    "修改",
    "改为",
    "检查",
    "测试",
    "文件",
    "代码",
    "函数",
    "接口",
    "问题",
    "处理",
    "逻辑",
    "配置",
    "命令行",
    "序列化",
];

pub(crate) fn rank_and_format_decisions(
    scope: &ResolvedScope,
    proj_ver: ProjectVersion,
    req: &ProjectQueryRequest,
    mut decisions: Vec<RecalledDecision>,
) -> HookPromptResponse {
    let prompt_terms = extract_specific_terms(&req.prompt);
    let prompt_lower = req.prompt.to_lowercase();

    for dec in &mut decisions {
        dec.relevance_score = score_decision(&prompt_lower, &prompt_terms, scope, dec);
    }

    let min_score = match req.mode {
        QueryMode::HookPrompt => MIN_HOOK_PROMPT_SCORE,
        QueryMode::ActiveQuery => 1,
    };

    let qualified: Vec<RecalledDecision> = decisions
        .into_iter()
        .filter(|d| d.relevance_score >= min_score)
        .collect();

    let mut paired_ids: HashSet<String> = HashSet::new();
    let mut conflicts: Vec<UnanchoredConflict> = Vec::new();

    for i in 0..qualified.len() {
        for j in (i + 1)..qualified.len() {
            let a = &qualified[i];
            let b = &qualified[j];
            if a.topic_key.is_none()
                && b.topic_key.is_none()
                && a.polarity != b.polarity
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
    });
    items.truncate(req.max_items.max(1));

    let formatted_context = format_hook_context(&items, &conflicts, req.max_context_chars);

    HookPromptResponse {
        repo_id: Some(scope.repo_id.clone()),
        worktree_id: Some(scope.worktree_id.clone()),
        project_version: proj_ver,
        cache_hit: false,
        items,
        unanchored_conflicts: conflicts,
        formatted_context,
        degraded_reason: None,
    }
}

fn score_decision(
    prompt_lower: &str,
    prompt_terms: &HashSet<String>,
    scope: &ResolvedScope,
    dec: &RecalledDecision,
) -> i32 {
    let mut score: i32 = 0;

    if let Some(tk) = &dec.topic_key {
        let raw = tk.as_str();
        let target = raw
            .split_once(':')
            .map(|(_, rest)| rest.to_lowercase())
            .unwrap_or_default();
        if !target.is_empty() && prompt_lower.contains(&target) {
            score += 60;
        } else if let Some(stem) = target
            .rsplit_once('/')
            .map(|(_, file)| file)
            .and_then(|f| f.split_once('.').map(|(s, _)| s))
            && stem.len() >= 4
            && !is_generic_term(stem)
            && prompt_lower.contains(stem)
        {
            score += 40;
        }

        if let (Some(caller_sub), Some(rel_path)) =
            (scope.subpath.as_deref(), raw.strip_prefix("path:"))
        {
            if rel_path.starts_with(caller_sub) {
                score += 14;
            } else if rel_path.contains('/') {
                if dec.confirmation == ConfirmationState::Inferred {
                    score -= 45;
                } else {
                    score -= 15;
                }
            }
        }
    }

    let summary_terms = extract_specific_terms(&dec.summary_text);
    let overlap_count = prompt_terms.intersection(&summary_terms).count();
    let overlap_i32 = i32::try_from(overlap_count).unwrap_or(10);
    score += overlap_i32 * 18;

    if dec.confirmation == ConfirmationState::Confirmed && score > 0 {
        score += 6;
    }

    score
}

fn extract_specific_terms(text: &str) -> HashSet<String> {
    tokenize_code_zh(text, Fts5TokenizeMode::Document)
        .into_iter()
        .map(|t| t.term)
        .filter(|term| term.chars().count() >= 2 && !is_generic_term(term))
        .collect()
}

fn shares_specific_domain_term(a: &str, b: &str) -> bool {
    let sa = extract_specific_terms(a);
    let sb = extract_specific_terms(b);
    sa.intersection(&sb).next().is_some()
}

fn is_generic_term(term: &str) -> bool {
    GENERIC_BOILERPLATE_TERMS
        .iter()
        .any(|&g| g.eq_ignore_ascii_case(term))
}

fn format_hook_context(
    items: &[RecalledDecision],
    conflicts: &[UnanchoredConflict],
    max_chars: usize,
) -> String {
    if (items.is_empty() && conflicts.is_empty()) || max_chars == 0 {
        return String::new();
    }
    let mut buf = String::new();
    for item in items {
        let ev = &item.evidence[0];
        let tag = match (item.confirmation, item.polarity) {
            (ConfirmationState::Confirmed, CandidatePolarity::Adopt) => "CONFIRMED RULE",
            (ConfirmationState::Confirmed, CandidatePolarity::Abandon) => "CONFIRMED AVOID",
            (ConfirmationState::Inferred, CandidatePolarity::Adopt) => "EXPERIENCE",
            (ConfirmationState::Inferred, CandidatePolarity::Abandon) => "CAUTION",
        };
        let line = format!(
            "- [{tag}] {} (source: {}:{}/{} @ts={} #off={})\n",
            item.summary_text,
            ev.host,
            ev.source_id.as_str(),
            ev.session_id.as_str(),
            ev.created_at,
            ev.evidence_offset.as_u64()
        );
        if buf.chars().count() + line.chars().count() > max_chars {
            break;
        }
        buf.push_str(&line);
    }

    for conf in conflicts {
        let ea = &conf.side_a.evidence[0];
        let eb = &conf.side_b.evidence[0];
        let block = format!(
            "- [UNANCHORED CONFLICT - VERIFY SOURCE]\n  * ({}:{} @ts={} #off={}) {}\n  * ({}:{} @ts={} #off={}) {}\n",
            ea.host,
            ea.session_id.as_str(),
            ea.created_at,
            ea.evidence_offset.as_u64(),
            conf.side_a.summary_text,
            eb.host,
            eb.session_id.as_str(),
            eb.created_at,
            eb.evidence_offset.as_u64(),
            conf.side_b.summary_text,
        );
        if buf.chars().count() + block.chars().count() > max_chars {
            break;
        }
        buf.push_str(&block);
    }
    buf
}
