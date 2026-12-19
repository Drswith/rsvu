//! Relevance scoring, Monorepo suppression, unanchored conflict pairing, and `hook-prompt` formatting.

use std::collections::HashSet;
use std::path::Path;

use rsvu_core::{ProjectVersion, ResolvedScope};
use rsvu_ingest::tokenize_code_zh;
use rsvu_sqlite_ffi::Fts5TokenizeMode;

use crate::model::{
    CandidatePolarity, ConfirmationState, HookFunnelStats, HookPromptResponse, ProjectQueryRequest,
    QueryMode, RecalledDecision, UnanchoredConflict,
};
use crate::rank_guards::{
    format_compact_top1_line, is_benign_non_logic_edit_prompt,
    is_stale_deleted_symbol_retention_rule, symptom_mechanism_bridge_bonus,
};
use crate::rank_subject::{are_distinct_ascii_words, has_conflicting_entity_modifier};

const MIN_HOOK_PROMPT_SCORE: i32 = 48;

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
    "packages",
    "src",
    "lib",
    "rs",
    "json",
    "jsonl",
    "toml",
    "md",
    "sql",
    "ts",
    "js",
    "py",
    "go",
    "sh",
    "yaml",
    "yml",
    "svg",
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
    "规则",
    "约定",
    "参数",
    "模式",
    "策略",
    "方案",
    "报错",
    "错误码",
    "错误",
    "调整",
    "查看",
    "打开",
    "重构",
    "确认",
    "本仓库",
    "项目",
    "临时",
    "目录",
    "需要",
    "可以",
    "怎么",
    "什么",
    "为什么",
    "是不是",
    "一下",
    "统一",
    "建议",
    "要求",
    "如何",
    "本地",
    "使用",
    "采用",
    "必须",
    "禁止",
    "设置",
    "任务",
    "静态",
];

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

    let mut qualified: Vec<RecalledDecision> = Vec::new();
    for dec in decisions {
        let s = score_decision(&prompt_lower, &req.prompt, &dir_scaffolding, scope, dec);
        if s < min_score {
            funnel.below_threshold_filtered = funnel.below_threshold_filtered.saturating_add(1);
            continue;
        }
        if req.mode == QueryMode::HookPrompt
            && is_stale_deleted_symbol_retention_rule(&req.cwd, scope, dec)
        {
            funnel.stale_guard_filtered = funnel.stale_guard_filtered.saturating_add(1);
            continue;
        }
        let mut cloned = dec.clone();
        cloned.relevance_score = s;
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
    let pre_cap_items = items.len();
    items.truncate(req.max_items.max(1));
    let item_cap_dropped = pre_cap_items.saturating_sub(items.len());

    let (formatted_context, char_dropped) =
        format_hook_context(&items, &conflicts, req.max_context_chars);
    funnel.budget_truncated_items = item_cap_dropped.saturating_add(char_dropped);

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
    let mut out = HashSet::new();
    if let Some(sp) = scope.subpath.as_deref() {
        for seg in sp.split(['/', '-', '_', '.']) {
            if seg.chars().count() >= 2 {
                out.insert(seg.to_lowercase());
            }
        }
    }
    for comp in cwd.components().rev().take(2) {
        let s = comp.as_os_str().to_string_lossy();
        for seg in s.split(['/', '-', '_', '.']) {
            if seg.chars().count() >= 2 {
                out.insert(seg.to_lowercase());
            }
        }
    }
    out
}

pub(crate) fn score_decision(
    prompt_lower: &str,
    raw_prompt: &str,
    dir_scaffolding: &HashSet<String>,
    scope: &ResolvedScope,
    dec: &RecalledDecision,
) -> i32 {
    let mut score: i32 = 0;
    let mut direct_anchor_hit = false;
    let mut path_stem_opt: Option<String> = None;

    if let Some(tk) = &dec.topic_key {
        let raw = tk.as_str();
        let target = raw
            .split_once(':')
            .map(|(_, rest)| rest.to_lowercase())
            .unwrap_or_default();
        if raw.starts_with("path:") {
            path_stem_opt = target
                .rsplit_once('/')
                .map(|(_, file)| file)
                .or(Some(target.as_str()))
                .and_then(|f| f.split_once('.').map(|(s, _)| s.to_owned()));
        }
        if !target.is_empty() && prompt_lower.contains(&target) {
            score += 60;
            direct_anchor_hit = true;
        } else if let Some(stem) = target
            .rsplit_once('/')
            .map(|(_, file)| file)
            .and_then(|f| f.split_once('.').map(|(s, _)| s))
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
    let overlap_i32 = i32::try_from(independent_spans).unwrap_or(10);
    score += overlap_i32 * 18;
    score += symptom_mechanism_bridge_bonus(
        prompt_lower,
        &dec.summary_text.to_lowercase(),
        independent_spans,
    );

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
        && let Some(tk) = &dec.topic_key
        && let (Some(caller_sub), Some(rel_path)) =
            (scope.subpath.as_deref(), tk.as_str().strip_prefix("path:"))
    {
        if rel_path.starts_with(caller_sub) {
            score += 4;
        } else if rel_path.contains('/') {
            if dec.confirmation == ConfirmationState::Inferred {
                score -= 45;
            } else {
                score -= 15;
            }
        }
    }

    if dec.confirmation == ConfirmationState::Confirmed && score > 0 {
        score += 6;
    }

    score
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

pub(crate) fn extract_specific_terms(text: &str) -> HashSet<String> {
    tokenize_code_zh(text, Fts5TokenizeMode::Document)
        .into_iter()
        .map(|t| t.term)
        .filter(|term| {
            term.chars().count() >= 2
                && !is_generic_term(term)
                && !term.chars().all(|c| c.is_ascii_digit())
        })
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
) -> (String, usize) {
    if (items.is_empty() && conflicts.is_empty()) || max_chars == 0 {
        let dropped = if max_chars == 0 {
            items.len().saturating_add(conflicts.len())
        } else {
            0
        };
        return (String::new(), dropped);
    }
    let mut buf = String::new();
    let mut rendered_items = 0_usize;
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
            if buf.is_empty()
                && let Some(compact) = format_compact_top1_line(item, max_chars)
            {
                buf.push_str(&compact);
                rendered_items += 1;
            }
            break;
        }
        buf.push_str(&line);
        rendered_items += 1;
    }

    let mut rendered_conflicts = 0_usize;
    for conf in conflicts {
        let ea = &conf.side_a.evidence[0];
        let eb = &conf.side_b.evidence[0];
        let block = format!(
            "- [UNANCHORED CONFLICT - VERIFY SOURCE]\n  * ({}:{}/{} @ts={} #off={}) {}\n  * ({}:{}/{} @ts={} #off={}) {}\n",
            ea.host,
            ea.source_id.as_str(),
            ea.session_id.as_str(),
            ea.created_at,
            ea.evidence_offset.as_u64(),
            conf.side_a.summary_text,
            eb.host,
            eb.source_id.as_str(),
            eb.session_id.as_str(),
            eb.created_at,
            eb.evidence_offset.as_u64(),
            conf.side_b.summary_text,
        );
        if buf.chars().count() + block.chars().count() > max_chars {
            break;
        }
        buf.push_str(&block);
        rendered_conflicts += 1;
    }
    let dropped = items
        .len()
        .saturating_sub(rendered_items)
        .saturating_add(conflicts.len().saturating_sub(rendered_conflicts));
    (buf, dropped)
}
