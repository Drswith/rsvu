//! Compositional modality, ephemeral task guards, scoped-carveout, and replacement classifiers (`DRS-289`).

pub(crate) use crate::stance_deadline::{has_expired_temporal_bound, is_time_or_condition_bounded};

const HEDGING_OR_DEFERRED_MARKERS: &[&str] = &[
    "个人觉得",
    "初步想法",
    "暂不动",
    "先不动",
    "先不改",
    "暂缓",
    "待定",
    "还没定",
    "尚未定",
    "待审批",
    "再定",
    "再拍板",
    "再决定",
    "再议",
    "后再说",
    "讨论再",
    "评审再",
    "开会再",
    "leaning toward",
    "lean toward",
    "personally prefer",
    "tentatively ",
    "wait until ",
    "decide later",
    "hold off",
    "defer until",
    "pending review",
    "pending approval",
    "needs approval",
];

const EPHEMERAL_DEMO_MARKERS: &[&str] = &[
    "用于演示",
    "临时跳过",
    "先跳过",
    "临时豁免",
    "for this demo only",
    "only for this demo",
    "just for this demo",
    "temporarily skip",
];

const SCOPED_CARVEOUT_MARKERS: &[&str] = &[
    "除外",
    "特例",
    "白名单",
    "豁免",
    "不在此限",
    "except for ",
    "except when ",
    "except in ",
    "exempt from ",
    "is exempt",
    "are exempt",
    "special case",
    "carve-out",
];

const MODULE_REPLACEMENT_VERBS: &[&str] = &[
    "换用",
    "改用",
    "切到",
    "切换到",
    "切回",
    "迁到",
    "迁移到",
    "挪到",
    "改到",
    "重构为",
    "switch to ",
    "migrate to ",
    "standardize on ",
    "replace with ",
];

/// Detects unmarked Chinese/English interrogative checks compositionally from inquiry verbs + interrogative particles.
#[must_use]
pub(crate) fn has_unmarked_interrogative_clause(text: &str) -> bool {
    let lower = text.to_lowercase();
    if lower.contains("check whether ") || lower.contains("check if ") {
        return true;
    }
    let has_cjk_check = has_tentative_down_verb(&lower);
    if !has_cjk_check {
        return false;
    }
    [
        "是不是",
        "是否",
        "能否",
        "能不能",
        "可不可以",
        "要不要",
        "对不对",
        "行不行",
    ]
    .iter()
    .any(|q| lower.contains(q))
}

fn has_tentative_down_verb(lower: &str) -> bool {
    for (pos, _) in lower.match_indices('下') {
        let before = &lower[..pos];
        let stem = before.strip_suffix('一').unwrap_or(before);
        if stem
            .chars()
            .last()
            .is_some_and(|c| matches!(c, '认' | '对' | '看' | '问' | '查'))
        {
            return true;
        }
    }
    false
}

/// Returns true when the text expresses tentative personal preference or defers final decision-making.
#[must_use]
pub(crate) fn has_hedging_or_deferred_decision(text: &str) -> bool {
    let lower = text.to_lowercase();
    HEDGING_OR_DEFERRED_MARKERS
        .iter()
        .any(|m| lower.contains(m))
}

/// Returns true when a message describes a one-off demo bypass, immediate bug-fix deadline urgency,
/// or a local symbol rename instruction.
#[must_use]
pub(crate) fn is_one_shot_ephemeral_bypass(text: &str) -> bool {
    let lower = text.to_lowercase();
    if EPHEMERAL_DEMO_MARKERS.iter().any(|m| lower.contains(m)) {
        return true;
    }
    let has_only_this_time = (lower.contains("只限") || lower.contains("仅限"))
        && (lower.contains("这次") || lower.contains("本次"));
    let has_delete_after = lower.contains("就删")
        && (lower.contains("只限") || lower.contains("仅限") || lower.contains("临时"));
    if has_only_this_time || has_delete_after {
        return true;
    }
    is_ephemeral_task_urgency(&lower) || is_one_shot_code_edit_instruction(&lower)
}

fn is_ephemeral_task_urgency(lower: &str) -> bool {
    let has_immediate_deadline = ["今天", "今晚", "马上", "尽快", "today", "tonight", "asap"]
        .iter()
        .any(|d| lower.contains(d));
    let has_cjk_done = lower.char_indices().any(|(i, ch)| {
        matches!(ch, '完' | '好')
            && lower[..i]
                .chars()
                .last()
                .is_some_and(|v| matches!(v, '修' | '改' | '做' | '写' | '查'))
    });
    let has_task_done = has_cjk_done
        || lower.contains("搞定")
        || lower.contains("fix ")
        || lower.contains("finish ");
    if has_immediate_deadline && has_task_done {
        return true;
    }
    (lower.contains("线上 bug") || lower.contains("这个 bug") || lower.contains("this bug"))
        && has_task_done
}

fn is_one_shot_code_edit_instruction(lower: &str) -> bool {
    let has_universal_scope = [
        "以后", "一律", "统一", "所有", "全局", "禁止", "严禁", "不得", "always", "never", "all ",
    ]
    .iter()
    .any(|u| lower.contains(u));
    if has_universal_scope {
        return false;
    }
    if lower.contains("变量") || lower.contains("variable ") || lower.contains("rename ") {
        return true;
    }
    lower.char_indices().any(|(i, ch)| {
        ch == '名'
            && ["参数", "字段", "函数", "方法"]
                .iter()
                .any(|p| lower[..i].ends_with(p))
    })
}

/// Returns true when a statement carves out a narrow exemption rather than overturning the general rule.
#[must_use]
pub(crate) fn is_scoped_exception_claim(text: &str) -> bool {
    let lower = text.to_lowercase();
    SCOPED_CARVEOUT_MARKERS.iter().any(|m| lower.contains(m))
}

/// Detects schedule/slot shift expressions structurally without enumerating per-weekday literals.
#[must_use]
pub(crate) fn has_schedule_shift_verb(lower: &str) -> bool {
    for verb in ["挪到", "改到", "定在"] {
        for (pos, _) in lower.match_indices(verb) {
            let rest = lower[pos + verb.len()..].trim_start();
            if rest.starts_with(['周', '每'])
                || rest.starts_with("星期")
                || rest.starts_with("凌晨")
            {
                return true;
            }
        }
    }
    for (pos, _) in lower.match_indices(['挪', '改']) {
        let ch_len = lower[pos..].chars().next().map_or(0, char::len_utf8);
        let rest = lower[pos + ch_len..].trim_start();
        if rest.starts_with('周') || rest.starts_with("星期") {
            return true;
        }
    }
    false
}

/// Detects architectural/module rewrite & replacement directives while excluding exploratory trials,
/// routine business state transitions, and one-off local identifier renames.
#[must_use]
pub(crate) fn has_implicit_replacement_directive(
    lower: &str,
    clause_negated: impl Fn(&str, usize) -> bool,
) -> bool {
    if [
        "试试",
        "看看",
        "try ",
        "test if ",
        "状态",
        "流转",
        "放弃方案",
        "暂时放弃",
        "曾放弃",
    ]
    .iter()
    .any(|m| lower.contains(m))
        || has_tentative_down_verb(lower)
        || is_one_shot_code_edit_instruction(lower)
    {
        return false;
    }
    if has_schedule_shift_verb(lower) || has_structural_rewrite_directive(lower, &clause_negated) {
        return true;
    }
    let has_drop_lead = ["别用", "不用", "放弃", "停用", "stop using ", "drop "]
        .iter()
        .any(|d| lower.contains(d));
    for raw_clause in lower.split([',', '，', ';', '；', '。', '.', '!', '！', '\n', '\r']) {
        let clause = raw_clause.trim();
        if clause.is_empty() {
            continue;
        }
        for &verb in MODULE_REPLACEMENT_VERBS {
            for (pos, _) in clause.match_indices(verb) {
                if clause_negated(clause, pos) {
                    continue;
                }
                let tail = clause[pos + verb.len()..].trim();
                if tail.chars().count() >= 2
                    && (has_drop_lead
                        || (verb != "改到" && verb != "挪到")
                        || tail.chars().any(|c| c.is_ascii_alphanumeric() || c == '/'))
                {
                    return true;
                }
            }
        }
    }
    false
}

fn has_structural_rewrite_directive(
    lower: &str,
    clause_negated: &impl Fn(&str, usize) -> bool,
) -> bool {
    for raw_clause in lower.split([',', '，', ';', '；', '。', '.', '!', '！', '\n', '\r']) {
        let clause = raw_clause.trim();
        if let Some(rw_pos) = clause.find("重写")
            && !clause_negated(clause, rw_pos)
            && let Some(use_pos) = clause[..rw_pos].rfind('用')
            && !clause_negated(clause, use_pos)
            && clause[use_pos + '用'.len_utf8()..rw_pos]
                .trim()
                .chars()
                .count()
                >= 2
        {
            return true;
        }
        if let Some(pos) = clause.find("rewrite ")
            && !clause_negated(clause, pos)
        {
            let tail = &clause[pos + "rewrite ".len()..];
            if [" in ", " with ", " using "]
                .iter()
                .any(|prep| tail.contains(prep))
            {
                return true;
            }
        }
    }
    false
}
