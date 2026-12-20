//! Structural modality, temporal/conditional lifecycle downgrade, scoped-exception, and
//! implicit replacement classifiers for experience extraction (`DRS-289`).

const HEDGING_MARKERS: &[&str] = &[
    "倾向",
    "偏向",
    "个人觉得",
    "初步想法",
    "暂定想法",
    "lean toward",
    "leaning toward",
    "personally prefer",
    "tentatively ",
];

const DEFERRED_DECISION_MARKERS: &[&str] = &[
    "周会再",
    "会上再",
    "开会再",
    "讨论后再",
    "评审后再",
    "对齐后再",
    "先别动",
    "暂不动",
    "先不动",
    "先不改",
    "待定",
    "还没定",
    "尚未定",
    "没拍板",
    "点头才",
    "审批通过才",
    "待审批",
    "等审批",
    "走完审批",
    "wait until ",
    "decide later",
    "hold off",
    "defer until",
    "pending review",
    "pending approval",
    "needs approval",
];

const EPHEMERAL_DEMO_MARKERS: &[&str] = &[
    "只限这次",
    "仅限这次",
    "只限本次",
    "仅限本次",
    "用于演示",
    "临时跳过",
    "先跳过",
    "临时豁免",
    "for this demo only",
    "only for this demo",
    "just for this demo",
    "temporarily skip",
];

const TIME_OR_CONDITION_WINDOW_MARKERS: &[&str] = &[
    "这个月",
    "本月",
    "这周先",
    "本周",
    "下周前",
    "月底前",
    "发版前",
    "上线前",
    "迁移期间",
    "过渡期",
    "暂时先",
    "先临时",
    "临时先",
    "阶段性",
    "this month",
    "this week",
    "for now",
    "temporarily ",
    "until ",
    "during migration",
];

const SCOPED_EXCEPTION_MARKERS: &[&str] = &[
    "例外",
    "除外",
    "唯独",
    "特例",
    "白名单",
    "单独豁免",
    "但对",
    "except ",
    "exception",
    "special case",
    "exempt ",
];

const EXPLORATORY_TRIAL_MARKERS: &[&str] = &[
    "试试",
    "试一下",
    "看看",
    "看下",
    "测一下",
    "验证看看",
    "try ",
    "test if ",
];

const ROUTINE_STATE_MUTATION_NOUNS: &[&str] = &["状态", "流转"];

const IMPLICIT_REPLACEMENT_VERBS: &[&str] = &[
    "换成",
    "换用",
    "改用",
    "切到",
    "切换到",
    "切回",
    "改走",
    "迁到",
    "迁移到",
    "挪到",
    "改到",
    "switch to ",
    "replace with ",
    "migrate to ",
];

/// Disambiguates `"确认一下"` between interrogative/uncertain checks (trap) and declarative rule confirmations.
#[must_use]
pub(crate) fn has_interrogative_confirm_check(text: &str) -> bool {
    let lower = text.to_lowercase();
    if !lower.contains("确认一下") {
        return false;
    }
    let trimmed = text.trim_end();
    if trimmed.ends_with('?') || trimmed.ends_with('？') {
        return true;
    }
    for (pos, _) in lower.match_indices("确认一下") {
        let tail = &lower[pos + "确认一下".len()..];
        let clause_tail = tail
            .split(['。', '；', ';', '\n', '\r'])
            .next()
            .unwrap_or(tail)
            .trim_start();
        if clause_tail.starts_with('：') || clause_tail.starts_with(':') {
            continue;
        }
        let interrogative_cues = [
            "是不是",
            "是否",
            "能否",
            "能不能",
            "可不可以",
            "要不要",
            "对不对",
            "对吗",
            "行不行",
            "吗",
            "么",
        ];
        if interrogative_cues.iter().any(|c| clause_tail.contains(c)) {
            return true;
        }
    }
    false
}

/// Returns true when the text expresses tentative personal preference or defers final decision-making.
#[must_use]
pub(crate) fn has_hedging_or_deferred_decision(text: &str) -> bool {
    let lower = text.to_lowercase();
    if HEDGING_MARKERS.iter().any(|m| lower.contains(m))
        || DEFERRED_DECISION_MARKERS.iter().any(|m| lower.contains(m))
    {
        return true;
    }
    for raw_clause in lower.split([',', '，', ';', '；', '。', '.', '\n', '\r']) {
        let clause = raw_clause.trim();
        if let Some(pos) = clause.find('等') {
            let after = &clause[pos + '等'.len_utf8()..];
            if ["再定", "再拍板", "再决定", "再议", "再改", "后再说"]
                .iter()
                .any(|tail| after.contains(tail))
            {
                return true;
            }
        }
    }
    false
}

/// Returns true when a message describes a one-off demo/debug bypass that must never become a stored decision.
#[must_use]
pub(crate) fn is_one_shot_ephemeral_bypass(text: &str) -> bool {
    let lower = text.to_lowercase();
    if EPHEMERAL_DEMO_MARKERS.iter().any(|m| lower.contains(m)) {
        return true;
    }
    let has_delete_after = lower.contains("完就删")
        || lower.contains("后就删")
        || lower.contains("完即删")
        || lower.contains("结束就删");
    let has_narrow_scope = lower.contains("只限")
        || lower.contains("仅限")
        || lower.contains("这次")
        || lower.contains("本次")
        || lower.contains("临时");
    has_delete_after && has_narrow_scope
}

/// Returns true when a directive is bounded to a temporary time window or transitional expiry condition,
/// requiring downgrade to `ConfirmationState::Inferred` rather than permanent `Confirmed` status.
#[must_use]
pub(crate) fn is_time_or_condition_bounded(text: &str) -> bool {
    let lower = text.to_lowercase();
    if TIME_OR_CONDITION_WINDOW_MARKERS
        .iter()
        .any(|m| lower.contains(m))
    {
        return true;
    }
    if lower.contains("完就删")
        || lower.contains("后就删")
        || lower.contains("完就撤")
        || lower.contains("再切回")
    {
        return true;
    }
    for prefix in ["等", "待"] {
        for (pos, _) in lower.match_indices(prefix) {
            let after = &lower[pos + prefix.len()..];
            let clause = after
                .split(['。', '；', ';', '\n', '\r'])
                .next()
                .unwrap_or(after);
            if ["跑完", "迁完", "切完", "验证完", "上线后", "稳定后"]
                .iter()
                .any(|c| clause.contains(c))
            {
                return true;
            }
        }
    }
    false
}

/// Returns true when a statement carves out a narrow exception rather than overturning the general rule.
#[must_use]
pub(crate) fn is_scoped_exception_claim(text: &str) -> bool {
    let lower = text.to_lowercase();
    SCOPED_EXCEPTION_MARKERS.iter().any(|m| lower.contains(m))
}

/// Detects schedule/slot shift expressions (e.g. moving a recurring task to a weekday/window)
/// structurally without enumerating per-weekday literals.
#[must_use]
pub(crate) fn has_schedule_shift_verb(lower: &str) -> bool {
    for verb in ["挪到", "挪至", "挪", "改到", "改在", "定在"] {
        for (pos, _) in lower.match_indices(verb) {
            let rest = lower[pos + verb.len()..].trim_start();
            if rest.starts_with("周")
                || rest.starts_with("星期")
                || rest.starts_with("礼拜")
                || rest.starts_with("每")
                || rest.starts_with("凌晨")
                || rest.starts_with("夜间")
            {
                return true;
            }
        }
    }
    for (pos, _) in lower.match_indices('改') {
        let rest = &lower[pos + '改'.len_utf8()..];
        if rest.starts_with('周') || rest.starts_with("星期") {
            return true;
        }
    }
    false
}

/// Detects colloquial technical replacement directives (`"别搞 X 了，直接换成 Y"`, `"切到 Z"`)
/// while excluding exploratory trials (`"试试"`) and routine business state transitions (`"状态...改为"`).
#[must_use]
pub(crate) fn has_implicit_replacement_directive(
    lower: &str,
    clause_negated: impl Fn(&str, usize) -> bool,
) -> bool {
    if EXPLORATORY_TRIAL_MARKERS.iter().any(|m| lower.contains(m))
        || ROUTINE_STATE_MUTATION_NOUNS
            .iter()
            .any(|n| lower.contains(n))
        || lower.contains("暂时放弃")
        || lower.contains("放弃方案")
        || lower.contains("曾放弃")
    {
        return false;
    }
    if has_schedule_shift_verb(lower) {
        return true;
    }
    let has_drop_lead = [
        "别搞",
        "别用",
        "不用",
        "放弃",
        "停用",
        "stop using ",
        "drop ",
    ]
    .iter()
    .any(|d| lower.contains(d));
    for raw_clause in lower.split([',', '，', ';', '；', '。', '.', '!', '！', '\n', '\r']) {
        let clause = raw_clause.trim();
        if clause.is_empty() {
            continue;
        }
        for &verb in IMPLICIT_REPLACEMENT_VERBS {
            for (pos, _) in clause.match_indices(verb) {
                if clause_negated(clause, pos) {
                    continue;
                }
                let tail = clause[pos + verb.len()..].trim();
                let tail_chars = tail.chars().count();
                if tail_chars >= 2
                    && (has_drop_lead
                        || verb != "改到" && verb != "挪到"
                        || tail.chars().any(|c| c.is_ascii_alphanumeric() || c == '/'))
                {
                    return true;
                }
            }
        }
    }
    false
}
