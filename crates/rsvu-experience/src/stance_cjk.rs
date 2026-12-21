//! Structural Chinese/English directive predicates and clause-level negation helpers (`DRS-289`).

const DIRECTIVE_NEGATION_PREFIXES: &[&str] = &[
    "do not ",
    "don't ",
    "dont ",
    "let's not ",
    "lets not ",
    "we won't ",
    "never ",
    "not ",
    "stop ",
    "avoid ",
    "no longer ",
    "cannot ",
    "can't ",
    "should not ",
    "shouldn't ",
    "must not ",
    "mustn't ",
    "不要",
    "别再",
    "别用",
    "别按",
    "别选",
    "禁止",
    "严禁",
    "不得",
    "不允许",
    "不再",
    "不采用",
    "不使用",
    "并不是",
    "不是要",
];

pub(crate) fn clause_negates_marker(clause: &str, marker_pos: usize) -> bool {
    let prefix = &clause[..marker_pos];
    DIRECTIVE_NEGATION_PREFIXES
        .iter()
        .any(|neg| prefix.contains(neg))
        || prefix.trim_end().ends_with('别')
}

pub(crate) fn has_unnegated_marker(lower: &str, markers: &[&str]) -> bool {
    for raw_clause in lower.split([',', '，', ';', '；', '。', '.', '!', '！', '\n', '\r']) {
        let clause = raw_clause.trim();
        if clause.is_empty() {
            continue;
        }
        for m in markers {
            for (pos, _) in clause.match_indices(m) {
                if !clause_negates_marker(clause, pos) {
                    return true;
                }
            }
        }
    }
    false
}

fn is_observational_verification_clause(clause: &str) -> bool {
    ["都过了", "测试通过", "可以提交", "跑通了", "没问题"]
        .iter()
        .any(|s| clause.contains(s))
}

/// Structural CJK universal-quantifier, transitional-routing, and declarative-confirmation predicate.
pub(crate) fn has_structural_cjk_directive(lower: &str) -> bool {
    const NOUN_TAILS_DEFAULT: &[&str] = &[
        "参数", "配置", "端口", "路径", "目录", "分支", "情况", "状态",
    ];
    const NOUN_TAILS_UNIFIED: &[&str] = &["标准", "格式", "接口", "规范", "视图", "身份"];

    for raw_clause in lower.split([',', '，', ';', '；', '。', '.', '!', '！', '\n', '\r']) {
        let clause = raw_clause.trim();
        if clause.is_empty() || is_observational_verification_clause(clause) {
            continue;
        }
        for (pos, _) in clause.match_indices("确认") {
            if clause_negates_marker(clause, pos) {
                continue;
            }
            let prefix = clause[..pos].trim();
            let valid_head = prefix.is_empty()
                || prefix.ends_with('】')
                || ["拍板", "补充", "复测后", "复核", "正式", "最终"]
                    .iter()
                    .any(|p| prefix.ends_with(p));
            let tail = clause[pos + "确认".len()..].trim_start();
            let aspect_or_q = tail
                .starts_with(['了', '过', '完', '好', '下', '吗', '么', '？', '?'])
                || tail.starts_with("一下");
            if valid_head && !tail.is_empty() && !aspect_or_q {
                return true;
            }
        }
        for trans in ["暂时先", "先临时", "临时先"] {
            for (pos, _) in clause.match_indices(trans) {
                if !clause_negates_marker(clause, pos) {
                    let tail = clause[pos + trans.len()..].trim_start();
                    if tail.chars().count() >= 2
                        && !tail.starts_with(['？', '?', '吗', '么', '别', '不'])
                    {
                        return true;
                    }
                }
            }
        }
        for quant in ["一律", "统一", "默认"] {
            for (pos, _) in clause.match_indices(quant) {
                if clause_negates_marker(clause, pos) {
                    continue;
                }
                let prefix = &clause[..pos];
                if quant == "默认"
                    && ["现在", "目前", "原来", "之前", "当前"]
                        .iter()
                        .any(|p| prefix.contains(p))
                {
                    continue;
                }
                let tail = clause[pos + quant.len()..].trim_start();
                if tail.chars().count() < 2
                    || tail.starts_with(['？', '?', '吗', '么', '不', '禁', '严', '别', '勿', '免'])
                {
                    continue;
                }
                if quant == "默认"
                    && (tail.starts_with(['值', '项'])
                        || NOUN_TAILS_DEFAULT.iter().any(|n| tail.starts_with(n)))
                    && !tail.contains(['为', '是', '设', '用', '走'])
                {
                    continue;
                }
                if quant == "统一"
                    && NOUN_TAILS_UNIFIED.iter().any(|n| tail.starts_with(n))
                    && !tail.contains(['为', '用', '走', '按', '以', '由'])
                {
                    continue;
                }
                return true;
            }
        }
    }
    false
}

pub(crate) fn has_negated_cjk_quantifier(lower: &str) -> bool {
    for quant in ["一律", "统一"] {
        for (pos, _) in lower.match_indices(quant) {
            let tail = lower[pos + quant.len()..].trim_start();
            if tail.starts_with(['不', '禁', '严', '别']) {
                return true;
            }
        }
    }
    false
}

pub(crate) fn has_normative_user_must(lower: &str) -> bool {
    const NON_NORMATIVE_MUST_TAILS: &[&str] = &["得走", "先走", "承认", "得说", "吐槽"];
    for raw_clause in lower.split([',', '，', ';', '；', '。', '.', '!', '！', '\n', '\r']) {
        let clause = raw_clause.trim();
        for (pos, _) in clause.match_indices("必须") {
            if clause_negates_marker(clause, pos) {
                continue;
            }
            let tail = clause[pos + "必须".len()..].trim_start();
            if tail.chars().count() >= 2
                && !NON_NORMATIVE_MUST_TAILS.iter().any(|t| tail.starts_with(t))
            {
                return true;
            }
        }
    }
    false
}

pub(crate) fn has_negated_adopt_directive(lower: &str, has_direct_anchor: bool) -> bool {
    const NEGATABLE_ADOPT_PHRASES: &[&str] = &[
        "stick with ",
        "go with ",
        "always use",
        "use ",
        "using ",
        "adopt ",
        "introduce ",
        "depend on ",
        "do ",
        "继续使用",
        "采用",
    ];
    for raw_clause in lower.split([',', '，', ';', '；', '。', '.', '!', '！', '\n', '\r']) {
        let clause = raw_clause.trim();
        if clause.is_empty() {
            continue;
        }
        for &m in NEGATABLE_ADOPT_PHRASES {
            for (pos, _) in clause.match_indices(m) {
                if !clause_negates_marker(clause, pos) {
                    continue;
                }
                if m == "do " {
                    let tail = clause[pos + m.len()..].trim();
                    let has_lets_not =
                        clause[..pos].contains("let's not ") || clause[..pos].contains("lets not ");
                    if !has_lets_not
                        || tail.starts_with("that")
                        || tail.starts_with("this right now")
                        || (!has_direct_anchor && tail.split_whitespace().count() < 1)
                    {
                        continue;
                    }
                }
                return true;
            }
        }
    }
    false
}
