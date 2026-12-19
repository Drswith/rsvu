//! Lexical boundary, subject-modifier contrast, and source comment-stripping helpers for Hook ranking.

use std::collections::HashSet;

const IDENTIFIER_OR_PATH_GLUE: &[char] = &['_', '-', '/', '.', ':'];

const CJK_FUNCTIONAL_PREFIXES: &[&str] = &[
    "新写一个",
    "再接一家",
    "以后所有涉及",
    "所有涉及",
    "以后所有",
    "全仓必须",
    "正式出库服务的",
    "正式",
    "修改",
    "重构",
    "开发",
    "检查",
    "查看",
    "调整",
    "新增",
    "增加",
    "删除",
    "移除",
    "配置",
    "处理",
    "整理",
    "实现",
    "优化",
    "修复",
    "关于",
    "针对",
    "涉及",
    "所有",
    "全部",
    "全仓",
    "全局",
    "默认",
    "统一",
    "必须",
    "一律",
    "以后",
    "往后",
    "现在",
    "目前",
    "当前",
    "那块",
    "这个",
    "那个",
    "一个",
];

const CJK_SHARED_HEAD_CANDIDATES: &[&str] = &[
    "对账单",
    "采集器",
    "分拣机",
    "导出",
    "校验",
    "脱敏",
    "跑批",
    "重连",
    "舍入",
    "网关",
    "队列",
    "结算",
    "退款",
    "报表",
    "账单",
    "附件",
    "接口",
    "服务",
    "任务",
];

/// Returns true when two ASCII token spans `[.., last_end)` and `[next_start, ..)` in `raw_prompt`
/// belong to genuinely separate words rather than subwords of the same identifier or path
/// (`foo_bar`, `foo-bar`, `foo/bar.rs`, `foo::bar`, `fooBar`).
#[must_use]
pub(crate) fn are_distinct_ascii_words(
    raw_prompt: &str,
    last_end: usize,
    next_start: usize,
) -> bool {
    if next_start <= last_end {
        return false;
    }
    let Some(gap) = raw_prompt.get(last_end..next_start) else {
        return false;
    };
    !gap.chars().all(|c| IDENTIFIER_OR_PATH_GLUE.contains(&c))
}

/// Detects when an unanchored rule and a user prompt share a domain head noun (e.g. `对账单`)
/// that is immediately qualified by mutually disjoint entity modifiers on both sides
/// (e.g. `供应商对账单` vs `员工薪资对账单`), indicating an adjacent-task subject mismatch.
#[must_use]
pub(crate) fn has_conflicting_entity_modifier(raw_prompt: &str, summary_text: &str) -> bool {
    for &head in CJK_SHARED_HEAD_CANDIDATES {
        let Some(p_mod) = extract_preceding_entity_modifier(raw_prompt, head) else {
            continue;
        };
        let Some(r_mod) = extract_preceding_entity_modifier(summary_text, head) else {
            continue;
        };
        if p_mod == r_mod {
            continue;
        }
        let p_bigrams = cjk_bigrams(&p_mod);
        let r_bigrams = cjk_bigrams(&r_mod);
        if p_bigrams.is_empty() || r_bigrams.is_empty() {
            continue;
        }
        let prompt_in_rule = p_bigrams.iter().any(|bg| summary_text.contains(bg));
        let rule_in_prompt = r_bigrams.iter().any(|bg| raw_prompt.contains(bg));
        if !prompt_in_rule && !rule_in_prompt {
            return true;
        }
    }
    false
}

fn extract_preceding_entity_modifier(text: &str, head: &str) -> Option<String> {
    let pos = text.find(head)?;
    let before = &text[..pos];
    let mut cjk_tail: Vec<char> = Vec::new();
    for ch in before.chars().rev() {
        if ('\u{4E00}'..='\u{9FFF}').contains(&ch) {
            cjk_tail.push(ch);
            if cjk_tail.len() >= 8 {
                break;
            }
        } else if !cjk_tail.is_empty() || ch.is_whitespace() || ch.is_ascii_punctuation() {
            break;
        }
    }
    cjk_tail.reverse();
    let mut chunk: String = cjk_tail.into_iter().collect();
    chunk = chunk.trim_end_matches('的').to_owned();
    let mut changed = true;
    while changed && !chunk.is_empty() {
        changed = false;
        for &pref in CJK_FUNCTIONAL_PREFIXES {
            if let Some(rest) = chunk.strip_prefix(pref) {
                chunk = rest.trim_start_matches('的').to_owned();
                changed = true;
            }
        }
        if let Some(rest) = chunk.strip_prefix('改')
            && rest.chars().count() >= 2
        {
            chunk = rest.to_owned();
            changed = true;
        }
    }
    (chunk.chars().count() >= 2).then_some(chunk)
}

fn cjk_bigrams(s: &str) -> HashSet<String> {
    let chars: Vec<char> = s
        .chars()
        .filter(|c| ('\u{4E00}'..='\u{9FFF}').contains(c))
        .collect();
    if chars.len() < 2 {
        return HashSet::new();
    }
    chars
        .windows(2)
        .map(|pair| pair.iter().collect::<String>())
        .collect()
}

/// Extracts `snake_case` and `camelCase`/`PascalCase` code symbols (`len >= 6`) referenced in a retention rule.
#[must_use]
pub(crate) fn extract_retention_code_symbols<'a>(
    summary_text: &'a str,
    rel_path: &str,
) -> Vec<&'a str> {
    summary_text
        .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
        .filter(|tok| {
            if tok.len() < 6 || !tok.chars().any(|c| c.is_ascii_alphabetic()) {
                return false;
            }
            if rel_path.contains(tok) {
                return false;
            }
            let is_snake = tok.contains('_');
            let is_camel = tok.chars().any(|c| c.is_ascii_lowercase())
                && tok.chars().any(|c| c.is_ascii_uppercase());
            is_snake || is_camel
        })
        .collect()
}

/// Strips line (`//`, `#` for hash-comment languages) and block (`/* ... */`) comments from source
/// text while preserving string literals so comment-only remnants do not keep zombie rules alive.
#[must_use]
pub(crate) fn strip_source_comments(src_text: &str, rel_path: &str) -> String {
    let hash_comments = rel_path.ends_with(".py")
        || rel_path.ends_with(".toml")
        || rel_path.ends_with(".yaml")
        || rel_path.ends_with(".yml")
        || rel_path.ends_with(".sh");
    let mut out = String::with_capacity(src_text.len());
    let mut chars = src_text.chars().peekable();
    let mut in_str: Option<char> = None;

    while let Some(ch) = chars.next() {
        if let Some(quote) = in_str {
            out.push(ch);
            if ch == '\\' {
                if let Some(escaped) = chars.next() {
                    out.push(escaped);
                }
            } else if ch == quote {
                in_str = None;
            }
            continue;
        }
        if ch == '"' || ch == '\'' {
            in_str = Some(ch);
            out.push(ch);
            continue;
        }
        if ch == '/' {
            if chars.peek() == Some(&'/') {
                let _ = chars.next();
                for c in chars.by_ref() {
                    if c == '\n' {
                        out.push('\n');
                        break;
                    }
                }
                continue;
            }
            if chars.peek() == Some(&'*') {
                let _ = chars.next();
                while let Some(c) = chars.next() {
                    if c == '*' && chars.peek() == Some(&'/') {
                        let _ = chars.next();
                        out.push(' ');
                        break;
                    }
                }
                continue;
            }
        }
        if hash_comments && ch == '#' {
            for c in chars.by_ref() {
                if c == '\n' {
                    out.push('\n');
                    break;
                }
            }
            continue;
        }
        out.push(ch);
    }
    out
}
