//! Lexical boundary, zero-wordlist structural compound-noun modifier contrast, and
//! source comment-stripping helpers for Hook and recall ranking (`DRS-289`).

use std::collections::HashSet;

const IDENTIFIER_OR_PATH_GLUE: &[char] = &['_', '-', '/', '.', ':'];

const CJK_CLAUSE_PIVOTS: &[&str] = &[
    "必须",
    "严禁",
    "禁止",
    "不要",
    "不得",
    "不允许",
    "一律",
    "统一",
    "默认",
    "怎么",
    "如何",
    "能否",
    "是否",
    "是不是",
    "现在",
    "目前",
    "当前",
    "以后",
    "往后",
    "确认",
];

const CJK_GRAMMATICAL_PREFIXES: &[&str] = &[
    "所有", "全部", "全仓", "全局", "关于", "针对", "涉及", "修改", "重构", "开发", "检查", "查看",
    "调整", "新增", "增加", "删除", "移除", "配置", "处理", "整理", "实现", "优化", "修复", "新写",
    "编写", "提交", "创建", "发起", "执行", "运行", "调用", "读取", "写入", "开启", "关闭", "设置",
    "更新", "验证", "校验", "计算", "加载", "解析", "生成", "构建", "发送", "接收", "接手", "正式",
    "这个", "那个", "一个", "一套", "那块", "这块",
];

/// Returns true when two ASCII token spans `[.., last_end)` and `[next_start, ..)` in `raw_prompt`
/// belong to genuinely separate words rather than subwords of the same identifier or path
/// (`foo_bar`, `foo-bar`, `foo/bar.rs`, `foo::bar`).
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

/// Pure structural CJK compound-noun modifier contrast check (zero domain noun wordlists).
///
/// Detects when an unanchored rule and a user prompt share a `>= 2`-character CJK head noun
/// segment suffix while both sides qualify that head with mutually disjoint `>= 2`-character
/// entity modifiers whose bigrams never cross-occur in the opposite text.
#[must_use]
pub(crate) fn has_conflicting_entity_modifier(raw_prompt: &str, summary_text: &str) -> bool {
    let p_segs = extract_cjk_noun_segments(raw_prompt);
    let r_segs = extract_cjk_noun_segments(summary_text);
    if p_segs.is_empty() || r_segs.is_empty() {
        return false;
    }

    for p_seg in &p_segs {
        for r_seg in &r_segs {
            if p_seg == r_seg {
                continue;
            }
            let suffix_chars = common_cjk_suffix_len(p_seg, r_seg);
            if suffix_chars < 2 {
                continue;
            }
            let p_chars: Vec<char> = p_seg.chars().collect();
            let r_chars: Vec<char> = r_seg.chars().collect();
            let p_raw_mod: String = p_chars[..p_chars.len() - suffix_chars].iter().collect();
            let r_raw_mod: String = r_chars[..r_chars.len() - suffix_chars].iter().collect();

            let p_mod = strip_grammatical_prefixes(&p_raw_mod);
            let r_mod = strip_grammatical_prefixes(&r_raw_mod);
            if p_mod.chars().count() < 2 || r_mod.chars().count() < 2 || p_mod == r_mod {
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
    }
    false
}

fn extract_cjk_noun_segments(text: &str) -> Vec<String> {
    let mut normalized = text.to_owned();
    for &piv in CJK_CLAUSE_PIVOTS {
        normalized = normalized.replace(piv, " ");
    }
    let mut runs = Vec::new();
    let mut cur = String::new();
    for ch in normalized.chars() {
        if ('\u{4E00}'..='\u{9FFF}').contains(&ch) && ch != '的' {
            cur.push(ch);
        } else {
            push_cleaned_segment(&mut runs, &cur);
            cur.clear();
        }
    }
    push_cleaned_segment(&mut runs, &cur);
    runs
}

fn push_cleaned_segment(out: &mut Vec<String>, raw: &str) {
    let trimmed = raw.trim_end_matches(['时', '里', '中', '后', '前', '上', '下', '要']);
    let stripped = strip_grammatical_prefixes(trimmed);
    if stripped.chars().count() >= 4 {
        out.push(stripped);
    }
}

fn strip_grammatical_prefixes(raw: &str) -> String {
    let mut chunk = raw.trim_matches('的').to_owned();
    let mut changed = true;
    while changed && !chunk.is_empty() {
        changed = false;
        for &pref in CJK_GRAMMATICAL_PREFIXES {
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
    chunk
}

fn common_cjk_suffix_len(a: &str, b: &str) -> usize {
    a.chars()
        .rev()
        .zip(b.chars().rev())
        .take_while(|(ca, cb)| ca == cb)
        .count()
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

/// Extracts `snake_case` and `camelCase`/`PascalCase` code symbols (`len >= 6`) referenced in a rule.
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
