//! Entropy redaction pass and ANSI strip helpers mirrored from `v0.25.5`.

use std::collections::HashMap;

const ENTROPY_MIN_BITS: f64 = 4.5;
const ENTROPY_MIN_ASSIGN: usize = 20;
const ENTROPY_MIN_STANDALONE: usize = 28;

fn is_stop_word(term: &str) -> bool {
    matches!(
        term,
        "a" | "an"
            | "and"
            | "are"
            | "as"
            | "at"
            | "be"
            | "before"
            | "but"
            | "by"
            | "did"
            | "do"
            | "does"
            | "for"
            | "from"
            | "dealt"
            | "have"
            | "how"
            | "in"
            | "is"
            | "it"
            | "of"
            | "on"
            | "or"
            | "that"
            | "the"
            | "this"
            | "to"
            | "was"
            | "we"
            | "what"
            | "when"
            | "where"
            | "which"
            | "who"
            | "with"
    )
}

fn shannon_bits(s: &str) -> f64 {
    let mut counts = [0u32; 256];
    for &b in s.as_bytes() {
        counts[usize::from(b)] += 1;
    }
    let n = s.len() as f64;
    let mut h = 0.0_f64;
    for c in counts {
        if c > 0 {
            let p = f64::from(c) / n;
            h -= p * p.log2();
        }
    }
    h
}

fn char_classes(s: &str) -> u8 {
    let (mut lower, mut upper, mut digit, mut other) = (false, false, false, false);
    for b in s.bytes() {
        if b.is_ascii_lowercase() {
            lower = true;
        } else if b.is_ascii_uppercase() {
            upper = true;
        } else if b.is_ascii_digit() {
            digit = true;
        } else {
            other = true;
        }
    }
    u8::from(lower) + u8::from(upper) + u8::from(digit) + u8::from(other)
}

fn is_hexish(s: &str) -> bool {
    s.bytes().all(|c| c.is_ascii_hexdigit() || c == b'-')
}

fn looks_like_path(tok: &str) -> bool {
    if !(tok.starts_with('/')
        || tok.starts_with("~/")
        || tok.starts_with("./")
        || tok.starts_with("../"))
    {
        return false;
    }
    if tok.bytes().filter(|&b| b == b'/').count() < 2 {
        return false;
    }
    !tok.contains(['=', ':'])
}

fn looks_like_go_test(tok: &str) -> bool {
    if tok.contains(['+', '=']) || !tok.contains(['/', '_']) {
        return false;
    }
    for prefix in ["Test", "Benchmark", "Fuzz", "Example"] {
        if let Some(rest) = tok.strip_prefix(prefix)
            && let Some(&b) = rest.as_bytes().first()
            && (b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_')
        {
            return true;
        }
    }
    false
}

fn entropy_candidate(tok: &str) -> bool {
    if tok.len() > 256 || is_hexish(tok) || char_classes(tok) < 3 {
        return false;
    }
    if tok.contains('/') && tok.to_ascii_lowercase() == tok {
        return false;
    }
    if looks_like_path(tok) || looks_like_go_test(tok) {
        return false;
    }
    shannon_bits(tok) >= ENTROPY_MIN_BITS
}

fn is_word_byte(c: u8) -> bool {
    c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-' | b'.')
}

fn label_says_public(s: &[u8], key_start: usize, key: &str) -> bool {
    let low = key.to_ascii_lowercase();
    match low.as_str() {
        "pubkey" | "publickey" | "public_key" | "public-key" | "fail" | "skip" => true,
        "pass" => {
            let mut i = key_start;
            while i > 0 && matches!(s[i - 1], b' ' | b'\t') {
                i -= 1;
            }
            i >= 3 && &s[i - 3..i] == b"---"
        }
        "key" | "keys" => {
            let mut i = key_start;
            while i > 0 && matches!(s[i - 1], b' ' | b'\t' | b'"' | b'\'') {
                i -= 1;
            }
            let end = i;
            while i > 0 && is_word_byte(s[i - 1]) {
                i -= 1;
            }
            s[i..end].eq_ignore_ascii_case(b"public")
        }
        _ => false,
    }
}

fn assignment_value(s: &str, start: usize) -> bool {
    let bytes = s.as_bytes();
    let mut i = start;
    while i > 0 && matches!(bytes[i - 1], b'"' | b'\'' | b' ' | b'\t') {
        i -= 1;
    }
    if i == 0 || !matches!(bytes[i - 1], b'=' | b':') {
        return false;
    }
    i -= 1;
    while i > 0 && matches!(bytes[i - 1], b'"' | b'\'' | b' ' | b'\t') {
        i -= 1;
    }
    let end = i;
    while i > 0 && is_word_byte(bytes[i - 1]) {
        i -= 1;
    }
    let key_bytes = &bytes[i..end];
    if key_bytes.is_empty() {
        return false;
    }
    if key_bytes.iter().all(u8::is_ascii_digit) {
        return key_bytes.len() >= 6;
    }
    if key_bytes.len() < 3 {
        return false;
    }
    let key_str = std::str::from_utf8(key_bytes).unwrap_or("");
    if label_says_public(bytes, i, key_str) {
        return false;
    }
    !is_stop_word(&key_str.to_ascii_lowercase())
}

fn standalone_line(s: &str, start: usize, end: usize) -> bool {
    let bytes = s.as_bytes();
    let mut i = start;
    while i > 0 && bytes[i - 1] != b'\n' {
        if !matches!(bytes[i - 1], b' ' | b'\t' | b'\r') {
            return false;
        }
        i -= 1;
    }
    let mut j = end;
    while j < bytes.len() && bytes[j] != b'\n' {
        if !matches!(bytes[j], b' ' | b'\t' | b'\r') {
            return false;
        }
        j += 1;
    }
    true
}

fn is_entropy_byte(c: u8) -> bool {
    c.is_ascii_alphanumeric() || matches!(c, b'+' | b'/' | b'_' | b'-')
}

/// Apply the high-entropy pass matching `v0.25.5` `redactEntropy`.
pub fn redact_entropy(s: &str, counts: &mut HashMap<&'static str, usize>) -> String {
    if s.len() < ENTROPY_MIN_ASSIGN {
        return s.to_owned();
    }
    let bytes = s.as_bytes();
    let mut out = String::new();
    let mut last = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        if !is_entropy_byte(bytes[i]) {
            i += 1;
            continue;
        }
        let run = i;
        while i < bytes.len() && is_entropy_byte(bytes[i]) {
            i += 1;
        }
        if i - run < ENTROPY_MIN_ASSIGN {
            continue;
        }
        let mut end = i;
        let mut pad = 0;
        while pad < 2 && end < bytes.len() && bytes[end] == b'=' {
            end += 1;
            pad += 1;
        }
        i = end;
        let tok = &s[run..end];
        if tok.contains("[redacted:") {
            continue;
        }
        let hit =
            (tok.len() >= ENTROPY_MIN_ASSIGN && assignment_value(s, run) && entropy_candidate(tok))
                || (tok.len() >= ENTROPY_MIN_STANDALONE
                    && standalone_line(s, run, end)
                    && entropy_candidate(tok));
        if hit {
            if out.is_empty() {
                out.reserve(s.len());
            }
            out.push_str(&s[last..run]);
            out.push_str("[redacted:entropy]");
            last = end;
            *counts.entry("entropy").or_insert(0) += 1;
        }
    }
    if last == 0 {
        s.to_owned()
    } else {
        out.push_str(&s[last..]);
        out
    }
}

/// Strip ANSI escape sequences (`ESC [ ... @-~`, `ESC ] ... BEL/ST`) before second-pass redaction.
pub fn strip_escapes(s: &str) -> String {
    if !s.as_bytes().contains(&0x1b) {
        return s.to_owned();
    }
    let mut out = String::with_capacity(s.len());
    let chars: Vec<char> = s.chars().collect();
    let mut i = 0usize;
    while i < chars.len() {
        if chars[i] == '\x1b' {
            if i + 1 < chars.len() {
                match chars[i + 1] {
                    '[' => {
                        let mut j = i + 2;
                        while j < chars.len() && !('@'..='~').contains(&chars[j]) {
                            j += 1;
                        }
                        i = j + 1;
                        continue;
                    }
                    ']' => {
                        let mut j = i + 2;
                        while j < chars.len() {
                            if chars[j] == '\x07' {
                                break;
                            }
                            if chars[j] == '\x1b' && j + 1 < chars.len() && chars[j + 1] == '\\' {
                                j += 1;
                                break;
                            }
                            j += 1;
                        }
                        i = j + 1;
                        continue;
                    }
                    _ => {
                        i += 2;
                        continue;
                    }
                }
            }
            i += 1;
            continue;
        }
        out.push(chars[i]);
        i += 1;
    }
    out
}
