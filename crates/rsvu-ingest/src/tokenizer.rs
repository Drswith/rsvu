//! Pure safe `rsvu_code_zh` tokenizer preserving compound code/path tokens, subwords, and CJK bigrams.

use rsvu_sqlite_ffi::{Fts5TokenizeMode, TokenSink};

/// Single token produced by `tokenize_code_zh` with verified UTF-8 byte boundaries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EmittedToken {
    /// Normalized lowercase token text.
    pub term: String,
    /// Inclusive UTF-8 byte start offset in the input slice.
    pub start_byte: usize,
    /// Exclusive UTF-8 byte end offset in the input slice (`start_byte < end_byte`).
    pub end_byte: usize,
    /// True when sharing the exact FTS5 position of the immediately preceding non-colocated token.
    pub colocated: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RunKind {
    Han,
    CodeOrPath,
}

/// FFI-compatible stateless callback adapter passed directly to `register_fts5_tokenizer`.
pub fn fts5_code_zh_callback(text: &str, mode: Fts5TokenizeMode, emit: &mut TokenSink<'_>) {
    let _ = stream_tokens(text, mode, emit);
}

/// Tokenizes `text` into a `Vec<EmittedToken>` for inspection and property testing.
///
/// # Examples
/// ```
/// use rsvu_ingest::tokenize_code_zh;
/// use rsvu_sqlite_ffi::Fts5TokenizeMode;
///
/// let doc_toks = tokenize_code_zh("订单parse_gitdir_file", Fts5TokenizeMode::Document);
/// let terms: Vec<&str> = doc_toks.iter().map(|t| t.term.as_str()).collect();
/// assert!(terms.contains(&"订单"));
/// assert!(terms.contains(&"parse_gitdir_file"));
/// assert!(terms.contains(&"gitdir"));
/// ```
#[must_use]
pub fn tokenize_code_zh(text: &str, mode: Fts5TokenizeMode) -> Vec<EmittedToken> {
    let mut out = Vec::new();
    let _ = stream_tokens(text, mode, &mut |term, start_byte, end_byte, colocated| {
        out.push(EmittedToken {
            term: term.to_owned(),
            start_byte,
            end_byte,
            colocated,
        });
        Ok(())
    });
    out
}

fn stream_tokens(text: &str, mode: Fts5TokenizeMode, emit: &mut TokenSink<'_>) -> Result<(), ()> {
    let runs = classify_runs(text);
    for (idx, &(kind, run_start, run_end)) in runs.iter().enumerate() {
        let has_following_run = idx + 1 < runs.len();
        let slice = &text[run_start..run_end];
        match kind {
            RunKind::Han => emit_han_run(slice, run_start, mode, has_following_run, emit)?,
            RunKind::CodeOrPath => emit_code_or_path_run(slice, run_start, mode, emit)?,
        }
    }
    Ok(())
}

fn classify_runs(text: &str) -> Vec<(RunKind, usize, usize)> {
    let mut runs = Vec::new();
    let mut active: Option<(RunKind, usize)> = None;

    for (byte_idx, ch) in text.char_indices() {
        let next_kind = if is_cjk_ideograph(ch) {
            Some(RunKind::Han)
        } else if is_code_or_path_char(ch) {
            Some(RunKind::CodeOrPath)
        } else {
            None
        };

        match (active, next_kind) {
            (None, Some(k)) => active = Some((k, byte_idx)),
            (Some((cur_k, start)), Some(k)) if cur_k != k => {
                runs.push((cur_k, start, byte_idx));
                active = Some((k, byte_idx));
            }
            (Some((cur_k, start)), None) => {
                runs.push((cur_k, start, byte_idx));
                active = None;
            }
            _ => {}
        }
    }
    if let Some((cur_k, start)) = active {
        runs.push((cur_k, start, text.len()));
    }
    runs
}

fn emit_han_run(
    slice: &str,
    base: usize,
    mode: Fts5TokenizeMode,
    has_following_run: bool,
    emit: &mut TokenSink<'_>,
) -> Result<(), ()> {
    let chars: Vec<(usize, usize)> = slice
        .char_indices()
        .map(|(i, c)| (i, i + c.len_utf8()))
        .collect();
    if chars.is_empty() {
        return Ok(());
    }

    match mode {
        Fts5TokenizeMode::Document => {
            for (i, &(u_start, u_end)) in chars.iter().enumerate() {
                emit(&slice[u_start..u_end], base + u_start, base + u_end, false)?;
                if let Some(&(_, bi_end)) = chars.get(i + 1) {
                    emit(&slice[u_start..bi_end], base + u_start, base + bi_end, true)?;
                }
            }
        }
        Fts5TokenizeMode::Query { .. } => {
            if chars.len() == 1 {
                let (s, e) = chars[0];
                emit(&slice[s..e], base + s, base + e, false)?;
            } else {
                for i in 0..(chars.len() - 1) {
                    let (s, _) = chars[i];
                    let (_, e) = chars[i + 1];
                    emit(&slice[s..e], base + s, base + e, false)?;
                }
                if has_following_run && let Some(&(last_s, last_e)) = chars.last() {
                    emit(&slice[last_s..last_e], base + last_s, base + last_e, false)?;
                }
            }
        }
    }
    Ok(())
}

fn emit_code_or_path_run(
    slice: &str,
    base: usize,
    mode: Fts5TokenizeMode,
    emit: &mut TokenSink<'_>,
) -> Result<(), ()> {
    let Some((trim_start, trim_end)) = trim_punctuation_bounds(slice) else {
        return Ok(());
    };
    let compound = &slice[trim_start..trim_end];
    let sub_spans = split_identifier_and_path_subwords(compound);
    if sub_spans.is_empty() {
        return Ok(());
    }

    let is_compound = sub_spans.len() > 1 || (sub_spans[0].1 - sub_spans[0].0) < compound.len();
    for (idx, &(sub_s, sub_e)) in sub_spans.iter().enumerate() {
        let lower = compound[sub_s..sub_e].to_lowercase();
        let abs_s = base + trim_start + sub_s;
        let abs_e = base + trim_start + sub_e;
        emit(&lower, abs_s, abs_e, false)?;

        if idx == 0 && is_compound && mode == Fts5TokenizeMode::Document {
            let full_lower = compound.to_lowercase();
            emit(&full_lower, base + trim_start, base + trim_end, true)?;
        }
    }
    Ok(())
}

fn trim_punctuation_bounds(slice: &str) -> Option<(usize, usize)> {
    let first = slice
        .char_indices()
        .find(|&(_, c)| c.is_alphanumeric())
        .map(|(i, _)| i)?;
    let last = slice
        .char_indices()
        .rfind(|&(_, c)| c.is_alphanumeric())
        .map(|(i, c)| i + c.len_utf8())?;
    (first < last).then_some((first, last))
}

fn split_identifier_and_path_subwords(compound: &str) -> Vec<(usize, usize)> {
    let mut parts = Vec::new();
    let chars: Vec<(usize, char)> = compound.char_indices().collect();
    let mut seg_start: Option<usize> = None;

    for idx in 0..chars.len() {
        let (byte_pos, ch) = chars[idx];
        if !ch.is_alphanumeric() {
            if let Some(s) = seg_start.take() {
                parts.push((s, byte_pos));
            }
            continue;
        }

        if let Some(s) = seg_start {
            let prev = chars[idx - 1].1;
            let next_is_lower = chars.get(idx + 1).is_some_and(|&(_, nc)| nc.is_lowercase());
            let camel_boundary =
                (prev.is_lowercase() || prev.is_ascii_digit()) && ch.is_uppercase();
            let acronym_boundary = prev.is_uppercase() && ch.is_uppercase() && next_is_lower;
            if camel_boundary || acronym_boundary {
                parts.push((s, byte_pos));
                seg_start = Some(byte_pos);
            }
        } else {
            seg_start = Some(byte_pos);
        }
    }

    if let Some(s) = seg_start {
        parts.push((s, compound.len()));
    }
    parts
}

fn is_code_or_path_char(ch: char) -> bool {
    (ch.is_alphanumeric() && !is_cjk_ideograph(ch)) || matches!(ch, '_' | '-' | '/' | '.' | ':')
}

fn is_cjk_ideograph(ch: char) -> bool {
    matches!(
        u32::from(ch),
        0x3400..=0x4DBF
            | 0x4E00..=0x9FFF
            | 0xF900..=0xFAFF
            | 0x20000..=0x2A6DF
            | 0x2A700..=0x2B73F
            | 0x2B740..=0x2B81F
            | 0x2B820..=0x2CEAF
    )
}
