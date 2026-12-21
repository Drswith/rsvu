//! Lettered (`A..=H`) multi-turn option header and reply parsing (`DRS-289`).

use crate::stance_options::{find_bounded_marker_pos, find_markdown_list_item_pos};

pub(crate) const OPT_LETTERS: [char; 8] = ['A', 'B', 'C', 'D', 'E', 'F', 'G', 'H'];

pub(crate) fn extract_clause_letter_mask(clause: &str) -> u16 {
    let mut mask = 0_u16;
    let trimmed = clause.trim().trim_end_matches(['.', '!']);
    for (idx, upper_ch) in OPT_LETTERS.iter().enumerate() {
        let low_ch = upper_ch.to_ascii_lowercase();
        let bit = 1_u16 << idx;
        let mut leads = Vec::with_capacity(18);
        leads.push(format!("方案 {low_ch}"));
        leads.push(format!("方案{low_ch}"));
        for verb in ['选', '用', '按', '就', '走'] {
            leads.push(format!("{verb} {low_ch}"));
            leads.push(format!("{verb}{low_ch}"));
        }
        for en_lead in ["option", "plan", "pick", "choose", "go with", "let's do"] {
            leads.push(format!("{en_lead} {low_ch}"));
        }
        for lead in leads {
            if let Some(pos) = find_bounded_marker_pos(trimmed, &lead) {
                let before_ok = pos == 0
                    || !trimmed[..pos]
                        .chars()
                        .last()
                        .is_some_and(|c| c.is_ascii_alphanumeric());
                if before_ok {
                    mask |= bit;
                }
            }
        }
        if let Some(rest) = trimmed.strip_prefix(low_ch) {
            let clean_rest = rest.trim_start();
            if clean_rest.is_empty()
                || clean_rest.starts_with('吧')
                || ["就行", "好了", "方案", "please"]
                    .iter()
                    .any(|s| clean_rest == *s || clean_rest.starts_with(s))
            {
                mask |= bit;
            }
        }
    }
    mask
}

fn find_letter_option_start(text: &str, letter_idx: usize) -> Option<usize> {
    let ch = OPT_LETTERS[letter_idx];
    let inline = [
        format!("方案 {ch}"),
        format!("方案{ch}"),
        format!("Option {ch}"),
        format!("Plan {ch}"),
    ]
    .into_iter()
    .filter_map(|m| find_bounded_marker_pos(text, &m))
    .min();
    let list_p = [
        format!("{ch}."),
        format!("{ch})"),
        format!("({ch})"),
        format!("{ch}:"),
        format!("{ch}："),
        format!("{ch}、"),
        format!("{ch} - "),
        format!("{ch} — "),
    ];
    match (inline, find_markdown_list_item_pos(text, &list_p, false)) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (Some(a), None) => Some(a),
        (None, Some(b)) => Some(b),
        (None, None) => None,
    }
}

pub(crate) fn extract_lettered_option_clause(
    asst_text: &str,
    letter_idx: usize,
) -> Option<(&str, String)> {
    if letter_idx >= OPT_LETTERS.len() {
        return None;
    }
    // Require at least options A and B to be present so single symbols like `B:` never misfire.
    let a_pos = find_letter_option_start(asst_text, 0)?;
    let b_pos = find_letter_option_start(asst_text, 1)?;
    if b_pos <= a_pos {
        return None;
    }
    let start = find_letter_option_start(asst_text, letter_idx)?;
    let tail = &asst_text[start..];
    let mut end = tail.len();
    for stop in ['。', '；', '\n', '\r'] {
        if let Some(pos) = tail.find(stop) {
            end = end.min(pos);
        }
    }
    for next_li in (letter_idx + 1)..OPT_LETTERS.len() {
        if let Some(pos) = find_letter_option_start(tail, next_li)
            && pos > 0
        {
            end = end.min(pos);
        }
    }
    let cleaned = tail[..end]
        .trim()
        .trim_end_matches(['，', ',', ';', '；', '.']);
    (cleaned.chars().count() >= 4).then(|| (&asst_text[..a_pos], cleaned.to_owned()))
}
