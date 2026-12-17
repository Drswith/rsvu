//! Unambiguous real-directory decoding for dash-encoded project folders (`DRS-214`).

use std::fs;
use std::path::{Component, Path, PathBuf};

const MAX_DECODE_TOKENS: usize = 64;
const MAX_DECODE_VISITS: usize = 256;

/// Unambiguously decodes a dash-encoded project folder name (e.g. `Users-me-my-repo`) into an
/// existing non-symlink directory on disk, returning `None` if missing or ambiguous.
///
/// # Examples
/// ```
/// use rsvu_ingest::decode_encoded_project_dir_existing;
/// assert_eq!(decode_encoded_project_dir_existing("", None), None);
/// ```
#[must_use]
pub fn decode_encoded_project_dir_existing(
    encoded: &str,
    remap: Option<&(PathBuf, PathBuf)>,
) -> Option<PathBuf> {
    let trimmed = encoded.trim().strip_prefix('-').unwrap_or(encoded.trim());
    if trimmed.is_empty() || trimmed.contains(['/', '\\', '\0']) || trimmed.contains("..") {
        return None;
    }
    let tokens: Vec<&str> = trimmed.split('-').collect();
    if tokens.is_empty() || tokens.len() > MAX_DECODE_TOKENS || tokens.iter().any(|t| t.is_empty())
    {
        return None;
    }

    let mut matches = Vec::new();
    let mut visits = 0_usize;
    let mut exhausted = false;
    let mut cur = PathBuf::from("/");
    dfs_existing_segments(
        &tokens,
        0,
        &mut cur,
        remap,
        &mut visits,
        &mut matches,
        &mut exhausted,
        false,
    );
    if exhausted || matches.len() >= 2 {
        return None;
    }

    if let Some((from, to)) = remap
        && let Some(rel_idx) = prefix_token_match_end(&tokens, from)
    {
        let mut remap_visits = 0_usize;
        let mut remap_exhausted = false;
        let mut remapped_cur = to.clone();
        if rel_idx == tokens.len() {
            if is_real_dir(&remapped_cur) && !matches.contains(&remapped_cur) {
                matches.push(remapped_cur);
            }
        } else {
            dfs_existing_segments(
                &tokens,
                rel_idx,
                &mut remapped_cur,
                None,
                &mut remap_visits,
                &mut matches,
                &mut remap_exhausted,
                true,
            );
        }
        exhausted |= remap_exhausted;
    }
    if !exhausted && matches.len() == 1 {
        matches.pop()
    } else {
        None
    }
}

#[allow(clippy::too_many_arguments)]
fn dfs_existing_segments(
    tokens: &[&str],
    idx: usize,
    cur: &mut PathBuf,
    remap: Option<&(PathBuf, PathBuf)>,
    visits: &mut usize,
    matches: &mut Vec<PathBuf>,
    exhausted: &mut bool,
    already_remapped: bool,
) {
    if matches.len() >= 2 || *exhausted {
        return;
    }
    if *visits >= MAX_DECODE_VISITS {
        *exhausted = true;
        return;
    }
    *visits += 1;
    if idx == tokens.len() {
        let candidate = if already_remapped {
            cur.clone()
        } else {
            apply_remap_path(cur, remap)
        };
        if is_real_dir(&candidate) && !matches.contains(&candidate) {
            matches.push(candidate);
        }
        return;
    }

    let mut segment = String::new();
    for end in (idx + 1)..=tokens.len() {
        if end > idx + 1 {
            segment.push('-');
        }
        segment.push_str(tokens[end - 1]);
        cur.push(&segment);
        let probe = if already_remapped {
            cur.clone()
        } else {
            apply_remap_path(cur, remap)
        };
        if is_real_dir(&probe) {
            dfs_existing_segments(
                tokens,
                end,
                cur,
                remap,
                visits,
                matches,
                exhausted,
                already_remapped,
            );
        }
        cur.pop();
        if matches.len() >= 2 || *exhausted {
            return;
        }
    }
}

fn prefix_token_match_end(tokens: &[&str], from: &Path) -> Option<usize> {
    let mut prefix_tokens = Vec::new();
    for comp in from.components() {
        if let Component::Normal(s) = comp
            && let Some(raw) = s.to_str()
        {
            prefix_tokens.extend(raw.split('-').filter(|t| !t.is_empty()));
        }
    }
    if prefix_tokens.is_empty() || tokens.len() < prefix_tokens.len() {
        return None;
    }
    if tokens[..prefix_tokens.len()] == prefix_tokens[..] {
        Some(prefix_tokens.len())
    } else {
        None
    }
}

fn apply_remap_path(raw: &Path, remap: Option<&(PathBuf, PathBuf)>) -> PathBuf {
    if let Some((from, to)) = remap
        && let Ok(rel) = raw.strip_prefix(from)
    {
        return to.join(rel);
    }
    raw.to_path_buf()
}

fn is_real_dir(path: &Path) -> bool {
    fs::symlink_metadata(path).is_ok_and(|m| !m.file_type().is_symlink() && m.is_dir())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decode_encoded_project_dir_handles_hyphens_deleted_and_ambiguous()
    -> Result<(), Box<dyn std::error::Error>> {
        let tmp = tempfile::tempdir()?;
        let base = fs::canonicalize(tmp.path())?;
        let hyphen_repo = base.join("my-repo/sub-pkg");
        fs::create_dir_all(&hyphen_repo)?;

        let encode = |p: &Path| {
            p.to_string_lossy()
                .trim_start_matches('/')
                .replace('/', "-")
        };

        let encoded = encode(&hyphen_repo);
        assert_eq!(
            decode_encoded_project_dir_existing(&encoded, None),
            Some(hyphen_repo)
        );

        let missing = base.join("deleted-worktree");
        let missing_encoded = encode(&missing);
        assert_eq!(
            decode_encoded_project_dir_existing(&missing_encoded, None),
            None
        );

        fs::create_dir_all(base.join("a-b/c"))?;
        fs::create_dir_all(base.join("a/b-c"))?;
        let ambig_encoded = format!("{}-a-b-c", encode(&base));
        assert_eq!(
            decode_encoded_project_dir_existing(&ambig_encoded, None),
            None
        );

        // Exhaust MAX_DECODE_VISITS (256) AFTER finding one full match, without triggering matches >= 2.
        let mut queue = vec![(base.join("ex"), 14_usize)];
        let mut first_leaf = base.join("ex");
        for _ in 0..14 {
            first_leaf = first_leaf.join("k");
        }
        fs::create_dir_all(&first_leaf)?;
        while let Some((dir, rem)) = queue.pop() {
            if rem >= 4 {
                let d1 = dir.join("k");
                let d2 = dir.join("k-k");
                fs::create_dir_all(&d1)?;
                fs::create_dir_all(&d2)?;
                queue.push((d1, rem - 1));
                queue.push((d2, rem - 2));
            }
        }
        let ex_encoded = format!("{}-ex-{}", encode(&base), vec!["k"; 14].join("-"));
        assert_eq!(decode_encoded_project_dir_existing(&ex_encoded, None), None);

        // Missing remap source ancestor must still evaluate remapped candidates before claiming uniqueness.
        let old_home = base.join("missing/old-home");
        let new_home = base.join("new-home");
        let remapped_repo = new_home.join("repo");
        let colliding_repo = base.join("missing-old/home-repo");
        fs::create_dir_all(&remapped_repo)?;
        fs::create_dir_all(&colliding_repo)?;
        let remap = (old_home.clone(), new_home);
        let enc_old_repo = encode(&old_home.join("repo"));
        assert_eq!(
            decode_encoded_project_dir_existing(&enc_old_repo, Some(&remap)),
            None
        );
        fs::remove_dir_all(&colliding_repo)?;
        assert_eq!(
            decode_encoded_project_dir_existing(&enc_old_repo, Some(&remap)),
            Some(remapped_repo)
        );
        Ok(())
    }
}
