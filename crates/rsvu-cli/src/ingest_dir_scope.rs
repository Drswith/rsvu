//! Scope resolution helpers for multi-host JSONL directory ingestion (`DRS-209`, `DRS-214`).

use serde_json::Value;
use std::collections::HashMap;
use std::fs::File;
use std::io::{BufRead, BufReader, Read};
use std::path::{Path, PathBuf};

use rsvu_core::{ResolvedScope, SessionId, resolve_scope};
use rsvu_ingest::decode_encoded_project_dir_existing;

const PROBE_MAX_LINES: usize = 64;
const PROBE_MAX_BYTES: usize = 256 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum JsonlDirHost {
    Codex,
    ClaudeCode,
    CursorTranscript,
}

impl JsonlDirHost {
    pub(crate) const fn source_prefix(self) -> &'static str {
        match self {
            Self::Codex => "codex-dir",
            Self::ClaudeCode => "claude-dir",
            Self::CursorTranscript => "cursor-dir",
        }
    }
}

pub(crate) struct JsonlHeaderProbe {
    pub(crate) cwd: Option<String>,
    pub(crate) session_id: Option<String>,
}

pub(crate) fn probe_and_resolve_file_scope(
    jsonl_path: &Path,
    canon_root: &Path,
    host: JsonlDirHost,
    remap: Option<&(PathBuf, PathBuf)>,
    fallback: Option<&(PathBuf, ResolvedScope)>,
    scope_cache: &mut HashMap<PathBuf, Option<ResolvedScope>>,
    encoded_dir_cache: &mut HashMap<String, Option<PathBuf>>,
) -> (Option<(ResolvedScope, PathBuf)>, Option<SessionId>) {
    let probe = probe_jsonl_header(jsonl_path);
    let header_session_id = probe
        .session_id
        .as_deref()
        .and_then(|s| SessionId::parse(s).ok());
    let resolved = resolve_with_cwd_or_encoded(
        probe.cwd,
        jsonl_path,
        canon_root,
        host,
        remap,
        fallback,
        scope_cache,
        encoded_dir_cache,
    );
    (resolved, header_session_id)
}

#[cfg_attr(not(test), allow(dead_code))]
pub(crate) fn resolve_file_scope_for_host(
    jsonl_path: &Path,
    canon_root: &Path,
    host: JsonlDirHost,
    remap: Option<&(PathBuf, PathBuf)>,
    fallback: Option<&(PathBuf, ResolvedScope)>,
    scope_cache: &mut HashMap<PathBuf, Option<ResolvedScope>>,
    encoded_dir_cache: &mut HashMap<String, Option<PathBuf>>,
) -> Option<(ResolvedScope, PathBuf)> {
    probe_and_resolve_file_scope(
        jsonl_path,
        canon_root,
        host,
        remap,
        fallback,
        scope_cache,
        encoded_dir_cache,
    )
    .0
}

#[allow(clippy::too_many_arguments)]
fn resolve_with_cwd_or_encoded(
    raw_cwd_opt: Option<String>,
    jsonl_path: &Path,
    canon_root: &Path,
    host: JsonlDirHost,
    remap: Option<&(PathBuf, PathBuf)>,
    fallback: Option<&(PathBuf, ResolvedScope)>,
    scope_cache: &mut HashMap<PathBuf, Option<ResolvedScope>>,
    encoded_dir_cache: &mut HashMap<String, Option<PathBuf>>,
) -> Option<(ResolvedScope, PathBuf)> {
    if let Some(raw_cwd) = raw_cwd_opt {
        let mapped = apply_prefix_remap(&raw_cwd, remap);
        if !mapped.is_absolute() {
            return None;
        }
        let scope = resolve_scope_cached(&mapped, scope_cache)?;
        return Some((scope, mapped));
    }

    if let Some(encoded) = extract_encoded_project_dir_name(jsonl_path, canon_root, host) {
        let cache_key = format!("{}|{}", host.source_prefix(), encoded);
        let decoded = encoded_dir_cache
            .entry(cache_key)
            .or_insert_with(|| decode_encoded_project_dir_existing(&encoded, remap))
            .clone();
        if let Some(workdir) = decoded {
            let scope = resolve_scope_cached(&workdir, scope_cache)?;
            return Some((scope, workdir));
        }
        fallback?;
    }

    fallback.map(|(p, s)| (s.clone(), p.clone()))
}

fn resolve_scope_cached(
    workdir: &Path,
    scope_cache: &mut HashMap<PathBuf, Option<ResolvedScope>>,
) -> Option<ResolvedScope> {
    scope_cache
        .entry(workdir.to_path_buf())
        .or_insert_with(|| resolve_scope(workdir).ok())
        .clone()
}

fn extract_encoded_project_dir_name(
    jsonl_path: &Path,
    canon_root: &Path,
    host: JsonlDirHost,
) -> Option<String> {
    match host {
        JsonlDirHost::Codex => None,
        JsonlDirHost::CursorTranscript => {
            let mut cur = jsonl_path.parent();
            while let Some(dir) = cur {
                if dir.file_name().and_then(|n| n.to_str()) == Some("agent-transcripts") {
                    let encoded = dir.parent()?.file_name()?.to_str()?;
                    if !encoded.is_empty() {
                        return Some(encoded.to_owned());
                    }
                    return None;
                }
                if dir == canon_root {
                    break;
                }
                cur = dir.parent();
            }
            None
        }
        JsonlDirHost::ClaudeCode => {
            let parent = jsonl_path.parent()?;
            if parent == canon_root {
                return None;
            }
            let name = parent.file_name()?.to_str()?;
            if name.starts_with('-') && name.len() > 1 {
                Some(name.to_owned())
            } else {
                None
            }
        }
    }
}

pub(crate) fn probe_jsonl_header(jsonl_path: &Path) -> JsonlHeaderProbe {
    let mut out = JsonlHeaderProbe {
        cwd: None,
        session_id: None,
    };
    let Ok(file) = File::open(jsonl_path) else {
        return out;
    };
    let bounded = file.take(u64::try_from(PROBE_MAX_BYTES).unwrap_or(262_144));
    let mut reader = BufReader::new(bounded);
    let mut line = String::new();
    for _ in 0..PROBE_MAX_LINES {
        line.clear();
        let Ok(n) = reader.read_line(&mut line) else {
            break;
        };
        if n == 0 {
            break;
        }
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(val) = serde_json::from_str::<Value>(trimmed) else {
            continue;
        };
        if out.cwd.is_none() {
            out.cwd = val
                .get("payload")
                .and_then(|p| p.get("cwd"))
                .and_then(Value::as_str)
                .or_else(|| val.get("cwd").and_then(Value::as_str))
                .or_else(|| val.get("projectPath").and_then(Value::as_str))
                .or_else(|| val.get("workspacePath").and_then(Value::as_str))
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned);
        }
        if out.session_id.is_none() {
            out.session_id = val
                .get("payload")
                .and_then(|p| p.get("id"))
                .and_then(Value::as_str)
                .or_else(|| val.get("sessionId").and_then(Value::as_str))
                .or_else(|| val.get("session_id").and_then(Value::as_str))
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned);
        }
        if out.cwd.is_some() && out.session_id.is_some() {
            break;
        }
    }
    out
}

pub(crate) fn apply_prefix_remap(raw: &str, remap: Option<&(PathBuf, PathBuf)>) -> PathBuf {
    let p = PathBuf::from(raw);
    if let Some((from, to)) = remap
        && let Ok(rel) = p.strip_prefix(from)
    {
        return to.join(rel);
    }
    p
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[test]
    fn resolve_file_scope_caches_resolved_cwd_and_handles_relative_or_missing_cwd()
    -> Result<(), Box<dyn std::error::Error>> {
        let tmp = tempfile::tempdir()?;
        let ws = tmp.path().join("ws-cached");
        fs::create_dir_all(ws.join(".git"))?;
        let fb_dir = tmp.path().join("fallback");
        fs::create_dir_all(&fb_dir)?;
        let fb_scope = resolve_scope(&fb_dir)?;

        let jsonl_a = tmp.path().join("a.jsonl");
        let jsonl_b = tmp.path().join("b.jsonl");
        let jsonl_rel = tmp.path().join("rel.jsonl");
        let jsonl_empty = tmp.path().join("empty.jsonl");

        let meta_line = format!(
            "{{\"type\":\"session_meta\",\"payload\":{{\"cwd\":\"{}\"}}}}\n",
            ws.display()
        );
        fs::write(&jsonl_a, &meta_line)?;
        fs::write(&jsonl_b, &meta_line)?;
        fs::write(
            &jsonl_rel,
            "{\"type\":\"session_meta\",\"payload\":{\"cwd\":\"relative/path\"}}\n",
        )?;
        fs::write(&jsonl_empty, "{\"type\":\"event\"}\n")?;

        let mut cache: HashMap<PathBuf, Option<ResolvedScope>> = HashMap::new();
        let mut encoded_cache: HashMap<String, Option<PathBuf>> = HashMap::new();
        let expected_scope = resolve_scope(&ws)?;

        let resolved_a = resolve_file_scope_for_host(
            &jsonl_a,
            tmp.path(),
            JsonlDirHost::Codex,
            None,
            None,
            &mut cache,
            &mut encoded_cache,
        );
        assert_eq!(resolved_a, Some((expected_scope.clone(), ws.clone())));
        assert_eq!(cache.len(), 1);

        // Remove workspace dir from disk: second file with same cwd must still resolve via cache.
        fs::remove_dir_all(&ws)?;
        let resolved_b = resolve_file_scope_for_host(
            &jsonl_b,
            tmp.path(),
            JsonlDirHost::Codex,
            None,
            None,
            &mut cache,
            &mut encoded_cache,
        );
        assert_eq!(resolved_b, Some((expected_scope, ws)));
        assert_eq!(cache.len(), 1);

        // Relative cwd is rejected even when fallback is provided.
        assert_eq!(
            resolve_file_scope_for_host(
                &jsonl_rel,
                tmp.path(),
                JsonlDirHost::Codex,
                None,
                Some(&(fb_dir.clone(), fb_scope.clone())),
                &mut cache,
                &mut encoded_cache,
            ),
            None
        );

        // Missing cwd returns fallback without polluting cache.
        assert_eq!(
            resolve_file_scope_for_host(
                &jsonl_empty,
                tmp.path(),
                JsonlDirHost::Codex,
                None,
                Some(&(fb_dir.clone(), fb_scope.clone())),
                &mut cache,
                &mut encoded_cache,
            ),
            Some((fb_scope, fb_dir))
        );
        assert_eq!(cache.len(), 1);
        Ok(())
    }

    #[test]
    fn cursor_encoded_project_dir_fallback_resolves_when_cwd_absent()
    -> Result<(), Box<dyn std::error::Error>> {
        let tmp = tempfile::tempdir()?;
        let canon = fs::canonicalize(tmp.path())?;
        let repo = canon.join("my-cursor-proj");
        fs::create_dir_all(repo.join(".git"))?;
        let encoded = repo
            .to_string_lossy()
            .trim_start_matches('/')
            .replace('/', "-");

        let cursor_root = canon.join("projects");
        let transcript_dir = cursor_root
            .join(&encoded)
            .join("agent-transcripts/11111111-1111-1111-1111-111111111111");
        fs::create_dir_all(&transcript_dir)?;
        let transcript = transcript_dir.join("11111111-1111-1111-1111-111111111111.jsonl");
        fs::write(
            &transcript,
            "{\"role\":\"user\",\"message\":{\"content\":[{\"type\":\"text\",\"text\":\"hello\"}]}}\n",
        )?;

        let mut cache = HashMap::new();
        let mut encoded_cache = HashMap::new();
        let got = resolve_file_scope_for_host(
            &transcript,
            &cursor_root,
            JsonlDirHost::CursorTranscript,
            None,
            None,
            &mut cache,
            &mut encoded_cache,
        );
        let expected_scope = resolve_scope(&repo)?;
        assert_eq!(got, Some((expected_scope.clone(), repo.clone())));

        // Also support `--cursor-dir` pointing directly at `.../agent-transcripts`.
        let direct_root = cursor_root.join(&encoded).join("agent-transcripts");
        let got_direct = resolve_file_scope_for_host(
            &transcript,
            &direct_root,
            JsonlDirHost::CursorTranscript,
            None,
            None,
            &mut cache,
            &mut encoded_cache,
        );
        assert_eq!(got_direct, Some((expected_scope, repo)));
        Ok(())
    }
}
