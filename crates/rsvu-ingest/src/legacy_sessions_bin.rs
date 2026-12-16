//! Pure safe parser for legacy `déjà vu` `sessions.bin` (`DJSESS01`) binary catalogs (`DRS-208`).

use sha2::{Digest, Sha256};

use rsvu_core::RsvuError;

const SESSIONS_BIN_MAGIC: &[u8; 8] = b"DJSESS01";
const SESSIONS_BIN_VERSION: u32 = 1;
const SESSIONS_BIN_HEADER_LEN: usize = 32;
const SESSIONS_BIN_DIR_ENTRY_LEN: usize = 24;
const SESSIONS_BIN_HASH_LEN: usize = 32;
const SESSIONS_BIN_MIN_LEN: usize = SESSIONS_BIN_HEADER_LEN + SESSIONS_BIN_HASH_LEN;
const SESSIONS_BIN_MAX_ENTRY: usize = 32 * 1024 * 1024;

/// Decoded session metadata tuple from legacy `sessions.bin` (`DJSESS01`), omitting raw content.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LegacySessionMetaSummary {
    /// Composite key stored in `sessions.bin` directory (e.g. `codex:abc`).
    pub key: String,
    /// Session identifier (`SessionMeta.ID`).
    pub id: String,
    /// Origin harness (`SessionMeta.Harness`).
    pub harness: String,
    /// Project name (`SessionMeta.Project`).
    pub project: String,
    /// Recorded raw source path (`SessionMeta.Path`).
    pub source_path: String,
}

/// Reads and verifies a cloned legacy `sessions.bin` (`DJSESS01`) catalog with pure safe Rust.
pub fn parse_legacy_sessions_bin(data: &[u8]) -> Result<Vec<LegacySessionMetaSummary>, RsvuError> {
    if data.len() < SESSIONS_BIN_MIN_LEN {
        return Err(RsvuError::Storage {
            category: "legacy_sessions_bin",
            detail: format!("sessions.bin truncated ({} bytes)", data.len()),
        });
    }
    if &data[0..8] != SESSIONS_BIN_MAGIC {
        return Err(RsvuError::Storage {
            category: "legacy_sessions_bin",
            detail: "sessions.bin bad magic (expected DJSESS01)".to_owned(),
        });
    }
    let version = u32::from_le_bytes([data[8], data[9], data[10], data[11]]);
    if version != SESSIONS_BIN_VERSION {
        return Err(RsvuError::Storage {
            category: "legacy_sessions_bin",
            detail: format!("unsupported sessions.bin version {version}"),
        });
    }
    let count = usize::try_from(u32::from_le_bytes([data[12], data[13], data[14], data[15]]))
        .unwrap_or(usize::MAX);
    let raw_dir_off = u64::from_le_bytes([
        data[16], data[17], data[18], data[19], data[20], data[21], data[22], data[23],
    ]);
    let flags = u64::from_le_bytes([
        data[24], data[25], data[26], data[27], data[28], data[29], data[30], data[31],
    ]);
    if flags != 0 {
        return Err(RsvuError::Storage {
            category: "legacy_sessions_bin",
            detail: format!("unsupported sessions.bin flags {flags}"),
        });
    }

    let body_len = data.len() - SESSIONS_BIN_HASH_LEN;
    let digest = Sha256::digest(&data[..body_len]);
    if digest.as_slice() != &data[body_len..] {
        return Err(RsvuError::Storage {
            category: "legacy_sessions_bin",
            detail: "sessions.bin SHA-256 checksum mismatch".to_owned(),
        });
    }
    let dir_off = usize::try_from(raw_dir_off).map_err(|_| RsvuError::Storage {
        category: "legacy_sessions_bin",
        detail: "sessions.bin dir offset overflow".to_owned(),
    })?;
    if dir_off < SESSIONS_BIN_HEADER_LEN || dir_off > body_len {
        return Err(RsvuError::Storage {
            category: "legacy_sessions_bin",
            detail: "sessions.bin dir offset out of bounds".to_owned(),
        });
    }
    let want_dir_bytes =
        count
            .checked_mul(SESSIONS_BIN_DIR_ENTRY_LEN)
            .ok_or(RsvuError::Storage {
                category: "legacy_sessions_bin",
                detail: "sessions.bin directory count overflow".to_owned(),
            })?;
    if body_len - dir_off != want_dir_bytes {
        return Err(RsvuError::Storage {
            category: "legacy_sessions_bin",
            detail: "sessions.bin directory size mismatch".to_owned(),
        });
    }

    let mut out = Vec::with_capacity(count);
    for i in 0..count {
        let ent = &data[dir_off + i * SESSIONS_BIN_DIR_ENTRY_LEN..][..SESSIONS_BIN_DIR_ENTRY_LEN];
        let k_off = usize::try_from(u64::from_le_bytes([
            ent[0], ent[1], ent[2], ent[3], ent[4], ent[5], ent[6], ent[7],
        ]))
        .unwrap_or(usize::MAX);
        let v_off = usize::try_from(u64::from_le_bytes([
            ent[8], ent[9], ent[10], ent[11], ent[12], ent[13], ent[14], ent[15],
        ]))
        .unwrap_or(usize::MAX);
        let k_len = usize::try_from(u32::from_le_bytes([ent[16], ent[17], ent[18], ent[19]]))
            .unwrap_or(usize::MAX);
        let v_len = usize::try_from(u32::from_le_bytes([ent[20], ent[21], ent[22], ent[23]]))
            .unwrap_or(usize::MAX);

        if k_len > SESSIONS_BIN_MAX_ENTRY
            || v_len > SESSIONS_BIN_MAX_ENTRY
            || k_off < SESSIONS_BIN_HEADER_LEN
            || k_off > dir_off
            || k_len > dir_off - k_off
            || v_off < SESSIONS_BIN_HEADER_LEN
            || v_off > dir_off
            || v_len > dir_off - v_off
        {
            return Err(RsvuError::Storage {
                category: "legacy_sessions_bin",
                detail: format!("sessions.bin entry {i} out of bounds"),
            });
        }
        let key = String::from_utf8_lossy(&data[k_off..k_off + k_len]).into_owned();
        let (id, harness, project, source_path) =
            decode_session_meta_prefix(&data[v_off..v_off + v_len])?;
        out.push(LegacySessionMetaSummary {
            key,
            id,
            harness,
            project,
            source_path,
        });
    }
    Ok(out)
}

fn decode_session_meta_prefix(buf: &[u8]) -> Result<(String, String, String, String), RsvuError> {
    let mut off = 0_usize;
    let id = read_bin_str(buf, &mut off)?;
    let harness = read_bin_str(buf, &mut off)?;
    let project = read_bin_str(buf, &mut off)?;
    let source_path = read_bin_str(buf, &mut off)?;
    Ok((id, harness, project, source_path))
}

fn read_bin_str(buf: &[u8], off: &mut usize) -> Result<String, RsvuError> {
    let len_u64 = read_uvarint(buf, off)?;
    let len = usize::try_from(len_u64).map_err(|_| RsvuError::Storage {
        category: "legacy_sessions_bin",
        detail: "uvarint string length overflow".to_owned(),
    })?;
    let end = off.checked_add(len).ok_or(RsvuError::Storage {
        category: "legacy_sessions_bin",
        detail: "string end overflow".to_owned(),
    })?;
    if end > buf.len() {
        return Err(RsvuError::Storage {
            category: "legacy_sessions_bin",
            detail: "truncated sessions.bin string".to_owned(),
        });
    }
    let s = String::from_utf8_lossy(&buf[*off..end]).into_owned();
    *off = end;
    Ok(s)
}

fn read_uvarint(buf: &[u8], off: &mut usize) -> Result<u64, RsvuError> {
    let mut x = 0_u64;
    let mut s = 0_u32;
    for i in 0..10 {
        let Some(&b) = buf.get(*off) else {
            return Err(RsvuError::Storage {
                category: "legacy_sessions_bin",
                detail: "truncated uvarint".to_owned(),
            });
        };
        *off += 1;
        if b < 0x80 {
            if i == 9 && b > 1 {
                return Err(RsvuError::Storage {
                    category: "legacy_sessions_bin",
                    detail: "uvarint overflows 64-bit integer".to_owned(),
                });
            }
            return Ok(x | (u64::from(b) << s));
        }
        x |= u64::from(b & 0x7f) << s;
        s += 7;
    }
    Err(RsvuError::Storage {
        category: "legacy_sessions_bin",
        detail: "overlong uvarint".to_owned(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::legacy_deja::inventory_legacy_clone;
    use std::fs;

    fn encode_test_sessions_bin(entries: &[(&str, &str, &str, &str, &str)]) -> Vec<u8> {
        let mut sorted = entries.to_vec();
        sorted.sort_by(|a, b| a.0.cmp(b.0));

        let mut buf = vec![0_u8; SESSIONS_BIN_HEADER_LEN];
        let mut dir = Vec::new();
        for (key, id, harness, project, source_path) in &sorted {
            let k_off = buf.len() as u64;
            buf.extend_from_slice(key.as_bytes());
            let v_off = buf.len() as u64;
            let mut val = Vec::new();
            for s in [id, harness, project, source_path] {
                let mut len = s.len() as u64;
                while len >= 0x80 {
                    val.push((len as u8 & 0x7f) | 0x80);
                    len >>= 7;
                }
                val.push(len as u8);
                val.extend_from_slice(s.as_bytes());
            }
            buf.extend_from_slice(&val);
            dir.extend_from_slice(&k_off.to_le_bytes());
            dir.extend_from_slice(&v_off.to_le_bytes());
            dir.extend_from_slice(&(key.len() as u32).to_le_bytes());
            dir.extend_from_slice(&(val.len() as u32).to_le_bytes());
        }
        let dir_off = buf.len() as u64;
        buf.extend_from_slice(&dir);
        buf[0..8].copy_from_slice(SESSIONS_BIN_MAGIC);
        buf[8..12].copy_from_slice(&SESSIONS_BIN_VERSION.to_le_bytes());
        buf[12..16].copy_from_slice(&(sorted.len() as u32).to_le_bytes());
        buf[16..24].copy_from_slice(&dir_off.to_le_bytes());
        let sum = Sha256::digest(&buf);
        buf.extend_from_slice(&sum);
        buf
    }

    #[test]
    fn parses_config_policy_tombstones_and_djsess01_inventory()
    -> Result<(), Box<dyn std::error::Error>> {
        let tmp = tempfile::tempdir()?;
        let cfg_dir = tmp.path().join("cfg");
        let data_dir = tmp.path().join("data");
        let idx_dir = tmp.path().join("idx");
        let repo_root = tmp.path().join("repo_x");
        fs::create_dir_all(&cfg_dir)?;
        fs::create_dir_all(&data_dir)?;
        fs::create_dir_all(&idx_dir)?;
        fs::create_dir_all(repo_root.join(".deja"))?;

        fs::write(
            cfg_dir.join("config.toml"),
            "[index]\nexclude_projects = [\"secret-proj\"]\nexclude_harnesses = [\"opencode\"]\n",
        )?;
        fs::write(
            cfg_dir.join("policy.json"),
            r#"{"ignore": ["*/.claude/jobs/*", "*/scratch/*"]}"#,
        )?;
        fs::write(cfg_dir.join("tombstones"), "# comment\ncodex:s-gone\n")?;
        fs::write(idx_dir.join("tombstones"), "codex:s-gone\ns-bare\n")?;
        fs::write(
            data_dir.join("notes.jsonl"),
            "{\"ts\":\"2026-04-01\",\"project\":\"repo_x\",\"text\":\"manual note\"}\n",
        )?;
        fs::write(
            repo_root.join(".deja/memory.jsonl"),
            "{\"id\":\"abc\",\"kind\":\"decision\",\"text\":\"use WAL\",\"date\":\"2026-04-01\"}\n",
        )?;

        let existing_file = tmp.path().join("live_codex.jsonl");
        fs::write(&existing_file, "{}\n")?;
        let existing_str = existing_file.to_string_lossy().into_owned();
        let bin = encode_test_sessions_bin(&[
            ("codex:s1", "s1", "codex", "repo_x", &existing_str),
            (
                "claude:s2",
                "s2",
                "claude",
                "repo_x",
                "/nonexistent/deleted.jsonl",
            ),
        ]);
        fs::write(idx_dir.join("sessions.bin"), bin)?;

        let rep = inventory_legacy_clone(
            Some(&cfg_dir),
            Some(&data_dir),
            Some(&idx_dir),
            &[repo_root],
            100,
        )?;
        assert_eq!(rep.total_indexed_sessions, 2);
        assert_eq!(rep.recoverable_sessions_total, 1);
        assert_eq!(rep.orphan_sessions_total, 1);
        assert_eq!(rep.orphan_sessions_by_harness.get("claude"), Some(&1));
        assert_eq!(rep.personal_notes_count, 1);
        assert_eq!(rep.repo_memory_entries_count, 1);
        assert_eq!(rep.exclusion_rules_count, 4);
        assert_eq!(rep.forgotten_tombstones_count, 2);
        Ok(())
    }
}
