//! Verified configuration backup manifest, completeness validation, and path guards (`DRS-209`).

use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::ffi::OsString;
use std::fs;
use std::io;
use std::path::{Component, Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use rsvu_core::{RsvuError, sha256_parts};

use crate::cutover_transform::ClientKind;
use crate::path_guard::{
    ensure_dir_chain_no_symlinks, extract_file_mode, reject_user_symlinks_in_path,
    resolve_path_strict, symlink_exists, write_atomic_file,
};
use crate::query_cmds::{has_flag, parse_path_flag, parse_str_flag, write_json_stdout};

const MANIFEST_SCHEMA_VERSION: u32 = 1;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct BackupFileEntry {
    pub rel_path: String,
    pub existed: bool,
    pub sha256: Option<String>,
    pub size_bytes: u64,
    pub mode: Option<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct BackupManifest {
    pub schema_version: u32,
    pub client: String,
    pub client_dir_sha256: String,
    pub created_at_unix: i64,
    pub files: Vec<BackupFileEntry>,
}

#[derive(Debug, Serialize)]
pub(crate) struct CutoverBackupReport {
    pub client: String,
    pub files_backed_up: usize,
    pub files_absent: usize,
    pub manifest_sha256: String,
}

pub(crate) fn canonical_dir_sha256(dir: &Path) -> Result<String, RsvuError> {
    let canon = resolve_path_strict("--client-dir", dir)?;
    Ok(sha256_parts(&[canon.to_string_lossy().as_bytes()]))
}

pub(crate) fn run_backup(flags: &[OsString]) -> Result<(), RsvuError> {
    let client = parse_client_flag(flags)?;
    let client_dir = parse_existing_real_dir(flags, "--client-dir")?;
    let raw_backup =
        parse_path_flag(flags, "--backup-dir").ok_or_else(|| RsvuError::InvalidDomainValue {
            field: "--backup-dir",
            reason: "missing required --backup-dir <DIR> argument".to_owned(),
        })?;
    let rep = execute_backup(
        client,
        &client_dir,
        &raw_backup,
        has_flag(flags, "--overwrite-backup"),
    )?;
    write_json_stdout(&rep)
}

pub(crate) fn execute_backup(
    client: ClientKind,
    client_dir: &Path,
    raw_backup: &Path,
    overwrite: bool,
) -> Result<CutoverBackupReport, RsvuError> {
    ensure_existing_real_dir("--client-dir", client_dir)?;
    reject_user_symlinks_in_path("--backup-dir", raw_backup)?;
    let backup_dir = resolve_path_strict("--backup-dir", raw_backup)?;
    let manifest_path = backup_dir.join("manifest.sha256.json");

    if symlink_exists(&backup_dir)? {
        return Err(RsvuError::InvalidDomainValue {
            field: "--backup-dir",
            reason: "refusing symlinked backup directory".to_owned(),
        });
    }
    if fs::symlink_metadata(&manifest_path).is_ok() && !overwrite {
        return Err(RsvuError::InvalidDomainValue {
            field: "--backup-dir",
            reason: "backup manifest already exists; pass --overwrite-backup to replace".to_owned(),
        });
    }

    let files_dir = backup_dir.join("files");
    ensure_dir_chain_no_symlinks("--backup-dir", &backup_dir, Some(0o700))?;
    ensure_dir_chain_no_symlinks("--backup-dir", &files_dir, Some(0o700))?;

    let mut entries = Vec::new();
    let mut files_backed_up = 0_usize;
    let mut files_absent = 0_usize;

    for rel in client.managed_relative_files() {
        ensure_relative_path_no_symlinks(client_dir, Path::new(rel))?;
        ensure_relative_path_no_symlinks(&files_dir, Path::new(rel))?;
        let src = client_dir.join(rel);
        let dst = files_dir.join(rel);
        match fs::symlink_metadata(&src) {
            Ok(meta) => {
                if meta.file_type().is_symlink() || !meta.is_file() {
                    return Err(RsvuError::InvalidDomainValue {
                        field: "client_config_path",
                        reason: format!("managed path '{rel}' must be a regular file"),
                    });
                }
                let bytes = fs::read(&src).map_err(|e| RsvuError::Storage {
                    category: "backup_read",
                    detail: e.kind().to_string(),
                })?;
                let sha = sha256_parts(&[&bytes]);
                let mode = extract_file_mode(&meta);
                write_atomic_file(&dst, &bytes, Some(0o600))?;
                files_backed_up += 1;
                entries.push(BackupFileEntry {
                    rel_path: (*rel).to_owned(),
                    existed: true,
                    sha256: Some(sha),
                    size_bytes: u64::try_from(bytes.len()).unwrap_or(u64::MAX),
                    mode,
                });
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                let _ = remove_regular_file_if_exists(&dst)?;
                files_absent += 1;
                entries.push(BackupFileEntry {
                    rel_path: (*rel).to_owned(),
                    existed: false,
                    sha256: None,
                    size_bytes: 0,
                    mode: None,
                });
            }
            Err(e) => {
                return Err(RsvuError::Storage {
                    category: "backup_stat",
                    detail: e.kind().to_string(),
                });
            }
        }
    }

    let manifest = BackupManifest {
        schema_version: MANIFEST_SCHEMA_VERSION,
        client: client.as_str().to_owned(),
        client_dir_sha256: canonical_dir_sha256(client_dir)?,
        created_at_unix: now_unix_secs(),
        files: entries,
    };
    let manifest_bytes = serde_json::to_vec_pretty(&manifest).map_err(|e| RsvuError::Storage {
        category: "manifest_encode",
        detail: e.to_string(),
    })?;
    let manifest_sha256 = sha256_parts(&[&manifest_bytes]);
    write_atomic_file(&manifest_path, &manifest_bytes, Some(0o600))?;

    Ok(CutoverBackupReport {
        client: client.as_str().to_owned(),
        files_backed_up,
        files_absent,
        manifest_sha256,
    })
}

pub(crate) fn load_and_verify_manifest(
    expected_client: ClientKind,
    expected_client_dir: &Path,
    backup_dir: &Path,
) -> Result<(BackupManifest, String), RsvuError> {
    reject_user_symlinks_in_path("--backup-dir", backup_dir)?;
    let manifest_path = backup_dir.join("manifest.sha256.json");
    let meta = fs::symlink_metadata(&manifest_path).map_err(|e| RsvuError::Storage {
        category: "manifest_stat",
        detail: e.kind().to_string(),
    })?;
    if meta.file_type().is_symlink() || !meta.is_file() {
        return Err(RsvuError::InvalidDomainValue {
            field: "manifest",
            reason: "backup manifest missing or symlinked".to_owned(),
        });
    }
    let raw = fs::read(&manifest_path).map_err(|e| RsvuError::Storage {
        category: "manifest_read",
        detail: e.kind().to_string(),
    })?;
    let manifest_sha = sha256_parts(&[&raw]);
    let manifest: BackupManifest =
        serde_json::from_slice(&raw).map_err(|e| RsvuError::InvalidDomainValue {
            field: "manifest",
            reason: format!("invalid backup manifest JSON: {e}"),
        })?;
    if manifest.schema_version != MANIFEST_SCHEMA_VERSION {
        return Err(RsvuError::InvalidDomainValue {
            field: "manifest",
            reason: "unsupported backup manifest schema_version".to_owned(),
        });
    }
    if manifest.client != expected_client.as_str() {
        return Err(RsvuError::InvalidDomainValue {
            field: "manifest",
            reason: format!(
                "backup client '{}' does not match requested '{}'",
                manifest.client,
                expected_client.as_str()
            ),
        });
    }
    let expected_dir_sha = canonical_dir_sha256(expected_client_dir)?;
    if manifest.client_dir_sha256 != expected_dir_sha {
        return Err(RsvuError::InvalidDomainValue {
            field: "manifest",
            reason: "backup manifest belongs to a different --client-dir".to_owned(),
        });
    }

    let managed: BTreeSet<&str> = expected_client
        .managed_relative_files()
        .iter()
        .copied()
        .collect();
    let mut seen: BTreeSet<String> = BTreeSet::new();
    let files_dir = backup_dir.join("files");
    reject_user_symlinks_in_path("--backup-dir", &files_dir)?;

    for entry in &manifest.files {
        if !managed.contains(entry.rel_path.as_str()) {
            return Err(RsvuError::InvalidDomainValue {
                field: "manifest",
                reason: format!("manifest contains unmanaged path '{}'", entry.rel_path),
            });
        }
        if !seen.insert(entry.rel_path.clone()) {
            return Err(RsvuError::InvalidDomainValue {
                field: "manifest",
                reason: format!("manifest contains duplicate entry '{}'", entry.rel_path),
            });
        }
        if !entry.existed {
            continue;
        }
        let expected_sha =
            entry
                .sha256
                .as_deref()
                .ok_or_else(|| RsvuError::InvalidDomainValue {
                    field: "manifest",
                    reason: "manifest entry missing sha256".to_owned(),
                })?;
        let rel = Path::new(&entry.rel_path);
        ensure_relative_path_no_symlinks(&files_dir, rel)?;
        let fpath = files_dir.join(rel);
        let fmeta = fs::symlink_metadata(&fpath).map_err(|e| RsvuError::Storage {
            category: "backup_verify_stat",
            detail: e.kind().to_string(),
        })?;
        if fmeta.file_type().is_symlink() || !fmeta.is_file() {
            return Err(RsvuError::InvalidDomainValue {
                field: "backup_verify",
                reason: format!("backup file '{}' must be a regular file", entry.rel_path),
            });
        }
        let bytes = fs::read(&fpath).map_err(|e| RsvuError::Storage {
            category: "backup_verify_read",
            detail: e.kind().to_string(),
        })?;
        if sha256_parts(&[&bytes]) != expected_sha {
            return Err(RsvuError::InvalidDomainValue {
                field: "backup_verify",
                reason: format!("backup SHA-256 mismatch for '{}'", entry.rel_path),
            });
        }
    }
    if seen.len() != managed.len() {
        return Err(RsvuError::InvalidDomainValue {
            field: "manifest",
            reason: "backup manifest is incomplete for managed client files".to_owned(),
        });
    }
    Ok((manifest, manifest_sha))
}

pub(crate) fn verify_live_matches_manifest(
    client_dir: &Path,
    manifest: &BackupManifest,
) -> Result<(), RsvuError> {
    for entry in &manifest.files {
        let rel = Path::new(&entry.rel_path);
        ensure_relative_path_no_symlinks(client_dir, rel)?;
        let live_path = client_dir.join(rel);
        match fs::symlink_metadata(&live_path) {
            Ok(meta) => {
                if !entry.existed {
                    return Err(RsvuError::InvalidDomainValue {
                        field: "backup_stale",
                        reason: format!(
                            "live file '{}' exists now but was absent in backup; re-run cutover backup",
                            entry.rel_path
                        ),
                    });
                }
                if meta.file_type().is_symlink() || !meta.is_file() {
                    return Err(RsvuError::InvalidDomainValue {
                        field: "client_config_path",
                        reason: format!("live path '{}' must be a regular file", entry.rel_path),
                    });
                }
                let expected_sha =
                    entry
                        .sha256
                        .as_deref()
                        .ok_or_else(|| RsvuError::InvalidDomainValue {
                            field: "manifest",
                            reason: "existed=true entry missing sha256".to_owned(),
                        })?;
                let bytes = fs::read(&live_path).map_err(|e| RsvuError::Storage {
                    category: "live_verify_read",
                    detail: e.kind().to_string(),
                })?;
                if sha256_parts(&[&bytes]) != expected_sha {
                    return Err(RsvuError::InvalidDomainValue {
                        field: "backup_stale",
                        reason: format!(
                            "live file '{}' changed since backup; re-run cutover backup",
                            entry.rel_path
                        ),
                    });
                }
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                if entry.existed {
                    return Err(RsvuError::InvalidDomainValue {
                        field: "backup_stale",
                        reason: format!(
                            "live file '{}' missing since backup; re-run cutover backup",
                            entry.rel_path
                        ),
                    });
                }
            }
            Err(e) => {
                return Err(RsvuError::Storage {
                    category: "live_verify_stat",
                    detail: e.kind().to_string(),
                });
            }
        }
    }
    Ok(())
}

pub(crate) fn parse_client_flag(flags: &[OsString]) -> Result<ClientKind, RsvuError> {
    let raw = parse_str_flag(flags, "--client").ok_or_else(|| RsvuError::InvalidDomainValue {
        field: "--client",
        reason: "missing required --client <codex|cursor|claude-code|opencode> argument".to_owned(),
    })?;
    ClientKind::parse(&raw)
}

pub(crate) fn parse_existing_real_dir(
    flags: &[OsString],
    field: &'static str,
) -> Result<PathBuf, RsvuError> {
    let raw = parse_path_flag(flags, field).ok_or_else(|| RsvuError::InvalidDomainValue {
        field,
        reason: format!("missing required {field} <DIR> argument"),
    })?;
    ensure_existing_real_dir(field, &raw)?;
    Ok(raw)
}

pub(crate) fn ensure_existing_real_dir(field: &'static str, raw: &Path) -> Result<(), RsvuError> {
    reject_user_symlinks_in_path(field, raw)?;
    let meta = fs::symlink_metadata(raw).map_err(|e| RsvuError::Storage {
        category: "client_dir_stat",
        detail: e.kind().to_string(),
    })?;
    if meta.file_type().is_symlink() || !meta.is_dir() {
        return Err(RsvuError::InvalidDomainValue {
            field,
            reason: format!("{field} must be a real directory, not a symlink"),
        });
    }
    Ok(())
}

pub(crate) fn ensure_relative_path_no_symlinks(base: &Path, rel: &Path) -> Result<(), RsvuError> {
    let mut cur = base.to_path_buf();
    for comp in rel.components() {
        match comp {
            Component::Normal(seg) => {
                cur.push(seg);
                if symlink_exists(&cur)? {
                    return Err(RsvuError::InvalidDomainValue {
                        field: "config_path",
                        reason: "refusing symlink component inside config tree".to_owned(),
                    });
                }
            }
            _ => {
                return Err(RsvuError::InvalidDomainValue {
                    field: "config_path",
                    reason: "managed relative path must contain normal segments only".to_owned(),
                });
            }
        }
    }
    Ok(())
}

pub(crate) fn remove_regular_file_if_exists(path: &Path) -> Result<bool, RsvuError> {
    match fs::symlink_metadata(path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() || !meta.is_file() {
                return Err(RsvuError::InvalidDomainValue {
                    field: "config_path",
                    reason: "refusing to delete symlink or non-file".to_owned(),
                });
            }
            fs::remove_file(path).map_err(|e| RsvuError::Storage {
                category: "config_remove",
                detail: e.kind().to_string(),
            })?;
            Ok(true)
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(RsvuError::Storage {
            category: "config_stat",
            detail: e.kind().to_string(),
        }),
    }
}

fn now_unix_secs() -> i64 {
    i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_secs()),
    )
    .unwrap_or(0)
}
