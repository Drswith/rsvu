//! Cutover backup snapshot rollback and guidance prevalidation helpers (`rsvu install` / `rsvu setup`).

use std::path::{Path, PathBuf};

use rsvu_core::RsvuError;

use crate::cutover_guidance::{guidance_relative_file, render_client_guidance};
use crate::cutover_transform::{ClientKind, CutoverTargetConfig};

pub(crate) enum AppliedClientUndo {
    Full {
        client: ClientKind,
        remove_fresh_backup: bool,
        restore_manifest: Option<(PathBuf, Vec<u8>, Option<PathBuf>)>,
    },
    ReapplySnapshot {
        client: ClientKind,
        client_dir: PathBuf,
        prior_files: Vec<(PathBuf, Option<Vec<u8>>, bool)>,
        manifest_path: PathBuf,
        prior_manifest: Vec<u8>,
        added_backup_file: Option<PathBuf>,
    },
}

pub(crate) fn restore_reapply_snapshot(
    client_dir: &Path,
    prior_files: &[(PathBuf, Option<Vec<u8>>, bool)],
    manifest_path: &Path,
    prior_manifest_bytes: &[u8],
    added_backup_file: Option<&Path>,
) -> bool {
    let mut all_ok = true;
    for (dst, prior_opt, parent_existed) in prior_files {
        let ok = match prior_opt {
            Some(bytes) => crate::path_guard::write_atomic_file(dst, bytes, None).is_ok(),
            None => match std::fs::remove_file(dst) {
                Ok(()) => {
                    if !*parent_existed
                        && let Some(parent) = dst.parent()
                        && parent != client_dir
                    {
                        let _ = std::fs::remove_dir(parent);
                    }
                    true
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => true,
                Err(_) => false,
            },
        };
        all_ok &= ok;
    }
    if let Some(bf) = added_backup_file {
        let _ = std::fs::remove_file(bf);
        if let Some(parent) = bf.parent() {
            let _ = std::fs::remove_dir(parent);
        }
    }
    let m_ok =
        crate::path_guard::write_atomic_file(manifest_path, prior_manifest_bytes, Some(0o600))
            .is_ok();
    all_ok && m_ok
}

pub(crate) fn prevalidate_client_guidance_file(
    client: ClientKind,
    client_dir: &Path,
) -> Result<(), RsvuError> {
    let rel = guidance_relative_file(client);
    crate::cutover_backup::ensure_relative_path_no_symlinks(client_dir, Path::new(rel))?;
    let path = client_dir.join(rel);
    match std::fs::symlink_metadata(&path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() || !meta.is_file() {
                return Err(RsvuError::InvalidDomainValue {
                    field: "guidance_path",
                    reason: format!("guidance path '{rel}' must be a regular file"),
                });
            }
            let raw = std::fs::read_to_string(&path).map_err(|e| RsvuError::Storage {
                category: "guidance_read",
                detail: e.to_string(),
            })?;
            let dummy_target = CutoverTargetConfig {
                rsvu_bin: PathBuf::from("/usr/local/bin/rsvu"),
                runtime_dir: PathBuf::from("/tmp/rsvu-rt"),
                db_path: PathBuf::from("/tmp/rsvu.db"),
                project_cwd: None,
                discovery_home: None,
                source_overrides: Default::default(),
            };
            let _ = render_client_guidance(client, Some(&raw), &dummy_target)?;
            Ok(())
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(RsvuError::Storage {
            category: "guidance_stat",
            detail: e.to_string(),
        }),
    }
}

pub(crate) fn prepare_existing_manifest_cutover(
    client: ClientKind,
    client_dir: &Path,
    backup_dir: &Path,
    include_guidance: bool,
) -> Result<(bool, AppliedClientUndo, bool), RsvuError> {
    let manifest_path = backup_dir.join("manifest.sha256.json");
    let prior_manifest = std::fs::read(&manifest_path).map_err(|e| RsvuError::Storage {
        category: "manifest_read",
        detail: e.to_string(),
    })?;
    let (manifest, _) =
        crate::cutover_backup::load_and_verify_manifest(client, client_dir, backup_dir)?;
    let g_rel = client.guidance_relative_file();
    let has_g = manifest.files.iter().any(|f| f.rel_path == g_rel);
    if crate::cutover_backup::verify_live_matches_manifest(client_dir, &manifest).is_ok() {
        let mut restore_manifest = None;
        if include_guidance && !has_g {
            prevalidate_client_guidance_file(client, client_dir)?;
            let resolved_bdir = crate::path_guard::resolve_path_strict("--backup-dir", backup_dir)?;
            let added = Some(resolved_bdir.join("files").join(g_rel));
            let _ = crate::cutover_backup::extend_manifest_with_guidance_if_absent(
                client, client_dir, backup_dir, manifest,
            )?;
            restore_manifest = Some((manifest_path, prior_manifest, added));
        }
        return Ok((
            true,
            AppliedClientUndo::Full {
                client,
                remove_fresh_backup: false,
                restore_manifest,
            },
            false,
        ));
    }
    let live = crate::cutover_transform::inspect_client_dir(client, client_dir)?;
    if !(live.rsvu_active
        && live.rsvu_prompt_hook_active
        && !live.legacy_active
        && !live.dual_active)
    {
        return Err(RsvuError::InvalidDomainValue {
            field: "backup_stale",
            reason: format!(
                "existing backup manifest for '{}' does not match modified live config",
                client.as_str()
            ),
        });
    }
    let managed = client.managed_relative_files_with_options(include_guidance);
    let mut prior_files = Vec::with_capacity(managed.len());
    for rel in managed {
        crate::cutover_backup::ensure_relative_path_no_symlinks(client_dir, Path::new(rel))?;
        let p = client_dir.join(rel);
        let parent_existed = p
            .parent()
            .is_some_and(|par| par == client_dir || std::fs::symlink_metadata(par).is_ok());
        let bytes_opt = match std::fs::symlink_metadata(&p) {
            Ok(meta) => {
                if meta.file_type().is_symlink() || !meta.is_file() {
                    return Err(RsvuError::InvalidDomainValue {
                        field: "client_config_path",
                        reason: format!("managed path '{rel}' must be a regular file"),
                    });
                }
                Some(std::fs::read(&p).map_err(|e| RsvuError::Storage {
                    category: "reapply_snapshot_read",
                    detail: e.to_string(),
                })?)
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
            Err(e) => {
                return Err(RsvuError::Storage {
                    category: "reapply_snapshot_stat",
                    detail: e.to_string(),
                });
            }
        };
        prior_files.push((p, bytes_opt, parent_existed));
    }
    let mut added_backup_file = None;
    if include_guidance && !has_g {
        prevalidate_client_guidance_file(client, client_dir)?;
        let resolved_bdir = crate::path_guard::resolve_path_strict("--backup-dir", backup_dir)?;
        added_backup_file = Some(resolved_bdir.join("files").join(g_rel));
        let _ = crate::cutover_backup::extend_manifest_with_guidance_if_absent(
            client, client_dir, backup_dir, manifest,
        )?;
    }
    Ok((
        false,
        AppliedClientUndo::ReapplySnapshot {
            client,
            client_dir: client_dir.to_path_buf(),
            prior_files,
            manifest_path,
            prior_manifest,
            added_backup_file,
        },
        true,
    ))
}
