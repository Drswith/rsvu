//! Strict path canonicalization, symlink-free traversal/creation, and atomic file writes (`DRS-208`/`DRS-209`).

use std::ffi::{OsStr, OsString};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Component, Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use rsvu_core::RsvuError;

pub(crate) fn resolve_path_strict(field: &'static str, path: &Path) -> Result<PathBuf, RsvuError> {
    if !path.is_absolute() {
        return Err(RsvuError::InvalidDomainValue {
            field,
            reason: "path must be absolute".to_owned(),
        });
    }
    if path.to_str().is_none() {
        return Err(RsvuError::InvalidDomainValue {
            field,
            reason: "path must be valid UTF-8".to_owned(),
        });
    }
    resolve_with_ancestor(path, 0).ok_or_else(|| RsvuError::ScopeUnresolvable {
        path: path.to_path_buf(),
        reason: "unable to canonicalize existing ancestor".to_owned(),
    })
}

pub(crate) fn reject_user_symlinks_in_path(
    field: &'static str,
    path: &Path,
) -> Result<(), RsvuError> {
    if !path.is_absolute() {
        return Err(RsvuError::InvalidDomainValue {
            field,
            reason: format!("{field} must be an absolute path"),
        });
    }
    let mut cur = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::RootDir => cur.push("/"),
            Component::CurDir => {}
            Component::ParentDir => {
                return Err(RsvuError::InvalidDomainValue {
                    field,
                    reason: format!("{field} cannot contain '..' segments"),
                });
            }
            Component::Normal(seg) => {
                cur.push(seg);
                match fs::symlink_metadata(&cur) {
                    Ok(meta) if meta.file_type().is_symlink() => {
                        if !is_allowed_macos_system_alias(&cur) {
                            return Err(RsvuError::InvalidDomainValue {
                                field,
                                reason: format!(
                                    "refusing symlinked path component in {field}: {}",
                                    cur.display()
                                ),
                            });
                        }
                    }
                    Ok(_) => {}
                    Err(e) if e.kind() == io::ErrorKind::NotFound => break,
                    Err(e) => {
                        return Err(RsvuError::Storage {
                            category: "path_stat",
                            detail: e.kind().to_string(),
                        });
                    }
                }
            }
            Component::Prefix(_) => {}
        }
    }
    Ok(())
}

pub(crate) fn ensure_dir_chain_no_symlinks(
    field: &'static str,
    dir: &Path,
    private_leaf_mode: Option<u32>,
) -> Result<(), RsvuError> {
    reject_user_symlinks_in_path(field, dir)?;
    let mut cur = PathBuf::new();
    for comp in dir.components() {
        match comp {
            Component::RootDir => cur.push("/"),
            Component::CurDir => {}
            Component::ParentDir => {
                return Err(RsvuError::InvalidDomainValue {
                    field,
                    reason: format!("{field} cannot contain '..' segments"),
                });
            }
            Component::Normal(seg) => {
                cur.push(seg);
                match fs::symlink_metadata(&cur) {
                    Ok(meta) => {
                        if meta.file_type().is_symlink() {
                            if !is_allowed_macos_system_alias(&cur) {
                                return Err(RsvuError::InvalidDomainValue {
                                    field,
                                    reason: format!("refusing symlink directory {}", cur.display()),
                                });
                            }
                        } else if !meta.is_dir() {
                            return Err(RsvuError::InvalidDomainValue {
                                field,
                                reason: format!(
                                    "expected directory component at {}",
                                    cur.display()
                                ),
                            });
                        }
                    }
                    Err(e) if e.kind() == io::ErrorKind::NotFound => match fs::create_dir(&cur) {
                        Ok(()) => {}
                        Err(ce) if ce.kind() == io::ErrorKind::AlreadyExists => {
                            let meta =
                                fs::symlink_metadata(&cur).map_err(|se| RsvuError::Storage {
                                    category: "dir_restat",
                                    detail: se.kind().to_string(),
                                })?;
                            if meta.file_type().is_symlink() || !meta.is_dir() {
                                return Err(RsvuError::InvalidDomainValue {
                                    field,
                                    reason: "symlink race detected while creating directory"
                                        .to_owned(),
                                });
                            }
                        }
                        Err(ce) => {
                            return Err(RsvuError::Storage {
                                category: "dir_create",
                                detail: ce.kind().to_string(),
                            });
                        }
                    },
                    Err(e) => {
                        return Err(RsvuError::Storage {
                            category: "dir_stat",
                            detail: e.kind().to_string(),
                        });
                    }
                }
            }
            Component::Prefix(_) => {}
        }
    }
    #[cfg(unix)]
    if let Some(m) = private_leaf_mode {
        use std::os::unix::fs::PermissionsExt;
        let meta = fs::symlink_metadata(dir).map_err(|e| RsvuError::Storage {
            category: "dir_chmod_stat",
            detail: e.kind().to_string(),
        })?;
        if meta.file_type().is_symlink() || !meta.is_dir() {
            return Err(RsvuError::InvalidDomainValue {
                field,
                reason: "refusing chmod on symlink or non-directory".to_owned(),
            });
        }
        fs::set_permissions(dir, fs::Permissions::from_mode(m)).map_err(|e| {
            RsvuError::Storage {
                category: "dir_chmod",
                detail: e.kind().to_string(),
            }
        })?;
    }
    #[cfg(not(unix))]
    let _ = private_leaf_mode;
    Ok(())
}

pub(crate) fn symlink_exists(path: &Path) -> Result<bool, RsvuError> {
    match fs::symlink_metadata(path) {
        Ok(meta) => Ok(meta.file_type().is_symlink()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(RsvuError::Storage {
            category: "symlink_stat",
            detail: e.kind().to_string(),
        }),
    }
}

pub(crate) fn extract_file_mode(meta: &fs::Metadata) -> Option<u32> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        Some(meta.permissions().mode() & 0o777)
    }
    #[cfg(not(unix))]
    {
        let _ = meta;
        None
    }
}

pub(crate) fn write_atomic_file(
    path: &Path,
    bytes: &[u8],
    explicit_mode: Option<u32>,
) -> Result<(), RsvuError> {
    reject_user_symlinks_in_path("config_path", path)?;
    if symlink_exists(path)? {
        return Err(RsvuError::InvalidDomainValue {
            field: "config_path",
            reason: "refusing to overwrite symlink target".to_owned(),
        });
    }
    let existing_mode = match fs::symlink_metadata(path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() || !meta.is_file() {
                return Err(RsvuError::InvalidDomainValue {
                    field: "config_path",
                    reason: "target must be a regular file".to_owned(),
                });
            }
            extract_file_mode(&meta)
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => None,
        Err(e) => {
            return Err(RsvuError::Storage {
                category: "config_stat",
                detail: e.kind().to_string(),
            });
        }
    };
    let final_mode = explicit_mode.or(existing_mode).unwrap_or(0o600);

    let parent = path.parent().ok_or_else(|| RsvuError::InvalidDomainValue {
        field: "config_path",
        reason: "target path has no parent directory".to_owned(),
    })?;
    ensure_dir_chain_no_symlinks("config_parent", parent, None)?;
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0_u128, |d| d.as_nanos());
    let file_name = path
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("config");
    let tmp_path = parent.join(format!(
        ".{file_name}.rsvu-tmp-{}-{nanos}",
        std::process::id()
    ));

    let write_res = (|| -> Result<(), RsvuError> {
        let mut opts = OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        let mut f = opts.open(&tmp_path).map_err(|e| RsvuError::Storage {
            category: "config_tmp_create",
            detail: e.kind().to_string(),
        })?;
        f.write_all(bytes).map_err(|e| RsvuError::Storage {
            category: "config_tmp_write",
            detail: e.kind().to_string(),
        })?;
        f.sync_all().map_err(|e| RsvuError::Storage {
            category: "config_tmp_sync",
            detail: e.kind().to_string(),
        })?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            f.set_permissions(fs::Permissions::from_mode(final_mode))
                .map_err(|e| RsvuError::Storage {
                    category: "config_tmp_chmod",
                    detail: e.kind().to_string(),
                })?;
        }
        drop(f);
        fs::rename(&tmp_path, path).map_err(|e| RsvuError::Storage {
            category: "config_rename",
            detail: e.kind().to_string(),
        })
    })();

    if write_res.is_err() {
        let _ = fs::remove_file(&tmp_path);
    }
    let _ = File::open(parent).and_then(|d| d.sync_all());
    write_res
}

fn is_allowed_macos_system_alias(cur: &Path) -> bool {
    #[cfg(target_os = "macos")]
    {
        if matches!(cur.to_str(), Some("/var" | "/tmp" | "/etc"))
            && let Ok(target) = fs::read_link(cur)
        {
            return matches!(
                (cur.to_str(), target.to_str()),
                (Some("/var"), Some("private/var"))
                    | (Some("/tmp"), Some("private/tmp"))
                    | (Some("/etc"), Some("private/etc"))
            );
        }
    }
    let _ = cur;
    false
}

fn resolve_with_ancestor(path: &Path, depth: usize) -> Option<PathBuf> {
    if depth > 16 {
        return None;
    }
    if let Ok(c) = fs::canonicalize(path) {
        return Some(c);
    }
    let mut cur = path;
    let mut tail: Vec<OsString> = Vec::new();
    while let Some(parent) = cur.parent() {
        match fs::symlink_metadata(cur) {
            Ok(meta) if meta.file_type().is_symlink() => {
                let target = fs::read_link(cur).ok()?;
                let joined = if target.is_absolute() {
                    target
                } else {
                    parent.join(target)
                };
                let mut base = resolve_with_ancestor(&joined, depth + 1)?;
                for part in tail.iter().rev() {
                    push_normalized(&mut base, part)?;
                }
                return Some(base);
            }
            Ok(_) => break,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(_) => return None,
        }
        if let Some(name) = cur.file_name() {
            tail.push(name.to_os_string());
        }
        if let Ok(mut base) = fs::canonicalize(parent) {
            for part in tail.iter().rev() {
                push_normalized(&mut base, part)?;
            }
            return Some(base);
        }
        cur = parent;
    }
    None
}

fn push_normalized(base: &mut PathBuf, part: &OsStr) -> Option<()> {
    match Path::new(part).components().next() {
        Some(Component::CurDir) => Some(()),
        Some(Component::ParentDir) => base.pop().then_some(()),
        Some(Component::Normal(seg)) => {
            base.push(seg);
            Some(())
        }
        _ => Some(()),
    }
}
