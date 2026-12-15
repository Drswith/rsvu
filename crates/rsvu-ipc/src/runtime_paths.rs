//! Private user-only runtime paths (`0700` dir / `0600` socket) independent from legacy `~/.dejavu`.

use rustix::fs::{Mode, OFlags, open};
use std::fs::{self, File};
use std::io::Write;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};

use rsvu_core::RsvuError;

const MAX_UNIX_SOCKET_PATH_BYTES: usize = 100;

/// Isolated user-private runtime paths for the shared `rsvu` daemon.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuntimePaths {
    /// Directory holding the socket, advisory locks, and PID metadata (`0700`).
    pub runtime_dir: PathBuf,
    /// Unix domain stream socket path (`0600`).
    pub socket_path: PathBuf,
    /// Single-instance daemon advisory lock (`flock`).
    pub daemon_lock_path: PathBuf,
    /// Coalesced cold-start spawner lock (`flock`).
    pub startup_lock_path: PathBuf,
    /// Rolling binary upgrade lock (`flock`, reserved for Stage 2.3 drain/takeover).
    pub upgrade_lock_path: PathBuf,
    /// Active daemon PID marker file.
    pub pid_path: PathBuf,
}

impl RuntimePaths {
    /// Resolves isolated runtime paths, prioritizing `override_dir`, `$RSVU_RUNTIME_DIR`,
    /// `$XDG_RUNTIME_DIR/rsvu`, then `$HOME/Library/Caches/rsvu/run`.
    pub fn resolve(override_dir: Option<&Path>) -> Result<Self, RsvuError> {
        let base_dir = if let Some(dir) = override_dir {
            dir.to_path_buf()
        } else if let Some(raw) = std::env::var_os("RSVU_RUNTIME_DIR").filter(|s| !s.is_empty()) {
            PathBuf::from(raw)
        } else if let Some(xdg) = std::env::var_os("XDG_RUNTIME_DIR").filter(|s| !s.is_empty()) {
            PathBuf::from(xdg).join("rsvu")
        } else if let Some(home) = std::env::var_os("HOME").filter(|s| !s.is_empty()) {
            PathBuf::from(home).join("Library/Caches/rsvu/run")
        } else {
            return Err(RsvuError::InvalidDomainValue {
                field: "runtime_dir",
                reason: "unable to determine runtime directory (HOME/XDG_RUNTIME_DIR/RSVU_RUNTIME_DIR unset)".to_owned(),
            });
        };

        if !base_dir.is_absolute() {
            return Err(RsvuError::InvalidDomainValue {
                field: "runtime_dir",
                reason: format!("runtime directory must be absolute: {}", base_dir.display()),
            });
        }

        let socket_path = base_dir.join("rsvu.sock");
        let sock_bytes = socket_path.as_os_str().as_bytes().len();
        if sock_bytes >= MAX_UNIX_SOCKET_PATH_BYTES {
            return Err(RsvuError::InvalidDomainValue {
                field: "socket_path",
                reason: format!(
                    "Unix socket path length ({sock_bytes} bytes) exceeds safe macOS limit ({MAX_UNIX_SOCKET_PATH_BYTES} bytes)"
                ),
            });
        }

        Ok(Self {
            daemon_lock_path: base_dir.join("daemon.lock"),
            startup_lock_path: base_dir.join("startup.lock"),
            upgrade_lock_path: base_dir.join("upgrade.lock"),
            pid_path: base_dir.join("daemon.pid"),
            socket_path,
            runtime_dir: base_dir,
        })
    }

    /// Ensures `runtime_dir` exists as a non-symlink directory owned by the current UID
    /// with strict `0o700` permissions.
    pub fn ensure_private_dir(&self) -> Result<(), RsvuError> {
        ensure_private_dir_at(&self.runtime_dir)
    }
}

/// Ensures `dir` exists as a real directory owned by the current user with `0o700` mode.
pub fn ensure_private_dir_at(dir: &Path) -> Result<(), RsvuError> {
    if !dir.is_absolute() {
        return Err(RsvuError::InvalidDomainValue {
            field: "runtime_dir",
            reason: format!("directory must be absolute: {}", dir.display()),
        });
    }
    if let Ok(meta) = fs::symlink_metadata(dir) {
        if meta.file_type().is_symlink() || !meta.file_type().is_dir() {
            return Err(RsvuError::Storage {
                category: "runtime_dir_unsafe",
                detail: format!(
                    "runtime path must be a real directory, not symlink/file: {}",
                    dir.display()
                ),
            });
        }
    } else {
        fs::create_dir_all(dir).map_err(|e| RsvuError::Storage {
            category: "runtime_mkdir",
            detail: e.kind().to_string(),
        })?;
    }

    let meta = fs::symlink_metadata(dir).map_err(|e| RsvuError::Storage {
        category: "runtime_stat",
        detail: e.kind().to_string(),
    })?;
    if meta.file_type().is_symlink() || !meta.file_type().is_dir() {
        return Err(RsvuError::Storage {
            category: "runtime_dir_unsafe",
            detail: format!("runtime path changed to non-directory: {}", dir.display()),
        });
    }
    let current_uid = rustix::process::getuid().as_raw();
    if meta.uid() != current_uid {
        return Err(RsvuError::Storage {
            category: "runtime_dir_owner",
            detail: format!(
                "runtime directory owner uid {} does not match current uid {}",
                meta.uid(),
                current_uid
            ),
        });
    }
    fs::set_permissions(dir, fs::Permissions::from_mode(0o700)).map_err(|e| {
        RsvuError::Storage {
            category: "runtime_chmod",
            detail: e.kind().to_string(),
        }
    })?;
    Ok(())
}

/// Opens or creates a regular file at `path` with `O_NOFOLLOW` and strict `0o600` mode.
///
/// Rejects symlinks, FIFOs, sockets, and directories so callers never truncate symlink targets.
pub fn open_private_file_nofollow(path: &Path, truncate: bool) -> Result<File, RsvuError> {
    if let Some(parent) = path.parent() {
        ensure_private_dir_at(parent)?;
    }
    let mut flags = OFlags::NOFOLLOW | OFlags::CREATE | OFlags::RDWR | OFlags::CLOEXEC;
    if truncate {
        flags |= OFlags::TRUNC;
    }
    let fd = open(path, flags, Mode::RUSR | Mode::WUSR).map_err(|e| RsvuError::Storage {
        category: "private_open_nofollow",
        detail: e.to_string(),
    })?;
    let file = File::from(fd);
    let meta = file.metadata().map_err(|e| RsvuError::Storage {
        category: "private_fstat",
        detail: e.kind().to_string(),
    })?;
    if !meta.file_type().is_file() {
        return Err(RsvuError::Storage {
            category: "private_not_regular_file",
            detail: format!("refusing non-regular file at {}", path.display()),
        });
    }
    let current_uid = rustix::process::getuid().as_raw();
    if meta.uid() != current_uid {
        return Err(RsvuError::Storage {
            category: "private_file_owner",
            detail: format!("file uid {} != current uid {}", meta.uid(), current_uid),
        });
    }
    file.set_permissions(fs::Permissions::from_mode(0o600))
        .map_err(|e| RsvuError::Storage {
            category: "private_fchmod",
            detail: e.kind().to_string(),
        })?;
    Ok(file)
}

/// Atomically writes/truncates a `0o600` private file using `O_NOFOLLOW`.
pub fn write_private_file_nofollow(path: &Path, contents: &[u8]) -> Result<(), RsvuError> {
    let mut file = open_private_file_nofollow(path, true)?;
    file.write_all(contents).map_err(|e| RsvuError::Storage {
        category: "private_write",
        detail: e.kind().to_string(),
    })?;
    file.flush().map_err(|e| RsvuError::Storage {
        category: "private_flush",
        detail: e.kind().to_string(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolves_long_path_rejection_and_enforces_0700() -> Result<(), Box<dyn std::error::Error>> {
        let tmp = tempfile::tempdir()?;
        let rt = tmp.path().join("rsvu-rt");
        let paths = RuntimePaths::resolve(Some(&rt))?;
        paths.ensure_private_dir()?;
        let mode = fs::symlink_metadata(&paths.runtime_dir)?
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o700);

        let too_long = tmp.path().join("x".repeat(95));
        assert!(RuntimePaths::resolve(Some(&too_long)).is_err());
        Ok(())
    }
}
