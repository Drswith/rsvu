//! RAII advisory file locking (`flock(2)` via safe `rustix` wrappers).

use rustix::fs::{FlockOperation, flock};
use rustix::io::Errno;
use std::fs::File;
use std::io::{Seek, SeekFrom, Write};
use std::path::Path;

use rsvu_core::RsvuError;

use crate::runtime_paths::open_private_file_nofollow;

/// RAII exclusive advisory file lock backed by `flock(2)`.
///
/// The OS releases the lock automatically when the handle drops or the holding process exits.
#[derive(Debug)]
pub struct AdvisoryLock {
    _file: File,
}

impl AdvisoryLock {
    /// Attempts to acquire an exclusive non-blocking `flock(LOCK_EX | LOCK_NB)`.
    ///
    /// Returns `Ok(None)` if another live process holds the lock (`EWOULDBLOCK`/`EAGAIN`).
    pub fn try_acquire_exclusive(path: &Path) -> Result<Option<Self>, RsvuError> {
        let mut file = open_lock_file(path)?;
        match flock(&file, FlockOperation::NonBlockingLockExclusive) {
            Ok(()) => {
                write_pid_best_effort(&mut file);
                Ok(Some(Self { _file: file }))
            }
            Err(Errno::WOULDBLOCK) => Ok(None),
            Err(err) => Err(RsvuError::Storage {
                category: "flock_try",
                detail: err.to_string(),
            }),
        }
    }

    /// Acquires an exclusive `flock(LOCK_EX)`, blocking until prior holders release.
    pub fn acquire_exclusive_blocking(path: &Path) -> Result<Self, RsvuError> {
        let mut file = open_lock_file(path)?;
        loop {
            match flock(&file, FlockOperation::LockExclusive) {
                Ok(()) => {
                    write_pid_best_effort(&mut file);
                    return Ok(Self { _file: file });
                }
                Err(Errno::INTR) => continue,
                Err(err) => {
                    return Err(RsvuError::Storage {
                        category: "flock_blocking",
                        detail: err.to_string(),
                    });
                }
            }
        }
    }
}

fn open_lock_file(path: &Path) -> Result<File, RsvuError> {
    open_private_file_nofollow(path, false)
}

fn write_pid_best_effort(file: &mut File) {
    if file.seek(SeekFrom::Start(0)).is_ok() {
        let _ = file.set_len(0);
        let _ = writeln!(file, "{}", std::process::id());
        let _ = file.flush();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exclusive_try_acquire_prevents_second_holder_until_drop()
    -> Result<(), Box<dyn std::error::Error>> {
        let tmp = tempfile::tempdir()?;
        let lock_path = tmp.path().join("rt/daemon.lock");
        let first = AdvisoryLock::try_acquire_exclusive(&lock_path)?;
        assert!(first.is_some());
        let second = AdvisoryLock::try_acquire_exclusive(&lock_path)?;
        assert!(second.is_none());
        drop(first);
        let third = AdvisoryLock::try_acquire_exclusive(&lock_path)?;
        assert!(third.is_some());
        Ok(())
    }

    #[test]
    fn symlink_lock_and_pid_target_never_followed() -> Result<(), Box<dyn std::error::Error>> {
        let tmp = tempfile::tempdir()?;
        let victim = tmp.path().join("victim.txt");
        std::fs::write(&victim, "keep-intact")?;
        let rt = tmp.path().join("rt");
        crate::runtime_paths::ensure_private_dir_at(&rt)?;
        let lock_link = rt.join("daemon.lock");
        std::os::unix::fs::symlink(&victim, &lock_link)?;
        assert!(AdvisoryLock::try_acquire_exclusive(&lock_link).is_err());
        assert!(crate::runtime_paths::write_private_file_nofollow(&lock_link, b"999\n").is_err());
        assert_eq!(std::fs::read_to_string(&victim)?, "keep-intact");
        Ok(())
    }
}
