//! Dual-layer `RepoId` + `WorktreeId` directory scope resolution without spawning `git`.

use serde::{Deserialize, Serialize};
use std::fs::{self, File};
use std::io::{ErrorKind, Read};
use std::path::{Path, PathBuf};

const MAX_GIT_META_BYTES: u64 = 16 * 1024;

use crate::{RepoId, RsvuError, WorktreeId, sha256_parts};

/// Resolved project scope for a caller-supplied working directory.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResolvedScope {
    /// Shared repository identity (`git-common-dir` hash, or directory hash when non-Git).
    pub repo_id: RepoId,
    /// Worktree root identity (equals `repo_id` when non-Git).
    pub worktree_id: WorktreeId,
    /// Relative path inside worktree for Monorepo sibling subpackage weighting (`None` at root).
    pub subpath: Option<String>,
    /// Whether the directory resides inside a valid Git repository/worktree.
    pub is_git: bool,
}

/// Resolves `(RepoId, WorktreeId, subpath)` from an explicit working directory.
///
/// Never consults `std::env::current_dir()` and refuses to widen scope on permission or I/O errors.
///
/// # Examples
/// ```
/// use rsvu_core::{resolve_scope, RsvuError};
/// # fn main() -> Result<(), RsvuError> {
/// let tmp = std::env::temp_dir();
/// let scope = resolve_scope(&tmp)?;
/// assert!(!scope.repo_id.as_str().is_empty());
/// # Ok(())
/// # }
/// ```
pub fn resolve_scope(cwd: &Path) -> Result<ResolvedScope, RsvuError> {
    if !cwd.is_absolute() {
        return Err(RsvuError::ScopeUnresolvable {
            path: cwd.to_path_buf(),
            reason: "working directory must be an absolute path".to_owned(),
        });
    }
    let canonical_cwd = canonicalize_checked(cwd)?;
    verify_directory_readable(&canonical_cwd)?;

    let mut cursor: Option<&Path> = Some(canonical_cwd.as_path());
    while let Some(dir) = cursor {
        let dot_git = dir.join(".git");
        match fs::symlink_metadata(&dot_git) {
            Ok(_) => {
                let meta = fs::metadata(&dot_git).map_err(|e| map_io_err(&dot_git, e))?;
                let worktree_root = canonicalize_checked(dir)?;
                let common_dir = if meta.is_dir() {
                    let git_dir = canonicalize_checked(&dot_git)?;
                    verify_directory_readable(&git_dir)?;
                    resolve_commondir(&git_dir)?
                } else if meta.is_file() {
                    let git_dir = parse_gitdir_file(&dot_git, &worktree_root)?;
                    resolve_commondir(&git_dir)?
                } else {
                    return Err(RsvuError::ScopeUnresolvable {
                        path: dot_git,
                        reason: "unsupported .git file type".to_owned(),
                    });
                };

                let repo_hash = hash_path(&common_dir);
                let wt_hash = hash_path(&worktree_root);
                let subpath = extract_subpath(&canonical_cwd, &worktree_root);

                return Ok(ResolvedScope {
                    repo_id: RepoId::parse(&repo_hash)?,
                    worktree_id: WorktreeId::parse(&wt_hash)?,
                    subpath,
                    is_git: true,
                });
            }
            Err(e) if e.kind() == ErrorKind::NotFound => {
                cursor = dir.parent();
            }
            Err(e) => return Err(map_io_err(&dot_git, e)),
        }
    }

    let dir_hash = hash_path(&canonical_cwd);
    Ok(ResolvedScope {
        repo_id: RepoId::parse(&dir_hash)?,
        worktree_id: WorktreeId::parse(&dir_hash)?,
        subpath: None,
        is_git: false,
    })
}

fn parse_gitdir_file(dot_git_file: &Path, worktree_root: &Path) -> Result<PathBuf, RsvuError> {
    let raw = read_bounded_metadata_file(dot_git_file)?;
    let first_line = raw.lines().next().unwrap_or("").trim();
    let Some(rest) = first_line.strip_prefix("gitdir:") else {
        return Err(RsvuError::ScopeUnresolvable {
            path: dot_git_file.to_path_buf(),
            reason: "missing 'gitdir:' prefix in .git file".to_owned(),
        });
    };
    let raw_target = rest.trim();
    if raw_target.is_empty() {
        return Err(RsvuError::ScopeUnresolvable {
            path: dot_git_file.to_path_buf(),
            reason: "empty 'gitdir:' target in .git file".to_owned(),
        });
    }
    let target = Path::new(raw_target);
    let joined = if target.is_absolute() {
        target.to_path_buf()
    } else {
        worktree_root.join(target)
    };
    let canonical = canonicalize_checked(&joined)?;
    verify_directory_readable(&canonical)?;
    Ok(canonical)
}

fn resolve_commondir(git_dir: &Path) -> Result<PathBuf, RsvuError> {
    let commondir_file = git_dir.join("commondir");
    let resolved = match fs::symlink_metadata(&commondir_file) {
        Ok(_) => {
            let rel = read_bounded_metadata_file(&commondir_file)?;
            let trimmed = rel.trim();
            if trimmed.is_empty() {
                return Err(RsvuError::ScopeUnresolvable {
                    path: commondir_file,
                    reason: "empty commondir file".to_owned(),
                });
            }
            let target = Path::new(trimmed);
            let candidate = if target.is_absolute() {
                target.to_path_buf()
            } else {
                git_dir.join(target)
            };
            canonicalize_checked(&candidate)?
        }
        Err(e) if e.kind() == ErrorKind::NotFound => git_dir.to_path_buf(),
        Err(e) => return Err(map_io_err(&commondir_file, e)),
    };
    verify_directory_readable(&resolved)?;
    Ok(resolved)
}

fn extract_subpath(canonical_cwd: &Path, worktree_root: &Path) -> Option<String> {
    let rel = canonical_cwd.strip_prefix(worktree_root).ok()?;
    if rel.as_os_str().is_empty() {
        return None;
    }
    let parts: Vec<String> = rel
        .components()
        .map(|c| c.as_os_str().to_string_lossy().into_owned())
        .collect();
    if parts.is_empty() {
        None
    } else {
        Some(parts.join("/"))
    }
}

fn read_bounded_metadata_file(path: &Path) -> Result<String, RsvuError> {
    let meta = fs::metadata(path).map_err(|e| map_io_err(path, e))?;
    if !meta.is_file() {
        return Err(RsvuError::ScopeUnresolvable {
            path: path.to_path_buf(),
            reason: "git metadata path is not a regular file".to_owned(),
        });
    }
    if meta.len() > MAX_GIT_META_BYTES {
        return Err(RsvuError::ScopeUnresolvable {
            path: path.to_path_buf(),
            reason: format!(
                "git metadata file exceeds {} byte limit",
                MAX_GIT_META_BYTES
            ),
        });
    }
    let file = File::open(path).map_err(|e| map_io_err(path, e))?;
    let mut buf = Vec::with_capacity(usize::try_from(meta.len()).unwrap_or(256));
    file.take(MAX_GIT_META_BYTES + 1)
        .read_to_end(&mut buf)
        .map_err(|e| map_io_err(path, e))?;
    if u64::try_from(buf.len()).unwrap_or(u64::MAX) > MAX_GIT_META_BYTES {
        return Err(RsvuError::ScopeUnresolvable {
            path: path.to_path_buf(),
            reason: format!(
                "git metadata file exceeded {} byte limit while reading",
                MAX_GIT_META_BYTES
            ),
        });
    }
    String::from_utf8(buf).map_err(|_| RsvuError::ScopeUnresolvable {
        path: path.to_path_buf(),
        reason: "git metadata file is not valid UTF-8".to_owned(),
    })
}

fn hash_path(canonical_path: &Path) -> String {
    sha256_parts(&[canonical_path.as_os_str().as_encoded_bytes()])
}

fn canonicalize_checked(path: &Path) -> Result<PathBuf, RsvuError> {
    fs::canonicalize(path).map_err(|e| map_io_err(path, e))
}

fn verify_directory_readable(dir: &Path) -> Result<(), RsvuError> {
    let meta = fs::metadata(dir).map_err(|e| map_io_err(dir, e))?;
    if !meta.is_dir() {
        return Err(RsvuError::ScopeUnresolvable {
            path: dir.to_path_buf(),
            reason: "path is not a directory".to_owned(),
        });
    }
    let _ = fs::read_dir(dir).map_err(|e| map_io_err(dir, e))?;
    Ok(())
}

fn map_io_err(path: &Path, err: std::io::Error) -> RsvuError {
    if err.kind() == ErrorKind::PermissionDenied {
        RsvuError::ScopeAccessDenied {
            path: path.to_path_buf(),
        }
    } else {
        RsvuError::ScopeUnresolvable {
            path: path.to_path_buf(),
            reason: err.kind().to_string(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::QueryFingerprint;

    #[test]
    fn same_repo_two_worktrees_share_repo_id_but_isolate_worktree_id()
    -> Result<(), Box<dyn std::error::Error>> {
        let tmp = tempfile::tempdir()?;
        let main_wt = tmp.path().join("main-repo");
        let git_common = main_wt.join(".git");
        let wt2_gitdir = git_common.join("worktrees").join("feature-b");
        fs::create_dir_all(&wt2_gitdir)?;
        fs::write(wt2_gitdir.join("commondir"), "../..\n")?;

        let linked_wt = tmp.path().join("feature-b-wt");
        let linked_sub = linked_wt.join("packages").join("order-core");
        fs::create_dir_all(&linked_sub)?;
        fs::write(
            linked_wt.join(".git"),
            format!("gitdir: {}\n", wt2_gitdir.display()),
        )?;

        let rel_wt = tmp.path().join("feature-c-wt");
        let wt3_gitdir = git_common.join("worktrees").join("feature-c");
        fs::create_dir_all(&wt3_gitdir)?;
        fs::write(wt3_gitdir.join("commondir"), "../..\n")?;
        fs::create_dir_all(&rel_wt)?;
        fs::write(
            rel_wt.join(".git"),
            "gitdir: ../main-repo/.git/worktrees/feature-c\n",
        )?;

        let s1 = resolve_scope(&main_wt)?;
        let s2 = resolve_scope(&linked_sub)?;
        let s3 = resolve_scope(&rel_wt)?;
        assert!(s1.is_git && s2.is_git && s3.is_git);
        assert_eq!(s1.repo_id, s2.repo_id);
        assert_eq!(s1.repo_id, s3.repo_id);
        assert_ne!(s1.worktree_id, s2.worktree_id);
        assert_ne!(s2.worktree_id, s3.worktree_id);
        assert_eq!(s2.subpath.as_deref(), Some("packages/order-core"));
        Ok(())
    }

    #[test]
    fn identically_named_independent_repos_never_collide() -> Result<(), Box<dyn std::error::Error>>
    {
        let tmp = tempfile::tempdir()?;
        let repo_a = tmp.path().join("org-a").join("service");
        let repo_b = tmp.path().join("org-b").join("service");
        fs::create_dir_all(repo_a.join(".git"))?;
        fs::create_dir_all(repo_b.join(".git"))?;

        let sa = resolve_scope(&repo_a)?;
        let sb = resolve_scope(&repo_b)?;
        assert_ne!(sa.repo_id, sb.repo_id);
        assert_ne!(sa.worktree_id, sb.worktree_id);
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn symlink_alias_resolves_to_identical_ids() -> Result<(), Box<dyn std::error::Error>> {
        let tmp = tempfile::tempdir()?;
        let real_repo = tmp.path().join("real-repo");
        fs::create_dir_all(real_repo.join(".git"))?;
        let alias = tmp.path().join("alias-link");
        std::os::unix::fs::symlink(&real_repo, &alias)?;

        assert_eq!(resolve_scope(&real_repo)?, resolve_scope(&alias)?);
        Ok(())
    }

    #[test]
    fn non_git_directory_uses_same_digest_for_repo_and_worktree()
    -> Result<(), Box<dyn std::error::Error>> {
        let tmp = tempfile::tempdir()?;
        let plain = tmp.path().join("scratchpad");
        fs::create_dir_all(&plain)?;

        let scope = resolve_scope(&plain)?;
        assert!(!scope.is_git);
        assert_eq!(scope.repo_id.as_str(), scope.worktree_id.as_str());
        assert_eq!(scope.subpath, None);
        Ok(())
    }

    #[test]
    fn nonexistent_non_dir_malformed_or_unpermitted_paths_fail_closed()
    -> Result<(), Box<dyn std::error::Error>> {
        let tmp = tempfile::tempdir()?;
        let missing = tmp.path().join("does-not-exist");
        assert!(matches!(
            resolve_scope(&missing),
            Err(RsvuError::ScopeUnresolvable { .. })
        ));

        let regular_file = tmp.path().join("plain.txt");
        fs::write(&regular_file, "not a dir")?;
        assert!(matches!(
            resolve_scope(&regular_file),
            Err(RsvuError::ScopeUnresolvable { .. })
        ));

        assert!(matches!(
            resolve_scope(Path::new("relative/subdir")),
            Err(RsvuError::ScopeUnresolvable { .. })
        ));

        let broken_wt = tmp.path().join("broken-wt");
        fs::create_dir_all(&broken_wt)?;
        fs::write(broken_wt.join(".git"), "invalid-pointer\n")?;
        assert!(matches!(
            resolve_scope(&broken_wt),
            Err(RsvuError::ScopeUnresolvable { .. })
        ));

        fs::write(broken_wt.join(".git"), "gitdir:   \n")?;
        assert!(matches!(
            resolve_scope(&broken_wt),
            Err(RsvuError::ScopeUnresolvable { .. })
        ));

        fs::write(
            broken_wt.join(".git"),
            format!("gitdir: {}\n", regular_file.display()),
        )?;
        assert!(matches!(
            resolve_scope(&broken_wt),
            Err(RsvuError::ScopeUnresolvable { .. })
        ));

        let bad_common = tmp.path().join("bad-common");
        fs::create_dir_all(bad_common.join(".git"))?;
        fs::write(
            bad_common.join(".git/commondir"),
            regular_file.to_string_lossy().as_ref(),
        )?;
        assert!(matches!(
            resolve_scope(&bad_common),
            Err(RsvuError::ScopeUnresolvable { .. })
        ));

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let locked = tmp.path().join("locked-dir");
            fs::create_dir_all(&locked)?;
            fs::set_permissions(&locked, fs::Permissions::from_mode(0o000))?;
            let probe_denied = fs::read_dir(&locked).is_err();
            let result = resolve_scope(&locked);
            fs::write(
                bad_common.join(".git/commondir"),
                format!("{}\n", locked.display()),
            )?;
            let common_res = resolve_scope(&bad_common);
            fs::set_permissions(&locked, fs::Permissions::from_mode(0o700))?;
            if probe_denied {
                assert!(matches!(result, Err(RsvuError::ScopeAccessDenied { .. })));
                assert!(matches!(
                    common_res,
                    Err(RsvuError::ScopeAccessDenied { .. })
                ));
            }
        }
        Ok(())
    }

    #[test]
    fn monorepo_sibling_subpackages_capture_subpath_and_fingerprint()
    -> Result<(), Box<dyn std::error::Error>> {
        let tmp = tempfile::tempdir()?;
        let root = tmp.path().join("mono");
        let pkg_a = root.join("packages").join("auth");
        let pkg_b = root.join("packages").join("billing");
        fs::create_dir_all(root.join(".git"))?;
        fs::create_dir_all(&pkg_a)?;
        fs::create_dir_all(&pkg_b)?;

        let sa = resolve_scope(&pkg_a)?;
        let sb = resolve_scope(&pkg_b)?;
        assert_eq!(sa.repo_id, sb.repo_id);
        assert_eq!(sa.worktree_id, sb.worktree_id);
        assert_eq!(sa.subpath.as_deref(), Some("packages/auth"));
        assert_eq!(sb.subpath.as_deref(), Some("packages/billing"));

        let fp_a =
            QueryFingerprint::compute(&sa.repo_id, &sa.worktree_id, sa.subpath.as_deref(), "retry");
        let fp_b =
            QueryFingerprint::compute(&sb.repo_id, &sb.worktree_id, sb.subpath.as_deref(), "retry");
        assert_ne!(fp_a, fp_b);
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn non_utf8_sibling_dirs_hash_losslessly_and_fifo_commondir_never_blocks()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::ffi::{OsStr, OsString};
        use std::os::unix::ffi::{OsStrExt, OsStringExt};
        use std::process::Command;

        // Direct unit check on lossless path byte hashing (valid on all Unix filesystems,
        // including macOS APFS which rejects creating invalid-UTF-8 filenames via EILSEQ).
        let raw_fe = Path::new(OsStr::from_bytes(b"/nonexistent/proj-\xfe"));
        let raw_ff = Path::new(OsStr::from_bytes(b"/nonexistent/proj-\xff"));
        assert_ne!(hash_path(raw_fe), hash_path(raw_ff));

        let tmp = tempfile::tempdir()?;
        let dir_fe = tmp.path().join(OsString::from_vec(b"proj-\xfe".to_vec()));
        let dir_ff = tmp.path().join(OsString::from_vec(b"proj-\xff".to_vec()));
        if fs::create_dir_all(&dir_fe).is_ok() && fs::create_dir_all(&dir_ff).is_ok() {
            let s_fe = resolve_scope(&dir_fe)?;
            let s_ff = resolve_scope(&dir_ff)?;
            assert_ne!(s_fe.repo_id, s_ff.repo_id);
            assert_ne!(s_fe.worktree_id, s_ff.worktree_id);
        }

        let fifo_repo = tmp.path().join("fifo-repo");
        fs::create_dir_all(fifo_repo.join(".git"))?;
        let fifo_path = fifo_repo.join(".git").join("commondir");
        let status = Command::new("mkfifo").arg(&fifo_path).status()?;
        assert!(status.success());

        assert!(matches!(
            resolve_scope(&fifo_repo),
            Err(RsvuError::ScopeUnresolvable { .. })
        ));
        let huge = tmp.path().join("huge-meta");
        fs::create_dir_all(huge.join(".git"))?;
        fs::write(huge.join(".git").join("commondir"), vec![b'a'; 17 * 1024])?;
        assert!(matches!(
            resolve_scope(&huge),
            Err(RsvuError::ScopeUnresolvable { .. })
        ));

        let real_git_target = tmp.path().join("real-target-git");
        fs::create_dir_all(&real_git_target)?;
        let huge_gitfile = tmp.path().join("huge-gitfile-wt");
        fs::create_dir_all(&huge_gitfile)?;
        let mut gitfile_bytes = format!("gitdir: {}\n", real_git_target.display()).into_bytes();
        gitfile_bytes.resize(17 * 1024, b'#');
        fs::write(huge_gitfile.join(".git"), &gitfile_bytes)?;
        assert!(matches!(
            resolve_scope(&huge_gitfile),
            Err(RsvuError::ScopeUnresolvable { .. })
        ));
        Ok(())
    }
}
