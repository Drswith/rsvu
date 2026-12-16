//! Strict path canonicalization resolving existing ancestors safely without touching targets (`DRS-208`/`DRS-209`).

use std::ffi::{OsStr, OsString};
use std::fs;
use std::io;
use std::path::{Component, Path, PathBuf};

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
