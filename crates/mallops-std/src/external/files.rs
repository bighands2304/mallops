//! Script file validation, reading and hashing shared by `std/external` (`external`) and
//! `std/inference` / `InferencePackage` (`package`), without Arrow dependencies.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use mallops_core::{Digest, Error, Hasher, RelPath, ValidationError};

use super::config::script_path;

/// `root/rel` if every intermediate component is a real directory and the leaf is a regular file
/// (no symlinks).
pub(crate) fn regular_file(root: &Path, rel: &RelPath) -> Result<PathBuf, String> {
    let mut path = root.to_path_buf();
    let mut parts = rel.as_path().components().peekable();
    while let Some(part) = parts.next() {
        path.push(part);
        let meta = fs::symlink_metadata(&path).map_err(|e| format!("{rel}: {e}"))?;
        let expected = if parts.peek().is_some() {
            meta.is_dir()
        } else {
            meta.is_file()
        };
        if meta.is_dir() && !expected {
            return Err(format!("{rel}: not a regular file (it is a directory)"));
        }
        if !expected {
            return Err(format!("{rel}: not a regular file (links are not allowed)"));
        }
    }
    Ok(path)
}

/// Validates and reads every path in `files` relative to `root` without following symlinks.
///
/// All errors are collected together under path `{path_prefix}files[i]`.
pub(crate) fn read_files(
    root: &Path,
    files: &[String],
    path_prefix: &str,
) -> Result<BTreeMap<RelPath, Vec<u8>>, Error> {
    let mut out = BTreeMap::new();
    let mut errs = Vec::new();
    for (i, f) in files.iter().enumerate() {
        let rel = match script_path(f) {
            Ok(rel) => rel,
            Err(e) => {
                errs.push(ValidationError::new(
                    format!("{path_prefix}files[{i}]"),
                    e.to_string(),
                ));
                continue;
            }
        };
        match regular_file(root, &rel)
            .and_then(|path| fs::read(path).map_err(|e| format!("{rel}: {e}")))
        {
            Ok(bytes) => _ = out.insert(rel, bytes),
            Err(msg) => errs.push(ValidationError::new(
                format!("{path_prefix}files[{i}]"),
                msg,
            )),
        }
    }
    if errs.is_empty() {
        Ok(out)
    } else {
        Err(Error::Validation(errs))
    }
}

/// Deterministic BLAKE3 digest of `files` (relative path and bytes, in sorted path order).
pub(crate) fn hash_files(files: &BTreeMap<RelPath, Vec<u8>>) -> Digest {
    let mut hasher = Hasher::new();
    hasher.update(b"mallops/external/files/v1");
    for (rel, bytes) in files {
        for part in [rel.as_str().as_bytes(), bytes] {
            hasher.update(&(part.len() as u64).to_le_bytes());
            hasher.update(part);
        }
    }
    hasher.finalize()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_directory_in_files_is_named_as_such() {
        let root = tempfile::tempdir().unwrap();
        fs::create_dir(root.path().join("lib")).unwrap();
        match read_files(root.path(), &["lib".to_owned()], "") {
            Err(Error::Validation(errs)) => {
                assert_eq!(errs.len(), 1, "{errs:?}");
                assert_eq!(errs[0].path, "files[0]");
                assert_eq!(
                    errs[0].message,
                    "lib: not a regular file (it is a directory)"
                );
            }
            other => panic!("expected Error::Validation, got {other:?}"),
        }
    }
}
