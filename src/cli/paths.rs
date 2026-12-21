//! Resolve paths without creating a diff directory or opening worker files for writing.

use std::{
    fs, io,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
};

use anyhow::ensure;

use super::mount::{DaemonDefaults, LogSink, MountArgs, MountMode};
use crate::{
    binding::{
        self,
        paths::{Location, ProtectedTrees},
    },
    fs::overlay::DIRTY_MARKER,
    Result,
};

pub(super) fn destination(path: &Path) -> Result<PathBuf> {
    Ok(Location::resolve(path)?.path)
}

/// Do not follow existing links in diff/data or truncate a hard-linked backup file.
fn worker_file(path: &Path) -> Result<Location> {
    let location = Location::resolve(path)?;
    ensure!(
        location.path == path,
        "worker path redirects outside its location: {}",
        path.display()
    );
    match fs::symlink_metadata(path) {
        Ok(meta) => ensure!(
            meta.is_file() && meta.nlink() == 1,
            "expected a regular worker file with a single link at {}",
            path.display()
        ),
        Err(e) if e.kind() == io::ErrorKind::NotFound => (),
        Err(e) => return Err(e.into()),
    }
    Ok(location)
}

pub(super) fn validate(
    args: &MountArgs,
    target: &Path,
    diff: &Path,
    inputs: &[PathBuf],
    files: &DaemonDefaults,
    caches: &[PathBuf],
) -> Result<Option<PathBuf>> {
    let roots = inputs.iter().map(PathBuf::as_path).chain([target]);
    let protected = ProtectedTrees::check_diff(diff, roots, false)?;

    let log = if args.mode() == MountMode::Console || args.log_sink == Some(LogSink::Journald) {
        None
    } else {
        Some(match &args.log_file {
            Some(path) => destination(path)?,
            None => files.log_diff.clone(),
        })
    };
    let dirty = diff.join(DIRTY_MARKER);
    let lock = diff.join(binding::LOCK_FILE);
    let binding = diff.join(binding::BINDING_FILE);
    let mut checked = Vec::new();
    for path in [&files.pid_diff, &files.stat_diff, &dirty, &lock, &binding]
        .into_iter()
        .chain(log.as_ref())
        .chain(caches)
    {
        #[cfg(feature = "s3")]
        let inactive = args.s3_compressed_cache.is_none()
            && caches.contains(path)
            && path.file_name().is_some_and(|name| {
                [
                    b".pbkfs-seek-v1-".as_slice(),
                    b".pbkfs-range-v1-",
                    b".pbkfs-prefix-v1-",
                ]
                .iter()
                .any(|tag| name.as_encoded_bytes().starts_with(tag))
            });
        #[cfg(not(feature = "s3"))]
        let inactive = false;
        // Never follow a disabled cache symlink. A worker destination still
        // has to pass worker_file independently, including log aliases.
        if inactive {
            match fs::symlink_metadata(path) {
                Ok(m) if m.is_symlink() => continue,
                Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e.into()),
                _ => (),
            }
        }
        let location = if inactive {
            Location::resolve(path)?
        } else {
            worker_file(path)?
        };
        protected.check_path(&location)?;
        for other in &checked {
            location.separate(other)?;
        }
        checked.push(location);
    }
    Ok(log)
}
