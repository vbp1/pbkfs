//! Adapt immutable PostgreSQL files to the existing diff and delta storage.
use super::*;
use crate::backup::pg_basebackup::Source;

const COPY_CHUNK: u64 = 1024 * 1024;
const RENAME_PREFIX: &str = ".pbkfs-rename-";

impl Overlay {
    // A group of sidecar renames cannot be published by one rename(2).
    // Never infer a valid pair after an interrupted replacement.
    pub(crate) fn check_native_diff(diff: &Path) -> Result<()> {
        if diff.try_exists()? {
            for entry in fs::read_dir(diff)? {
                let entry = entry?;
                anyhow::ensure!(
                    !entry.file_name().as_encoded_bytes().starts_with(RENAME_PREFIX.as_bytes()),
                    "interrupted relation rename at {}; preserve this diff and restore a consistent copy or use a fresh diff", entry.path().display()
                );
            }
        }
        Ok(())
    }

    pub fn new_with_pg_basebackup(source: Source, diff: &Path) -> Result<Self> {
        Self::check_native_diff(diff)?;
        let base = source
            .chain()
            .roots()
            .last()
            .expect("validated FULL")
            .clone();
        Self::with_source(
            base,
            diff.to_path_buf(),
            vec![],
            DEFAULT_BLCKSZ,
            Some(source),
        )
    }

    pub(in crate::fs) fn native(&self) -> Option<&Source> {
        self.inner.native.as_ref()
    }

    pub(in crate::fs) fn archive_mtime(seconds: u64) -> io::Result<std::time::SystemTime> {
        std::time::SystemTime::UNIX_EPOCH
            .checked_add(Duration::from_secs(seconds))
            .ok_or_else(|| io::Error::from_raw_os_error(libc::EOVERFLOW))
    }

    // Only ordinary files are copied up. Publish the complete file at once;
    // never let a failed source read leave a short file shadowing the backup.
    pub(super) fn copy_native(&self, source: &Source, rel: &Path, dst: &Path) -> Result<()> {
        use fuser::FileType;
        use std::io::Write;
        use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};

        let (directory, permissions, modified) = if let Some(attr) = source.archive_attr(rel) {
            // Tablespace links exist only in the mounted namespace.
            if attr.kind == FileType::Symlink {
                return Err(io::Error::from_raw_os_error(libc::EOPNOTSUPP).into());
            }
            (
                attr.kind == FileType::Directory,
                fs::Permissions::from_mode(attr.mode),
                Some(Self::archive_mtime(attr.mtime)?),
            )
        } else {
            let meta = source
                .metadata(rel)?
                .ok_or_else(|| io::Error::from(io::ErrorKind::NotFound))?;
            (meta.is_dir(), meta.permissions(), None)
        };
        if directory {
            fs::create_dir_all(dst)?;
            if let Some(mtime) = modified {
                let dir = fs::File::open(dst)?;
                dir.set_modified(mtime)?;
                dir.set_permissions(permissions)?;
            }
            return Ok(());
        }
        if self.is_pg_datafile(rel) {
            return Ok(());
        }
        let len = source
            .len(rel)
            .ok_or_else(|| io::Error::from(io::ErrorKind::NotFound))?;
        let parent = dst
            .parent()
            .ok_or_else(|| io::Error::from(io::ErrorKind::InvalidInput))?;
        fs::create_dir_all(parent)?;
        let temp = parent.join(format!(".pbkfs-copy-{}", uuid::Uuid::new_v4()));
        let mut out = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&temp)?;
        let result = (|| -> Result<()> {
            if let Some(path) = source.plain_path(rel) {
                let mut input = fs::File::open(path)?;
                anyhow::ensure!(
                    io::copy(&mut input, &mut out)? == len,
                    "short copy-up: {}",
                    rel.display()
                );
            } else {
                let mut offset = 0;
                while offset < len {
                    let count = (len - offset).min(COPY_CHUNK) as usize;
                    let data = source
                        .read_range(rel, offset, count)?
                        .ok_or_else(|| io::Error::from(io::ErrorKind::NotFound))?;
                    anyhow::ensure!(
                        data.len() == count,
                        "copy-up of {} at {offset}: expected {count} bytes, got {}",
                        rel.display(),
                        data.len()
                    );
                    out.write_all(&data)?;
                    offset += count as u64;
                }
            }
            if let Some(mtime) = modified {
                out.set_modified(mtime)?;
            }
            out.set_permissions(permissions)?;
            fs::rename(&temp, dst)?;
            Ok(())
        })();
        if result.is_err() {
            let _ = fs::remove_file(&temp);
        }
        result
    }

    // Build both files away from the live namespace. A read failure or a
    // failed FULL_REF write must not leave an orphan in the original pair.
    pub(super) fn rename_native_base(
        &self,
        src: &Path,
        dst: &Path,
        publish: impl FnOnce() -> io::Result<()>,
    ) -> Result<()> {
        let marker = self.truncate_marker(src)?;
        let len = match marker {
            Some(m) => m.len,
            None => self
                .unmarked_datafile_len(src)?
                .ok_or_else(|| io::Error::from(io::ErrorKind::NotFound))?,
        };
        let stage = self
            .inner
            .diff
            .with_file_name(format!("{RENAME_PREFIX}{}", uuid::Uuid::new_v4()));
        fs::create_dir(&stage)?;
        let files = |rel: &Path| {
            let (patch, full) = self.delta_paths(rel);
            [
                self.inner.diff.join(rel),
                patch,
                full,
                self.truncate_marker_path(rel),
            ]
        };
        let finish = || -> Result<()> {
            for rel in [src, dst] {
                let dir = self.inner.diff.join(rel.parent().unwrap());
                if dir.try_exists()? {
                    fs::File::open(dir)?.sync_all()?;
                }
            }
            fs::remove_dir_all(&stage)?;
            fs::File::open(self.inner.diff.parent().unwrap())?.sync_all()?;
            Ok(())
        };
        let mut undo = Vec::new();
        let result = (|| -> Result<()> {
            let new = ["data", "patch", "full", "marker"].map(|name| stage.join(name));
            let patch = open_patch(&new[1])?;
            let full = open_full(&new[2])?;
            for block in 0..len.div_ceil(PAGE_SIZE as u64) {
                let bytes = self.read_block_data(src, block, marker)?;
                write_full_page(&full, block, &bytes)?;
                write_full_ref_slot(&patch, block)?;
            }
            full.sync_data()?;
            patch.sync_data()?;
            let data = fs::File::create_new(&new[0])?;
            data.set_len(len)?;
            data.sync_all()?;
            fs::write(&new[3], len.to_string())?;
            fs::File::open(&new[3])?.sync_all()?;
            fs::File::open(&stage)?.sync_all()?;
            fs::File::open(self.inner.diff.parent().unwrap())?.sync_all()?;
            // Both relation locks and the FUSE namespace lock are held. Keep
            // the originals until the namespace changes have also succeeded.
            for path in files(dst).into_iter().chain(files(src)) {
                if path.try_exists()? {
                    let saved = stage.join(undo.len().to_string());
                    fs::rename(&path, &saved)?;
                    undo.push((saved, path));
                }
            }
            for (path, target) in new.into_iter().zip(files(dst)) {
                fs::rename(&path, &target)?;
                undo.push((target, path));
            }
            publish()?;
            Ok(())
        })();
        if let Err(error) = result {
            for (from, to) in undo.into_iter().rev() {
                if let Err(rollback) = fs::rename(&from, &to) {
                    anyhow::bail!("rename failed: {error:#}; rollback {from:?} to {to:?} failed: {rollback}; retained {stage:?}");
                }
            }
            finish().map_err(|cleanup| {
                anyhow::anyhow!("rename failed: {error:#}; cleanup failed: {cleanup:#}")
            })?;
            return Err(error);
        }
        for rel in [src, dst] {
            let (patch, full) = self.delta_paths(rel);
            self.inner.open_files.forget_pair(&patch, &full);
            self.inner.delta_index.invalidate(&patch);
            self.invalidate_cache(rel);
        }
        self.rename_dirty_entries(src, dst);
        self.mark_dirty_for_rel(dst);
        finish()
    }
}
