//! Adapt immutable PostgreSQL files to the existing diff and delta storage.
use super::*;
use crate::backup::{logical::Logical, pg_basebackup::Source};
use std::os::unix::fs::{DirBuilderExt, PermissionsExt};

const COPY_CHUNK: u64 = 1024 * 1024;
const RENAME_PREFIX: &str = ".pbkfs-rename-";

// Save every overlapped slot. Even an in-place write can grow the FULL
// file and then fail to publish the matching reference in the patch file.
pub(super) struct DeltaTail {
    len: u64,
    offset: u64,
    bytes: Vec<u8>,
}

impl DeltaTail {
    pub(super) fn save(file: &fs::File, offset: u64, size: usize) -> io::Result<Self> {
        let len = file.metadata()?.len();
        let count = size.min(len.saturating_sub(offset) as usize);
        let mut bytes = Vec::new();
        bytes.try_reserve_exact(count).map_err(io::Error::other)?;
        bytes.resize(count, 0);
        if !bytes.is_empty() {
            file.read_exact_at(&mut bytes, offset)?;
        }
        Ok(Self { len, offset, bytes })
    }

    pub(super) fn restore(self, file: &fs::File) -> io::Result<()> {
        if file.metadata()?.len() != self.len {
            file.set_len(self.len)?;
        }
        // A bulk rewrite of saved zeros can allocate previously sparse blocks
        // and run out of space before restoring the actual changed bytes.
        let mut current = [0; PATCH_SLOT_SIZE];
        for (index, saved) in self.bytes.chunks(PATCH_SLOT_SIZE).enumerate() {
            let offset = self.offset + (index * PATCH_SLOT_SIZE) as u64;
            let chunk = &mut current[..saved.len()];
            file.read_exact_at(chunk, offset)?;
            // A short write may have stopped exactly at RLIMIT_FSIZE. Never
            // retry the unchanged suffix beyond the limit during rollback.
            if let Some(last) = chunk.iter().zip(saved).rposition(|(a, b)| a != b) {
                file.write_all_at(&saved[..=last], offset)?;
            }
        }
        Ok(())
    }
}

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
            Some(Box::new(source)),
        )
    }

    // Older Overlay::write stored entire relations in the backing file. An
    // unaligned original could never be mounted by those versions; its sparse
    // extension inode is length-only, even on filesystems without SEEK_DATA.
    pub(super) fn length_only(&self, rel: &Path) -> bool {
        self.native()
            .and_then(|s| s.len(rel))
            .is_some_and(|n| n % PAGE_SIZE as u64 != 0)
    }

    pub(super) fn legacy_native_page(
        &self,
        rel: &Path,
        block: u64,
        marker: Option<TruncateMarker>,
    ) -> io::Result<Option<[u8; PAGE_SIZE]>> {
        let offset = self.block_offset(block);
        if self.native().is_none()
            || self.length_only(rel)
            || marker.is_some_and(|m| offset >= m.base_end)
        {
            return Ok(None);
        }
        let file = match fs::File::open(self.diff_root().join(rel)) {
            Ok(file) => file,
            Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(err) => return Err(err),
        };
        self.backing_page(&file, offset)
    }

    pub(super) fn backing_page(
        &self,
        file: &fs::File,
        offset: u64,
    ) -> io::Result<Option<[u8; PAGE_SIZE]>> {
        let len = file.metadata()?.len();
        // Legacy native Overlay::write(&[]) masked every inherited page.
        // A missing file or a hole in a nonempty file still inherits data.
        if len == 0 && self.native().is_some() {
            return Ok(Some([0; PAGE_SIZE]));
        }
        if offset >= len || self.is_sparse_hole(file, offset)? {
            return Ok(None);
        }
        let mut page = [0; PAGE_SIZE];
        let count = (len - offset).min(PAGE_SIZE as u64) as usize;
        file.read_exact_at(&mut page[..count], offset)?;
        Ok(Some(page))
    }

    pub(in crate::fs) fn native(&self) -> Option<&dyn Logical> {
        self.inner.native.as_deref()
    }

    pub(crate) fn storage_stats(&self) -> Option<serde_json::Value> {
        self.native()?.storage_stats()
    }
    pub(crate) fn reset_storage_stats(&self) {
        if let Some(s) = self.native() {
            s.reset_storage_stats();
        }
    }
    pub(in crate::fs) fn archive_mtime(seconds: u64) -> io::Result<std::time::SystemTime> {
        std::time::SystemTime::UNIX_EPOCH
            .checked_add(Duration::from_secs(seconds))
            .ok_or_else(|| io::Error::from_raw_os_error(libc::EOVERFLOW))
    }

    // Only ordinary files are copied up. Publish the complete file at once;
    // never let a failed source read leave a short file shadowing the backup.
    pub(super) fn copy_native(&self, source: &dyn Logical, rel: &Path, dst: &Path) -> Result<()> {
        use fuser::FileType;
        use std::io::Write;
        use std::os::unix::fs::OpenOptionsExt;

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
        self.stage_relation(
            Some(src),
            dst,
            TruncateMarker { len, base_end: 0 },
            None,
            |patch, full, _| {
                for block in 0..len.div_ceil(PAGE_SIZE as u64) {
                    let bytes = self.read_block_data(src, block, marker)?;
                    write_full_page(full, block, &bytes)?;
                    write_full_ref_slot(patch, block)?;
                }
                Ok(())
            },
            publish,
        )
    }

    pub(super) fn replace_native_relation(&self, rel: &Path, contents: &[u8]) -> Result<()> {
        let lock = self.file_lock(rel);
        let _guard = lock.write();
        let path = self.diff_root().join(rel);
        // Rename alone only checks the directory. Respect an existing file's
        // write permissions without truncating it or discarding its slots.
        let permissions = match fs::File::options().write(true).open(&path) {
            Ok(file) => Some(file.metadata()?.permissions()),
            Err(err) if err.kind() == io::ErrorKind::NotFound => None,
            Err(err) => return Err(err.into()),
        };
        self.truncate_marker(rel)?;
        self.delta_bitmap(&self.delta_paths(rel).0)?;
        self.stage_relation(
            None,
            rel,
            TruncateMarker {
                len: contents.len() as u64,
                base_end: 0,
            },
            None,
            |patch, full, data| {
                if let Some(permissions) = permissions {
                    data.set_permissions(permissions)?;
                }
                for (block, bytes) in contents.chunks(PAGE_SIZE).enumerate() {
                    let mut page = [0; PAGE_SIZE];
                    page[..bytes.len()].copy_from_slice(bytes);
                    write_full_page(full, block as u64, &page)?;
                    write_full_ref_slot(patch, block as u64)?;
                }
                Ok(())
            },
            || Ok(()),
        )
    }

    // Keep the original inode for open handles. Only retained delta slots and
    // the boundary page are staged, not unchanged pages from the backup.
    pub(super) fn truncate_native_partial(
        &self,
        rel: &Path,
        marker: TruncateMarker,
        page: &[u8],
    ) -> Result<()> {
        let backing = match fs::File::options()
            .write(true)
            .open(self.diff_root().join(rel))
        {
            Ok(file) => Some(file),
            Err(err) if err.kind() == io::ErrorKind::NotFound => None,
            Err(err) => return Err(err.into()),
        };
        let (patch_path, full_path) = self.delta_paths(rel);
        let bitmap = self.delta_bitmap(&patch_path)?;
        let boundary = marker.len / PAGE_SIZE as u64;
        self.stage_relation(
            None,
            rel,
            marker,
            backing.as_ref(),
            |patch, full, _| {
                if patch_path.try_exists()? {
                    let old_patch = open_patch(&patch_path)?;
                    let old_full = full_path
                        .try_exists()?
                        .then(|| open_full(&full_path))
                        .transpose()?;
                    // Copy the versioned header too: v3 slots may reference LZ4.
                    let mut slot = [0; PATCH_SLOT_SIZE];
                    old_patch.read_exact_at(&mut slot, 0)?;
                    patch.write_all_at(&slot, 0)?;
                    let end = bitmap.max_set_block().map_or(0, |i| boundary.min(i + 1));
                    for block in 0..end {
                        let kind = bitmap.get(block);
                        if kind == 0 {
                            continue;
                        }
                        if kind == 1 {
                            let file = old_full
                                .as_ref()
                                .ok_or_else(|| io::Error::from_raw_os_error(libc::EIO))?;
                            write_full_page(full, block, &read_full_page(file, block)?)?;
                        }
                        let offset = (block + 1) * PATCH_SLOT_SIZE as u64;
                        old_patch.read_exact_at(&mut slot, offset)?;
                        patch.write_all_at(&slot, offset)?;
                    }
                }
                write_full_page(full, boundary, page)?;
                write_full_ref_slot(patch, boundary)?;
                Ok(())
            },
            || Ok(()),
        )
    }

    // Caller holds exclusive locks for the destination and any rename source.
    fn stage_relation(
        &self,
        src: Option<&Path>,
        dst: &Path,
        marker: TruncateMarker,
        backing: Option<&fs::File>,
        prepare: impl FnOnce(&fs::File, &fs::File, &fs::File) -> Result<()>,
        publish: impl FnOnce() -> io::Result<()>,
    ) -> Result<()> {
        // A searchable, writable directory need not be readable. Pin every
        // directory needed for sync before creating any staging artifacts.
        let root = fs::File::open(self.inner.diff.parent().unwrap())?;
        let mut dirs = Vec::new();
        for rel in src.into_iter().chain([dst]) {
            let dir = self.inner.diff.join(rel.parent().unwrap());
            if dir.try_exists()? {
                dirs.push(fs::File::open(dir)?);
            }
        }
        let stage = self
            .inner
            .diff
            .with_file_name(format!("{RENAME_PREFIX}{}", uuid::Uuid::new_v4()));
        let new = ["data", "patch", "full", "marker"].map(|name| stage.join(name));
        // The directory itself may fit PATH_MAX while its children do not.
        // Backup names are single digits, shorter than every staged name.
        if new
            .iter()
            .any(|p| p.as_os_str().len() >= libc::PATH_MAX as usize)
        {
            return Err(io::Error::from_raw_os_error(libc::ENAMETOOLONG).into());
        }
        fs::DirBuilder::new().mode(0o700).create(&stage)?;
        // umask can remove owner search permission. No children exist yet,
        // so a failed chmod needs only rmdir, not access to names inside.
        if let Err(err) = fs::set_permissions(&stage, fs::Permissions::from_mode(0o700)) {
            fs::remove_dir(&stage)?;
            return Err(err.into());
        }
        let skip_data = usize::from(backing.is_some());
        let files = |rel: &Path| {
            let (patch, full) = self.delta_paths(rel);
            [
                self.inner.diff.join(rel),
                patch,
                full,
                self.truncate_marker_path(rel),
            ]
        };
        let mut saved_paths = Vec::new();
        let finish = |saved: &[PathBuf]| -> Result<()> {
            for dir in &dirs {
                dir.sync_all()?;
            }
            // The stage is flat. Even if preparation ran out of descriptors,
            // unlinking known names and removing the directory needs no opens.
            for path in new.iter().chain(saved) {
                match fs::remove_file(path) {
                    Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e.into()),
                    _ => {}
                }
            }
            fs::remove_dir(&stage)?;
            root.sync_all()?;
            Ok(())
        };
        let mut undo = Vec::new();
        let result = (|| -> Result<()> {
            let patch = open_patch(&new[1])?;
            let full = open_full(&new[2])?;
            let data = fs::File::create_new(&new[0])?;
            prepare(&patch, &full, &data)?;
            full.sync_data()?;
            patch.sync_data()?;
            if backing.is_none() {
                data.set_len(marker.len)?;
                data.sync_all()?;
            }
            fs::write(&new[3], marker.encode())?;
            fs::File::open(&new[3])?.sync_all()?;
            fs::File::open(&stage)?.sync_all()?;
            root.sync_all()?;
            // Keep the originals until namespace publication succeeds.
            for path in files(dst)
                .into_iter()
                .skip(skip_data)
                .chain(src.into_iter().flat_map(files))
            {
                if path.try_exists()? {
                    anyhow::ensure!(
                        fs::symlink_metadata(&path)?.is_file(),
                        "not a relation file: {path:?}"
                    );
                    let saved = stage.join(undo.len().to_string());
                    fs::rename(&path, &saved)?;
                    saved_paths.push(saved.clone());
                    undo.push((saved, path));
                }
            }
            for (path, target) in new.iter().cloned().zip(files(dst)).skip(skip_data) {
                fs::rename(&path, &target)?;
                undo.push((target, path));
            }
            publish()?;
            if let Some(file) = backing {
                // The marker now owns EOF. Keep an empty legacy mask empty;
                // enlarging it would reveal inherited pages through holes.
                if file.metadata()?.len() != 0 {
                    file.set_len(marker.len)?;
                }
            }
            Ok(())
        })();
        if let Err(error) = result {
            for (from, to) in undo.into_iter().rev() {
                if let Err(rollback) = fs::rename(&from, &to) {
                    anyhow::bail!("rename failed: {error:#}; rollback {from:?} to {to:?} failed: {rollback}; retained {stage:?}");
                }
            }
            finish(&[]).map_err(|cleanup| {
                anyhow::anyhow!("rename failed: {error:#}; cleanup failed: {cleanup:#}")
            })?;
            return Err(error);
        }
        for rel in src.into_iter().chain([dst]) {
            let (patch, full) = self.delta_paths(rel);
            self.inner.open_files.forget_pair(&patch, &full);
            self.inner.delta_index.invalidate(&patch);
            self.invalidate_cache(rel);
        }
        if let Some(src) = src {
            self.rename_dirty_entries(src, dst);
        }
        self.mark_dirty_for_rel(dst);
        finish(&saved_paths)
    }
}
