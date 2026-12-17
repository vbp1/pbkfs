//! Data still reachable through an open inode after its name is removed.
use super::{
    open_full, open_patch, read_full_page, read_patched_page, Overlay, TruncateMarker, PAGE_SIZE,
};
use crate::{fs::delta::BlockBitmap, Result};
use std::{
    collections::BTreeSet,
    fs::{self, File, OpenOptions},
    io,
    os::unix::fs::{FileExt, OpenOptionsExt},
    path::{Path, PathBuf},
    sync::Arc,
};

/// Only the immutable backup may still be addressed by the old name. Pin
/// the old diff files before the namespace operation, not on the first read.
pub(crate) struct DetachedRelation {
    rel: PathBuf,
    marker: Option<TruncateMarker>,
    bitmap: Arc<BlockBitmap>,
    patch: Option<File>,
    full: Option<File>,
    backing: Option<File>,
    inherited: u64,
    changed: BTreeSet<u64>,
    writes: Option<File>,
}

impl Overlay {
    pub(crate) fn pin_relation(&self, rel: &Path, len: u64) -> Result<DetachedRelation> {
        let (patch, full) = self.delta_paths(rel);
        let backing = self.diff_root().join(rel);
        Ok(DetachedRelation {
            rel: rel.to_owned(),
            marker: self.truncate_marker(rel)?,
            bitmap: self.delta_bitmap(&patch)?,
            patch: patch
                .try_exists()?
                .then(|| open_patch(&patch))
                .transpose()?,
            full: full.try_exists()?.then(|| open_full(&full)).transpose()?,
            backing: backing
                .try_exists()?
                .then(|| File::open(backing))
                .transpose()?,
            inherited: len,
            changed: BTreeSet::new(),
            writes: None,
        })
    }
}

const BLOCK: u64 = PAGE_SIZE as u64;
impl DetachedRelation {
    fn page(&self, overlay: &Overlay, block: u64) -> Result<[u8; PAGE_SIZE]> {
        let offset = block * BLOCK;
        let mut page = [0; PAGE_SIZE];
        if self.changed.contains(&block) {
            self.writes
                .as_ref()
                .ok_or_else(|| io::Error::from_raw_os_error(libc::EIO))?
                .read_exact_at(&mut page, offset)?;
            return Ok(page);
        }
        if offset >= self.inherited {
            return Ok(page);
        }
        let base = || overlay.read_base_block(&self.rel, block, self.marker);
        match self.bitmap.get(block) {
            0 => {
                let file = self.backing.as_ref();
                if self.marker.is_some_and(|m| offset >= m.base_end) {
                    return Ok(page);
                }
                if let Some(file) = file {
                    let len = file.metadata()?.len();
                    if offset < len && !overlay.is_sparse_hole(file, offset)? {
                        file.read_exact_at(
                            &mut page[..(len - offset).min(BLOCK) as usize],
                            offset,
                        )?;
                    } else {
                        page = base()?;
                    }
                } else {
                    page = base()?;
                }
            }
            1 => {
                page = read_full_page(
                    self.full
                        .as_ref()
                        .ok_or_else(|| io::Error::from_raw_os_error(libc::EIO))?,
                    block,
                )?
            }
            2 => {
                page = read_patched_page(
                    self.patch
                        .as_ref()
                        .ok_or_else(|| io::Error::from_raw_os_error(libc::EIO))?,
                    block,
                    &base()?,
                )?
            }
            _ => return Err(io::Error::from_raw_os_error(libc::EIO).into()),
        }
        page[(self.inherited - offset).min(BLOCK) as usize..].fill(0);
        Ok(page)
    }

    pub(crate) fn read(&self, overlay: &Overlay, mut off: u64, mut buf: &mut [u8]) -> Result<()> {
        while !buf.is_empty() {
            let page = self.page(overlay, off / BLOCK)?;
            let start = (off % BLOCK) as usize;
            let n = buf.len().min(PAGE_SIZE - start);
            buf[..n].copy_from_slice(&page[start..start + n]);
            buf = &mut buf[n..];
            off += n as u64;
        }
        Ok(())
    }

    pub(crate) fn write(&mut self, overlay: &Overlay, mut off: u64, mut data: &[u8]) -> Result<()> {
        // Keep late writes off the original files, even if the old relation
        // was backed only by a read-only backup. No persistent orphan format.
        if self.writes.is_none() {
            let path = overlay
                .diff_root()
                .join(format!(".pbkfs-unlinked-{}", uuid::Uuid::new_v4()));
            let file = OpenOptions::new()
                .create_new(true)
                .mode(0o600)
                .read(true)
                .write(true)
                .open(&path)?;
            fs::remove_file(path)?;
            self.writes = Some(file);
        }
        while !data.is_empty() {
            let block = off / BLOCK;
            let start = (off % BLOCK) as usize;
            let n = data.len().min(PAGE_SIZE - start);
            let mut page = self.page(overlay, block)?;
            page[start..start + n].copy_from_slice(&data[..n]);
            self.writes
                .as_ref()
                .unwrap()
                .write_all_at(&page, block * BLOCK)?;
            self.changed.insert(block);
            data = &data[n..];
            off += n as u64;
        }
        Ok(())
    }

    pub(crate) fn truncate(&mut self, overlay: &Overlay, len: u64) -> Result<()> {
        let block = len / BLOCK;
        if len % BLOCK != 0 && self.changed.contains(&block) {
            self.write(overlay, len, &[0; PAGE_SIZE][(len % BLOCK) as usize..])?;
        }
        self.changed.split_off(&len.div_ceil(BLOCK));
        self.inherited = self.inherited.min(len);
        Ok(())
    }

    pub(crate) fn sync(&self, datasync: bool) -> io::Result<()> {
        for file in [&self.patch, &self.full, &self.backing, &self.writes]
            .into_iter()
            .flatten()
        {
            if datasync {
                file.sync_data()?
            } else {
                file.sync_all()?
            }
        }
        Ok(())
    }
}
