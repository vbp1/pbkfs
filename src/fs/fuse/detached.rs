//! Unlinked inodes have no pathname. The single FUSE dispatcher serializes
//! their (normally rare) operations until the last RELEASE.
use super::*;
use crate::fs::overlay::detached::DetachedRelation;

enum Contents {
    Regular(File),
    Relation(DetachedRelation),
    VirtualWal,
}
pub(super) struct Detached {
    pub attr: FileAttr,
    contents: Contents,
}

impl Detached {
    pub fn read(&self, overlay: &Overlay, off: u64, size: u32) -> Result<Vec<u8>> {
        let mut buf = vec![0; self.attr.size.saturating_sub(off).min(size as u64) as usize];
        match &self.contents {
            Contents::Regular(f) => f.read_exact_at(&mut buf, off)?,
            Contents::Relation(r) => r.read(overlay, off, &mut buf)?,
            Contents::VirtualWal => (),
        }
        Ok(buf)
    }
    pub fn write(&mut self, overlay: &Overlay, off: u64, data: &[u8]) -> Result<()> {
        match &mut self.contents {
            Contents::Regular(f) => f.write_all_at(data, off)?,
            Contents::Relation(r) => r.write(overlay, off, data)?,
            Contents::VirtualWal => (),
        }
        self.attr.size = self.attr.size.max(off + data.len() as u64);
        Ok(())
    }
    pub fn setattr(
        &mut self,
        overlay: &Overlay,
        size: Option<u64>,
        mode: Option<u32>,
    ) -> Result<()> {
        if let Some(len) = size {
            match &mut self.contents {
                Contents::Regular(f) => f.set_len(len)?,
                Contents::Relation(r) => r.truncate(overlay, len)?,
                Contents::VirtualWal => (),
            }
            self.attr.size = len;
        }
        if let Some(mode) = mode {
            self.attr.perm = mode as u16;
        }
        Ok(())
    }
    pub fn sync(&self, datasync: bool) -> io::Result<()> {
        match &self.contents {
            Contents::Regular(file) if datasync => file.sync_data(),
            Contents::Regular(file) => file.sync_all(),
            Contents::Relation(r) => r.sync(datasync),
            Contents::VirtualWal => Ok(()),
        }
    }
}

impl OverlayFs {
    // On failure leave the original name and all handle mappings intact.
    pub(super) fn pin_destination(&self, rel: &Path) -> Result<Option<Detached>> {
        let Some(ino) = self.inodes.lock().unwrap().get(rel).copied() else {
            return Ok(None);
        };
        if !self.open_counts.lock().unwrap().contains_key(&ino) {
            return Ok(None);
        }
        let (mut attr, from_diff) = self
            .stat_path(rel)?
            .ok_or_else(|| io::Error::from_raw_os_error(ENOENT))?;
        attr.nlink = 0;
        let contents = if self.overlay.is_pg_datafile(rel) {
            attr.size = self.overlay.logical_len_for(rel)?.unwrap_or(attr.size);
            Contents::Relation(self.overlay.pin_relation(rel, attr.size)?)
        } else if self.no_wal && Self::is_pg_wal_child(rel) && self.wal_state_get(rel).is_some() {
            Contents::VirtualWal
        } else if from_diff
            || self
                .overlay
                .native()
                .is_some_and(|s| s.plain_path(rel).is_none())
        {
            if !from_diff {
                self.overlay.ensure_copy_up(rel)?;
            }
            let path = self.overlay.diff_root().join(rel);
            Contents::Regular(OpenOptions::new().read(true).write(true).open(path)?)
        } else {
            let (path, _, _) = self
                .overlay
                .try_layer_path(rel)?
                .ok_or_else(|| io::Error::from_raw_os_error(ENOENT))?;
            Contents::Regular(File::open(path)?)
        };
        Ok(Some(Detached { attr, contents }))
    }

    pub(super) fn retire(&self, rel: &Path, pinned: Option<Detached>) {
        if let Some(ino) = self.inodes.lock().unwrap().remove(rel) {
            self.paths.lock().unwrap().remove(&ino);
            self.pending_ops.remove(ino);
            self.reads.remove(ino);
            if let Some(old) = pinned {
                self.detached.lock().unwrap().insert(ino, old);
            }
        }
    }
}
