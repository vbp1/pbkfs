use super::Key;
use crate::fs::crc32c::crc32c as cache_crc;
use anyhow::{ensure, Context, Result};
use std::{
    collections::HashMap,
    fs::File,
    os::unix::fs::{FileExt, OpenOptionsExt},
    path::Path,
};

pub(super) struct Entry {
    offset: u64,
    len: usize,
    crc: u32,
}

pub(super) struct Disk {
    file: File,
    pub(super) index: HashMap<Key, Entry>,
    ring: Vec<Key>,
    slots: usize,
    next: usize,
    width: u64,
    pub(super) hits: usize,
    pub(super) writes: usize,
}

impl Disk {
    #[cfg(test)]
    pub(super) fn corrupt(&mut self, key: Key) -> Result<()> {
        self.file.write_all_at(&[1], self.index[&key].offset)?;
        Ok(())
    }

    pub(super) fn new(root: &Path, slots: usize, width: u64) -> Result<Self> {
        // Anonymous inode on the selected volume. Closing the last handle frees it
        // even if the mount process crashes. No named file in the catalog.
        let file = File::options()
            .read(true)
            .write(true)
            .mode(0o600)
            .custom_flags(libc::O_TMPFILE)
            .open(root)
            .context("opening anonymous disk cache")?;
        Ok(Self {
            file,
            index: HashMap::new(),
            ring: Vec::new(),
            slots,
            next: 0,
            width,
            hits: 0,
            writes: 0,
        })
    }

    pub(super) fn insert(&mut self, key: Key, bytes: &[u8]) -> Result<()> {
        if self.index.contains_key(&key) {
            return Ok(());
        }
        ensure!(bytes.len() as u64 <= self.width, "cache window too large");
        let offset = self.next as u64 * self.width;
        if self.ring.len() == self.slots {
            self.index.remove(&self.ring[self.next]);
        } else {
            self.ring.push(key);
        }
        self.file
            .write_all_at(bytes, offset)
            .context("disk cache write")?;
        self.index.insert(
            key,
            Entry {
                offset,
                len: bytes.len(),
                crc: cache_crc(bytes),
            },
        );
        self.ring[self.next] = key;
        self.next = (self.next + 1) % self.slots;
        self.writes += 1;
        Ok(())
    }

    pub(super) fn get(&mut self, key: Key) -> Result<Option<Vec<u8>>> {
        let Some(entry) = self.index.get(&key) else {
            return Ok(None);
        };
        ensure!(key.2 == entry.len, "disk cache length mismatch");
        let mut bytes = vec![0; key.2];
        self.file
            .read_exact_at(&mut bytes, entry.offset)
            .context("disk cache read")?;
        ensure!(cache_crc(&bytes) == entry.crc, "disk cache CRC32C mismatch");
        self.hits += 1;
        Ok(Some(bytes))
    }
}
