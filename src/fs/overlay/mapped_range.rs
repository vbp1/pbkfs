//! Batch reads from immutable, mapped backup streams, newest layer first.
use std::{mem::size_of, path::Path};

use super::{
    BackupPageHeader, BlockIndexEntry, CompressionAlgorithm, MapError, Overlay, PageSource,
};
use crate::{
    fs::delta::{
        apply_patch_payload, open_full, open_patch, read_full_page, read_patch_slot, BlockBitmap,
        SlotKind, PAGE_SIZE,
    },
    Error, Result,
};

struct PendingPatch {
    index: usize,
    kind: SlotKind,
    payload: Vec<u8>,
}

// Bound each temporary input buffer even for whole-relation reads.
const MAX_RUN: usize = 128;

impl Overlay {
    /// None means this range needs the ordinary reader (legacy stream or
    /// explicit pagemap). Failures of a declared map are always errors.
    pub(super) fn read_mapped_range(
        &self,
        rel: &Path,
        offset: u64,
        end: u64,
        layers: &[PageSource],
    ) -> Result<Option<Vec<u8>>> {
        // A plain diff copy may contain sparse holes. Only the regular reader
        // knows which of its pages have been materialized.
        if self.diff_root().join(rel).try_exists()? {
            return Ok(None);
        }
        let block_size = self.inner.block_size.get() as u64;
        let first = offset / block_size;
        let last = (end - 1) / block_size;
        if last > u32::MAX as u64 {
            return Ok(None);
        }
        let (patch, full) = self.delta_paths(rel);
        let mut out = vec![0; (end - offset) as usize];
        if !patch.try_exists()? && !full.try_exists()? {
            let mut filled = vec![false; (last - first + 1) as usize];
            return Ok(self
                .fill_mapped(rel, layers, offset, &mut out, &mut filled)?
                .then_some(out));
        }
        if block_size != PAGE_SIZE as u64 {
            return Ok(None);
        }
        let bitmap = self.delta_bitmap(&patch)?;
        // Compact patches require the entire base page even for an unaligned
        // request. Bound temporary pages and slot snapshots to one batch.
        for start in (first..=last).step_by(MAX_RUN) {
            let count = MAX_RUN.min((last - start + 1) as usize);
            let pos = self.block_offset(start);
            let mut batch = vec![0; count * PAGE_SIZE];
            let mut filled = vec![false; count];
            let patches = self.snapshot_deltas(rel, start, &bitmap, &mut batch, &mut filled)?;
            if !self.fill_mapped(rel, layers, pos, &mut batch, &mut filled)? {
                return Ok(None);
            }
            for patch in patches {
                let i = patch.index * PAGE_SIZE;
                let page = &mut batch[i..i + PAGE_SIZE];
                let base = (&*page).try_into()?;
                let decoded = apply_patch_payload(
                    patch.kind,
                    &patch.payload,
                    start + patch.index as u64,
                    base,
                )?;
                page.copy_from_slice(&decoded);
            }
            let src = offset.saturating_sub(pos) as usize;
            let dst = pos.saturating_sub(offset) as usize;
            let len = (batch.len() - src).min(out.len() - dst);
            out[dst..dst + len].copy_from_slice(&batch[src..src + len]);
        }
        Ok(Some(out))
    }

    // Caller holds the shared relation lock, excluding truncate and unlink.
    // Copy only the slot or FULL page under its block lock; never wait for
    // NFS with a local page locked. Keep mutable descriptors batch-local.
    fn snapshot_deltas(
        &self,
        rel: &Path,
        first: u64,
        bitmap: &BlockBitmap,
        out: &mut [u8],
        filled: &mut [bool],
    ) -> Result<Vec<PendingPatch>> {
        let (patch, full) = self.delta_paths(rel);
        let mut patch_file = None;
        let mut full_file = None;
        let mut patches = Vec::new();
        for (index, page) in out.chunks_exact_mut(PAGE_SIZE).enumerate() {
            let block = first + index as u64;
            if bitmap.get(block) == 0 {
                continue;
            }
            let lock = self.block_lock(rel, block);
            let guard = lock.read();
            // A writer may have changed the slot while we acquired the lock.
            match bitmap.get(block) {
                0 => {}
                1 => {
                    let file = match &full_file {
                        Some(file) => file,
                        None => full_file.insert(open_full(&full)?),
                    };
                    page.copy_from_slice(&read_full_page(file, block)?);
                    filled[index] = true;
                }
                2 => {
                    let file = match &patch_file {
                        Some(file) => file,
                        None => patch_file.insert(open_patch(&patch)?),
                    };
                    let (kind, _, payload) = read_patch_slot(file, block)?;
                    patches.push(PendingPatch {
                        index,
                        kind,
                        payload,
                    });
                }
                _ => {
                    return Err(Error::InvalidPatchFile {
                        reason: "reserved bitmap bits 11 encountered".into(),
                    }
                    .into())
                }
            }
            drop(guard);
            self.cleanup_block_lock(rel, block, &lock);
        }
        Ok(patches)
    }

    fn fill_mapped(
        &self,
        rel: &Path,
        layers: &[PageSource],
        offset: u64,
        out: &mut [u8],
        filled: &mut [bool],
    ) -> Result<bool> {
        let first = offset / self.inner.block_size.get() as u64;
        let last = first + filled.len() as u64 - 1;
        let mut missing = filled.iter().filter(|&&done| !done).count();
        for source in layers {
            if missing == 0 {
                break;
            }
            let layer = &self.inner.layers[source.layer];
            let path = &source.path;
            if source.has_pagemap {
                return Ok(false);
            }
            let Some(index) = self.index_for_read(rel, path, true)? else {
                return Ok(false);
            };
            let entries = &index.entries;
            let start = entries.partition_point(|e| e.block < first as u32);
            let stop = entries.partition_point(|e| e.block <= last as u32);
            // Consecutive map entries are physically adjacent even if their
            // logical blocks aren't. Never decode a page shadowed by a newer one.
            let slot = |e: &BlockIndexEntry| (e.block as u64 - first) as usize;
            if entries[start..stop].iter().all(|e| filled[slot(e)]) {
                continue;
            }
            let map_error = |source| MapError {
                path: path.clone(),
                source,
            };
            let mut cursor = start;
            while cursor < stop {
                if filled[slot(&entries[cursor])] {
                    cursor += 1;
                    continue;
                }
                let begin = cursor;
                while cursor < stop && cursor - begin < MAX_RUN && !filled[slot(&entries[cursor])] {
                    cursor += 1;
                }
                let run = &entries[begin..cursor];
                self.read_mapped_run(rel, path, layer.compression, run, offset, out)
                    .map_err(map_error)?;
                for entry in run {
                    filled[slot(entry)] = true;
                }
                missing -= run.len();
            }
        }
        // As with single-page reads, missing blocks remain zero-filled.
        Ok(true)
    }

    fn read_mapped_run(
        &self,
        rel: &Path,
        path: &Path,
        compression: Option<CompressionAlgorithm>,
        run: &[BlockIndexEntry],
        offset: u64,
        out: &mut [u8],
    ) -> Result<()> {
        let start = run[0].offset - size_of::<BackupPageHeader>() as u64;
        let last = &run[run.len() - 1];
        let end = last.offset + last.compressed_size as u64;
        let mut buf = vec![0; (end - start) as usize];
        self.inner.backup_files.read_at(path, &mut buf, start)?;
        for entry in run {
            let pos = (entry.offset - start) as usize;
            let record =
                &buf[pos - size_of::<BackupPageHeader>()..pos + entry.compressed_size as usize];
            let page = self.decode_indexed_page(rel, entry, compression, true, record)?;
            let block_offset = self.block_offset(entry.block as u64);
            let src = offset.saturating_sub(block_offset) as usize;
            let dst = block_offset.saturating_sub(offset) as usize;
            let len = (page.len() - src).min(out.len() - dst);
            out[dst..dst + len].copy_from_slice(&page[src..src + len]);
        }
        Ok(())
    }
}
