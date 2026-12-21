//! Batch reads from immutable, mapped backup streams, newest layer first.
use std::{mem::size_of, path::Path};

use super::{
    BackupPageHeader, BlockIndexEntry, CompressionAlgorithm, MapError, Overlay, PageSource,
};
use crate::{
    fs::delta::{
        apply_patch_payload, apply_patch_v2_in_place, read_full_page_into, read_patch_slot,
        BlockBitmap, SlotKind, PAGE_SIZE,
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
        if self.plain_diff_present(rel)? {
            return Ok(None);
        }
        let block_size = self.inner.block_size.get() as u64;
        let first = offset / block_size;
        let last = (end - 1) / block_size;
        if last > u32::MAX as u64 {
            return Ok(None);
        }
        let (patch, _) = self.delta_paths(rel);
        let mut out = vec![0; (end - offset) as usize];
        // A clean relation and its first writer share the same bitmap.
        if block_size != PAGE_SIZE as u64 {
            return Ok(None);
        }
        let bitmap = self.delta_bitmap(&patch)?;
        // Decode whole batches directly into the result. Only a partial edge
        // needs scratch space because patches require complete base pages.
        let mut scratch = Vec::new();
        for start in (first..=last).step_by(MAX_RUN) {
            let count = MAX_RUN.min((last - start + 1) as usize);
            let pos = self.block_offset(start);
            let src = offset.saturating_sub(pos) as usize;
            let dst = pos.saturating_sub(offset) as usize;
            let bytes = count * PAGE_SIZE;
            let len = (bytes - src).min(out.len() - dst);
            let batch = if len == bytes {
                &mut out[dst..dst + len]
            } else {
                // Missing blocks must read as zeros, including on reuse.
                scratch.clear();
                scratch.resize(bytes, 0);
                scratch.as_mut_slice()
            };
            let filled = &mut [false; MAX_RUN][..count];
            let patches = self.snapshot_deltas(rel, start, &bitmap, batch, filled)?;
            if !self.fill_mapped(rel, layers, pos, batch, filled)? {
                return Ok(None);
            }
            for patch in patches {
                let i = patch.index * PAGE_SIZE;
                let page: &mut [u8; PAGE_SIZE] = (&mut batch[i..i + PAGE_SIZE]).try_into()?;
                if patch.kind == SlotKind::Patch {
                    apply_patch_v2_in_place(page, &patch.payload)?;
                    continue;
                }
                // PATCH_LZ4 needs the unmodified page as its dictionary.
                let decoded = apply_patch_payload(
                    patch.kind,
                    &patch.payload,
                    start + patch.index as u64,
                    page,
                )?;
                page.copy_from_slice(&decoded);
            }
            if len != bytes {
                out[dst..dst + len].copy_from_slice(&scratch[src..src + len]);
            }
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
        for (index, page) in out.as_chunks_mut::<PAGE_SIZE>().0.iter_mut().enumerate() {
            let block = first + index as u64;
            if bitmap.get(block) == 0 {
                continue;
            }
            let lock = self.block_lock(rel, block);
            let _guard = lock.read();
            // A writer may have changed the slot while we acquired the lock.
            match bitmap.get(block) {
                0 => {}
                1 => {
                    let file = match &full_file {
                        Some(file) => file,
                        None => full_file.insert(self.full_reader(&full)?),
                    };
                    read_full_page_into(file, block, page)?;
                    filled[index] = true;
                }
                2 => {
                    let file = match &patch_file {
                        Some(file) => file,
                        None => patch_file.insert(self.patch_reader(&patch)?),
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
        if let Some(source) = self.native() {
            let mut start = 0;
            while start < filled.len() {
                if filled[start] {
                    start += 1;
                    continue;
                }
                let mut end = start + 1;
                while end < filled.len() && !filled[end] {
                    end += 1;
                }
                let pos = offset + (start * PAGE_SIZE) as u64;
                if let Some(bytes) = source.read_range(rel, pos, (end - start) * PAGE_SIZE)? {
                    out[start * PAGE_SIZE..start * PAGE_SIZE + bytes.len()].copy_from_slice(&bytes);
                }
                start = end;
            }
            return Ok(true);
        }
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
            let range = index.positions(first as u32, last as u32);
            // Consecutive map entries are physically adjacent even if their
            // logical blocks aren't. Never decode a page shadowed by a newer one.
            let slot = |i| (index.entry(i).block as u64 - first) as usize;
            let map_error = |source| MapError {
                path: path.clone(),
                source,
            };
            let mut cursor = range.start;
            while cursor < range.end {
                if filled[slot(cursor)] {
                    cursor += 1;
                    continue;
                }
                let begin = cursor;
                while cursor < range.end && cursor - begin < MAX_RUN && !filled[slot(cursor)] {
                    cursor += 1;
                }
                let run = (begin..cursor).map(|i| index.entry(i));
                self.read_mapped_run(rel, path, layer.compression, run, offset, out)
                    .map_err(map_error)?;
                for i in begin..cursor {
                    filled[slot(i)] = true;
                }
                missing -= cursor - begin;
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
        run: impl DoubleEndedIterator<Item = BlockIndexEntry> + Clone,
        offset: u64,
        out: &mut [u8],
    ) -> Result<()> {
        let mut bounds = run.clone();
        let first = bounds.next().expect("nonempty page run");
        let start = first.offset - size_of::<BackupPageHeader>() as u64;
        let last = bounds.next_back().unwrap_or(first);
        let end = last.offset + last.compressed_size as u64;
        let mut buf = vec![0; (end - start) as usize];
        self.inner.open_files.read_at(path, &mut buf, start)?;
        for entry in run {
            let pos = (entry.offset - start) as usize;
            let record =
                &buf[pos - size_of::<BackupPageHeader>()..pos + entry.compressed_size as usize];
            let payload = Self::mapped_payload(&entry, record)?;
            let block_size = self.inner.block_size.get();
            let block_offset = self.block_offset(entry.block as u64);
            let src = offset.saturating_sub(block_offset) as usize;
            let dst = block_offset.saturating_sub(offset) as usize;
            let len = (block_size - src).min(out.len() - dst);
            let dest = &mut out[dst..dst + len];
            if compression == Some(CompressionAlgorithm::Lz4)
                && len == block_size
                && payload.len() != block_size
            {
                let start = std::time::Instant::now();
                let n = lz4_flex::block::decompress_into(payload, dest)
                    .map_err(std::io::Error::other)?;
                tracing::debug!(algo = ?CompressionAlgorithm::Lz4, compressed_size = entry.compressed_size, block_size, elapsed_us = start.elapsed().as_micros() as u64, "decompress_page");
                self.check_page_len(rel, entry.block, n)?;
            } else {
                let page = self.decode_indexed_page(rel, &entry, compression, payload)?;
                dest.copy_from_slice(&page[src..src + len]);
            }
        }
        Ok(())
    }
}
