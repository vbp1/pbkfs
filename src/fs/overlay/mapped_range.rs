//! Batch reads from immutable, mapped backup streams, newest layer first.
use std::{
    fs::File,
    mem::size_of,
    os::unix::fs::FileExt,
    path::{Path, PathBuf},
};

use super::{BackupPageHeader, BlockIndexEntry, CompressionAlgorithm, MapError, Overlay};
use crate::Result;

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
        layers: &[(usize, PathBuf)],
    ) -> Result<Option<Vec<u8>>> {
        // Any writable surface requires the regular per-block precedence
        // rules, including delta locks and sparse-hole detection.
        let (patch, full) = self.delta_paths(rel);
        if self.diff_root().join(rel).try_exists()? || patch.try_exists()? || full.try_exists()? {
            return Ok(None);
        }
        let block_size = self.inner.block_size.get() as u64;
        let first = offset / block_size;
        let last = (end - 1) / block_size;
        if last > u32::MAX as u64 {
            return Ok(None);
        }
        let mut filled = vec![false; (last - first + 1) as usize];
        let mut missing = filled.len();
        let mut out = vec![0; (end - offset) as usize];
        for (idx, path) in layers {
            let layer = &self.inner.layers[*idx];
            if layer.incremental && path.with_extension("pagemap").try_exists()? {
                return Ok(None);
            }
            let Some(index) = self.index_for_read(rel, path, true)? else {
                return Ok(None);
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
            let file = File::open(path).map_err(|e| map_error(e.into()))?;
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
                self.read_mapped_run(rel, &file, layer.compression, run, offset, &mut out)
                    .map_err(map_error)?;
                for entry in run {
                    filled[slot(entry)] = true;
                }
                missing -= run.len();
            }
            if missing == 0 {
                break;
            }
        }
        // As with single-page reads, missing blocks remain zero-filled.
        Ok(Some(out))
    }

    fn read_mapped_run(
        &self,
        rel: &Path,
        file: &File,
        compression: Option<CompressionAlgorithm>,
        run: &[BlockIndexEntry],
        offset: u64,
        out: &mut [u8],
    ) -> Result<()> {
        let start = run[0].offset - size_of::<BackupPageHeader>() as u64;
        let last = &run[run.len() - 1];
        let end = last.offset + last.compressed_size as u64;
        let mut buf = vec![0; (end - start) as usize];
        file.read_exact_at(&mut buf, start)?;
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
