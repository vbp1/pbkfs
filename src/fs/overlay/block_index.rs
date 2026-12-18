//! Immutable lookup tables for a single physical page stream.
use super::{BackupPageHeader, BlockIndexEntry};
use std::{mem::size_of, ops::Range};

#[derive(Debug)]
pub(super) enum BlockIndex {
    // Validated, zero-based and gapless. The last position ends the stream.
    Dense(Box<[u32]>),
    Sparse(Vec<BlockIndexEntry>),
    Legacy(Vec<BlockIndexEntry>),
}

impl BlockIndex {
    pub(super) fn mapped(&self) -> bool {
        !matches!(self, Self::Legacy(_))
    }

    pub(super) fn last_block(&self) -> Option<u32> {
        match self {
            Self::Dense(pos) => Some((pos.len() - 2) as u32),
            Self::Sparse(entries) | Self::Legacy(entries) => entries.last().map(|e| e.block),
        }
    }

    pub(super) fn find(&self, block: u32) -> Option<BlockIndexEntry> {
        match self {
            Self::Dense(pos) => {
                ((block as usize) < pos.len() - 1).then(|| self.entry(block as usize))
            }
            Self::Sparse(entries) | Self::Legacy(entries) => entries
                .binary_search_by_key(&block, |e| e.block)
                .ok()
                .map(|i| entries[i]),
        }
    }

    /// Physical positions covering an inclusive range of logical blocks.
    pub(super) fn positions(&self, first: u32, last: u32) -> Range<usize> {
        match self {
            Self::Dense(pos) => {
                let count = pos.len() - 1;
                (first as usize).min(count)..(last as usize).saturating_add(1).min(count)
            }
            Self::Sparse(entries) | Self::Legacy(entries) => {
                entries.partition_point(|e| e.block < first)
                    ..entries.partition_point(|e| e.block <= last)
            }
        }
    }

    pub(super) fn entry(&self, i: usize) -> BlockIndexEntry {
        match self {
            Self::Dense(pos) => {
                let offset = pos[i] as u64 + size_of::<BackupPageHeader>() as u64;
                BlockIndexEntry {
                    block: i as u32,
                    offset,
                    compressed_size: (pos[i + 1] as u64 - offset) as i32,
                }
            }
            Self::Sparse(entries) | Self::Legacy(entries) => entries[i],
        }
    }
}
