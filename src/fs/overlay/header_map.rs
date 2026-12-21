//! pg_probackup BackupPageHeader2 arrays on little-endian, 64-bit hosts.
use crate::storage::Storage;
use std::{fs::File, path::Path};

use anyhow::{ensure, Context};
use flate2::{Decompress, FlushDecompress, Status};
use serde_json::Value;

use super::{BackupContentEntry, BackupPageHeader, BlockIndex, BlockIndexEntry};
use crate::Result;

// LSN, block, position, checksum, and alignment padding. The final record
// is a sentinel whose position is the end of the page stream.
const RECORD: usize = 24;
const HEADER: usize = std::mem::size_of::<BackupPageHeader>();

#[derive(Clone, Copy, Debug)]
pub(super) struct HeaderMap {
    count: usize,
    offset: u64,
    size: usize,
    crc: u32,
}

type Parsed<T> = std::result::Result<T, &'static str>;

impl HeaderMap {
    pub(super) fn parse(entry: &BackupContentEntry) -> Parsed<Option<Self>> {
        fn number<T: std::str::FromStr>(value: &Value, name: &'static str) -> Parsed<T> {
            value.as_str().and_then(|s| s.parse().ok()).ok_or(name)
        }
        if entry.n_headers.is_null()
            && entry.hdr_off.is_null()
            && entry.hdr_size.is_null()
            && entry.hdr_crc.is_null()
        {
            return Ok(None);
        }
        Ok(Some(Self {
            count: number(&entry.n_headers, "n_headers")?,
            offset: number(&entry.hdr_off, "hdr_off")?,
            size: number(&entry.hdr_size, "hdr_size")?,
            crc: number(&entry.hdr_crc, "hdr_crc")?,
        }))
    }

    pub(super) fn read(
        self,
        root: &Path,
        src: &Path,
        block_size: usize,
        blocks: Option<u64>,
    ) -> Result<BlockIndex> {
        let file = File::open(
            root.parent()
                .context("missing backup directory")?
                .join("page_header_map"),
        )?;
        self.read_from(&file, src.metadata()?.len(), block_size, blocks)
    }
    pub(super) fn read_from(
        self,
        file: &dyn Storage,
        src_len: u64,
        block_size: usize,
        blocks: Option<u64>,
    ) -> Result<BlockIndex> {
        // Bound allocations before trusting counts or decompressing catalog data.
        ensure!(
            (1..=1_048_576).contains(&self.count),
            "invalid n_headers: {}",
            self.count
        );
        let expected = (self.count + 1) * RECORD;
        ensure!(
            self.size > 0 && self.size <= expected * 2,
            "invalid hdr_size: {}",
            self.size
        );
        let map_len = file.size()?;
        ensure!(
            self.offset
                .checked_add(self.size as u64)
                .is_some_and(|end| end <= map_len),
            "map slice out of bounds"
        );
        let mut compressed = vec![0; self.size];
        file.read_exact_at(&mut compressed, self.offset)?;
        let mut raw = vec![0; expected + 1];
        let mut decoder = Decompress::new(true);
        let status = decoder.decompress(&compressed, &mut raw, FlushDecompress::Finish)?;
        ensure!(
            status == Status::StreamEnd
                && decoder.total_in() == self.size as u64
                && decoder.total_out() == expected as u64,
            "invalid zlib stream or header count"
        );
        raw.truncate(expected);
        let actual = crate::fs::crc32c(&raw);
        ensure!(
            actual == self.crc,
            "CRC32C mismatch: expected {}, got {actual}",
            self.crc
        );

        let field = |i: usize, offset: usize| {
            let start = i * RECORD + offset;
            u32::from_le_bytes(raw[start..start + 4].try_into().unwrap())
        };
        let pos = |i| field(i, 12) as usize;
        ensure!(
            pos(0) == 0 && pos(self.count) as u64 == src_len,
            "wrong stream boundaries"
        );
        let mut dense = true;
        for i in 0..self.count {
            let block = field(i, 8);
            ensure!(i == 0 || field(i - 1, 8) < block, "unordered block {block}");
            if let Some(n) = blocks {
                ensure!((block as u64) < n, "block {block} outside relation");
            }
            let offset = pos(i) + HEADER;
            ensure!(
                pos(i + 1) > offset && pos(i + 1) - offset <= block_size,
                "invalid page length at block {block}"
            );
            dense &= block as usize == i;
        }
        // Retain the map's original u32 positions, including the sentinel.
        if dense {
            Ok(BlockIndex::Dense(
                (0..=self.count).map(|i| field(i, 12)).collect(),
            ))
        } else {
            Ok(BlockIndex::Sparse(
                (0..self.count)
                    .map(|i| BlockIndexEntry {
                        block: field(i, 8),
                        offset: (pos(i) + HEADER) as u64,
                        compressed_size: (pos(i + 1) - pos(i) - HEADER) as i32,
                    })
                    .collect(),
            ))
        }
    }
}

#[cfg(test)]
#[path = "../../../tests/unit/overlay_block_index_tests.rs"]
mod tests;
