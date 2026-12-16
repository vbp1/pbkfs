//! pg_probackup BackupPageHeader2 arrays on little-endian, 64-bit hosts.
use std::{fs::File, os::unix::fs::FileExt, path::Path};

use anyhow::{ensure, Context};
use flate2::{Decompress, FlushDecompress, Status};
use serde_json::Value;

use super::{BackupContentEntry, BlockIndexEntry};
use crate::Result;

// LSN, block, position, checksum, and alignment padding. The final record
// is a sentinel whose position is the end of the page stream.
const RECORD: usize = 24;
const HEADER: usize = 8;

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
    ) -> Result<Vec<BlockIndexEntry>> {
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
        let file = File::open(
            root.parent()
                .context("missing backup directory")?
                .join("page_header_map"),
        )?;
        let map_len = file.metadata()?.len();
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
        let actual = crc32c(&raw);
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
            pos(0) == 0 && pos(self.count) as u64 == src.metadata()?.len(),
            "wrong stream boundaries"
        );
        let mut index = Vec::with_capacity(self.count);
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
            index.push(BlockIndexEntry {
                block,
                offset: offset as u64,
                compressed_size: (pos(i + 1) - offset) as i32,
            });
        }
        Ok(index)
    }
}

// PostgreSQL uses Castagnoli CRC32C, not the IEEE CRC of gzip.
fn crc32c(data: &[u8]) -> u32 {
    const TABLE: [u32; 256] = {
        let mut table = [0; 256];
        let mut i = 0;
        while i < 256 {
            let mut crc = i as u32;
            let mut bit = 0;
            while bit < 8 {
                crc = (crc >> 1) ^ if crc & 1 != 0 { 0x82f63b78 } else { 0 };
                bit += 1;
            }
            table[i] = crc;
            i += 1;
        }
        table
    };
    !data.iter().fold(!0u32, |crc, &b| {
        (crc >> 8) ^ TABLE[((crc as u8) ^ b) as usize]
    })
}
