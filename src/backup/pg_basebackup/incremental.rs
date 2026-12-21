//! PG17–19 pg_combinebackup/reconstruct.c semantics without a dense source map.

use std::path::{Path, PathBuf};

use anyhow::{ensure, Context, Result};

use super::super::postgres::Geometry;
use super::super::{Chain, Input, SPACES};

const MAGIC: u32 = 0xd3ae1f0d;
const PREFIX: &str = "INCREMENTAL.";

fn number(s: &str) -> bool {
    !s.starts_with('0') && s.bytes().all(|b| b.is_ascii_digit()) && s.parse::<u32>().is_ok()
}

fn relation_name(name: &str) -> bool {
    let stem = match name.split_once('.') {
        Some((stem, segment)) if number(segment) => stem,
        Some(_) => return false,
        None => name,
    };
    match stem.split_once('_') {
        Some((id, "vm" | "fsm" | "init")) => number(id),
        Some(_) => false,
        None => number(stem),
    }
}

/// Only global and database directories can contain incremental files.
/// In particular an INCREMENTAL.config at the root is just a regular file.
pub(super) fn logical_path(
    physical: &Path,
    size: u64,
    geometry: Geometry,
) -> Result<Option<PathBuf>> {
    let parent = physical.parent().context("missing parent directory")?;
    let global = parent == Path::new("global");
    let space = parent.starts_with(SPACES);
    if !(global || space || (parent.starts_with("base") && parent != Path::new("base"))) {
        return Ok(None);
    }
    let tablespace_db = space
        && parent.components().count() == 4
        && parent
            .parent()
            .and_then(Path::file_name)
            .is_some_and(|v| v.as_encoded_bytes().starts_with(b"PG_"))
        && parent
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(number);
    let eligible = global
        || tablespace_db
        || (parent.parent() == Some(Path::new("base"))
            && parent
                .file_name()
                .and_then(|s| s.to_str())
                .is_some_and(number));
    let filename = physical
        .file_name()
        .and_then(|s| s.to_str())
        .context("invalid filename")?;
    if let Some(name) = filename.strip_prefix(PREFIX) {
        ensure!(
            eligible && relation_name(name),
            "invalid incremental path {physical:?}"
        );
        return Ok(Some(parent.join(name)));
    }
    if eligible && relation_name(filename) {
        ensure!(
            size.is_multiple_of(geometry.page)
                && size / geometry.page <= u64::from(geometry.segment_blocks),
            "invalid full relation size {size} for {physical:?}"
        );
    }
    Ok(None)
}

pub(super) fn container(rel: &Path) -> PathBuf {
    // Only called for names previously checked by logical_path.
    rel.with_file_name(format!(
        "{PREFIX}{}",
        rel.file_name().unwrap().to_str().unwrap()
    ))
}

struct Increment {
    limit: u32,
    header: u64,
    blocks: Vec<u32>,
}

impl Increment {
    fn load(file: Input<'_>, size: u64, geometry: Geometry) -> Result<Self> {
        let mut fixed = [0; 12];
        file.read_exact_at(&mut fixed, 0)?;
        let magic = u32::from_le_bytes(fixed[..4].try_into().unwrap());
        let count = u32::from_le_bytes(fixed[4..8].try_into().unwrap());
        let limit = u32::from_le_bytes(fixed[8..].try_into().unwrap());
        ensure!(magic == MAGIC, "bad incremental magic {magic:#x}");
        ensure!(
            count <= geometry.segment_blocks && limit <= geometry.segment_blocks,
            "incremental count {count} or limit {limit} exceeds {}",
            geometry.segment_blocks
        );
        // GetIncrementalHeaderSize: empty maps are exactly 12 bytes.
        let header = if count == 0 {
            12
        } else {
            (12 + 4 * u64::from(count)).next_multiple_of(geometry.page)
        };
        let expected = header + u64::from(count) * geometry.page;
        let actual = file.len()?;
        ensure!(
            size == expected && actual == expected,
            "invalid incremental length {actual}, manifest {size}, expected {expected}"
        );
        let mut bytes = vec![0; header as usize - 12];
        file.read_exact_at(&mut bytes, 12)?;
        let (map, padding) = bytes.split_at(count as usize * 4);
        ensure!(
            padding.iter().all(|b| *b == 0),
            "nonzero incremental header padding"
        );
        let mut blocks = Vec::with_capacity(count as usize);
        for &chunk in map.as_chunks::<4>().0 {
            let block = u32::from_le_bytes(chunk);
            ensure!(
                block < geometry.segment_blocks,
                "out-of-range block {block}"
            );
            if let Some(&last) = blocks.last() {
                ensure!(block > last, "block {block} does not follow {last}");
            }
            blocks.push(block);
        }
        Ok(Self {
            limit,
            header,
            blocks,
        })
    }
}

/// Slot zero is the nearest plain file. The remaining slots correspond to
/// consecutive layers, oldest first. Only changed block numbers are stored.
pub(super) struct Relation {
    geometry: Geometry,
    base_blocks: u32,
    increments: Vec<Increment>,
}

struct Span {
    end: u32,
    // Source slot and physical byte offset, or a structural zero.
    source: Option<(usize, u64)>,
}

impl Relation {
    pub fn from_plain(size: u64, geometry: Geometry) -> Self {
        Self {
            geometry,
            base_blocks: (size / geometry.page) as u32,
            increments: Vec::new(),
        }
    }

    pub fn append(&mut self, path: &Path, file: Input<'_>, size: u64) -> Result<()> {
        let increment = Increment::load(file, size, self.geometry)
            .with_context(|| format!("invalid incremental {}", path.display()))?;
        self.increments.push(increment);
        Ok(())
    }

    pub fn len(&self) -> u64 {
        let latest = self.increments.last().unwrap();
        let blocks = latest.limit.max(latest.blocks.last().map_or(0, |b| b + 1));
        u64::from(blocks) * self.geometry.page
    }

    // A miss can extend only to the next change in this layer. Critically,
    // only the newest limit restricts inheritance, even after re-growth.
    fn span(&self, first: u32, mut end: u32) -> Span {
        for (index, inc) in self.increments.iter().enumerate().rev() {
            match inc.blocks.binary_search(&first) {
                Ok(i) => {
                    let mut stop = first + 1;
                    while stop < end && inc.blocks.get(i + (stop - first) as usize) == Some(&stop) {
                        stop += 1;
                    }
                    return Span {
                        end: stop,
                        source: Some((index + 1, inc.header + i as u64 * self.geometry.page)),
                    };
                }
                Err(i) => {
                    if let Some(&next) = inc.blocks.get(i) {
                        end = end.min(next);
                    }
                    if index + 1 == self.increments.len() {
                        if first >= inc.limit {
                            return Span { end, source: None };
                        }
                        end = end.min(inc.limit);
                    }
                }
            }
        }
        if first < self.base_blocks {
            Span {
                end: end.min(self.base_blocks),
                source: Some((0, u64::from(first) * self.geometry.page)),
            }
        } else {
            Span { end, source: None }
        }
    }

    /// The caller clips to EOF. Open at most once per contributing layer for
    /// this request and issue one positional read per contiguous source run.
    pub fn read(
        &self,
        chain: &Chain,
        rel: &Path,
        mut offset: u64,
        mut out: &mut [u8],
    ) -> Result<()> {
        let first = chain.roots().len() - self.increments.len() - 1;
        let roots = &chain.roots()[first..];
        let mut files: Vec<Option<Input<'_>>> = (0..roots.len()).map(|_| None).collect();
        let end = (offset + out.len() as u64).div_ceil(self.geometry.page) as u32;
        while !out.is_empty() {
            let span = self.span((offset / self.geometry.page) as u32, end);
            let length = out
                .len()
                .min((u64::from(span.end) * self.geometry.page - offset) as usize);
            let (run, rest) = out.split_at_mut(length);
            if let Some((slot, position)) = span.source {
                if files[slot].is_none() {
                    let name = if slot == 0 {
                        rel.to_owned()
                    } else {
                        container(rel)
                    };
                    files[slot] = Some(chain.open(first + slot, &name).with_context(|| {
                        format!("open {} in {}", name.display(), roots[slot].display())
                    })?);
                }
                let physical = position + offset % self.geometry.page;
                files[slot]
                    .as_ref()
                    .unwrap()
                    .read_exact_at(run, physical)
                    .with_context(|| {
                        format!(
                            "read {rel:?} from {} at {physical} ({length} bytes)",
                            roots[slot].display()
                        )
                    })?;
            } else {
                run.fill(0);
            }
            offset += length as u64;
            out = rest;
        }
        Ok(())
    }
}
