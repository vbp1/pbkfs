//! Delta storage primitives for PostgreSQL datafiles.
//!
//! This module provides PATCH/FULL sparse file helpers and in-memory delta
//! computation/apply utilities. Integration with Overlay is done in Phase 12.

use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::os::fd::AsRawFd;
use std::sync::Arc;
use std::{
    fs::{self, File, OpenOptions},
    io::{self, Read, Write},
    os::unix::fs::FileExt,
    path::Path,
};

use parking_lot::{Mutex, RwLock};

use crate::{env_lock, Error, Result};

/// PostgreSQL page size used by pbkfs (matches `BLCKSZ`, 8 KiB).
pub const PAGE_SIZE: usize = 8192;
/// Fixed slot size in the `.patch` sparse file.
pub const PATCH_SLOT_SIZE: usize = 512;
/// Maximum payload bytes that fit into a single slot.
pub const PATCH_PAYLOAD_MAX: usize = PATCH_SLOT_SIZE - 8; // minus kind/flags/payload_len/reserved
const PATCH_MAGIC: &[u8; 8] = b"PBKPATCH";
const PATCH_VERSION_V2: u16 = 2;
const PATCH_VERSION_LZ4: u16 = 3;
const PATCH_VERSION_OFFSET: u64 = 8;
const FULL_MAGIC: &[u8; 8] = b"PBKFULL\0";
const FULL_VERSION: u16 = 1;
pub const FULL_HEADER_SIZE: u64 = 4096;
/// Slot flag indicating the v2 byte-stream encoding.
pub const SLOT_FLAG_V2: u8 = 0x01;
const SLOT_FLAG_LZ4: u8 = 0x02;
const CRC_LEN: usize = 4;

/// Slot kind, stored in the on-disk `.patch` header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SlotKind {
    Empty = 0,
    Patch = 1,
    FullRef = 2,
    PatchLz4 = 3,
}

/// Result of comparing two pages.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeltaDiff {
    Empty,
    PatchV2 { payload: Vec<u8> },
    PatchLz4 { payload: Vec<u8> },
    Full(Box<[u8; PAGE_SIZE]>),
}

impl DeltaDiff {
    /// Total bytes required to encode this delta payload.
    pub fn serialized_len(&self) -> usize {
        match self {
            DeltaDiff::Empty => 0,
            DeltaDiff::PatchV2 { payload } | DeltaDiff::PatchLz4 { payload } => payload.len(),
            DeltaDiff::Full(_) => PAGE_SIZE,
        }
    }

    /// Return a v2 payload for `write_patch_slot`, never dictionary-compressed bytes.
    pub fn to_patch_bytes(&self) -> Option<Vec<u8>> {
        match self {
            DeltaDiff::PatchV2 { payload } => Some(payload.clone()),
            _ => None,
        }
    }

    /// Borrow the full page when this delta represents a FULL write.
    pub fn as_full(&self) -> Option<&[u8; PAGE_SIZE]> {
        match self {
            DeltaDiff::Full(ref page) => Some(page),
            _ => None,
        }
    }
}

/// Encode differences between `base` and `new_page` using the v2 byte-stream format.
pub fn encode_delta_v2(base: &[u8; PAGE_SIZE], new_page: &[u8; PAGE_SIZE]) -> Result<Vec<u8>> {
    let mut payload = Vec::new();
    encode_v2(base, new_page, |bytes| {
        payload.extend_from_slice(bytes);
        true
    });
    Ok(payload)
}

// Stop as soon as the destination rejects a complete change. Public callers
// can still request the entire V2 stream, even if it exceeds a patch slot.
fn encode_v2(
    base: &[u8; PAGE_SIZE],
    new_page: &[u8; PAGE_SIZE],
    mut emit: impl FnMut(&[u8]) -> bool,
) -> bool {
    const _: () = assert!(PAGE_SIZE - 1 <= u16::MAX as usize);
    let mut next = 0;
    for (idx, (&before, &after)) in base.iter().zip(new_page).enumerate() {
        if before == after {
            continue;
        }
        // Ordered traversal bounds the gap to 0..PAGE_SIZE.
        let gap = (idx - next) as u16;
        let accepted = if gap < 255 {
            emit(&[gap as u8, after])
        } else {
            let [lo, hi] = gap.to_le_bytes();
            emit(&[255, lo, hi, after])
        };
        if !accepted {
            return false;
        }
        next = idx + 1;
    }
    true
}

pub(super) enum EncodedDelta<'a> {
    Empty,
    PatchV2(&'a [u8]),
    PatchLz4(&'a [u8]),
    Full,
}

// V2 and LZ4 never need to coexist. Reserve space for the checksum before
// the compressed stream; a FULL result uses the caller's original page.
pub(super) const ENCODE_CAPACITY: usize =
    CRC_LEN + lz4_flex::block::get_maximum_output_size(PAGE_SIZE);

pub(super) fn encode_delta_into<'a>(
    base: &[u8; PAGE_SIZE],
    new_page: &[u8; PAGE_SIZE],
    scratch: &'a mut [u8; ENCODE_CAPACITY],
) -> Result<EncodedDelta<'a>> {
    if base == new_page {
        return Ok(EncodedDelta::Empty);
    }
    let mut len = 0;
    if encode_v2(base, new_page, |bytes| {
        let end = len + bytes.len();
        if end > PATCH_PAYLOAD_MAX {
            return false;
        }
        scratch[len..end].copy_from_slice(bytes);
        len = end;
        true
    }) {
        return Ok(EncodedDelta::PatchV2(&scratch[..len]));
    }
    let n = lz4_flex::block::compress_into_with_dict(new_page, &mut scratch[CRC_LEN..], base)?;
    if CRC_LEN + n > PATCH_PAYLOAD_MAX {
        return Ok(EncodedDelta::Full);
    }
    scratch[..CRC_LEN].copy_from_slice(&super::crc32c(new_page).to_le_bytes());
    Ok(EncodedDelta::PatchLz4(&scratch[..CRC_LEN + n]))
}

/// Prefer v2, then try a dictionary-compressed page before using FULL.
pub fn compute_delta(base: &[u8; PAGE_SIZE], new_page: &[u8; PAGE_SIZE]) -> DeltaDiff {
    let mut scratch = [0; ENCODE_CAPACITY];
    match encode_delta_into(base, new_page, &mut scratch)
        .expect("LZ4 output buffer is sized for the maximum compressed page")
    {
        EncodedDelta::Empty => DeltaDiff::Empty,
        EncodedDelta::PatchV2(bytes) => DeltaDiff::PatchV2 {
            payload: bytes.to_vec(),
        },
        EncodedDelta::PatchLz4(bytes) => DeltaDiff::PatchLz4 {
            payload: bytes.to_vec(),
        },
        EncodedDelta::Full => DeltaDiff::Full(Box::new(*new_page)),
    }
}

/// Decode one bitmap PATCH entry, including read-modify-write after remount.
pub(super) fn read_patched_page(
    file: &File,
    block: u64,
    base: &[u8; PAGE_SIZE],
) -> Result<[u8; PAGE_SIZE]> {
    let (kind, _, payload) = read_patch_slot(file, block)?;
    apply_patch_payload(kind, &payload, block, base)
}

/// Apply a validated slot snapshot after releasing its block lock.
pub(super) fn apply_patch_payload(
    kind: SlotKind,
    payload: &[u8],
    block: u64,
    base: &[u8; PAGE_SIZE],
) -> Result<[u8; PAGE_SIZE]> {
    match kind {
        SlotKind::Patch => apply_patch_v2(base, payload),
        SlotKind::PatchLz4 => {
            // The slot header has already guaranteed a checksum and a nonempty block.
            let (checksum, compressed) =
                payload
                    .split_at_checked(CRC_LEN)
                    .ok_or_else(|| Error::CorruptedPatch {
                        reason: format!("short PATCH_LZ4 checksum at block {block}"),
                    })?;
            let mut page = [0; PAGE_SIZE];
            let n = lz4_flex::block::decompress_into_with_dict(compressed, &mut page, base)
                .map_err(|e| Error::CorruptedPatch {
                    reason: format!("invalid PATCH_LZ4 at block {block}: {e}"),
                })?;
            if n != PAGE_SIZE || checksum != super::crc32c(&page).to_le_bytes() {
                return Err(Error::CorruptedPatch {
                    reason: format!(
                        "PATCH_LZ4 length or CRC32C mismatch at block {block} ({n} bytes)"
                    ),
                }
                .into());
            }
            Ok(page)
        }
        _ => Err(Error::InvalidPatchFile {
            reason: format!("bitmap/slot kind mismatch at block {block} (expected PATCH)"),
        }
        .into()),
    }
}

/// Apply a v2 PATCH payload to `base`, returning the reconstructed page.
pub fn apply_patch_v2(base: &[u8; PAGE_SIZE], patch_bytes: &[u8]) -> Result<[u8; PAGE_SIZE]> {
    let mut out = *base;
    apply_patch_v2_in_place(&mut out, patch_bytes)?;
    Ok(out)
}

/// Only use on private output: discard the entire buffer on any decode error.
pub(super) fn apply_patch_v2_in_place(out: &mut [u8; PAGE_SIZE], patch_bytes: &[u8]) -> Result<()> {
    if patch_bytes.is_empty() {
        return Err(Error::CorruptedPatch {
            reason: "empty patch payload".into(),
        }
        .into());
    }

    let mut cursor = 0usize;
    let mut pos: isize = -1;

    while cursor < patch_bytes.len() {
        let first = patch_bytes[cursor];
        cursor += 1;
        let delta: u16 = if first == 255 {
            if cursor + 1 >= patch_bytes.len() {
                return Err(Error::CorruptedPatch {
                    reason: "truncated long delta".into(),
                }
                .into());
            }
            let lo = patch_bytes[cursor];
            let hi = patch_bytes[cursor + 1];
            cursor += 2;
            u16::from_le_bytes([lo, hi])
        } else {
            first as u16
        };

        if cursor >= patch_bytes.len() {
            return Err(Error::CorruptedPatch {
                reason: "missing value byte".into(),
            }
            .into());
        }
        let value = patch_bytes[cursor];
        cursor += 1;

        let next_pos = pos + 1 + delta as isize;
        if !(0..PAGE_SIZE as isize).contains(&next_pos) {
            return Err(Error::CorruptedPatch {
                reason: "delta would write outside page bounds".into(),
            }
            .into());
        }
        out[next_pos as usize] = value;
        pos = next_pos;
    }

    Ok(())
}

#[repr(C)]
struct SlotHeader {
    kind: u8,
    flags: u8,
    payload_len: u16,
    _reserved: [u8; 4],
}

fn patch_offset(block_no: u64) -> u64 {
    PATCH_SLOT_SIZE as u64 + block_no * PATCH_SLOT_SIZE as u64
}

fn full_offset(block_no: u64) -> u64 {
    FULL_HEADER_SIZE + block_no * PAGE_SIZE as u64
}

/// Create or open a `.patch` file, validating header.
pub fn open_patch(path: &Path) -> Result<File> {
    Ok(open_versioned_patch(path)?.0)
}

fn open_versioned_patch(path: &Path) -> Result<(File, u16)> {
    if !path.try_exists()? {
        create_patch(path)?;
    }
    existing_versioned_patch(path)
}

pub(super) fn existing_patch(path: &Path) -> Result<File> {
    Ok(existing_versioned_patch(path)?.0)
}

fn existing_versioned_patch(path: &Path) -> Result<(File, u16)> {
    let mut file = OpenOptions::new().read(true).write(true).open(path)?;
    let mut buf = [0u8; PATCH_SLOT_SIZE];
    if let Err(e) = file.read_exact(&mut buf) {
        if e.kind() == io::ErrorKind::UnexpectedEof {
            return Err(Error::InvalidPatchFile {
                reason: "short header".into(),
            }
            .into());
        }
        return Err(e.into());
    }

    let version = validate_patch_header(&buf)?;
    Ok((file, version))
}

pub(super) fn validate_patch_header(buf: &[u8; PATCH_SLOT_SIZE]) -> Result<u16> {
    if &buf[..PATCH_MAGIC.len()] != PATCH_MAGIC {
        return Err(Error::InvalidPatchFile {
            reason: "bad magic".into(),
        }
        .into());
    }
    let version = u16::from_le_bytes([buf[8], buf[9]]);
    if !matches!(version, PATCH_VERSION_V2 | PATCH_VERSION_LZ4) {
        return Err(Error::InvalidPatchFile {
            reason: format!("unsupported version {version}"),
        }
        .into());
    }
    let page_size = u32::from_le_bytes([buf[12], buf[13], buf[14], buf[15]]);
    if page_size as usize != PAGE_SIZE {
        return Err(Error::InvalidPatchFile {
            reason: format!("page_size {page_size} != {PAGE_SIZE}"),
        }
        .into());
    }
    let slot_size = u32::from_le_bytes([buf[16], buf[17], buf[18], buf[19]]);
    if slot_size as usize != PATCH_SLOT_SIZE {
        return Err(Error::InvalidPatchFile {
            reason: format!("slot_size {slot_size} != {PATCH_SLOT_SIZE}"),
        }
        .into());
    }
    Ok(version)
}

/// Create a new patch file with header.
pub fn create_patch(path: &Path) -> Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let mut file = OpenOptions::new()
        .create(true)
        .write(true)
        .read(true)
        .truncate(true)
        .open(path)?;

    let mut header = vec![0u8; PATCH_SLOT_SIZE];
    header[..PATCH_MAGIC.len()].copy_from_slice(PATCH_MAGIC);
    header[8..10].copy_from_slice(&PATCH_VERSION_V2.to_le_bytes());
    header[12..16].copy_from_slice(&(PAGE_SIZE as u32).to_le_bytes());
    header[16..20].copy_from_slice(&(PATCH_SLOT_SIZE as u32).to_le_bytes());
    file.write_all(&header)?;
    file.flush()?;
    Ok(())
}

fn require_lz4_version(version: u16, block: u64) -> Result<()> {
    if version != PATCH_VERSION_LZ4 {
        return Err(Error::InvalidPatchFile {
            reason: format!("PATCH_LZ4 at block {block} requires patch version {PATCH_VERSION_LZ4}, got {version}"),
        }.into());
    }
    Ok(())
}

// Check the redundant tag even on EMPTY and FULL_REF: a damaged kind must
// not silently discard a dictionary patch while rebuilding the bitmap.
fn validate_lz4_header(header: &[u8], block: u64) -> Result<()> {
    if header[0] == SlotKind::PatchLz4 as u8 {
        let len = u16::from_le_bytes([header[2], header[3]]) as usize;
        if header[1] == SLOT_FLAG_LZ4 && (CRC_LEN + 1..=PATCH_PAYLOAD_MAX).contains(&len) {
            return Ok(());
        }
    } else if header[1] & SLOT_FLAG_LZ4 == 0 {
        return Ok(());
    }
    Err(Error::InvalidPatchFile {
        reason: format!("invalid PATCH_LZ4 header at block {block}"),
    }
    .into())
}

/// Read a single slot from `.patch`. Returns (kind, flags, payload).
pub fn read_patch_slot(file: &File, block_no: u64) -> Result<(SlotKind, u8, Vec<u8>)> {
    let mut hdr = [0u8; std::mem::size_of::<SlotHeader>()];
    let off = patch_offset(block_no);
    let read = file.read_at(&mut hdr, off)?;
    if read == 0 {
        return Ok((SlotKind::Empty, 0, Vec::new()));
    }
    if read < hdr.len() {
        return Err(Error::InvalidPatchFile {
            reason: "short slot header".into(),
        }
        .into());
    }
    validate_lz4_header(&hdr, block_no)?;
    let kind = match hdr[0] {
        0 => SlotKind::Empty,
        1 => SlotKind::Patch,
        2 => SlotKind::FullRef,
        3 => {
            let mut bytes = [0; 2];
            file.read_exact_at(&mut bytes, PATCH_VERSION_OFFSET)?;
            require_lz4_version(u16::from_le_bytes(bytes), block_no)?;
            SlotKind::PatchLz4
        }
        _ => {
            return Err(Error::InvalidPatchFile {
                reason: "unknown slot kind".into(),
            }
            .into())
        }
    };
    let flags = hdr[1];
    let payload_len = u16::from_le_bytes([hdr[2], hdr[3]]) as usize;
    if payload_len > PATCH_PAYLOAD_MAX {
        return Err(Error::InvalidPatchFile {
            reason: "payload too large".into(),
        }
        .into());
    }
    if payload_len > PATCH_SLOT_SIZE - 8 {
        return Err(Error::InvalidPatchFile {
            reason: format!("payload_len {payload_len} exceeds slot size"),
        }
        .into());
    }
    if kind == SlotKind::Patch && flags & SLOT_FLAG_V2 == 0 {
        return Err(Error::InvalidPatchFile {
            reason: "patch slot missing v2 encoding flag".into(),
        }
        .into());
    }
    if matches!(kind, SlotKind::Patch) && payload_len == 0 {
        return Err(Error::InvalidPatchFile {
            reason: "zero-length payload in patch slot".into(),
        }
        .into());
    }
    if kind == SlotKind::Empty || payload_len == 0 {
        return Ok((kind, flags, Vec::new()));
    }
    let mut buf = vec![0u8; payload_len];
    let got = file.read_at(&mut buf, off + hdr.len() as u64)?;
    if got != payload_len {
        return Err(Error::InvalidPatchFile {
            reason: "short payload".into(),
        }
        .into());
    }
    Ok((kind, flags, buf))
}

/// Write a PATCH slot (payload must fit in one slot).
pub fn write_patch_slot(file: &File, block_no: u64, payload: &[u8]) -> Result<()> {
    write_encoded_slot(file, block_no, SlotKind::Patch, payload)
}

fn write_encoded_slot(file: &File, block_no: u64, kind: SlotKind, payload: &[u8]) -> Result<()> {
    if payload.len() > PATCH_PAYLOAD_MAX {
        return Err(Error::PatchTooLarge {
            len: payload.len(),
            max: PATCH_PAYLOAD_MAX,
        }
        .into());
    }
    let off = patch_offset(block_no);
    let mut buf = [0u8; PATCH_SLOT_SIZE];
    buf[0] = kind as u8;
    buf[1] = match kind {
        SlotKind::Patch => SLOT_FLAG_V2,
        SlotKind::PatchLz4 => SLOT_FLAG_LZ4,
        _ => {
            return Err(Error::InvalidPatchFile {
                reason: "expected encoded patch".into(),
            }
            .into())
        }
    };
    buf[2..4].copy_from_slice(&(payload.len() as u16).to_le_bytes());
    validate_lz4_header(&buf, block_no)?;
    buf[8..8 + payload.len()].copy_from_slice(payload);
    file.write_all_at(&buf, off)?;
    Ok(())
}

/// Write a FULL_REF slot to point to `.full`.
pub fn write_full_ref_slot(file: &File, block_no: u64) -> Result<()> {
    let off = patch_offset(block_no);
    let mut buf = [0u8; PATCH_SLOT_SIZE];
    buf[0] = SlotKind::FullRef as u8;
    file.write_all_at(&buf, off)?;
    Ok(())
}

/// Clear a slot to EMPTY (zeros).
pub fn write_empty_slot(file: &File, block_no: u64) -> Result<()> {
    let off = patch_offset(block_no);
    let buf = [0u8; PATCH_SLOT_SIZE];
    file.write_all_at(&buf, off)?;
    Ok(())
}

/// Create or open a `.full` file with validated header.
pub fn open_full(path: &Path) -> Result<File> {
    if !path.try_exists()? {
        create_full(path)?;
    }
    existing_full(path)
}

pub(super) fn existing_full(path: &Path) -> Result<File> {
    let mut file = OpenOptions::new().read(true).write(true).open(path)?;
    let mut hdr = [0u8; FULL_HEADER_SIZE as usize];
    if let Err(e) = file.read_exact(&mut hdr) {
        if e.kind() == io::ErrorKind::UnexpectedEof {
            return Err(Error::InvalidFullFile {
                reason: "short header".into(),
            }
            .into());
        }
        return Err(e.into());
    }
    validate_full_header(&hdr)?;
    Ok(file)
}

pub(super) fn validate_full_header(hdr: &[u8; FULL_HEADER_SIZE as usize]) -> Result<()> {
    if &hdr[..FULL_MAGIC.len()] != FULL_MAGIC {
        return Err(Error::InvalidFullFile {
            reason: "bad magic".into(),
        }
        .into());
    }
    let version = u16::from_le_bytes([hdr[8], hdr[9]]);
    if version != FULL_VERSION {
        return Err(Error::InvalidFullFile {
            reason: format!("unsupported version {version}"),
        }
        .into());
    }
    let page_size = u32::from_le_bytes([hdr[12], hdr[13], hdr[14], hdr[15]]);
    if page_size as usize != PAGE_SIZE {
        return Err(Error::InvalidFullFile {
            reason: format!("page_size {page_size} != {PAGE_SIZE}"),
        }
        .into());
    }
    Ok(())
}

/// Create a new `.full` file with header.
pub fn create_full(path: &Path) -> Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let mut file = OpenOptions::new()
        .create(true)
        .write(true)
        .read(true)
        .truncate(true)
        .open(path)?;

    #[cfg(test)]
    creation_tests::before_full_header();

    let mut header = vec![0u8; FULL_HEADER_SIZE as usize];
    header[..FULL_MAGIC.len()].copy_from_slice(FULL_MAGIC);
    header[8..10].copy_from_slice(&FULL_VERSION.to_le_bytes());
    header[12..16].copy_from_slice(&(PAGE_SIZE as u32).to_le_bytes());
    file.write_all(&header)?;
    file.flush()?;
    Ok(())
}

/// Read a FULL page from `.full`. Missing hole returns zero page.
pub fn read_full_page(file: &File, block_no: u64) -> Result<[u8; PAGE_SIZE]> {
    let mut buf = [0u8; PAGE_SIZE];
    read_full_page_into(file, block_no, &mut buf)?;
    Ok(buf)
}

pub(super) fn read_full_page_into(
    file: &File,
    block_no: u64,
    out: &mut [u8; PAGE_SIZE],
) -> Result<()> {
    match file.read_at(out, full_offset(block_no))? {
        0 => out.fill(0),
        PAGE_SIZE => (),
        _ => {
            return Err(Error::InvalidFullFile {
                reason: "short page".into(),
            }
            .into())
        }
    }
    Ok(())
}

/// Write a FULL page at deterministic offset.
pub fn write_full_page(file: &File, block_no: u64, page: &[u8]) -> Result<()> {
    if page.len() != PAGE_SIZE {
        return Err(Error::InvalidFullFile {
            reason: "page length mismatch".into(),
        }
        .into());
    }
    let off = full_offset(block_no);
    file.write_all_at(page, off)?;
    Ok(())
}

/// Try to shrink `.full` file if the removed block was the tail block.
///
/// Safe to call after converting FULL -> PATCH when we know the target block
/// was stored as FULL. If the file length equals exactly the end of this block,
/// remove only that page. The caller serializes this with other FULL writes.
pub fn shrink_full_tail(file: &File, block_no: u64) -> io::Result<()> {
    let meta = file.metadata()?;
    let expected_end = FULL_HEADER_SIZE + (block_no + 1) * PAGE_SIZE as u64;
    if meta.len() == expected_end {
        file.set_len(full_offset(block_no))?;
    }
    Ok(())
}

/// Punch a hole for a FULL block; ignored if unsupported.
pub fn punch_full_hole(file: &File, block_no: u64) -> io::Result<()> {
    let _env = env_lock().lock();
    if std::env::var("PBKFS_TEST_PUNCH_FAIL").is_ok() {
        return Err(io::Error::from_raw_os_error(libc::ENOTSUP));
    }
    let off = full_offset(block_no);
    let len = PAGE_SIZE as u64;
    #[allow(clippy::useless_conversion)]
    let res = unsafe {
        libc::fallocate(
            file.as_raw_fd(),
            libc::FALLOC_FL_PUNCH_HOLE | libc::FALLOC_FL_KEEP_SIZE,
            off as i64,
            len as i64,
        )
    };
    if res == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

/// Simple bitmap (2 bits per block).
#[derive(Debug, Default)]
pub struct BlockBitmap {
    bits: RwLock<Vec<u8>>,
    // Shared by writers to different blocks of this segment.
    lz4_ready: Mutex<bool>,
    // Serialize creation of both headers, even when descriptors are not retained.
    pub(super) open_writers: Mutex<()>,
}

impl BlockBitmap {
    pub(super) fn write_lz4_slot(&self, file: &File, block: u64, payload: &[u8]) -> Result<()> {
        // Persist the header before any writer can publish a kind-3 slot.
        // An interrupted upgrade can leave a valid v3 file with only v2 slots.
        {
            let mut ready = self.lz4_ready.lock();
            if !*ready {
                file.write_all_at(&PATCH_VERSION_LZ4.to_le_bytes(), PATCH_VERSION_OFFSET)?;
                file.sync_data()?;
                *ready = true;
            }
        }
        write_encoded_slot(file, block, SlotKind::PatchLz4, payload)
    }

    fn ensure(&self, block: u64) {
        let mut guard = self.bits.write();
        let idx = (block as usize) >> 2; // 4 entries per byte (2 bits each)
        if idx >= guard.len() {
            guard.resize(idx + 1, 0);
        }
    }

    pub fn get(&self, block: u64) -> u8 {
        let guard = self.bits.read();
        let idx = (block as usize) >> 2;
        if idx >= guard.len() {
            return 0;
        }
        let shift = ((block as usize) & 0b11) * 2;
        (guard[idx] >> shift) & 0b11
    }

    pub fn set(&self, block: u64, val: u8) {
        self.ensure(block);
        let mut guard = self.bits.write();
        let idx = (block as usize) >> 2;
        let shift = ((block as usize) & 0b11) * 2;
        let mask = !(0b11 << shift);
        guard[idx] = (guard[idx] & mask) | ((val & 0b11) << shift);
    }

    pub fn len_bytes(&self) -> usize {
        self.bits.read().len()
    }

    /// Return the highest block number with any non-empty entry.
    pub fn max_set_block(&self) -> Option<u64> {
        let guard = self.bits.read();
        for (byte_idx, byte) in guard.iter().enumerate().rev() {
            if *byte == 0 {
                continue;
            }
            for entry in (0..4).rev() {
                let shift = entry * 2;
                if ((*byte >> shift) & 0b11) != 0 {
                    return Some(byte_idx as u64 * 4 + entry as u64);
                }
            }
        }
        None
    }
}

// Hold the per-file lock, not the map lock, during validation. A failed load
// leaves an empty entry that the next caller can retry.
type BitmapEntry = Arc<Mutex<Option<Arc<BlockBitmap>>>>;

#[derive(Default, Debug)]
pub struct DeltaIndex {
    bitmaps: RwLock<HashMap<u64, BitmapEntry>>,
}

impl DeltaIndex {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn invalidate(&self, path: &Path) {
        self.bitmaps.write().remove(&hash_path(path));
    }

    fn entry(&self, path: &Path) -> BitmapEntry {
        let key = hash_path(path);
        if let Some(entry) = self.bitmaps.read().get(&key) {
            return Arc::clone(entry);
        }
        Arc::clone(self.bitmaps.write().entry(key).or_default())
    }

    pub fn get_or_load_bitmap(&self, patch_path: &Path) -> Result<Arc<BlockBitmap>> {
        let entry = self.entry(patch_path);
        let mut cached = entry.lock();
        if let Some(bm) = cached.as_ref() {
            return Ok(Arc::clone(bm));
        }
        let loaded = Arc::new(load_bitmap_from_patch(patch_path)?);
        *cached = Some(Arc::clone(&loaded));
        Ok(loaded)
    }

    pub fn is_cached(&self, patch_path: &Path) -> bool {
        let entry = self.bitmaps.read().get(&hash_path(patch_path)).cloned();
        entry.is_some_and(|entry| entry.lock().is_some())
    }

    /// Return a cached bitmap if present, otherwise create and cache an empty one.
    pub fn get_or_create_empty(&self, patch_path: &Path) -> Arc<BlockBitmap> {
        Arc::clone(
            self.entry(patch_path)
                .lock()
                .get_or_insert_with(Arc::default),
        )
    }
}

pub fn hash_path(path: &Path) -> u64 {
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    path.hash(&mut hasher);
    hasher.finish()
}

/// Build bitmap by scanning all slots in `.patch`.
pub fn load_bitmap_from_patch(path: &Path) -> Result<BlockBitmap> {
    #[cfg(test)]
    creation_tests::before_bitmap();
    let full_path = path.with_extension("full");
    let has_full = full_path.try_exists()?;
    if !path.try_exists()? {
        if has_full {
            return Err(Error::InvalidPatchFile {
                reason: "found .full without .patch".into(),
            }
            .into());
        }
        return Ok(BlockBitmap::default());
    }

    let (file, version) = open_versioned_patch(path)?;
    let patch_bytes = file
        .metadata()?
        .len()
        .checked_sub(PATCH_SLOT_SIZE as u64)
        .ok_or_else(|| Error::InvalidPatchFile {
            reason: "patch file shorter than header".into(),
        })?;
    if patch_bytes % PATCH_SLOT_SIZE as u64 != 0 {
        return Err(Error::InvalidPatchFile {
            reason: "short slot".into(),
        }
        .into());
    }
    let bm = BlockBitmap {
        lz4_ready: Mutex::new(version == PATCH_VERSION_LZ4),
        ..BlockBitmap::default()
    };
    const BATCH: usize = 256 * 1024;
    let mut buf = vec![0; patch_bytes.min(BATCH as u64) as usize];
    let mut offset = 0u64;
    while offset < patch_bytes {
        let n = (patch_bytes - offset).min(BATCH as u64) as usize;
        file.read_exact_at(&mut buf[..n], PATCH_SLOT_SIZE as u64 + offset)?;
        let start = offset / PATCH_SLOT_SIZE as u64;
        for (i, slot) in buf[..n].as_chunks::<PATCH_SLOT_SIZE>().0.iter().enumerate() {
            let block = start + i as u64;
            validate_lz4_header(slot, block)?;
            match slot[0] {
                0 => {}
                1 => bm.set(block, 0b10),
                3 => {
                    require_lz4_version(version, block)?;
                    bm.set(block, 0b10);
                }
                2 if has_full => bm.set(block, 0b01),
                2 => {
                    return Err(Error::InvalidPatchFile {
                        reason: format!("full file missing for block {block}"),
                    }
                    .into())
                }
                other => {
                    return Err(Error::InvalidPatchFile {
                        reason: format!("unknown slot kind {other} at block {block}"),
                    }
                    .into())
                }
            }
        }
        offset += n as u64;
    }

    if has_full {
        let full = open_full(&full_path)?;
        let bytes = full
            .metadata()?
            .len()
            .checked_sub(FULL_HEADER_SIZE)
            .ok_or_else(|| Error::InvalidFullFile {
                reason: "full file shorter than header".into(),
            })?;
        if bytes % PAGE_SIZE as u64 != 0 {
            return Err(Error::InvalidFullFile {
                reason: "short page".into(),
            }
            .into());
        }
        buf.resize(bytes.min(BATCH as u64) as usize, 0);
        let mut offset = 0u64;
        while offset < bytes {
            let n = (bytes - offset).min(BATCH as u64) as usize;
            full.read_exact_at(&mut buf[..n], FULL_HEADER_SIZE + offset)?;
            let start = offset / PAGE_SIZE as u64;
            for (i, page) in buf[..n].as_chunks::<PAGE_SIZE>().0.iter().enumerate() {
                let blk = start + i as u64;
                if bm.get(blk) != 0b01 && *page != [0u8; PAGE_SIZE] {
                    return Err(Error::InvalidPatchFile {
                        reason: format!("full file has block {blk} without FULL_REF slot"),
                    }
                    .into());
                }
            }
            offset += n as u64;
        }
    }

    Ok(bm)
}

#[cfg(test)]
#[path = "../../tests/unit/fs_delta_creation_tests.rs"]
mod creation_tests;
