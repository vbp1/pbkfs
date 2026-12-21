use super::*;
use crate::storage::Storage;
use anyhow::Result;
use std::{fs, io::Write};
use tempfile::tempdir;

#[derive(Debug)]
struct Restricted(Vec<u8>, AtomicU64);
impl Storage for Restricted {
    fn size(&self) -> io::Result<u64> {
        Ok(self.0.len() as u64)
    }
    fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize> {
        assert!(offset > 0, "read from stream start");
        self.1.fetch_min(offset, Ordering::Relaxed);
        (&self.0[offset as usize..]).read(buf)
    }
}
fn encode(codec: Codec, input: &[u8]) -> Result<Vec<u8>> {
    Ok(match codec {
        Codec::Gzip => {
            let mut out = Vec::new();
            for member in input.chunks(7 << 20) {
                let mut e = flate2::GzBuilder::new()
                    .filename("pgdata")
                    .write(&mut out, flate2::Compression::fast());
                e.write_all(member)?;
                e.finish()?;
            }
            out
        }
        Codec::Lz4 => {
            use lz4_flex::frame::{BlockMode, BlockSize, FrameEncoder, FrameInfo};
            let mut e = FrameEncoder::with_frame_info(
                FrameInfo::new()
                    .block_size(BlockSize::Max256KB)
                    .block_mode(BlockMode::Linked)
                    .block_checksums(true)
                    .content_checksum(true)
                    .content_size(Some(input.len() as u64)),
                Vec::new(),
            );
            e.write_all(input)?;
            e.finish()?
        }
        Codec::Zstd => zstd::stream::encode_all(input, 1)?,
    })
}
fn restart(codec: Codec) -> Result<()> {
    let tmp = tempdir()?;
    let dir = tmp.path();
    let mut x = 1u32;
    let data: Vec<u8> = (0..(39 << 20))
        .map(|i| {
            x ^= x << 13;
            x ^= x >> 17;
            x ^= x << 5;
            if i % 31 < 4 {
                x as u8
            } else {
                (i % 133) as u8
            }
        })
        .collect();
    let bytes = encode(codec, &data)?;
    let len = bytes.len() as u64;
    let cap = 64 * M;
    let build = Queue::new(dir, cap, false)?;
    let index = Index::new("a", len, codec, &build);
    for (i, c) in bytes.chunks(M as usize).enumerate() {
        index.offer(i as u64 * M, Arc::new(c.to_vec()))?;
    }
    assert_eq!(fs::read_dir(dir)?.count(), 0, "unbound diff changed");
    let path = dir.join(index.name());
    index.activate()?;
    build.finish()?;
    assert!(path.metadata()?.len() < cap);
    drop(index);
    drop(build);
    let queue = Queue::new(dir, cap, true)?;
    let index = Index::new("a", len, codec, &queue);
    assert!(index.restore(&path, true)?);
    index.activate()?;
    let file = Arc::new(Restricted(bytes, AtomicU64::new(u64::MAX)));
    let storage: Arc<dyn Storage> = file.clone();
    let mut out = Vec::new();
    let mut count = 0;
    let mut reader = None;
    for page in 0..data.len() as u64 / PAGE {
        if !reader.as_ref().is_some_and(|r: &Resume| r.covers(page)) {
            // Independently restore every checkpoint, not just the first one.
            reader = index.lookup(page, 0, &storage, None)?;
        }
        assert!(count == 0 || reader.is_some(), "gap at page {page}");
        if let Some(r) = &mut reader {
            r.read(page, &mut out)?;
            assert_eq!(
                out.as_slice(),
                &data[(page * PAGE) as usize..][..PAGE as usize]
            );
            count += 1;
        }
    }
    assert!(count >= 70, "only {count} indexed pages");
    let last = data.len() as u64 / PAGE - 1;
    file.1.store(u64::MAX, Ordering::Relaxed);
    index
        .lookup(last, 0, &storage, None)?
        .expect("last page")
        .read(last, &mut out)?;
    assert!(file.1.load(Ordering::Relaxed) > len / 2);
    let mut disk = fs::read(&path)?;
    *disk.last_mut().unwrap() ^= 1;
    fs::write(&path, &disk)?;
    assert!(index.lookup(last, 0, &storage, None).is_err());
    let other = Index::new("a", len, codec, &queue);
    assert!(other.restore(&path, true).is_err());
    *disk.last_mut().unwrap() ^= 1;
    fs::write(&path, &disk)?;
    let small = Queue::new(dir, 128, true)?;
    assert!(!Index::new("a", len, codec, &small).restore(&path, true)?);
    assert!(Index::new("b", len, codec, &queue)
        .restore(&path, true)
        .is_err());
    disk.pop();
    fs::write(&path, &disk)?;
    assert!(Index::new("a", len, codec, &queue)
        .restore(&path, true)
        .is_err());
    Ok(())
}
#[test]
fn restart_gzip_members() -> Result<()> {
    restart(Codec::Gzip)
}
#[test]
fn restart_lz4_linked() -> Result<()> {
    restart(Codec::Lz4)
}
#[test]
fn restart_zstandard() -> Result<()> {
    restart(Codec::Zstd)
}

#[test]
fn linked_interval_skips_cached_page_without_refetching_block() -> Result<()> {
    use lz4_flex::frame::{BlockSize, FrameEncoder, FrameInfo};
    let mut encoder =
        FrameEncoder::with_frame_info(FrameInfo::new().block_size(BlockSize::Max4MB), Vec::new());
    // Force 4 MiB blocks starting one byte after a page boundary.
    encoder.write_all(&[0])?;
    encoder.flush()?;
    for value in 1..=3 {
        encoder.write_all(&vec![value; 4 * M as usize])?;
    }
    let bytes = encoder.finish()?;
    let tmp = tempdir()?;
    let q = Queue::new(tmp.path(), M, false)?;
    let idx = Index::new("unaligned", bytes.len() as u64, Codec::Lz4, &q);
    idx.offer(0, Arc::new(bytes.clone()))?;
    idx.activate()?;
    q.finish()?;
    let file = Arc::new(Restricted(bytes, AtomicU64::new(u64::MAX)));
    let storage: Arc<dyn Storage> = file.clone();
    let mut out = Vec::new();
    let mut reader = idx.lookup(32, 0, &storage, None)?.unwrap();
    reader.read(32, &mut out)?;
    assert_eq!(out[0], 2);
    assert_eq!(out[1], 3);
    assert!(!reader.covers(33));
    // The FIFO satisfied 33; only 34 reaches the decoder.
    file.1.store(u64::MAX, Ordering::Relaxed);
    idx.lookup(34, 0, &storage, Some(reader))?
        .unwrap()
        .read(34, &mut out)?;
    assert_eq!(out, vec![3; PAGE as usize]);
    assert_eq!(file.1.load(Ordering::Relaxed), u64::MAX);
    Ok(())
}

#[test]
fn preflight_stages_records_without_a_directory() -> Result<()> {
    let dir = tempdir()?;
    let path = dir.path().join("not-created");
    let q = Queue::new(&path, M, false)?;
    let index = Index::new("a", M, Codec::Gzip, &q);
    let p = Point {
        physical: 32,
        logical: PAGE,
        state: vec![0; 32770],
    };
    assert!(index.records.append(&p, &[[1; 32]])?);
    assert!(!path.try_exists()?);
    assert!(index.has_points());
    fs::create_dir(&path)?;
    index.activate()?;
    q.finish()?;
    assert!(path.join(index.name()).is_file());
    let next = Queue::new(&path, M, true)?;
    let restored = Index::new("a", M, Codec::Gzip, &next);
    assert!(restored.restore(&path.join(index.name()), true)?);
    assert_eq!(restored.records.end(), 2);
    Ok(())
}

#[test]
fn oversized_unpacked_state_and_cancelled_staging_never_publish() -> Result<()> {
    let tmp = tempdir()?;
    let q = Queue::new(tmp.path(), M, false)?;
    let idx = Index::new("stream", M, Codec::Zstd, &q);
    let mut point = Point {
        physical: 32,
        logical: PAGE,
        state: vec![0; MAX_STATE as usize + 1],
    };
    assert!(!idx.records.append(&point, &[[0; 32]])?);
    point.state.truncate(128);
    assert!(idx.records.append(&point, &[[0; 32]])?);
    assert!(idx.records.activate());
    q.cancel()?;
    idx.records.flush()?;
    assert_eq!(fs::read_dir(tmp.path())?.count(), 0);
    Ok(())
}

#[test]
fn lookahead_pressure_is_not_a_bad_frame() -> Result<()> {
    let dir = tempdir()?;
    let mut encoder = lz4_flex::frame::FrameEncoder::new(Vec::new());
    encoder.write_all(&[1; 1024])?;
    let mut bytes = encoder.finish()?;
    bytes.truncate(bytes.len() - 4);
    bytes.extend_from_slice(&0x80000000_u32.to_le_bytes().repeat(2_100_000));
    bytes.extend_from_slice(&0u32.to_le_bytes());
    let q = Queue::new(dir.path(), M, false)?;
    let index = Index::new("long", bytes.len() as u64, Codec::Lz4, &q);
    for (i, c) in bytes.chunks(M as usize).enumerate() {
        index.offer(i as u64 * M, Arc::new(c.to_vec()))?;
    }
    q.finish()?;
    assert!(!index.has_points());
    Ok(())
}
