use super::{BlockIndex, BlockIndexEntry, HeaderMap};
use flate2::{write::ZlibEncoder, Compression};
use std::{fs, io::Write};
use tempfile::tempdir;

// Exercise the real decoder and CRC check, including the trailing stream offset.
fn read_map(records: &[(u32, u32)]) -> crate::Result<BlockIndex> {
    let dir = tempdir()?;
    let root = dir.path().join("database");
    fs::create_dir(&root)?;
    let src = root.join("12345");
    fs::File::create(&src)?.set_len(records.last().unwrap().1 as u64)?;
    let mut raw = Vec::new();
    for &(block, offset) in records {
        raw.extend([0; 8]);
        raw.extend(block.to_le_bytes());
        raw.extend(offset.to_le_bytes());
        raw.extend([0; 8]);
    }
    let mut encoder = ZlibEncoder::new(Vec::new(), Compression::fast());
    encoder.write_all(&raw)?;
    let compressed = encoder.finish()?;
    let map = HeaderMap {
        count: records.len() - 1,
        offset: 0,
        size: compressed.len(),
        crc: crate::fs::crc32c(&raw),
    };
    fs::write(dir.path().join("page_header_map"), compressed)?;
    map.read(&root, &src, 8192, None)
}

#[test]
fn dense_map_retains_only_positions_and_excludes_sentinel() -> crate::Result<()> {
    let index = read_map(&[(0, 0), (1, 9), (2, 8209), (0, 8234)])?;
    let BlockIndex::Dense(pos) = &index else {
        panic!("expected dense index")
    };
    assert_eq!(std::mem::size_of_val(&**pos), 4 * 4);
    assert_eq!(index.last_block(), Some(2));
    assert_eq!(index.positions(1, u32::MAX), 1..3);
    assert_eq!(index.positions(3, u32::MAX), 3..3);
    assert!(index.find(3).is_none());
    assert!(index.find(u32::MAX).is_none());
    for (block, offset, size) in [(0, 8, 1), (1, 17, 8192), (2, 8217, 17)] {
        let entry = index.find(block).unwrap();
        assert_eq!(
            (entry.block, entry.offset, entry.compressed_size),
            (block, offset, size)
        );
    }
    Ok(())
}

#[test]
fn sparse_map_preserves_leading_and_internal_holes() -> crate::Result<()> {
    for first in [0, 1] {
        let index = read_map(&[(first, 0), (3, 15), (0, 25)])?;
        assert!(matches!(index, BlockIndex::Sparse(_)));
        assert_eq!(index.find(0).is_some(), first == 0);
        assert!(index.find(2).is_none());
        assert_eq!(index.positions(2, 2), 1..1);
        assert_eq!(index.positions(2, 3), 1..2);
        assert_eq!(index.last_block(), Some(3));
        let last = index.find(3).unwrap();
        assert_eq!((last.offset, last.compressed_size), (23, 2));
    }
    Ok(())
}

#[test]
fn legacy_offsets_are_not_narrowed_to_map_width() {
    let offset = u32::MAX as u64 + 1;
    let index = BlockIndex::Legacy(vec![BlockIndexEntry {
        block: 0,
        offset,
        compressed_size: 42,
    }]);
    assert!(!index.mapped());
    assert_eq!(index.find(0).unwrap().offset, offset);
    assert_eq!(BlockIndex::Legacy(vec![]).last_block(), None);
}
