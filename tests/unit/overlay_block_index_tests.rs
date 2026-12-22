use super::{BlockIndex, BlockIndexEntry, HeaderMap};
use crate::backup::metadata::CompressionAlgorithm;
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

fn check_mapped_pages(
    codec: CompressionAlgorithm,
    encode: impl Fn(&[u8]) -> crate::Result<Vec<u8>>,
) -> crate::Result<()> {
    use crate::backup::metadata::BackupMode;
    use crate::fs::overlay::{Layer, Overlay};
    let dir = tempdir()?;
    let root = dir.path().join("database");
    let rel = "base/1/12345";
    fs::create_dir_all(root.join("base/1"))?;
    let mut stream = Vec::new();
    let mut raw = Vec::new();
    let page = vec![67; 8192];
    let compressed = encode(&page)?;
    let mut truncated = compressed.clone();
    truncated.pop();
    let mut trailing = compressed.clone();
    trailing.push(1);
    let records = [
        compressed,
        vec![68; 8192],
        encode(&page[..8191])?,
        truncated,
        encode(&[69; 8193])?,
        trailing,
        encode(&[70; 8192])?,
        Vec::new(), // map sentinel
    ];
    let count = (records.len() - 1).to_string();
    for (block, data) in records.into_iter().enumerate() {
        let id = if data.is_empty() { 0 } else { block as u32 };
        raw.extend([0; 8]);
        raw.extend(id.to_le_bytes());
        raw.extend((stream.len() as u32).to_le_bytes());
        raw.extend([0; 8]);
        if !data.is_empty() {
            stream.extend(id.to_le_bytes());
            stream.extend((data.len() as i32).to_le_bytes());
            stream.extend(data);
        }
    }
    fs::write(root.join(rel), stream)?;
    let mut encoder = ZlibEncoder::new(Vec::new(), Compression::fast());
    encoder.write_all(&raw)?;
    let map = encoder.finish()?;
    fs::write(dir.path().join("page_header_map"), &map)?;
    let meta = serde_json::json!({"path":rel,"is_datafile":"1","n_blocks":count,"n_headers":count,"hdr_off":"0","hdr_size":map.len().to_string(),"hdr_crc":crate::fs::crc32c(&raw).to_string()});
    fs::write(dir.path().join("backup_content.control"), meta.to_string())?;
    let view = Overlay::new_with_layers(
        dir.path(),
        dir.path().join("diff"),
        vec![Layer {
            root,
            compression: Some(codec),
            incremental: false,
            backup_mode: BackupMode::Full,
        }],
    )?;
    let expected = [page, vec![68; 8192]].concat();
    assert_eq!(view.read_range(rel, 0, 16384)?.unwrap(), expected);
    assert_eq!(view.read_range(rel, 3, 16380)?.unwrap(), expected[3..16383]);
    let err = view.read_range(rel, 16384, 8192).unwrap_err();
    assert!(
        matches!(
            err.root_cause().downcast_ref::<crate::Error>(),
            Some(crate::Error::InvalidIncrementalPageSize {
                block: 2,
                expected: 8192,
                actual: 8191,
                ..
            })
        ),
        "{err:#}"
    );
    for block in 3..=5 {
        assert!(
            view.read_range(rel, block * 8192, 8192).is_err(),
            "block {block}"
        );
        // A failed decode must not leak partial output or state into the next page.
        assert_eq!(
            view.read_range(rel, 6 * 8192, 8192)?.unwrap(),
            vec![70; 8192]
        );
    }
    Ok(())
}

#[test]
fn mapped_lz4_validates_decoded_length_and_keeps_partial_edges() -> crate::Result<()> {
    check_mapped_pages(CompressionAlgorithm::Lz4, |page| {
        Ok(lz4_flex::block::compress(page))
    })
}

#[test]
fn mapped_zlib_validates_records_and_resets_after_errors() -> crate::Result<()> {
    check_mapped_pages(CompressionAlgorithm::Zlib, |page| {
        let mut encoder = ZlibEncoder::new(Vec::new(), Compression::fast());
        encoder.write_all(page)?;
        Ok(encoder.finish()?)
    })
}

#[test]
fn mapped_zstd_validates_records_and_resets_after_errors() -> crate::Result<()> {
    check_mapped_pages(CompressionAlgorithm::Zstd, |page| {
        Ok(zstd::stream::encode_all(page, 1)?)
    })
}
