use super::super::chain_tests::{fixture, refresh};
use super::*;
use std::fs::File;
use std::io::Write;

const B: usize = 8192;
const SEG: u32 = 131072;
const REL: &str = "base/5/42";
const INC: &str = "base/5/INCREMENTAL.42";

fn pages(values: &[u8]) -> Vec<u8> {
    let mut data = Vec::with_capacity(values.len() * B);
    for &value in values {
        data.extend_from_slice(&[value; B]);
    }
    data
}

fn increment(path: &Path, limit: u32, blocks: &[(u32, u8)]) {
    let mut file = File::create(path).unwrap();
    for word in [0xd3ae1f0d, blocks.len() as u32, limit] {
        file.write_all(&word.to_le_bytes()).unwrap();
    }
    for (block, _) in blocks {
        file.write_all(&block.to_le_bytes()).unwrap();
    }
    if !blocks.is_empty() {
        let header = (12 + 4 * blocks.len()).div_ceil(B) * B;
        file.set_len((header + blocks.len() * B) as u64).unwrap();
        for (i, (_, value)) in blocks.iter().enumerate() {
            if *value != 0 {
                file.write_all_at(&[*value; B], (header + i * B) as u64)
                    .unwrap();
            }
        }
    }
}

fn source(roots: &[PathBuf]) -> Result<Source> {
    refresh(roots);
    Source::new(Chain::load(roots).unwrap())
}

fn read(s: &Source, name: &str, start: usize, count: usize) -> Vec<u8> {
    s.read_range(Path::new(name), start as u64, count)
        .unwrap()
        .unwrap()
}

#[test]
fn only_last_names_including_directories_and_streamed_wal() {
    let (_tmp, roots) = fixture(2);
    fs::create_dir(roots[0].join("gone")).unwrap();
    fs::write(roots[0].join("base/5/99"), []).unwrap();
    fs::write(roots[0].join(REL), pages(b"AB")).unwrap();
    fs::create_dir(roots[1].join("empty")).unwrap();
    fs::write(roots[1].join("INCREMENTAL.config"), b"file").unwrap();
    fs::write(roots[1].join("base/5/42_fsm"), []).unwrap();
    increment(&roots[1].join(INC), 2, &[]);
    let s = source(&roots).unwrap();
    assert_eq!(s.chain().roots(), roots);
    assert_eq!(s.chain().identity().len(), 2);
    let root = Path::new("");
    assert!(s.metadata(root).unwrap().unwrap().is_dir());
    assert!(s.children(root).unwrap().contains(&"empty".to_owned()));
    assert!(s.children(Path::new("empty")).unwrap().is_empty());
    assert_eq!(s.children(Path::new("base/5")).unwrap(), ["42", "42_fsm"]);
    assert_eq!(
        s.children(Path::new("pg_wal")).unwrap(),
        ["000000010000000000000002", "archive_status"]
    );
    assert_eq!(s.len(Path::new(REL)), Some(16384));
    assert_eq!(s.metadata(Path::new(REL)).unwrap().unwrap().len(), 12);
    assert_eq!(s.len(Path::new("base/5/42_fsm")), Some(0));
    assert!(s.plain_path(Path::new(REL)).is_none());
    assert!(s.plain_path(root).is_none());
    assert!(s.read_range(root, 0, 1).is_err());
    assert!(s.children(Path::new(REL)).is_err());
    for name in [
        INC,
        "backup_manifest",
        "gone",
        "base/5/99",
        "pg_wal/000000010000000000000001",
        "../PG_VERSION",
    ] {
        let rel = Path::new(name);
        assert!(s.metadata(rel).unwrap().is_none());
        assert!(s.len(rel).is_none());
        assert!(s.plain_path(rel).is_none());
        assert_eq!(s.read_range(rel, 0, 0).unwrap(), None);
    }
    let plain = Path::new("INCREMENTAL.config");
    assert_eq!(s.plain_path(plain), Some(roots[1].join(plain)));
    assert_eq!(read(&s, "INCREMENTAL.config", 1, usize::MAX), b"ile");
    assert_eq!(read(&s, REL, 0, usize::MAX), pages(b"AB"));
}

#[test]
fn label_loses_only_incremental_parent_lines_even_for_partial_reads() {
    let (_tmp, roots) = fixture(2);
    for count in 1..=2 {
        let s = source(&roots[..count]).unwrap();
        let original = fs::read_to_string(roots[count - 1].join(LABEL)).unwrap();
        let expected = original
            .split("INCREMENTAL FROM LSN:")
            .next()
            .unwrap()
            .as_bytes();
        let name = Path::new(LABEL);
        assert_eq!(
            s.metadata(name).unwrap().unwrap().len(),
            original.len() as u64
        );
        assert_eq!(s.len(name), Some(expected.len() as u64));
        assert!(s.plain_path(name).is_none());
        assert_eq!(read(&s, LABEL, 0, usize::MAX), expected);
        assert_eq!(read(&s, LABEL, 13, 19), expected[13..32]);
        assert!(read(&s, LABEL, expected.len(), 7).is_empty());
    }
}

#[test]
fn newest_limit_only_and_latest_match_across_mixed_runs() {
    let (_tmp, roots) = fixture(3);
    fs::write(roots[0].join(REL), pages(b"abcdefghij")).unwrap();
    increment(
        &roots[1].join(INC),
        2,
        &[(0, b'A'), (1, b'B'), (4, b'E'), (7, b'H')],
    );
    increment(&roots[2].join(INC), 6, &[(1, b'X'), (2, b'Y'), (9, b'Z')]);
    let s = source(&roots).unwrap();
    // d and f survive the old limit of two. The old H is above the
    // newest limit and must be ignored even though it was explicitly saved.
    let expected = pages(b"AXYdEf\0\0\0Z");
    assert_eq!(s.len(Path::new(REL)), Some(expected.len() as u64));
    for (offset, size) in [
        (0, usize::MAX),
        (0, 0),
        (59, B * 9 + 10),
        (2 * B - 3, B + 7),
        (3 * B + 15, B * 4),
        (7 * B, 3),
        (9 * B + 7, 2 * B),
        (10 * B, 100),
    ] {
        assert_eq!(
            read(&s, REL, offset, size),
            expected[offset..offset.saturating_add(size).min(expected.len())]
        );
    }
    assert_eq!(
        s.read_range(Path::new(REL), u64::MAX, usize::MAX).unwrap(),
        Some(Vec::new())
    );
}

#[test]
fn empty_map_truncate_regrow_and_fresh_full_file_reset_ancestry() {
    let (_tmp, roots) = fixture(3);
    fs::write(roots[0].join(REL), pages(b"abc")).unwrap();
    increment(&roots[1].join(INC), 1, &[]);
    increment(&roots[2].join(INC), 4, &[]);
    assert_eq!(
        read(&source(&roots[..2]).unwrap(), REL, 0, 3 * B),
        pages(b"a")
    );
    assert_eq!(
        read(&source(&roots).unwrap(), REL, 0, 5 * B),
        pages(b"abc\0")
    );
    fs::remove_file(roots[1].join(INC)).unwrap();
    fs::write(roots[1].join(REL), pages(b"n")).unwrap();
    assert_eq!(
        read(&source(&roots).unwrap(), REL, 0, 5 * B),
        pages(b"n\0\0\0")
    );
    increment(&roots[2].join(INC), 0, &[]);
    assert!(read(&source(&roots).unwrap(), REL, 0, 1).is_empty());
}

#[test]
fn vm_global_and_local_segment_block_numbers() {
    let (_tmp, roots) = fixture(2);
    let end = (SEG as usize - 1) * B;
    for name in ["global/100", "base/5/100_vm", "base/5/100_vm.1"] {
        fs::write(roots[0].join(name), pages(b"a")).unwrap();
        increment(
            &roots[1].join(container(Path::new(name))),
            SEG,
            &[(0, b'x'), (SEG - 1, b'y')],
        );
    }
    let s = source(&roots).unwrap();
    for name in ["global/100", "base/5/100_vm", "base/5/100_vm.1"] {
        assert_eq!(s.len(Path::new(name)), Some(1 << 30));
        assert_eq!(read(&s, name, 0, 2), b"xx");
        assert_eq!(read(&s, name, end - 1, 3), b"\0yy");
        assert_eq!(read(&s, name, end + B - 2, 100), b"yy");
    }
}

#[test]
fn header_crosses_page_at_2046_entries() {
    let (_tmp, roots) = fixture(2);
    fs::write(roots[0].join(REL), []).unwrap();
    for n in [2045, 2046] {
        let mut blocks: Vec<_> = (0..n).map(|b| (b, 0)).collect();
        blocks.last_mut().unwrap().1 = 77;
        increment(&roots[1].join(INC), 1, &blocks);
        let s = source(&roots).unwrap();
        assert_eq!(read(&s, REL, n as usize * B - 2, 4), [77, 77]);
    }
}

#[test]
fn reject_missing_parent_conflicting_names_and_invalid_old_layers() {
    let (_tmp, roots) = fixture(3);
    fs::write(roots[0].join(REL), pages(b"a")).unwrap();
    increment(&roots[2].join(INC), 1, &[]);
    assert!(source(&roots).is_err()); // gap before I2
    increment(&roots[1].join(INC), 1, &[]);
    fs::write(roots[1].join(REL), []).unwrap();
    assert!(source(&roots).is_err());
    fs::remove_file(roots[1].join(REL)).unwrap();
    fs::create_dir(roots[2].join(REL)).unwrap();
    assert!(source(&roots).is_err());
    fs::remove_dir(roots[2].join(REL)).unwrap();
    fs::write(roots[0].join(REL), b"unaligned").unwrap();
    assert!(source(&roots).is_err());
    fs::remove_file(roots[0].join(REL)).unwrap();
    increment(&roots[0].join(INC), 0, &[]);
    assert!(source(&roots).is_err()); // no plain ancestor
    fs::remove_file(roots[0].join(INC)).unwrap();
    fs::write(roots[0].join(REL), []).unwrap();
    fs::remove_file(roots[2].join(INC)).unwrap();
    fs::write(roots[1].join(INC), [0; 12]).unwrap();
    assert!(source(&roots).is_err()); // even though absent in I2
    fs::remove_file(roots[1].join(INC)).unwrap();
    fs::write(roots[2].join("global/INCREMENTAL.config"), []).unwrap();
    assert!(source(&roots).is_err());
}

#[test]
fn reject_invalid_header_length_padding_order_and_bounds() {
    let (_tmp, roots) = fixture(2);
    fs::write(roots[0].join(REL), []).unwrap();
    let path = roots[1].join(INC);
    for blocks in [[1, 1], [3, 2], [0, SEG]] {
        increment(&path, 0, &[(blocks[0], 1), (blocks[1], 2)]);
        assert!(source(&roots).is_err());
    }
    for (offset, value) in [(0, 0u32), (4, SEG + 1), (8, SEG + 1), (16, 1)] {
        increment(&path, 1, &[(0, 1)]);
        File::options()
            .write(true)
            .open(&path)
            .unwrap()
            .write_all_at(&value.to_le_bytes(), offset)
            .unwrap();
        assert!(source(&roots).is_err());
    }
    for length in [0, 11, 12, B * 2 - 1, B * 2 + 1] {
        increment(&path, 1, &[(0, 1)]);
        File::options()
            .write(true)
            .open(&path)
            .unwrap()
            .set_len(length as u64)
            .unwrap();
        assert!(source(&roots).is_err());
    }
}

#[test]
fn failed_reads_never_turn_into_zeros_older_pages_or_missing_entries() {
    let (_tmp, roots) = fixture(3);
    fs::write(roots[0].join(REL), pages(b"abc")).unwrap();
    increment(&roots[1].join(INC), 3, &[(1, 7), (2, 8)]);
    increment(&roots[2].join(INC), 3, &[(2, 9)]);
    let s = source(&roots).unwrap();
    File::options()
        .write(true)
        .open(roots[2].join(INC))
        .unwrap()
        .set_len(B as u64 + 100)
        .unwrap();
    let rel = Path::new(REL);
    assert!(s.read_range(rel, 0, 3 * B).is_err());
    assert_eq!(read(&s, REL, B, 1), [7]);
    fs::remove_file(roots[1].join(INC)).unwrap();
    assert!(s.read_range(rel, B as u64, 1).is_err());
    fs::remove_file(roots[0].join(REL)).unwrap();
    assert!(s.read_range(rel, 0, 1).is_err());
    fs::remove_file(roots[2].join(INC)).unwrap();
    assert!(s.metadata(rel).is_err());
    fs::write(roots[2].join("PG_VERSION"), []).unwrap();
    assert!(s.read_range(Path::new("PG_VERSION"), 0, 3).is_err());
}
