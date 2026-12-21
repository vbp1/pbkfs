use super::*;
use std::path::Path;

fn checksum(mut h: Header) -> Header {
    h[148..156].fill(b' ');
    let sum: u32 = h.iter().map(|&b| u32::from(b)).sum();
    h[148..156].copy_from_slice(format!("{sum:07o} ").as_bytes());
    h
}

fn header(name: &[u8], kind: u8, size: u64) -> Header {
    let mut h = ZERO;
    h[..name.len()].copy_from_slice(name);
    h[100..108].copy_from_slice(if kind == b'5' {
        b"0000700 "
    } else {
        b"0000600 "
    });
    h[108..124].copy_from_slice(b"0000000 0000000 ");
    if size < 1 << 33 {
        h[124..136].copy_from_slice(format!("{size:011o} ").as_bytes());
    } else {
        h[124] = 0x80;
        h[128..136].copy_from_slice(&size.to_be_bytes());
    }
    h[136..148].copy_from_slice(b"14524770400 ");
    h[156] = kind;
    h[257..265].copy_from_slice(b"ustar\x0000");
    h[265..273].copy_from_slice(b"postgres");
    h[297..305].copy_from_slice(b"postgres");
    h[329..345].copy_from_slice(b"0000000 0000000 ");
    checksum(h)
}

// Supply only the expected reads: touching data, padding or a stream's tail fails.
fn index(blocks: &[(u64, Header)], len: Option<u64>) -> Result<Vec<Member>> {
    let mut blocks = blocks.iter();
    let members = scan(
        |pos, buf| {
            let (expected, data) = blocks.next().expect("unexpected tar read");
            assert_eq!(pos, *expected);
            buf.copy_from_slice(data);
            Ok(())
        },
        len,
    )?;
    assert!(blocks.next().is_none());
    Ok(members)
}

fn reject(h: Header) {
    assert!(index(&[(0, h)], None).is_err());
}

#[test]
fn reads_only_headers_and_returns_data_offsets() {
    let blocks = [
        (0, header(b"base/", b'5', 0)),
        (512, header("base/данные".as_bytes(), b'0', 513)),
        (2048, header(b"backup_label", b'0', 512)),
        (3072, header(b"standby.signal", b'0', 0)),
        (3584, ZERO),
        (4096, ZERO),
    ];
    for len in [None, Some(4608)] {
        let entries = index(&blocks, len).unwrap();
        assert_eq!(entries.len(), 4);
        let dir = &entries[0];
        assert_eq!(dir.path, Path::new("base"));
        assert!(dir.directory);
        assert_eq!((dir.offset, dir.size, dir.mode), (512, 0, 0o700));
        let file = &entries[1];
        assert_eq!(file.path, Path::new("base/данные"));
        assert!(!file.directory);
        assert_eq!((file.offset, file.size, file.mode), (1024, 513, 0o600));
        assert_eq!(file.mtime, 0o14524770400);
        assert_eq!(entries[2].offset, 2560);
        assert_eq!(entries[3].offset, 3584);
    }
}

#[test]
fn normalizes_the_two_server_generated_wal_directories() {
    let blocks = [
        (0, header(b"./pg_wal/archive_status/", b'5', 0)),
        (512, header(b"./pg_wal/summaries/", b'5', 0)),
        (1024, ZERO),
        (1536, ZERO),
    ];
    let entries = index(&blocks, Some(2048)).unwrap();
    assert_eq!(entries[0].path, Path::new("pg_wal/archive_status"));
    assert_eq!(entries[1].path, Path::new("pg_wal/summaries"));
}

#[test]
fn streamed_wal_and_renamed_timeline_history() {
    let wal = b"000000010000000000000002";
    let end = 1536 + (1 << 24);
    let blocks = [
        (0, header(wal, b'0', 1 << 24)),
        (end - 1024, header(b"0000000A.history\0tmp", b'0', 42)),
        (end, ZERO),
        (end + 512, ZERO),
    ];
    let entries = index(&blocks, None).unwrap();
    assert_eq!(entries[0].size, 16_777_216);
    assert_eq!(entries[1].path, Path::new("0000000A.history"));
    reject(header(b"0000000A.history\0tmpx", b'0', 0));
    reject(header(b"0000000G.history\0tmp", b'0', 0));
    reject(header(b"other\0tmp", b'0', 0));
}

#[test]
fn postgres_binary_numbers_and_large_offsets() {
    let size = (1u64 << 33) + 1;
    let mut h = header(b"large", b'0', size);
    h[108..116].copy_from_slice(&[0x80, 0, 0, 0, 0, 0x20, 0, 0]);
    h[136..148].copy_from_slice(&[0x80, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 0]);
    let end = (1 << 33) + 1024;
    let blocks = [(0, checksum(h)), (end, ZERO), (end + 512, ZERO)];
    let entries = index(&blocks, Some(end + 1024)).unwrap();
    assert_eq!(entries[0].size, size);
    assert_eq!(entries[0].mtime, 1 << 33);
}

#[test]
fn names_are_limited_to_99_bytes_before_the_directory_slash() {
    let name = "x".repeat(99);
    let blocks = [
        (0, header(name.as_bytes(), b'0', 0)),
        (512, header(format!("{name}/").as_bytes(), b'5', 0)),
        (1024, ZERO),
        (1536, ZERO),
    ];
    let entries = index(&blocks, None).unwrap();
    assert_eq!(entries[0].path, Path::new(&name));
    assert_eq!(entries[1].path, Path::new(&name));
    reject(header(&[b'x'; 100], b'0', 0));
}

#[test]
fn rejects_invalid_paths_types_and_directory_sizes() {
    for name in [
        "", "/abs", ".", "..", "./x", "a/../b", "a/./b", "a//b", "a/",
    ] {
        reject(header(name.as_bytes(), b'0', 0));
    }
    reject(header(b"bad\xff", b'0', 0));
    reject(header(b"a\0b", b'0', 0));
    reject(header(b"a", b'5', 0));
    reject(header(b"a//", b'5', 0));
    reject(header(b"a/", b'5', 1));
    for kind in [0, b'1', b'2', b'3', b'4', b'6', b'x', b'g', b'L', b'K'] {
        reject(header(b"a", kind, 0));
    }
}

#[test]
fn rejects_bad_checksum_and_foreign_header_fields() {
    let h = header(b"backup_label", b'0', 0);
    let mut damaged = h;
    damaged[0] ^= 1;
    reject(damaged);
    let mut malformed = h;
    malformed[155] = 0;
    reject(malformed);
    for pos in [157, 257, 262, 263, 264, 265, 297, 329, 337, 345, 511] {
        let mut changed = h;
        changed[pos] ^= 1;
        reject(checksum(changed));
    }
}

#[test]
fn rejects_malformed_numbers_and_overflow_before_reading_again() {
    for pos in [100, 107, 108, 116, 124, 130, 135, 136, 147] {
        let mut h = header(b"a", b'0', 0);
        h[pos] = b'8';
        reject(checksum(h));
    }
    let mut mode = header(b"a", b'0', 0);
    mode[100..108].copy_from_slice(b"0100600 ");
    reject(checksum(mode));
    for byte in [0x80, 0x81, 0xff] {
        let mut h = header(b"a", b'0', 0);
        h[124..136].fill(0);
        h[124] = byte;
        reject(checksum(h));
    }
    let mut huge = header(b"a", b'0', 1 << 33);
    huge[127] = 1;
    reject(checksum(huge));
    reject(header(b"a", b'0', u64::MAX));
    reject(header(b"a", b'0', 1 << 63));

    let large = header(b"a", b'0', (1 << 63) - 512);
    assert!(index(&[(0, large), (1 << 63, large)], None).is_err());
}

#[test]
fn requires_exactly_two_zero_blocks_and_no_known_tail() {
    let empty = [(0, ZERO), (512, ZERO)];
    assert!(index(&empty, Some(1024)).unwrap().is_empty());
    for len in [0, 511, 512, 1023, 1025, 1536] {
        assert!(index(&empty, Some(len)).is_err());
    }
    let file = header(b"a", b'0', 1);
    assert!(index(&[(0, ZERO), (512, file)], None).is_err());
    assert!(index(&[(0, file)], Some(1023)).is_err());
    assert!(index(&[(0, file), (1024, ZERO)], Some(1536)).is_err());
}

#[test]
fn propagates_stream_errors_even_in_the_trailer() {
    let err = scan(
        |pos, buf| {
            if pos == 0 {
                buf.fill(0);
                Ok(())
            } else {
                anyhow::bail!("short stream at {pos}")
            }
        },
        None,
    )
    .unwrap_err();
    assert_eq!(err.root_cause().to_string(), "short stream at 512");
}
