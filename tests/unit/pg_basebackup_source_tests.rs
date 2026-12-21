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
fn tablespace_uses_each_layers_physical_target_and_one_virtual_delta() -> Result<()> {
    use crate::fs::overlay::Overlay;
    use std::os::unix::fs::symlink;
    let (tmp, roots) = fixture(2);
    let link = Path::new("pg_tblspc/123");
    let db = Path::new("PG_18_202506291/5");
    for root in &roots {
        fs::create_dir_all(root.join(link).join(db))?;
    }
    fs::write(roots[0].join(link).join(db).join("42"), pages(b"AB"))?;
    increment(
        &roots[1].join(link).join(db).join("INCREMENTAL.42"),
        2,
        &[(1, b'C')],
    );
    refresh(&roots);
    for (i, root) in roots.iter().enumerate() {
        let dst = tmp.path().join(format!("ts-{i}"));
        fs::rename(root.join(link), &dst)?;
        symlink(dst, root.join(link))?;
    }
    let s = Source::new(Chain::load(&roots)?)?;
    assert_eq!(s.read_link(link), Some(Path::new("../.pbkfs-spaces/123")));
    assert_eq!(s.chain().external().len(), 2);
    assert!(s.metadata(link)?.unwrap().is_symlink());
    let rel = Path::new(".pbkfs-spaces/123/PG_18_202506291/5/42");
    assert_eq!(s.children(rel.parent().unwrap())?, ["42"]);
    assert_eq!(s.read_range(rel, B as u64 - 2, 4)?.unwrap(), b"AACC");
    let diff = tempfile::tempdir()?;
    let o = Overlay::new_with_pg_basebackup(s, diff.path())?;
    assert!(o.is_pg_datafile(rel));
    o.write_at(rel, B as u64 - 1, b"XY")?;
    drop(o);
    let o = Overlay::new_with_pg_basebackup(Source::new(Chain::load(&roots)?)?, diff.path())?;
    assert_eq!(o.read_range(rel, B as u64 - 2, 4)?.unwrap(), b"AXYC");
    assert_eq!(
        fs::read(roots[0].join(link).join(db).join("42"))?,
        pages(b"AB")
    );
    Ok(())
}

#[test]
fn manifest_can_describe_both_names_of_an_internal_link() -> Result<()> {
    use std::os::unix::fs::symlink;
    let (_tmp, roots) = fixture(1);
    let root = &roots[0];
    fs::create_dir(root.join("conf"))?;
    fs::write(root.join("conf/original.conf"), b"config")?;
    let alias = root.join("postgresql.conf");
    fs::write(&alias, b"config")?;
    refresh(&roots);
    fs::remove_file(&alias)?;
    symlink("conf/original.conf", &alias)?;
    let s = Source::new(Chain::load(&roots)?)?;
    let name = Path::new("postgresql.conf");
    assert!(s.metadata(name)?.unwrap().is_symlink());
    assert_eq!(s.read_link(name), Some(Path::new("conf/original.conf")));
    assert_eq!(
        s.children(Path::new(""))?
            .iter()
            .filter(|n| n.as_str() == "postgresql.conf")
            .count(),
        1
    );
    fs::write(root.join("conf/original.conf"), b"too long")?;
    assert!(Chain::load(&roots).is_err());
    Ok(())
}

#[test]
fn manifest_can_follow_a_directory_alias_then_a_file_alias() -> Result<()> {
    use std::os::unix::fs::symlink;
    let (_tmp, roots) = fixture(1);
    let root = &roots[0];
    for dirname in ["conf", "alias"] {
        let dir = root.join(dirname);
        fs::create_dir(&dir)?;
        for name in ["a.conf", "b.conf"] {
            fs::write(dir.join(name), b"setting")?;
        }
    }
    refresh(&roots);
    fs::remove_dir_all(root.join("alias"))?;
    symlink("conf", root.join("alias"))?;
    fs::remove_file(root.join("conf/a.conf"))?;
    symlink("b.conf", root.join("conf/a.conf"))?;
    let source = Source::new(Chain::load(&roots)?)?;
    assert_eq!(
        source.read_link(Path::new("alias")),
        Some(Path::new("conf"))
    );
    assert_eq!(
        source.read_link(Path::new("conf/a.conf")),
        Some(Path::new("../conf/b.conf"))
    );
    Ok(())
}

#[test]
fn link_targets_are_relative_and_extra_files_require_exact_consent() -> Result<()> {
    use std::os::unix::fs::symlink;
    let (tmp, roots) = fixture(1);
    let root = &roots[0];
    let conf = root.join("postgresql.conf");
    fs::write(&conf, b"original")?;
    fs::create_dir(root.join("conf"))?;
    symlink(root.join("PG_VERSION"), root.join("conf/alias"))?;
    refresh(&roots);
    let s = Source::new(Chain::load(&roots)?)?;
    assert_eq!(
        s.read_link(Path::new("conf/alias")),
        Some(Path::new("../PG_VERSION"))
    );
    assert!(s.chain().external().is_empty());
    let external = tmp.path().join("config");
    fs::rename(&conf, &external)?;
    symlink(&external, &conf)?;
    assert!(Chain::load(&roots).is_err());
    assert!(Chain::load_with_external(&roots, &[tmp.path().to_owned()]).is_err());
    let allowed = std::slice::from_ref(&external);
    let s = Source::new(Chain::load_with_external(&roots, allowed)?)?;
    assert_eq!(s.chain().external(), allowed);
    let visible = s.read_link(Path::new("postgresql.conf")).unwrap();
    assert!(!visible.is_absolute());
    assert_eq!(s.read_range(visible, 0, 8)?.unwrap(), b"original");
    assert!(s.plain_path(Path::new("postgresql.conf")).is_none());
    fs::remove_file(&conf)?;
    fs::write(&conf, b"original")?;
    assert!(Chain::load_with_external(&roots, allowed).is_err());
    Ok(())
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

#[test]
fn overlay_keeps_native_dictionaries_and_detaches_on_rename() -> Result<()> {
    use crate::fs::overlay::Overlay;
    let (_tmp, roots) = fixture(2);
    fs::write(roots[0].join(REL), pages(b"AB"))?;
    increment(&roots[1].join(INC), 2, &[(1, b'C')]);
    let dst = Path::new("base/5/43");
    fs::write(roots[1].join(dst), pages(b"DE"))?;
    let diff = tempfile::tempdir()?;
    let open = || Overlay::new_with_pg_basebackup(source(&roots)?, diff.path());
    let o = open()?;
    let rel = Path::new(REL);
    let mut expected = pages(b"AC");
    assert_eq!(o.read(rel)?, Some(expected.clone()));
    assert_eq!(o.read_range(rel, 2 * B as u64, 1)?, Some(vec![]));
    assert!(!o.diff_root().join(rel).exists());
    assert!(o.read(INC)?.is_none());
    let label = o.read(LABEL)?.unwrap();
    assert!(!std::str::from_utf8(&label)?.contains("INCREMENTAL FROM"));
    o.ensure_copy_up(Path::new(LABEL))?;
    assert_eq!(fs::read(o.diff_root().join(LABEL))?, label);
    o.write_at(rel, 7, b"xyz")?;
    expected[7..10].copy_from_slice(b"xyz");
    assert_eq!(o.read(rel)?, Some(expected.clone()));
    drop(o);
    let o = open()?;
    assert_eq!(o.read(rel)?, Some(expected.clone()));
    o.rename_pg_datafile(rel, dst)?;
    drop(o);
    let o = open()?;
    assert_eq!(o.read(dst)?, Some(expected.clone()));
    o.truncate_pg_datafile(dst, 48)?;
    o.truncate_pg_datafile(dst, 2 * B as u64)?;
    expected[48..].fill(0);
    assert_eq!(o.read(dst)?, Some(expected));
    Ok(())
}

#[test]
fn native_rename_preserves_earlier_full_pages_on_tail_rewrite() -> Result<()> {
    use crate::fs::overlay::Overlay;
    let (_tmp, roots) = fixture(1);
    fs::write(roots[0].join(REL), pages(b"AB"))?;
    let dst = Path::new("base/5/43");
    let diff = tempfile::tempdir()?;
    let open = || Overlay::new_with_pg_basebackup(source(&roots)?, diff.path());
    let o = open()?;
    o.rename_pg_datafile(Path::new(REL), dst)?;
    let mut tail = [0; B];
    tail[1] = 9;
    o.write_at(dst, B as u64, &tail)?;
    o.fsync_path(dst, false)?;
    drop(o);
    let data = open()?.read(dst)?.unwrap();
    assert!(data[..B].iter().all(|b| *b == b'A'));
    assert!(data[B..] == tail);
    Ok(())
}

#[test]
fn native_zero_extension_survives_sync_and_reopen() -> Result<()> {
    use crate::fs::overlay::Overlay;
    let (_tmp, roots) = fixture(1);
    fs::write(roots[0].join(REL), pages(b"A"))?;
    let rel = Path::new(REL);
    let diff = tempfile::tempdir()?;
    let open = || Overlay::new_with_pg_basebackup(source(&roots)?, diff.path());
    let o = open()?;
    o.write_at(rel, B as u64, &[0; B])?;
    o.fsync_path(rel, false)?;
    drop(o);
    let o = open()?;
    assert_eq!(o.logical_len_for(rel)?, Some(2 * B as u64));
    assert!(o.read(rel)?.unwrap() == pages(&[b'A', 0]));
    Ok(())
}

#[test]
fn native_failed_rename_keeps_original_pairs() -> Result<()> {
    use crate::fs::overlay::Overlay;
    let (_tmp, roots) = fixture(1);
    let src = Path::new(REL);
    let dst = Path::new("base/5/43");
    let path = roots[0].join(src);
    fs::write(&path, pages(b"AB"))?;
    fs::write(roots[0].join(dst), pages(b"CD"))?;
    let diff = tempfile::tempdir()?;
    let open = || Overlay::new_with_pg_basebackup(source(&roots)?, diff.path());
    let o = open()?;
    o.write_at(src, 0, b"x")?;
    o.write_at(dst, 0, b"y")?;
    File::options().write(true).open(&path)?.set_len(B as u64)?;
    assert!(o.rename_pg_datafile(src, dst).is_err());
    drop(o);
    fs::write(&path, pages(b"AB"))?;
    let o = open()?;
    for (rel, mut expected, first) in [(src, pages(b"AB"), b'x'), (dst, pages(b"CD"), b'y')] {
        expected[0] = first;
        assert!(o.read(rel)?.unwrap() == expected);
    }
    Ok(())
}

#[test]
fn native_extension_retries_failed_marker_publication() -> Result<()> {
    retry_extension(0)
}

#[test]
fn native_extension_survives_clearing_a_retried_patch() -> Result<()> {
    retry_extension(1)
}

fn retry_extension(value: u8) -> Result<()> {
    use crate::fs::overlay::Overlay;
    let (_tmp, roots) = fixture(1);
    fs::write(roots[0].join(REL), pages(b"A"))?;
    let rel = Path::new(REL);
    let diff = tempfile::tempdir()?;
    let open = || Overlay::new_with_pg_basebackup(source(&roots)?, diff.path());
    let o = open()?;
    assert_eq!(o.logical_len_for(rel)?, Some(B as u64));
    let marker = o.diff_root().join(format!("{REL}.pbkfs-truncate0"));
    fs::create_dir_all(&marker)?;
    let mut page = [0; B];
    page[0] = value;
    let append = || o.write_at(rel, B as u64, &page);
    assert!(append().is_err());
    fs::remove_dir(&marker)?;
    append()?;
    o.write_at(rel, B as u64, &[0; B])?;
    o.fsync_path(rel, false)?;
    drop(o);
    assert_eq!(open()?.logical_len_for(rel)?, Some(2 * B as u64));
    Ok(())
}
