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
fn native_failed_overlapping_growth_restores_prior_patch_and_full() -> Result<()> {
    use crate::fs::overlay::Overlay;
    let (_tmp, roots) = fixture(1);
    let rel = Path::new(REL);
    fs::write(roots[0].join(rel), pages(b"AB"))?;
    let diff = tempfile::tempdir()?;
    let open = || Overlay::new_with_pg_basebackup(source(&roots)?, diff.path());
    let o = open()?;
    o.write_at(rel, 0, b"x")?;
    let mut n = 1u32;
    let noise: Vec<u8> = (0..3 * B)
        .map(|_| {
            n ^= n << 13;
            n ^= n >> 17;
            n ^= n << 5;
            n as u8
        })
        .collect();
    o.write_at(rel, B as u64, &noise[..B])?;
    let expected = o.read(rel)?.unwrap();
    let marker = o.diff_root().join(format!("{REL}.pbkfs-truncate0"));
    fs::create_dir_all(&marker)?;
    assert!(o.write_at(rel, 0, &noise).is_err());
    fs::remove_dir(&marker)?;
    assert!(o.read(rel)? == Some(expected.clone()));
    drop(o);
    assert!(open()?.read(rel)? == Some(expected));
    Ok(())
}

#[test]
fn native_failure_unreadable_parent_keeps_relation_mountable() -> Result<()> {
    use crate::fs::overlay::Overlay;
    use std::os::unix::fs::PermissionsExt;
    let (_tmp, roots) = fixture(1);
    let rel = Path::new("base/5/99");
    let diff = tempfile::tempdir()?;
    let open = || Overlay::new_with_pg_basebackup(source(&roots)?, diff.path());
    let o = open()?;
    o.write_at(rel, 0, b"keep this")?;
    let dir = o.diff_root().join("base/5");
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o300))?;
    let result = o.write(rel, b"replace");
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o700))?;
    assert!(result.is_err());
    drop(o);
    assert_eq!(open()?.read(rel)?, Some(b"keep this".to_vec()));
    Ok(())
}

fn noisy_page() -> Vec<u8> {
    let mut n = 1u32;
    (0..B)
        .map(|_| {
            n ^= n << 13;
            n ^= n >> 17;
            n ^= n << 5;
            n as u8
        })
        .collect()
}

#[cfg(target_os = "linux")]
#[test]
fn native_stage_long_diff_path_remains_openable() -> Result<()> {
    use crate::fs::overlay::Overlay;
    let (_tmp, roots) = fixture(1);
    let rel = Path::new("base/5/99");
    let diff = tempfile::tempdir()?;
    let mut root = diff.path().to_owned();
    while root.as_os_str().len() + 200 < 4042 {
        root.push("a".repeat(180));
    }
    root.push("b".repeat(4041 - root.as_os_str().len()));
    assert_eq!(root.as_os_str().len(), 4042);
    fs::create_dir_all(root.join("data/base/5"))?;
    let open = || Overlay::new_with_pg_basebackup(source(&roots)?, &root);
    fs::write(root.join("data").join(rel), b"before")?;
    assert!(open()?.write(rel, b"after").is_err());
    assert_eq!(open()?.read(rel)?, Some(b"before".to_vec()));
    Ok(())
}

#[cfg(target_os = "linux")]
#[test]
fn native_rollback_of_short_write_preserves_untouched_byte() -> Result<()> {
    use crate::fs::overlay::Overlay;
    const CHILD: &str = "PBKFS_TEST_SHORT_FSIZE";
    if std::env::var_os(CHILD).is_none() {
        let status = std::process::Command::new(std::env::current_exe()?)
            .env(CHILD, "1")
            .args([
                "native_rollback_of_short_write_preserves_untouched_byte",
                "--test-threads=1",
                "--nocapture",
            ])
            .status()?;
        assert!(status.success());
        return Ok(());
    }
    let (_tmp, roots) = fixture(1);
    let rel = Path::new(REL);
    let original = pages(b"AB");
    fs::write(roots[0].join(rel), &original)?;
    let diff = tempfile::tempdir()?;
    let open = || Overlay::new_with_pg_basebackup(source(&roots)?, diff.path());
    let o = open()?;
    o.write_at(rel, 0, b"X")?;
    o.write_at(rel, B as u64, &noisy_page())?;
    let expected = o.read(rel)?.unwrap();
    let mut data = original;
    data[..B].copy_from_slice(&noisy_page());
    // Permit only the first byte of the second FULL page.
    let len = 4096 + B + 1;
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: only the child runs this test; ignore SIGXFSZ so write returns EFBIG.
    unsafe {
        assert_ne!(libc::signal(libc::SIGXFSZ, libc::SIG_IGN), libc::SIG_ERR);
        assert_eq!(libc::getrlimit(libc::RLIMIT_FSIZE, &mut limit), 0);
        let mut capped = limit;
        capped.rlim_cur = len as libc::rlim_t;
        assert_eq!(libc::setrlimit(libc::RLIMIT_FSIZE, &capped), 0);
    }
    let err = o.write_at(rel, 1, &data[1..]).unwrap_err();
    // SAFETY: restore the original soft limit before retrying.
    assert_eq!(unsafe { libc::setrlimit(libc::RLIMIT_FSIZE, &limit) }, 0);
    drop(o);
    let actual = open()?.read(rel)?.unwrap();
    assert_eq!(actual[0], b'X', "{err:#}");
    assert!(actual == expected);
    assert_eq!(
        err.downcast_ref::<std::io::Error>().unwrap().raw_os_error(),
        Some(libc::EFBIG)
    );
    Ok(())
}

#[cfg(target_os = "linux")]
#[test]
fn native_partial_truncate_preserves_mixed_slots() -> Result<()> {
    use crate::fs::{
        delta::{read_patch_slot, SlotKind},
        overlay::Overlay,
    };
    const CHILD: &str = "PBKFS_TEST_STAGE_FSIZE";
    if std::env::var_os(CHILD).is_none() {
        let status = std::process::Command::new(std::env::current_exe()?)
            .env(CHILD, "1")
            .args([
                "native_partial_truncate_preserves_mixed_slots",
                "--test-threads=1",
                "--nocapture",
            ])
            .status()?;
        assert!(status.success());
        return Ok(());
    }
    let (_tmp, roots) = fixture(1);
    let rel = Path::new(REL);
    let mut expected = pages(b"ABCDEFGHIJ");
    fs::write(roots[0].join(rel), &expected)?;
    let diff = tempfile::tempdir()?;
    let open = || Overlay::new_with_pg_basebackup(source(&roots)?, diff.path());
    let o = open()?;
    expected[0] = b'X';
    expected[B..2 * B].fill(9);
    expected[2 * B..3 * B].copy_from_slice(&noisy_page());
    expected[9 * B] = b'x';
    o.write_at(rel, 0, &expected)?;
    let (patch, _) = o.delta_paths(rel);
    let kinds = || -> Result<()> {
        let file = File::open(&patch)?;
        assert_eq!(read_patch_slot(&file, 0)?.0, SlotKind::Patch);
        assert_eq!(read_patch_slot(&file, 1)?.0, SlotKind::PatchLz4);
        assert_eq!(read_patch_slot(&file, 2)?.0, SlotKind::FullRef);
        Ok(())
    };
    kinds()?;
    let len = 8 * B + B / 2;
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: only the child runs this test; ignore SIGXFSZ so write returns EFBIG.
    unsafe {
        assert_ne!(libc::signal(libc::SIGXFSZ, libc::SIG_IGN), libc::SIG_ERR);
        assert_eq!(libc::getrlimit(libc::RLIMIT_FSIZE, &mut limit), 0);
        let mut capped = limit;
        capped.rlim_cur = len as libc::rlim_t;
        assert_eq!(libc::setrlimit(libc::RLIMIT_FSIZE, &capped), 0);
    }
    let err = o.truncate_pg_datafile(rel, len as u64).unwrap_err();
    // SAFETY: restore the original soft limit before retrying.
    assert_eq!(unsafe { libc::setrlimit(libc::RLIMIT_FSIZE, &limit) }, 0);
    assert_eq!(
        err.downcast_ref::<std::io::Error>().unwrap().raw_os_error(),
        Some(libc::EFBIG)
    );
    drop(o);
    assert!(open()?.read(rel)? == Some(expected.clone()));
    open()?.truncate_pg_datafile(rel, len as u64)?;
    kinds()?;
    assert!(open()?.read(rel)?.unwrap() == expected[..len]);
    open()?.truncate_pg_datafile(rel, expected.len() as u64)?;
    expected[len..].fill(0);
    assert!(open()?.read(rel)? == Some(expected));
    Ok(())
}

#[cfg(target_os = "linux")]
fn seal_patch(patch: &Path, seal: libc::c_int) -> Result<File> {
    use std::os::{
        fd::{AsRawFd, FromRawFd},
        unix::fs::symlink,
    };
    // Preserve the existing contents while refusing a change in file length.
    // SAFETY: the name is NUL-terminated and the returned descriptor is owned.
    let fd = unsafe {
        libc::memfd_create(
            c"pbkfs-test".as_ptr(),
            libc::MFD_ALLOW_SEALING | libc::MFD_CLOEXEC,
        )
    };
    assert!(fd >= 0);
    // SAFETY: fd was just returned by memfd_create and is not shared.
    let mut sealed = unsafe { File::from_raw_fd(fd) };
    sealed.write_all(&fs::read(patch)?)?;
    // SAFETY: the descriptor is live and F_ADD_SEALS takes an integer mask.
    assert_eq!(
        unsafe { libc::fcntl(sealed.as_raw_fd(), libc::F_ADD_SEALS, seal) },
        0
    );
    fs::remove_file(patch)?;
    symlink(format!("/proc/self/fd/{fd}"), patch)?;
    Ok(sealed)
}

#[cfg(target_os = "linux")]
#[test]
fn native_stage_failure_shrink_keeps_boundary_and_tail() -> Result<()> {
    use crate::fs::overlay::Overlay;
    let (_tmp, roots) = fixture(1);
    let rel = Path::new(REL);
    super::super::chain_tests::control(&roots[0], |bytes| {
        for (at, value) in [(216, 2048u32), (240, 460), (244, 512)] {
            bytes[at..at + 4].copy_from_slice(&value.to_le_bytes());
        }
    });
    let mut expected = pages(b"ABCDEFGHIJ");
    fs::write(roots[0].join(rel), &expected)?;
    let diff = tempfile::tempdir()?;
    let open = || Overlay::new_with_pg_basebackup(source(&roots)?, diff.path());
    open()?.write_at(rel, (9 * B) as u64, b"X")?;
    expected[9 * B] = b'X';
    let o = open()?;
    let (patch, _) = o.delta_paths(rel);
    let _sealed = seal_patch(&patch, libc::F_SEAL_SHRINK)?;
    assert!(o.truncate_pg_datafile(rel, 34 * 2048).is_err());
    drop(o);
    assert!(open()?.read(rel)? == Some(expected));
    Ok(())
}

#[cfg(target_os = "linux")]
#[test]
fn native_stage_failure_restrictive_umask() -> Result<()> {
    use crate::fs::overlay::Overlay;
    const CHILD: &str = "PBKFS_TEST_STAGE_UMASK";
    if std::env::var_os(CHILD).is_none() {
        let status = std::process::Command::new(std::env::current_exe()?)
            .env(CHILD, "1")
            .args([
                "native_stage_failure_restrictive_umask",
                "--test-threads=1",
                "--nocapture",
            ])
            .status()?;
        assert!(status.success());
        return Ok(());
    }
    let (_tmp, roots) = fixture(1);
    let rel = Path::new("base/5/99");
    let diff = tempfile::tempdir()?;
    let open = || Overlay::new_with_pg_basebackup(source(&roots)?, diff.path());
    open()?.write_at(rel, 0, b"before")?;
    let o = open()?;
    // SAFETY: this test runs alone in a disposable child process.
    unsafe { libc::umask(0o177) };
    o.write(rel, b"after")?;
    drop(o);
    assert_eq!(open()?.read(rel)?, Some(b"after".to_vec()));
    Ok(())
}

#[cfg(target_os = "linux")]
#[test]
fn native_stage_failure_emfile_does_not_block_reopen() -> Result<()> {
    use crate::fs::overlay::Overlay;
    const CHILD: &str = "PBKFS_TEST_STAGE_EMFILE";
    if std::env::var_os(CHILD).is_none() {
        let status = std::process::Command::new(std::env::current_exe()?)
            .env(CHILD, "1")
            .args([
                "native_stage_failure_emfile_does_not_block_reopen",
                "--test-threads=1",
                "--nocapture",
            ])
            .status()?;
        assert!(status.success());
        return Ok(());
    }
    let (_tmp, roots) = fixture(1);
    let rel = Path::new("base/5/99");
    let diff = tempfile::tempdir()?;
    let open = || Overlay::new_with_pg_basebackup(source(&roots)?, diff.path());
    open()?.write_at(rel, 0, b"before")?;
    let o = open()?;
    o.read(rel)?;
    let mut lim = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: the limit is local to this isolated test process.
    assert_eq!(unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut lim) }, 0);
    lim.rlim_cur = lim.rlim_cur.min(96);
    // SAFETY: the current process owns the initialized limit structure.
    assert_eq!(unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &lim) }, 0);
    let mut files = Vec::new();
    loop {
        match File::open("/dev/null") {
            Ok(file) => files.push(file),
            Err(e) if e.raw_os_error() == Some(libc::EMFILE) => break,
            Err(e) => return Err(e.into()),
        }
    }
    files.truncate(files.len() - 2);
    let err = o.write(rel, b"after").unwrap_err();
    drop(files);
    drop(o);
    assert!(err.to_string().contains("Too many open files"), "{err:#}");
    assert_eq!(open()?.read(rel)?, Some(b"before".to_vec()));
    Ok(())
}

#[cfg(target_os = "linux")]
#[test]
fn native_stage_failure_truncate_preserves_partial_source() -> Result<()> {
    use crate::fs::{
        delta::{create_full, create_patch},
        overlay::Overlay,
    };
    let (_tmp, roots) = fixture(1);
    let rel = Path::new(REL);
    super::super::chain_tests::control(&roots[0], |bytes| {
        for (at, value) in [(216, 2048u32), (240, 460), (244, 512)] {
            bytes[at..at + 4].copy_from_slice(&value.to_le_bytes());
        }
    });
    let original = vec![42; 35 * 2048];
    fs::write(roots[0].join(rel), &original)?;
    let diff = tempfile::tempdir()?;
    let open = || Overlay::new_with_pg_basebackup(source(&roots)?, diff.path());
    let o = open()?;
    let (patch, full) = o.delta_paths(rel);
    fs::create_dir_all(patch.parent().unwrap())?;
    create_patch(&patch)?;
    create_full(&full)?;
    let sealed = seal_patch(&patch, libc::F_SEAL_GROW)?;
    assert!(o.truncate_pg_datafile(rel, 34 * 2048).is_err());
    drop(o);
    assert!(open()?.read(rel)? == Some(original.clone()));
    fs::remove_file(&patch)?;
    drop(sealed);
    create_patch(&patch)?;
    open()?.truncate_pg_datafile(rel, 34 * 2048)?;
    assert!(open()?.read(rel)?.unwrap() == original[..34 * 2048]);
    open()?.truncate_pg_datafile(rel, 35 * 2048)?;
    let data = open()?.read(rel)?.unwrap();
    assert!(data[..34 * 2048] == original[..34 * 2048]);
    assert_eq!(&data[34 * 2048..], &[0; 2048]);
    Ok(())
}

#[cfg(target_os = "linux")]
#[test]
fn native_failure_full_ref_keeps_legacy_page_readable() -> Result<()> {
    use crate::fs::{
        delta::{create_full, create_patch},
        overlay::Overlay,
    };
    let (_tmp, roots) = fixture(1);
    let rel = Path::new(REL);
    let original = pages(b"ABCDEFGHI");
    fs::write(roots[0].join(rel), &original)?;
    let diff = tempfile::tempdir()?;
    let open = || Overlay::new_with_pg_basebackup(source(&roots)?, diff.path());
    let o = open()?;
    let path = o.diff_root().join(rel);
    fs::create_dir_all(path.parent().unwrap())?;
    let mut legacy = original.clone();
    legacy[8 * B..].copy_from_slice(&noisy_page());
    legacy[8 * B] = b'I';
    fs::write(&path, &legacy)?;
    let (patch, full) = o.delta_paths(rel);
    create_patch(&patch)?;
    create_full(&full)?;
    let _sealed = seal_patch(&patch, libc::F_SEAL_GROW)?;
    let error = o.write_at(rel, (8 * B) as u64, b"I").unwrap_err();
    assert_eq!(
        error
            .downcast_ref::<std::io::Error>()
            .unwrap()
            .raw_os_error(),
        Some(libc::EPERM)
    );
    drop(o);
    assert!(open()?.read(rel)? == Some(legacy));
    Ok(())
}

#[test]
fn native_failure_rollback_skips_untouched_sparse_pages() -> Result<()> {
    use crate::fs::overlay::Overlay;
    use std::os::unix::fs::MetadataExt;
    let (_tmp, roots) = fixture(1);
    let rel = Path::new(REL);
    fs::write(roots[0].join(rel), pages(b"ABC"))?;
    let diff = tempfile::tempdir()?;
    let open = || Overlay::new_with_pg_basebackup(source(&roots)?, diff.path());
    let o = open()?;
    let noise = noisy_page();
    o.write_at(rel, (2 * B) as u64, &noise)?;
    let expected = o.read(rel)?.unwrap();
    let (_, full) = o.delta_paths(rel);
    let before = fs::metadata(&full)?.blocks();
    let marker = o.diff_root().join(format!("{REL}.pbkfs-truncate0"));
    fs::create_dir_all(&marker)?;
    let mut data = expected.clone();
    data[B..2 * B].copy_from_slice(&noise);
    data.resize(4 * B, 0);
    assert!(o.write_at(rel, 0, &data).is_err());
    fs::remove_dir(&marker)?;
    drop(o);
    assert!(open()?.read(rel)? == Some(expected));
    // Only page 1 was newly written. Restoring zeros must not allocate page 0.
    assert!(fs::metadata(full)?.blocks() <= before + (B / 512) as u64);
    Ok(())
}

#[test]
fn native_write_denied_preserves_old_slots() -> Result<()> {
    use crate::fs::overlay::Overlay;
    use std::os::unix::fs::PermissionsExt;
    let (_tmp, roots) = fixture(1);
    let rel = Path::new("base/5/99");
    let diff = tempfile::tempdir()?;
    let open = || Overlay::new_with_pg_basebackup(source(&roots)?, diff.path());
    let o = open()?;
    o.write_at(rel, 0, b"keep this")?;
    let path = o.diff_root().join(rel);
    fs::set_permissions(&path, fs::Permissions::from_mode(0o400))?;
    let err = o.write(rel, b"replace").unwrap_err();
    assert_eq!(
        err.downcast_ref::<std::io::Error>().unwrap().kind(),
        std::io::ErrorKind::PermissionDenied
    );
    drop(o);
    assert_eq!(open()?.read(rel)?, Some(b"keep this".to_vec()));
    Ok(())
}

#[test]
fn native_write_reverted_legacy_page_uses_one_patch_only() -> Result<()> {
    use crate::fs::{delta::FULL_HEADER_SIZE, overlay::Overlay};
    let (_tmp, roots) = fixture(1);
    let rel = Path::new(REL);
    let original = pages(b"ABCDEFGHI");
    fs::write(roots[0].join(rel), &original)?;
    let diff = tempfile::tempdir()?;
    let open = || Overlay::new_with_pg_basebackup(source(&roots)?, diff.path());
    let o = open()?;
    let path = o.diff_root().join(rel);
    fs::create_dir_all(path.parent().unwrap())?;
    let mut legacy = original.clone();
    legacy[8 * B + 1] = b'x';
    fs::write(&path, legacy)?;
    o.write_at(rel, (8 * B + 1) as u64, b"I")?;
    let (_, full) = o.delta_paths(rel);
    drop(o);
    assert!(open()?.read(rel)? == Some(original));
    assert_eq!(fs::metadata(full)?.len(), FULL_HEADER_SIZE);
    Ok(())
}

#[test]
fn native_previous_empty_diff_masks_backup_through_update_and_unlink() -> Result<()> {
    use crate::fs::overlay::Overlay;
    let (_tmp, roots) = fixture(1);
    let rel = Path::new(REL);
    fs::write(roots[0].join(rel), pages(b"AB"))?;
    let diff = tempfile::tempdir()?;
    let open = || Overlay::new_with_pg_basebackup(source(&roots)?, diff.path());
    let path = open()?.diff_root().join(rel);
    fs::create_dir_all(path.parent().unwrap())?;
    fs::write(&path, [])?;
    // Legacy whole-file writes masked every page but retained the source length.
    let mut expected = vec![0; 2 * B];
    assert!(open()?.read(rel)? == Some(expected.clone()));
    open()?.write_at(rel, 1, b"x")?;
    expected[1] = b'x';
    let o = open()?;
    assert!(o.read(rel)? == Some(expected.clone()));
    let pinned = o.pin_relation(rel, expected.len() as u64)?;
    fs::remove_file(path)?;
    let mut actual = vec![1; expected.len()];
    pinned.read(&o, 0, &mut actual)?;
    assert!(actual == expected);
    Ok(())
}

#[test]
fn native_previous_whole_file_diff_supports_read_update_and_unlink() -> Result<()> {
    use crate::fs::overlay::Overlay;
    let (_tmp, roots) = fixture(1);
    fs::write(roots[0].join(REL), pages(b"AB"))?;
    let diff = tempfile::tempdir()?;
    let open = || Overlay::new_with_pg_basebackup(source(&roots)?, diff.path());
    for rel in [Path::new("base/5/99"), Path::new(REL)] {
        // The previous Overlay::write put the whole relation in the backing file.
        let path = open()?.diff_root().join(rel);
        fs::create_dir_all(path.parent().unwrap())?;
        let mut expected = pages(b"CD");
        fs::write(&path, &expected)?;
        assert!(open()?.read(rel)? == Some(expected.clone()));
        open()?.write_at(rel, 1, b"x")?;
        expected[1] = b'x';
        let o = open()?;
        assert!(o.read(rel)? == Some(expected.clone()));
        let pinned = o.pin_relation(rel, expected.len() as u64)?;
        fs::remove_file(path)?;
        let mut actual = vec![0; expected.len()];
        pinned.read(&o, 0, &mut actual)?;
        assert!(actual == expected);
    }
    Ok(())
}

#[test]
fn native_whole_relation_write_persists_and_replaces_deltas() -> Result<()> {
    use crate::fs::overlay::Overlay;
    let (_tmp, roots) = fixture(1);
    fs::write(roots[0].join(REL), pages(b"AB"))?;
    let diff = tempfile::tempdir()?;
    let open = || Overlay::new_with_pg_basebackup(source(&roots)?, diff.path());
    for rel in [Path::new("base/5/99"), Path::new(REL)] {
        open()?.write(rel, &pages(b"CD"))?;
        assert!(open()?.read(rel)? == Some(pages(b"CD")));
        open()?.write_at(rel, 2, b"xxx")?;
        open()?.write(rel, b"replacement")?;
        assert_eq!(open()?.read(rel)?, Some(b"replacement".to_vec()));
        open()?.write(rel, &[])?;
        assert_eq!(open()?.read(rel)?, Some(Vec::new()));
    }
    Ok(())
}

#[test]
fn native_failed_extension_cannot_fill_a_later_gap() -> Result<()> {
    use crate::fs::overlay::Overlay;
    let (_tmp, roots) = fixture(1);
    let rel = Path::new(REL);
    super::super::chain_tests::control(&roots[0], |d| {
        for (at, n) in [(216, 4096u32), (240, 972), (244, 1024)] {
            d[at..at + 4].copy_from_slice(&n.to_le_bytes());
        }
    });
    let len = B + B / 2;
    let mut expected = vec![42; len];
    fs::write(roots[0].join(rel), &expected)?;
    let diff = tempfile::tempdir()?;
    let open = || Overlay::new_with_pg_basebackup(source(&roots)?, diff.path());
    let o = open()?;
    o.write_at(rel, B as u64, b"x")?;
    expected[B] = b'x';
    // Force the sparse inode open to fail while leaving the pair writable.
    let inode = o.diff_root().join(rel);
    fs::create_dir_all(&inode)?;
    assert!(o.write_at(rel, len as u64, &vec![11; B * 2]).is_err());
    fs::remove_dir(inode)?;
    drop(o);
    assert!(open()?.read(rel)? == Some(expected.clone()));
    open()?.write_at(rel, (4 * B) as u64, b"y")?;
    expected.resize(4 * B, 0);
    expected.push(b'y');
    assert!(open()?.read(rel)? == Some(expected));
    Ok(())
}

#[test]
fn native_partial_base_keeps_dictionary_across_extension_and_unlink() -> Result<()> {
    use crate::fs::overlay::Overlay;
    let (_tmp, roots) = fixture(1);
    let root = &roots[0];
    super::super::chain_tests::control(root, |d| {
        for (at, n) in [(216, 4096u32), (240, 972), (244, 1024)] {
            d[at..at + 4].copy_from_slice(&n.to_le_bytes());
        }
    });
    let rel = Path::new(REL);
    let mut expected = vec![42; 2 * B + B / 2];
    fs::write(root.join(rel), &expected)?;
    let diff = tempfile::tempdir()?;
    let open = || Overlay::new_with_pg_basebackup(source(&roots)?, diff.path());
    let o = open()?;
    let len = expected.len() as u64;
    assert_eq!(o.logical_len_for(rel)?, Some(len));
    o.write_at(rel, 0, b"x")?;
    assert!(!o.diff_root().join(rel).exists());
    assert!(!o
        .diff_root()
        .join(format!("{REL}.pbkfs-truncate0"))
        .exists());
    o.write_at(rel, len, &[0; B / 2])?;
    expected.resize(3 * B, 0);
    expected[0] = b'x';
    // The length inode is not a source, even if its extents appear allocated.
    File::options()
        .write(true)
        .open(o.diff_root().join(rel))?
        .write_all_at(&[0; B], B as u64)?;
    o.write_at(rel, (2 * B) as u64, &[0; B / 2])?;
    expected[2 * B..].fill(0);
    o.fsync_path(rel, false)?;
    drop(o);
    let o = open()?;
    assert_eq!(o.read(rel)?, Some(expected.clone()));
    let pinned = o.pin_relation(rel, expected.len() as u64)?;
    fs::remove_file(o.diff_root().join(rel))?;
    let mut readback = vec![0; expected.len()];
    pinned.read(&o, 0, &mut readback)?;
    assert_eq!(readback, expected);
    Ok(())
}

#[test]
fn native_partial_slots_keep_exact_eof_on_reopen() -> Result<()> {
    use crate::fs::overlay::Overlay;
    for block in [1024usize, 2048, 4096] {
        let (_tmp, roots) = fixture(1);
        let root = &roots[0];
        super::super::chain_tests::control(root, |bytes| {
            for (at, value) in [(216, block), (240, block / 4 - 52), (244, block / 4)] {
                bytes[at..at + 4].copy_from_slice(&(value as u32).to_le_bytes());
            }
        });
        let rel = Path::new(REL);
        let mut expected = vec![b'A'; B + block];
        fs::write(root.join(rel), &expected)?;
        let diff = tempfile::tempdir()?;
        let open = || Overlay::new_with_pg_basebackup(source(&roots)?, diff.path());
        let o = open()?;
        o.write_at(rel, (B - 1) as u64, b"bc")?;
        expected[B - 1..B + 1].copy_from_slice(b"bc");
        drop(o);
        let o = open()?;
        assert_eq!(o.read(rel)?, Some(expected.clone()));
        o.write_at(rel, expected.len() as u64, &vec![0; block])?;
        expected.resize(B + block * 2, 0);
        drop(o);
        let o = open()?;
        assert_eq!(o.read(rel)?, Some(expected.clone()));
        o.truncate_pg_datafile(rel, block as u64)?;
        o.truncate_pg_datafile(rel, expected.len() as u64)?;
        expected[block..].fill(0);
        drop(o);
        let o = open()?;
        assert_eq!(o.read(rel)?, Some(expected));
        let new_rel = Path::new("base/5/99");
        o.write_at(new_rel, 0, &vec![42; block])?;
        drop(o);
        let o = open()?;
        assert_eq!(o.logical_len_for(new_rel)?, Some(block as u64));
        assert_eq!(o.read(new_rel)?, Some(vec![42; block]));
    }
    Ok(())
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
    retry_extension_with_size(value, B)
}

#[test]
fn retry_half_slot_after_failed_publication() -> Result<()> {
    retry_extension_with_size(1, B / 2)
}

fn retry_extension_with_size(value: u8, size: usize) -> Result<()> {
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
    let append = || o.write_at(rel, B as u64, &page[..size]);
    assert!(append().is_err());
    fs::remove_dir(&marker)?;
    assert_eq!(o.logical_len_for(rel)?, Some(B as u64));
    append()?;
    o.write_at(rel, B as u64, &vec![0; size])?;
    o.fsync_path(rel, false)?;
    drop(o);
    assert_eq!(open()?.logical_len_for(rel)?, Some((B + size) as u64));
    Ok(())
}
