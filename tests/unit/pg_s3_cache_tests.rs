use super::*;
use tempfile::tempdir;

#[test]
fn ranges_evict_the_least_recently_read_chunk_and_check_bytes() -> Result<()> {
    let dir = tempdir()?;
    let path = dir.path().join("cache");
    let limit = HASH + 2 * ranges::WIDTH;
    let mut slots = ranges::Ranges::default();
    let full = vec![7; CHUNK as usize];
    slots.store(&path, limit, 0, &full)?;
    slots.store(&path, limit, CHUNK, &full)?;
    assert_eq!(slots.read(&path, 0, full.len())?.unwrap(), full);
    slots.store(&path, limit, 2 * CHUNK, &[9; 80])?;
    assert_eq!(path.metadata()?.len(), limit);
    let mut slots = ranges::Ranges::restore(&open(&path)?.unwrap(), 2 * CHUNK + 80)?;
    assert!(slots.read(&path, CHUNK, full.len())?.is_none());
    assert_eq!(slots.read(&path, 2 * CHUNK, 80)?.unwrap(), [9; 80]);
    let f = File::options().write(true).open(&path)?;
    FileExt::write_all_at(&f, &[0], HASH + 40)?;
    assert!(slots.read(&path, 0, full.len()).is_err());
    Ok(())
}

fn fill(p: &Prefix, start: u64, len: usize) -> io::Result<Vec<u8>> {
    p.chunk(start, len, |_, n| Ok(vec![42; n]), |_| Ok(()))
}

#[test]
fn persistent_prefixes_share_budget_and_survive_a_sequential_scan() -> Result<()> {
    let tmp = tempdir()?;
    let dir = tmp.path();
    let streams = || {
        (
            Prefix::new("a", "base", 4 * CHUNK),
            Prefix::new("b", "wal", 80),
        )
    };
    let (a, b) = streams();
    // Unbound validation is read-only.
    fill(&a, 0, 128)?;
    assert_eq!(fs::read_dir(dir)?.count(), 0);
    let limit = CHUNK + 1024;
    Prefix::enable(vec![&a, &b], dir, limit, false)?;
    fill(&b, 0, 80)?;
    for i in 0..4 {
        fill(&a, i * CHUNK, CHUNK as usize)?;
    }
    let used = || -> io::Result<u64> { fs::read_dir(dir)?.map(|e| Ok(e?.metadata()?.len())).sum() };
    assert_eq!(used()?, limit);
    let (a, b) = streams();
    Prefix::enable(vec![&b, &a], dir, limit, true)?;
    let data = a.chunk(
        0,
        CHUNK as usize,
        |_, _| panic!("prefix evicted"),
        |_| Ok(()),
    )?;
    assert!(data.iter().all(|&b| b == 42));
    b.chunk(0, 80, |_, _| panic!("small stream evicted"), |_| Ok(()))?;
    let expected = limit - (80 + 2 * HASH) - 3 * HASH;
    a.chunk(
        CHUNK,
        CHUNK as usize,
        |off, n| {
            assert_eq!(off, expected);
            assert_eq!(off + n as u64, 2 * CHUNK);
            Ok(vec![42; n])
        },
        |_| Ok(()),
    )?;
    let (a, b) = streams();
    Prefix::enable(vec![&a, &b], dir, 4096, true)?;
    assert!(used()? <= 4096);
    fill(&a, 0, CHUNK as usize)?;
    assert_eq!(used()?, 4096);
    Ok(())
}

#[test]
fn prefix_rejects_corruption_and_keeps_index_verification() -> Result<()> {
    let dir = tempdir()?;
    let p = Prefix::new("inventory", "base", 80);
    Prefix::enable(vec![&p], dir.path(), CHUNK, false)?;
    fill(&p, 0, 80)?;
    let e = p
        .chunk(0, 80, |_, _| panic!(), |_| Err(invalid("index mismatch")))
        .unwrap_err();
    assert!(e.to_string().contains("index mismatch"));
    let file = dir.path().join(&p.name);
    let mut bytes = fs::read(&file)?;
    bytes[64] ^= 1;
    fs::write(&file, bytes)?;
    assert!(fill(&p, 0, 80)
        .unwrap_err()
        .to_string()
        .contains("checksum"));
    fs::hard_link(&file, dir.path().join("other"))?;
    assert!(fill(&p, 0, 80).is_err());
    Ok(())
}

#[test]
fn only_space_errors_disable_the_entire_mount_cache() -> Result<()> {
    for code in [libc::ENOSPC, libc::EDQUOT] {
        let dir = tempdir()?;
        let a = Prefix::new("a", "base", 80);
        let b = Prefix::new("b", "wal", 80);
        Prefix::enable(vec![&a, &b], dir.path(), CHUNK, false)?;
        fill(&a, 0, 80)?;
        fill(&b, 0, 80)?;
        let pool = &a.slot.get().unwrap().pool;
        assert!(pool
            .lock()
            .write_result(Err(io::Error::from_raw_os_error(libc::EIO)))
            .is_err());
        assert_eq!(fs::read_dir(dir.path())?.count(), 2);
        pool.lock()
            .write_result(Err(io::Error::from_raw_os_error(code)))?;
        let data = b.chunk(0, 80, |_, n| Ok(vec![7; n]), |_| Ok(()))?;
        assert_eq!(data, vec![7; 80]);
        assert_eq!(fs::read_dir(dir.path())?.count(), 0);
    }
    Ok(())
}

#[test]
fn failed_unlink_does_not_prevent_releasing_other_prefixes() -> Result<()> {
    let dir = tempdir()?;
    let good = dir.path().join("good");
    fs::write(&good, b"cache")?;
    let mut pool = Pool {
        active: true,
        paths: vec![dir.path().to_owned(), good.clone()],
    };
    pool.write_result(Err(io::Error::from_raw_os_error(libc::ENOSPC)))?;
    assert!(!pool.active && !good.try_exists()?);
    Ok(())
}

#[test]
fn unrelated_prefix_blocks_the_limit_before_any_file_is_trimmed() -> Result<()> {
    let tmp = tempdir()?;
    let a = Prefix::new("old", "base", 80);
    let b = Prefix::new("new", "base", 80);
    Prefix::enable(vec![&a, &b], tmp.path(), CHUNK, false)?;
    fill(&a, 0, 80)?;
    fill(&b, 0, 80)?;
    for bound in [false, true] {
        let current = Prefix::new("new", "base", 80);
        let err = Prefix::enable(vec![&current], tmp.path(), 16, bound).unwrap_err();
        assert!(err.to_string().contains("unexpected compressed cache"));
        assert_eq!(fs::read_dir(tmp.path())?.count(), 2);
    }
    Ok(())
}

#[test]
fn unbound_prefix_is_neither_adopted_nor_trimmed() -> Result<()> {
    let tmp = tempdir()?;
    let a = Prefix::new("layer", "base", 80);
    Prefix::enable(vec![&a], tmp.path(), CHUNK, false)?;
    fill(&a, 0, 80)?;
    let file = tmp.path().join(&a.name);
    let original = fs::read(&file)?;
    for _ in 0..2 {
        let b = Prefix::new("layer", "base", 80);
        assert!(Prefix::enable(vec![&b], tmp.path(), 16, false).is_err());
        assert_eq!(original, fs::read(&file)?);
    }
    Ok(())
}

#[test]
fn metadata_is_bound_to_inventory_object_offset_and_length() -> Result<()> {
    let tmp = tempdir()?;
    let cache = Metadata::load("one", None)?;
    let path = tmp.path().join(&cache.name);
    cache.read("base", 9, &mut [0; 3], |buf| {
        buf.fill(7);
        Ok(())
    })?;
    cache.publish(tmp.path())?;
    let cache = Metadata::load("one", Some(tmp.path()))?;
    let mut buf = [0; 3];
    cache.read("base", 9, &mut buf, |_| {
        panic!("warm metadata used remote stream")
    })?;
    assert_eq!(buf, [7; 3]);
    for (name, pos, n) in [("wal", 9, 3), ("base", 10, 3), ("base", 9, 2)] {
        assert!(cache
            .read(name, pos, &mut buf[..n], |_| Err(invalid("remote error")))
            .is_err());
    }
    let other = Metadata::load("two", None)?;
    fs::copy(&path, tmp.path().join(other.name))?;
    assert!(Metadata::load("two", Some(tmp.path())).is_err());
    let mut bytes = fs::read(&path)?;
    bytes[33] ^= 1;
    fs::write(&path, bytes)?;
    assert!(Metadata::load("one", Some(tmp.path())).is_err());
    Ok(())
}
