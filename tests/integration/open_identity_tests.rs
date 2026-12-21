//! Keep open objects independent of subsequent uses of the same name.
use pbkfs::fs::{fuse::spawn_overlay, overlay::Overlay};
use std::{
    fs::{self, File, OpenOptions},
    io,
    os::unix::fs::{FileExt, MetadataExt},
    path::Path,
    thread,
};
use tempfile::tempdir;

fn fuse_available() -> io::Result<bool> {
    if let Err(e) = OpenOptions::new().read(true).write(true).open("/dev/fuse") {
        if matches!(
            e.kind(),
            io::ErrorKind::NotFound | io::ErrorKind::PermissionDenied
        ) {
            eprintln!("skipping: /dev/fuse: {e}");
            return Ok(false);
        }
        return Err(e);
    }
    Ok(true)
}

fn exercise(rel: &str, replacement: &str, rename: bool, backed: bool) -> pbkfs::Result<()> {
    if !fuse_available()? {
        return Ok(());
    }
    let base = tempdir()?;
    let diff = tempdir()?;
    let target = tempdir()?;
    let root = base.path().join("database");
    fs::create_dir_all(root.join("base/1"))?;
    if backed {
        use std::io::Write;
        let mut f = File::create(root.join(rel))?;
        for i in 0..3u32 {
            f.write_all(&i.to_le_bytes())?;
            f.write_all(&8192i32.to_le_bytes())?;
            f.write_all(&[42 + i as u8; 8192])?;
        }
        fs::write(
            base.path().join("backup_content.control"),
            format!(r#"{{"path":"{rel}","is_datafile":"1","n_blocks":"3"}}"#),
        )?;
    }
    let mount = || spawn_overlay(Overlay::new(&root, diff.path())?, target.path());
    let mounted = match mount() {
        Ok(m) => m,
        Err(e)
            if e.downcast_ref::<io::Error>()
                .is_some_and(|err| err.kind() == io::ErrorKind::PermissionDenied) =>
        {
            eprintln!("skipping FUSE mount: {e}");
            return Ok(());
        }
        Err(e) => return Err(e),
    };
    let path = target.path().join(rel);
    let tmp = target.path().join(replacement);
    let create = |p: &Path| {
        OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(p)
    };
    let old = if backed {
        OpenOptions::new().read(true).write(true).open(&path)?
    } else {
        create(&path)?
    };
    let mut page = [if backed { 42 } else { 0 }; 8192];
    page[117] = 1;
    old.write_all_at(&page, 0)?;
    old.sync_all()?;
    let second = File::open(&path)?;
    if !rename {
        fs::remove_file(&path)?;
    }
    let new = create(if rename { &tmp } else { &path })?;
    new.write_all_at(&[2; 8192], 0)?;
    new.sync_all()?;
    if rename {
        fs::rename(&tmp, &path)?;
        // Reusing the source name must not redirect I/O on the moved handle.
        let reused = create(&tmp)?;
        reused.write_all_at(&[9; 8192], 0)?;
        reused.sync_all()?;
        assert_ne!(reused.metadata()?.ino(), new.metadata()?.ino());
    }
    if backed {
        let mut inherited = [0; 8192];
        second.read_exact_at(&mut inherited, 16384)?;
        anyhow::ensure!(inherited == [44; 8192], "lost backup page");
    }
    let old_ino = old.metadata()?.ino();
    let new_ino = new.metadata()?.ino();
    old.write_all_at(&[3; 8192], 8192)?;
    old.sync_all()?;
    thread::scope(|s| -> io::Result<()> {
        let writer = s.spawn(|| -> io::Result<()> {
            for i in 1..=16 {
                old.write_all_at(&[i], 33)?;
                old.sync_data()?;
            }
            Ok(())
        });
        for i in 1..=16 {
            new.write_all_at(&[100 + i], 33)?;
            new.sync_data()?;
        }
        writer.join().unwrap()
    })?;
    let mut expected = [2; 8192];
    expected[33] = 116;
    let mut bytes = [0; 8192];
    second.read_exact_at(&mut bytes, 0)?;
    page[33] = 16;
    let old_read_ok = bytes == page;
    let old_len = second.metadata()?.len();
    old.set_len(8193)?;
    old.set_len(12288)?;
    old.sync_all()?;
    let mut tail = [0; 4096];
    second.read_exact_at(&mut tail, 8192)?;
    drop((new, old, second));
    mounted.unmount();
    let remounted = mount()?;
    let result = fs::read(&path)?;
    let reused = if rename { Some(fs::read(&tmp)?) } else { None };
    remounted.unmount();
    if let Some(bytes) = reused {
        assert_eq!(bytes, [9; 8192]);
    }
    anyhow::ensure!(
        result == expected,
        "{rel} replacement changed: len={} old_ino={old_ino} new_ino={new_ino}",
        result.len()
    );
    assert_ne!(old_ino, new_ino);
    assert!(old_read_ok);
    assert_eq!(old_len, if backed { 24576 } else { 16384 });
    assert_eq!(tail[0], 3);
    assert!(tail[1..].iter().all(|b| *b == 0));
    Ok(())
}

#[test]
fn shorter_incremental_file_must_not_gain_zero_padding() -> pbkfs::Result<()> {
    use pbkfs::{backup::metadata::BackupMode, fs::overlay::Layer};
    let base = tempdir()?;
    let delta = tempdir()?;
    let target = tempdir()?;
    let diff = tempdir()?;
    let name = "backup_label";
    fs::write(base.path().join(name), [1; 248])?;
    fs::write(delta.path().join(name), [2; 246])?;
    let layers = vec![
        Layer {
            root: delta.path().to_owned(),
            compression: None,
            incremental: true,
            backup_mode: BackupMode::Delta,
        },
        Layer {
            root: base.path().to_owned(),
            compression: None,
            incremental: false,
            backup_mode: BackupMode::Full,
        },
    ];
    let overlay = Overlay::new_with_layers(base.path(), diff.path(), layers)?;
    let mounted = match spawn_overlay(overlay, target.path()) {
        Ok(m) => m,
        Err(e)
            if e.downcast_ref::<io::Error>().is_some_and(|err| {
                matches!(
                    err.kind(),
                    io::ErrorKind::NotFound | io::ErrorKind::PermissionDenied
                )
            }) =>
        {
            eprintln!("skipping FUSE mount: {e}");
            return Ok(());
        }
        Err(e) => return Err(e),
    };
    let file = target.path().join(name);
    let len = file.metadata()?.len();
    let bytes = fs::read(file)?;
    mounted.unmount();
    anyhow::ensure!(
        len == 246 && bytes == [2; 246],
        "stat={len}, read={}, tail={:?}",
        bytes.len(),
        bytes.get(246..)
    );
    Ok(())
}

#[test]
fn unlink_open_regular() -> pbkfs::Result<()> {
    exercise("plain", "next", false, false)
}
#[test]
fn replace_open_regular() -> pbkfs::Result<()> {
    exercise("plain", "next", true, false)
}
#[test]
fn unlink_open_relation() -> pbkfs::Result<()> {
    exercise("base/1/123", "base/1/456", false, false)
}
#[test]
fn replace_open_relation() -> pbkfs::Result<()> {
    exercise("base/1/123", "base/1/456", true, false)
}

#[test]
fn unlink_backup_relation() -> pbkfs::Result<()> {
    exercise("base/1/123", "base/1/456", false, true)
}
#[test]
fn replace_backup_relation() -> pbkfs::Result<()> {
    exercise("base/1/123", "base/1/456", true, true)
}

#[test]
fn delta_files_are_private_across_remounts() -> pbkfs::Result<()> {
    if !fuse_available()? {
        return Ok(());
    }
    let base = tempdir()?;
    let diff = tempdir()?;
    let target = tempdir()?;
    let root = target.path();
    let dir = root.join("base/1");
    let rel = Path::new("base/1/33159.1");
    let database = base.path().join("database");
    fs::create_dir_all(database.join("base/1"))?;
    fs::write(database.join("base/1/deleted"), b"hidden")?;
    fs::write(database.join("base/1/33160_fsm"), b"ordinary")?;
    fs::write(
        base.path().join("backup_content.control"),
        r#"{"path":"base/1/33160_fsm","is_datafile":"0","external_dir_num":"0"}"#,
    )?;
    let overlay = Overlay::new(&database, diff.path())?;
    let data = overlay.diff_root();
    fs::create_dir_all(data.join("base/1"))?;
    overlay.write_at(rel, 0, &[42; 8192])?;
    overlay.truncate_pg_datafile(rel, 4096)?;
    let private = [
        "base/1/33159.1.patch",
        "base/1/33159.1.full",
        "base/1/33159.1.pbkfs-truncate0",
        "base/1/.wh.deleted",
        "base/1/.pbkfs-truncate-cc82ef19-801d-4333-901a-96815b287729",
        ".pbkfs-unlinked-cc82ef19-801d-4333-901a-96815b287729",
    ];
    for name in &private[3..] {
        fs::write(data.join(name), b"private")?;
    }
    let original = private.map(|name| fs::read(data.join(name)).unwrap());
    fs::create_dir(data.join(".pbkfs"))?;
    fs::write(data.join(".pbkfs/stat"), b"stats")?;
    fs::create_dir(data.join("docs"))?;
    for pass in 0..2 {
        let mount = match spawn_overlay(Overlay::new(&database, diff.path())?, root) {
            Ok(m) => m,
            Err(e)
                if pass == 0
                    && e.downcast_ref::<io::Error>()
                        .is_some_and(|e| e.kind() == io::ErrorKind::PermissionDenied) =>
            {
                eprintln!("skipping FUSE mount: {e}");
                return Ok(());
            }
            Err(e) => return Err(e),
        };
        let source = dir.join("notes.patch");
        if pass == 0 {
            fs::write(&source, b"ordinary")?;
            fs::write(dir.join("33160_fsm.patch"), b"ordinary")?;
            fs::write(root.join("docs/123.full"), b"ordinary")?;
        }
        let entries = fs::read_dir(root)?
            .chain(fs::read_dir(&dir)?)
            .map(|e| e.map(|entry| entry.path()))
            .collect::<io::Result<Vec<_>>>()?;
        assert!(entries.contains(&source) && entries.contains(&root.join(rel)));
        assert!(!entries.contains(&dir.join("deleted")));
        for name in private {
            let p = root.join(name);
            assert!(!entries.contains(&p), "listed {name}");
            assert_eq!(
                File::open(&p).unwrap_err().kind(),
                io::ErrorKind::NotFound,
                "{name}"
            );
            assert!(File::create(&p).is_err(), "created {name}");
            assert!(fs::remove_file(&p).is_err(), "removed {name}");
            assert!(fs::rename(&p, dir.join("leak")).is_err(), "moved {name}");
            assert!(fs::rename(&source, &p).is_err(), "replaced {name}");
        }
        assert!(fs::create_dir(dir.join("123.patch")).is_err());
        assert_eq!(fs::read(&source)?, b"ordinary");
        assert_eq!(fs::read(dir.join("33160_fsm.patch"))?, b"ordinary");
        assert_eq!(fs::read(root.join("docs/123.full"))?, b"ordinary");
        assert_eq!(fs::read(root.join(".pbkfs/stat"))?, b"stats");
        assert_eq!(fs::read(root.join(rel))?, [42; 4096]);
        mount.unmount();
        for (name, bytes) in private.iter().zip(&original) {
            assert_eq!(&fs::read(data.join(name))?, bytes, "{name}");
        }
    }
    Ok(())
}

#[test]
fn rename_cannot_change_relation_storage_kind() -> pbkfs::Result<()> {
    if !fuse_available()? {
        return Ok(());
    }
    let base = tempdir()?;
    let diff = tempdir()?;
    let target = tempdir()?;
    fs::create_dir_all(base.path().join("base/1"))?;
    let dir = target.path().join("base/1");
    let rel = dir.join("33159");
    let ordinary = dir.join("notes");
    let sibling = dir.join("notes.patch");
    let mount = || spawn_overlay(Overlay::new(base.path(), diff.path())?, target.path());
    let mounted = match mount() {
        Ok(m) => m,
        Err(e)
            if e.downcast_ref::<io::Error>()
                .is_some_and(|e| e.kind() == io::ErrorKind::PermissionDenied) =>
        {
            eprintln!("skipping FUSE mount: {e}");
            return Ok(());
        }
        Err(e) => return Err(e),
    };
    fs::write(&rel, [42; 8192])?;
    fs::write(&sibling, b"user data")?;
    let reject = |from: &Path, to: &Path| {
        assert_eq!(
            fs::rename(from, to).unwrap_err().raw_os_error(),
            Some(libc::EINVAL)
        );
    };
    reject(&rel, &ordinary);
    assert!(!ordinary.try_exists()?);
    fs::write(&ordinary, [7; 8192])?;
    let files = [File::open(&rel)?, File::open(&ordinary)?];
    reject(&ordinary, &rel);
    reject(&rel, &ordinary);
    reject(&ordinary, &dir.join("33160"));
    for (file, expected) in files.into_iter().zip([42, 7]) {
        let mut page = [0; 8192];
        file.read_exact_at(&mut page, 0)?;
        assert!(page.iter().all(|&b| b == expected));
    }
    mounted.unmount();
    let remounted = mount()?;
    assert_eq!(fs::read(&rel)?, [42; 8192]);
    assert_eq!(fs::read(&ordinary)?, [7; 8192]);
    assert_eq!(fs::read(&sibling)?, b"user data");
    assert!(!dir.join("notes.full").try_exists()?);
    assert!(!dir.join("33160").try_exists()?);
    remounted.unmount();
    Ok(())
}

#[test]
fn relation_cache_survives_reopen_and_follows_mutations() -> pbkfs::Result<()> {
    if !fuse_available()? {
        return Ok(());
    }
    let base = tempdir()?;
    let diff = tempdir()?;
    let target = tempdir()?;
    fs::create_dir_all(base.path().join("base/1"))?;
    let mount = || spawn_overlay(Overlay::new(base.path(), diff.path())?, target.path());
    let mounted = mount()?;
    let path = target.path().join("base/1/33159");
    let next = target.path().join("base/1/33160");
    let open = || OpenOptions::new().read(true).write(true).open(&path);
    fs::write(&path, [1; 16384])?;
    let warmed = fs::read(&path)?;
    assert_eq!(warmed, [1; 16384]);
    let reads = mounted.stats_snapshot().bypassed_by_design;
    assert_eq!(fs::read(&path)?, warmed);
    let writer = open()?;
    let mut page = [0; 8192];
    writer.read_exact_at(&mut page, 0)?;
    assert_eq!(page, [1; 8192]);
    assert_eq!(mounted.stats_snapshot().bypassed_by_design, reads);

    let reader = File::open(&path)?;
    thread::scope(|s| -> io::Result<()> {
        let other = s.spawn(|| open()?.write_all_at(&[3; 8192], 8192));
        writer.write_all_at(&[2; 8192], 0)?;
        other.join().unwrap()
    })?;
    writer.sync_all()?;
    reader.read_exact_at(&mut page, 8192)?;
    assert_eq!(page, [3; 8192]);
    assert_eq!(fs::read(&path)?, [[2; 8192], [3; 8192]].concat());
    writer.set_len(4100)?;
    assert_eq!(fs::read(&path)?, [2; 4100]);
    writer.set_len(16384)?;
    writer.sync_all()?;
    let mut expected = vec![0; 16384];
    expected[..4100].fill(2);
    assert_eq!(fs::read(&path)?, expected);
    fs::write(&next, [4; 16384])?;
    fs::rename(&next, &path)?;
    assert_eq!(fs::read(&path)?, [4; 16384]);
    let mut detached = vec![0; 16384];
    reader.read_exact_at(&mut detached, 0)?;
    assert_eq!(detached, expected);
    drop((reader, writer));
    fs::remove_file(&path)?;
    fs::write(&path, [5; 16384])?;
    assert_eq!(fs::read(&path)?, [5; 16384]);
    mounted.unmount();
    let remounted = mount()?;
    assert_eq!(fs::read(&path)?, [5; 16384]);
    remounted.unmount();
    Ok(())
}

#[test]
fn xact_reopen_after_mutation() -> pbkfs::Result<()> {
    if !fuse_available()? {
        return Ok(());
    }
    let base = tempdir()?;
    let diff = tempdir()?;
    let target = tempdir()?;
    fs::create_dir(base.path().join("pg_xact"))?;
    let rel = "pg_xact/000000000007";
    fs::write(base.path().join(rel), [7; 8192])?;
    let mount = || spawn_overlay(Overlay::new(base.path(), diff.path())?, target.path());
    let mounted = mount()?;
    let path = target.path().join(rel);
    let tmp = target.path().join("pg_xact/000000000008");
    let check = |b, n| -> io::Result<()> {
        for _ in 0..3 {
            let bytes = fs::read(&path)?;
            assert_eq!(bytes.len(), n);
            assert!(bytes.iter().all(|x| *x == b));
        }
        Ok(())
    };
    check(7, 8192)?;
    let writer = OpenOptions::new().write(true).open(&path)?;
    writer.write_all_at(&[8; 8192], 0)?;
    writer.sync_all()?;
    check(8, 8192)?;
    thread::scope(|s| {
        for _ in 0..8 {
            s.spawn(|| check(8, 8192).unwrap());
        }
    });
    thread::scope(|scope| {
        for page in 0..4 {
            let writer = &writer;
            scope.spawn(move || writer.write_all_at(&[9; 2048], page * 2048).unwrap());
        }
    });
    writer.sync_data()?;
    check(9, 8192)?;
    writer.set_len(1024)?;
    check(9, 1024)?;
    drop(writer);
    let pinned = File::open(&path)?;
    fs::write(&tmp, [10; 1024])?;
    fs::rename(&tmp, &path)?;
    check(10, 1024)?;
    let mut buf = [0; 1024];
    pinned.read_exact_at(&mut buf, 0)?;
    assert_eq!(buf, [9; 1024]);
    drop(pinned);
    let pinned = File::open(&path)?;
    fs::remove_file(&path)?;
    assert_eq!(
        File::open(&path).unwrap_err().kind(),
        io::ErrorKind::NotFound
    );
    fs::write(&path, [11; 1024])?;
    pinned.read_exact_at(&mut buf, 0)?;
    assert_eq!(buf, [10; 1024]);
    drop(pinned);
    check(11, 1024)?;
    mounted.unmount();
    let remounted = mount()?;
    check(11, 1024)?;
    remounted.unmount();
    Ok(())
}
