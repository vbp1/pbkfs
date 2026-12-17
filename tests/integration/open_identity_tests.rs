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

fn exercise(rel: &str, replacement: &str, rename: bool, backed: bool) -> pbkfs::Result<()> {
    if let Err(e) = OpenOptions::new().read(true).write(true).open("/dev/fuse") {
        if matches!(
            e.kind(),
            io::ErrorKind::NotFound | io::ErrorKind::PermissionDenied
        ) {
            eprintln!("skipping: /dev/fuse: {e}");
            return Ok(());
        }
        return Err(e.into());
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
    remounted.unmount();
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
