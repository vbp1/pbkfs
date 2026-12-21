use super::{Overlay, PAGE_SIZE, PATCH_SLOT_SIZE};
use std::{fs, os::unix::fs::FileExt, path::Path, sync::Barrier, thread};
use tempfile::tempdir;

fn assert_released(overlay: &Overlay) {
    let files = overlay.inner.delta_file_locks.len();
    let blocks = overlay.inner.delta_block_locks.len();
    assert_eq!((files, blocks), (0, 0), "live file and block locks");
}

#[test]
fn range_io_releases_every_key() -> crate::Result<()> {
    let base = tempdir()?;
    let diff = tempdir()?;
    let overlay = Overlay::new(base.path(), diff.path())?;
    let rel = Path::new("12345");
    let mut data = vec![0; 128 * PAGE_SIZE];
    fs::write(base.path().join(rel), &data)?;
    for page in data.as_chunks_mut::<PAGE_SIZE>().0 {
        page[7] = 42;
    }
    overlay.write_at(rel, 0, &data)?;
    assert_released(&overlay);
    assert_eq!(overlay.read_range(rel, 0, data.len())?, Some(data));
    assert_released(&overlay);
    Ok(())
}

#[test]
fn invalid_slot_releases_locks_on_read_and_write() -> crate::Result<()> {
    let base = tempdir()?;
    let diff = tempdir()?;
    let overlay = Overlay::new(base.path(), diff.path())?;
    let rel = Path::new("12345");
    fs::write(base.path().join(rel), [0; PAGE_SIZE])?;
    overlay.write_at(rel, 0, &[1])?;
    let (patch, _) = overlay.delta_paths(rel);
    let file = fs::OpenOptions::new().write(true).open(patch)?;
    file.write_all_at(&[0xff], file.metadata()?.len() - PATCH_SLOT_SIZE as u64)?;
    let read = overlay.read_range(rel, 0, 1).unwrap_err();
    assert!(read.to_string().contains("unknown slot kind"), "{read:#}");
    assert_released(&overlay);
    let write = overlay.write_at(rel, 1, &[2]).unwrap_err();
    assert!(write.to_string().contains("unknown slot kind"), "{write:#}");
    assert_released(&overlay);
    Ok(())
}

#[test]
fn rename_preserves_both_pending_file_locks() -> crate::Result<()> {
    let base = tempdir()?;
    let diff = tempdir()?;
    let overlay = Overlay::new(base.path(), diff.path())?;
    let src = Path::new("12346");
    let dst = Path::new("12345");
    overlay.write_at(src, 0, &[1])?;
    overlay.write_at(dst, 0, &[2])?;
    // Simulate callers paused after lookup, before taking the per-path lock.
    let pending = [overlay.file_lock(src), overlay.file_lock(dst)];
    overlay.rename_pg_datafile(src, dst)?;
    for (path, lock) in [src, dst].into_iter().zip(pending) {
        let _guard = lock.write();
        assert!(overlay.file_lock(path).try_read().is_none(), "{path:?}");
    }
    assert_released(&overlay);
    Ok(())
}

#[test]
fn simultaneous_last_users_release_block_locks() -> crate::Result<()> {
    let base = tempdir()?;
    let diff = tempdir()?;
    let overlay = Overlay::new(base.path(), diff.path())?;
    let rel = Path::new("12345");
    let barrier = Barrier::new(2);
    thread::scope(|scope| {
        for _ in 0..2 {
            scope.spawn(|| {
                for block in 0..256 {
                    let lock = overlay.block_lock(rel, block);
                    barrier.wait();
                    drop(lock);
                }
            });
        }
    });
    assert_released(&overlay);
    Ok(())
}

#[test]
fn last_writer_leaves_pending_block_user_registered() -> crate::Result<()> {
    let base = tempdir()?;
    let diff = tempdir()?;
    let overlay = Overlay::new(base.path(), diff.path())?;
    let rel = Path::new("12345");
    let first = overlay.block_lock(rel, 0);
    let writer = first.write();
    let pending = overlay.block_lock(rel, 0);
    assert!(pending.try_read().is_none());
    drop(writer);
    drop(first);
    {
        let _guard = pending.write();
        thread::scope(|scope| {
            scope.spawn(|| {
                assert!(overlay.block_lock(rel, 0).try_read().is_none());
                assert!(overlay.block_lock(rel, 1).try_write().is_some());
            });
        });
    }
    drop(pending);
    assert_released(&overlay);
    Ok(())
}
