#[cfg(target_family = "unix")]
use std::os::unix::fs::{FileExt, MetadataExt, PermissionsExt};
use std::{
    fs,
    io::Read,
    io::Write,
    path::{Path, PathBuf},
};

use flate2::{write::ZlibEncoder, Compression};
use pbkfs::backup::metadata::{BackupMode, CompressionAlgorithm};
use pbkfs::env_lock;
use pbkfs::fs::delta::{
    create_full, create_patch, open_full, open_patch, write_full_page, write_full_ref_slot,
    write_patch_slot,
};
use pbkfs::fs::overlay::{Layer, Overlay};
use tempfile::tempdir;

#[path = "../common/delta_fixture.rs"]
mod delta_fixture;

const BLCKSZ: usize = 8192;

#[test]
fn overlay_reads_base_and_writes_to_diff() -> pbkfs::Result<()> {
    let base = tempdir()?;
    let diff = tempdir()?;

    let base_file = base.path().join("data.txt");
    fs::write(&base_file, b"base")?;

    let overlay = Overlay::new(base.path(), diff.path())?;

    let initial = overlay
        .read(Path::new("data.txt"))?
        .expect("base file should exist");
    assert_eq!(b"base", initial.as_slice());

    overlay.write(Path::new("data.txt"), b"diff")?;

    let reread = overlay.read(Path::new("data.txt"))?.expect("diff value");
    assert_eq!(b"diff", reread.as_slice());

    // Base file stays unchanged
    let base_after = fs::read(&base_file)?;
    assert_eq!(b"base", base_after.as_slice());

    Ok(())
}

#[test]
fn ordinary_file_truncate_overrides_backup_length() -> pbkfs::Result<()> {
    let base = tempdir()?;
    let diff = tempdir()?;
    let rel = Path::new("postgresql.auto.conf");
    let original = b"# original settings\n";
    fs::write(base.path().join(rel), original)?;
    let overlay = Overlay::new(base.path(), diff.path())?;
    overlay.ensure_copy_up(rel)?;
    let file = fs::OpenOptions::new()
        .write(true)
        .open(overlay.diff_root().join(rel))?;

    for len in [4, 0] {
        file.set_len(len)?;
        assert_eq!(overlay.logical_len_for(rel)?, Some(len));
        assert_eq!(overlay.read_range(rel, len, 1)?, Some(Vec::new()));
    }
    assert_eq!(fs::read(base.path().join(rel))?, original);
    Ok(())
}

#[test]
fn overlay_creates_new_files_in_diff_only() -> pbkfs::Result<()> {
    let base = tempdir()?;
    let diff = tempdir()?;
    let overlay = Overlay::new(base.path(), diff.path())?;

    let rel = Path::new("subdir/new.txt");
    overlay.write(rel, b"hello")?;

    // File should be readable through overlay but absent from base
    let contents = overlay.read(rel)?.expect("overlay read");
    assert_eq!(b"hello", contents.as_slice());

    let base_path = base.path().join(rel);
    assert!(!base_path.exists());

    // Diff path should exist under diff/data
    let diff_path = diff.path().join("data").join(rel);
    assert!(diff_path.exists());

    Ok(())
}

#[test]
fn copy_up_decompresses_compressed_file_on_first_read() -> pbkfs::Result<()> {
    let base = tempdir()?;
    let diff = tempdir()?;

    let original = b"compressed-hello-world";
    let compressed = zstd::stream::encode_all(&original[..], 3)?;
    let base_file = base.path().join("data.bin");
    fs::write(&base_file, compressed)?;

    let overlay =
        Overlay::new_with_compression(base.path(), diff.path(), Some(CompressionAlgorithm::Zstd))?;

    let roundtrip = overlay
        .read(Path::new("data.bin"))?
        .expect("data should be readable after decompress");
    assert_eq!(original.as_slice(), roundtrip.as_slice());

    // Base file stays compressed
    let base_bytes = fs::read(&base_file)?;
    assert_ne!(original.as_slice(), base_bytes.as_slice());

    // Diff contains decompressed copy
    let diff_path = diff.path().join("data").join("data.bin");
    assert!(diff_path.exists());
    let diff_bytes = fs::read(&diff_path)?;
    assert_eq!(original.as_slice(), diff_bytes.as_slice());

    Ok(())
}

#[test]
fn is_pg_datafile_recognizes_segments_and_forks() -> pbkfs::Result<()> {
    let base = tempdir()?;
    let diff = tempdir()?;
    let overlay = Overlay::new(base.path(), diff.path())?;

    let positive = [
        "12345",
        "base/16389/nested/16402_init.7",
        "pg_tblspc/42/PG_16_202307071/16389/nested/16402.9",
        "base/16389/16402",
        "base/16389/16402.1",
        "base/16389/16402_vm",
        "base/16389/16402_vm.2",
        "global/1262",
        "pg_tblspc/12345/PG_14_202107181/16384/16402_fsm",
    ];
    for p in positive {
        assert!(
            overlay.is_pg_datafile(Path::new(p)),
            "{p} should be datafile"
        );
    }

    let negative = [
        "",
        "/base/16389/16402",
        "base/16389/16402.0",
        "base/16389/16402.2a",
        "pg_tblspc/42/PG_16_202307071/16402",
        "pg_tblspc/PG_16_202307071/16389/16402",
        "base/16389/016402",
        "base/16389/abc",
        "base/16389/16402_ptrack",
        "pg_tblspc/12345/notpgver/16384/16402",
        "other/16389/16402",
    ];
    for p in negative {
        assert!(
            !overlay.is_pg_datafile(Path::new(p)),
            "{p} should NOT be datafile"
        );
    }

    Ok(())
}

#[test]
fn delta_read_empty_returns_base_page() -> pbkfs::Result<()> {
    let base = tempdir()?;
    let diff = tempdir()?;
    let rel = Path::new("base/1/16402");

    let base_path = base.path().join(rel);
    fs::create_dir_all(base_path.parent().unwrap())?;
    fs::write(&base_path, vec![7u8; BLCKSZ])?;

    let overlay = Overlay::new(base.path(), diff.path())?;
    let page = overlay
        .read_range(rel, 0, BLCKSZ)?
        .expect("page should be readable");
    assert_eq!(page.len(), BLCKSZ);
    assert!(page.iter().all(|b| *b == 7));
    Ok(())
}

#[test]
fn delta_read_applies_patch() -> pbkfs::Result<()> {
    let base = tempdir()?;
    let diff = tempdir()?;
    let rel = Path::new("base/1/16402");

    let base_path = base.path().join(rel);
    fs::create_dir_all(base_path.parent().unwrap())?;
    fs::write(&base_path, vec![0u8; BLCKSZ])?;

    let overlay = Overlay::new(base.path(), diff.path())?;
    let (patch_path, _) = overlay.delta_paths(rel);
    fs::create_dir_all(patch_path.parent().unwrap())?;
    create_patch(&patch_path)?;
    let patch_file = pbkfs::fs::delta::open_patch(&patch_path)?;
    // v2 payload: delta=0, value=5
    write_patch_slot(&patch_file, 0, &[0, 5u8])?;
    let (kind, flags, payload) = pbkfs::fs::delta::read_patch_slot(&patch_file, 0)?;
    assert!(matches!(kind, pbkfs::fs::delta::SlotKind::Patch));
    assert_ne!(flags & pbkfs::fs::delta::SLOT_FLAG_V2, 0);
    assert_eq!(payload, vec![0, 5u8]);

    let page = overlay
        .read_range(rel, 0, BLCKSZ)?
        .expect("page should be readable");
    assert_eq!(page[0], 5);
    Ok(())
}

#[test]
fn delta_read_full_ref_overrides_base() -> pbkfs::Result<()> {
    let base = tempdir()?;
    let diff = tempdir()?;
    let rel = Path::new("base/1/16402");

    let base_path = base.path().join(rel);
    fs::create_dir_all(base_path.parent().unwrap())?;
    fs::write(&base_path, vec![0u8; BLCKSZ])?;

    let overlay = Overlay::new(base.path(), diff.path())?;
    let (patch_path, full_path) = overlay.delta_paths(rel);
    fs::create_dir_all(patch_path.parent().unwrap())?;
    create_patch(&patch_path)?;
    create_full(&full_path)?;

    let patch_file = pbkfs::fs::delta::open_patch(&patch_path)?;
    let full_file = pbkfs::fs::delta::open_full(&full_path)?;
    write_full_ref_slot(&patch_file, 0)?;
    let page = [9u8; BLCKSZ];
    write_full_page(&full_file, 0, &page)?;
    let bm = pbkfs::fs::delta::load_bitmap_from_patch(&patch_path)?;
    assert_eq!(bm.get(0), 0b01);

    let page = overlay
        .read_range(rel, 0, BLCKSZ)?
        .expect("page should be readable");
    assert_eq!(page[0], 9);
    Ok(())
}

#[test]
fn delta_invalid_patch_magic_errors() -> pbkfs::Result<()> {
    let base = tempdir()?;
    let diff = tempdir()?;
    let rel = Path::new("base/1/16402");

    let base_path = base.path().join(rel);
    fs::create_dir_all(base_path.parent().unwrap())?;
    fs::write(&base_path, vec![0u8; BLCKSZ])?;

    let overlay = Overlay::new(base.path(), diff.path())?;
    let (patch_path, _) = overlay.delta_paths(rel);
    fs::create_dir_all(patch_path.parent().unwrap())?;
    fs::write(&patch_path, b"not-a-patch")?;

    let err = overlay
        .read_range(rel, 0, BLCKSZ)
        .expect_err("invalid patch should error");
    let is_patch_err = err
        .downcast_ref::<pbkfs::Error>()
        .map(|e| matches!(e, pbkfs::Error::InvalidPatchFile { .. }))
        .unwrap_or(false);
    assert!(is_patch_err);
    Ok(())
}

#[test]
fn delta_sparse_slot_defaults_to_base() -> pbkfs::Result<()> {
    let base = tempdir()?;
    let diff = tempdir()?;
    let rel = Path::new("base/1/16402");

    let base_path = base.path().join(rel);
    fs::create_dir_all(base_path.parent().unwrap())?;
    fs::write(&base_path, vec![3u8; BLCKSZ * 6])?;

    let overlay = Overlay::new(base.path(), diff.path())?;
    let (patch_path, _) = overlay.delta_paths(rel);
    fs::create_dir_all(patch_path.parent().unwrap())?;
    create_patch(&patch_path)?;
    // no slot written -> EMPTY

    let page = overlay
        .read_range(rel, BLCKSZ as u64 * 5, BLCKSZ)?
        .expect("page should be readable");
    assert!(page.iter().all(|b| *b == 3));
    Ok(())
}

#[test]
fn no_wal_read_does_not_materialize_diff() -> pbkfs::Result<()> {
    let base = tempdir()?;
    let diff = tempdir()?;
    let wal_rel = Path::new("pg_wal/000000010000000000000001");
    let wal_bytes = b"wal-base-bytes";

    fs::create_dir_all(base.path().join("pg_wal"))?;
    fs::write(base.path().join(wal_rel), wal_bytes)?;

    {
        let _guard = env_lock().lock();
        std::env::set_var("PBKFS_NO_WAL", "1");
    }
    let overlay = Overlay::new(base.path(), diff.path())?;

    let read_back = overlay
        .read_range(wal_rel, 0, wal_bytes.len())?
        .expect("wal should be readable");
    assert_eq!(wal_bytes.as_slice(), read_back.as_slice());

    let diff_wal = diff.path().join("data").join(wal_rel);
    assert!(
        !diff_wal.exists(),
        "non-materializing WAL read must not create diff copy"
    );

    {
        let _guard = env_lock().lock();
        std::env::remove_var("PBKFS_NO_WAL");
    }
    Ok(())
}

#[test]
fn overlay_no_wal_flag_reads_env() -> pbkfs::Result<()> {
    let base = tempdir()?;
    let diff = tempdir()?;

    {
        let _guard = env_lock().lock();
        std::env::set_var("PBKFS_NO_WAL", "1");
        let overlay = Overlay::new(base.path(), diff.path())?;
        assert!(overlay.no_wal(), "no_wal flag should reflect env var");
        std::env::remove_var("PBKFS_NO_WAL");
    }

    Ok(())
}

#[test]
fn delta_segments_are_isolated() -> pbkfs::Result<()> {
    let base = tempdir()?;
    let diff = tempdir()?;
    let rel0 = Path::new("base/1/16402");
    let rel1 = Path::new("base/1/16402.1");

    // Create base for both segments.
    fs::create_dir_all(base.path().join("base/1"))?;
    fs::write(base.path().join(rel0), vec![0u8; BLCKSZ])?;
    fs::write(base.path().join(rel1), vec![0u8; BLCKSZ])?;

    let overlay = Overlay::new(base.path(), diff.path())?;

    // Write patch only to segment .1
    let (patch_seg, _) = overlay.delta_paths(rel1);
    fs::create_dir_all(patch_seg.parent().unwrap())?;
    create_patch(&patch_seg)?;
    let f = pbkfs::fs::delta::open_patch(&patch_seg)?;
    // v2 payload: delta=0, value=0xAA
    write_patch_slot(&f, 0, &[0, 0xAA])?;
    let bm = pbkfs::fs::delta::load_bitmap_from_patch(&patch_seg)?;
    assert_eq!(bm.get(0), 0b10);
    let (k, flags, payload) = pbkfs::fs::delta::read_patch_slot(&f, 0)?;
    assert!(matches!(k, pbkfs::fs::delta::SlotKind::Patch));
    assert_ne!(flags & pbkfs::fs::delta::SLOT_FLAG_V2, 0);
    assert_eq!(payload, vec![0, 0xAA]);

    // Reading base segment should not see changes.
    let page0 = overlay
        .read_range(rel0, 0, BLCKSZ)?
        .expect("page should be readable");
    assert_eq!(page0[0], 0);

    // Segment .1 still readable.
    let page1 = overlay
        .read_range(rel1, 0, BLCKSZ)?
        .expect("page should be readable");
    assert_eq!(page1[0], 0xAA);
    Ok(())
}

#[test]
fn delta_truncate_to_zero_clears_patch_and_full() {
    let base = tempdir().unwrap();
    let diff = tempdir().unwrap();
    let rel = Path::new("base/1/16402");

    // Create base and delta artifacts.
    let base_path = base.path().join(rel);
    fs::create_dir_all(base_path.parent().unwrap()).unwrap();
    fs::write(&base_path, vec![1u8; BLCKSZ]).unwrap();

    let overlay = Overlay::new(base.path(), diff.path()).unwrap();
    let (patch_path, full_path) = overlay.delta_paths(rel);
    fs::create_dir_all(patch_path.parent().unwrap()).unwrap();
    create_patch(&patch_path).unwrap();
    create_full(&full_path).unwrap();
    let patch_file = pbkfs::fs::delta::open_patch(&patch_path).unwrap();
    write_patch_slot(&patch_file, 0, &[0, 0, 1, 0, 9]).unwrap();

    overlay.truncate_pg_datafile(rel, 0).unwrap();

    assert!(!patch_path.exists());
    assert!(!full_path.exists());
    assert!(overlay
        .read_range(rel, 0, BLCKSZ)
        .unwrap()
        .expect("page")
        .iter()
        .all(|b| *b == 0));
}

#[test]
fn first_delta_after_clean_reads_is_visible_without_remount() -> pbkfs::Result<()> {
    let base = tempdir()?;
    let diff = tempdir()?;
    let rel = Path::new("base/1/16402");
    fs::create_dir_all(base.path().join("base/1"))?;
    fs::write(base.path().join(rel), [0; BLCKSZ])?;
    let view = Overlay::new(base.path(), diff.path())?;
    for _ in 0..3 {
        assert_eq!(view.read_range(rel, 0, 3)?.unwrap(), [0; 3]);
    }
    let (patch, full) = view.delta_paths(rel);
    assert!(!patch.try_exists()? && !full.try_exists()?);
    view.write_at(rel, 0, b"abc")?;
    assert_eq!(view.read_range(rel, 0, 3)?.unwrap(), b"abc");
    view.truncate_pg_datafile(rel, 0)?;
    view.write_at(rel, 1, b"d")?;
    assert_eq!(view.read_range(rel, 0, 2)?.unwrap(), [0, b'd']);
    Ok(())
}

#[test]
fn delta_writers_revalidate_both_headers_on_reopen() -> pbkfs::Result<()> {
    let base = tempdir()?;
    let diff = tempdir()?;
    let rel = Path::new("base/1/16402");
    fs::create_dir_all(base.path().join("base/1"))?;
    fs::write(base.path().join(rel), [0; BLCKSZ])?;
    let overlay = Overlay::new(base.path(), diff.path())?;
    overlay.write_at(rel, 0, b"old")?;
    let (patch, full) = overlay.delta_paths(rel);
    drop(overlay);
    for path in [patch, full] {
        let original = fs::read(&path)?;
        let file = fs::OpenOptions::new().write(true).open(&path)?;
        file.write_all_at(b"?", 0)?;
        let overlay = Overlay::new(base.path(), diff.path())?;
        let error = overlay.write_at(rel, 0, b"bad").unwrap_err();
        assert!(error.to_string().contains("bad magic"), "{error}");
        file.write_all_at(&original[..1], 0)?;
        assert_eq!(overlay.read_range(rel, 0, 3)?.unwrap(), b"old");
        overlay.write_at(rel, 0, b"old")?;
    }
    Ok(())
}

#[test]
fn delta_writers_follow_rename_unlink_and_truncate() -> pbkfs::Result<()> {
    let base = tempdir()?;
    let diff = tempdir()?;
    let src = Path::new("base/1/16402");
    let dst = Path::new("base/1/16403");
    fs::create_dir_all(base.path().join("base/1"))?;
    for rel in [src, dst] {
        fs::write(base.path().join(rel), [0; BLCKSZ])?;
    }
    let overlay = Overlay::new(base.path(), diff.path())?;
    overlay.write_at(src, 0, b"src")?;
    overlay.write_at(dst, 0, b"dst")?;
    overlay.rename_pg_datafile(src, dst)?;
    overlay.write_at(dst, 1, b"!")?;
    overlay.write_at(src, 0, b"new")?;
    assert_eq!(overlay.read_range(dst, 0, 3)?.unwrap(), b"s!c");
    overlay.unlink_pg_datafile(src)?;
    overlay.write_at(src, 0, b"two")?;
    overlay.truncate_pg_datafile(dst, 0)?;
    overlay.write_at(dst, 0, b"end")?;
    for rel in [src, dst] {
        overlay.fsync_path(rel, false)?;
    }
    drop(overlay);
    let remount = Overlay::new(base.path(), diff.path())?;
    assert_eq!(remount.read_range(src, 0, 3)?.unwrap(), b"two");
    assert_eq!(remount.read_range(dst, 0, 3)?.unwrap(), b"end");
    Ok(())
}

#[test]
fn datafile_partial_write_preserves_unwritten_bytes() -> pbkfs::Result<()> {
    let base = tempdir()?;
    let diff = tempdir()?;
    let rel = Path::new("base/1/16402");

    let base_path = base.path().join(rel);
    fs::create_dir_all(base_path.parent().unwrap())?;
    fs::write(&base_path, vec![1u8; BLCKSZ])?;

    let overlay = Overlay::new(base.path(), diff.path())?;
    overlay.write_at(rel, 3, b"abc")?;

    let page = overlay.read_range(rel, 0, BLCKSZ)?.expect("page");
    assert_eq!(&page[..3], &[1, 1, 1]);
    assert_eq!(&page[3..6], b"abc");
    assert!(page[6..].iter().all(|b| *b == 1));
    Ok(())
}

#[test]
fn datafile_partial_write_after_truncate_zero_extends_from_zeroes() -> pbkfs::Result<()> {
    let base = tempdir()?;
    let diff = tempdir()?;
    let rel = Path::new("base/1/16403");

    let base_path = base.path().join(rel);
    fs::create_dir_all(base_path.parent().unwrap())?;
    fs::write(&base_path, vec![1u8; BLCKSZ])?;

    let overlay = Overlay::new(base.path(), diff.path())?;
    overlay.truncate_pg_datafile(rel, 0)?;
    overlay.write_at(rel, 5, b"xy")?;

    let data = overlay.read_range(rel, 0, 16)?.expect("page");
    assert_eq!(data, vec![0, 0, 0, 0, 0, b'x', b'y']);
    assert_eq!(overlay.logical_len_for(rel)?, Some(7));
    Ok(())
}

#[test]
fn datafile_sparse_write_after_truncate_zero_keeps_unwritten_blocks_zero() -> pbkfs::Result<()> {
    let base = tempdir()?;
    let diff = tempdir()?;
    let rel = Path::new("base/1/16404");

    let base_path = base.path().join(rel);
    fs::create_dir_all(base_path.parent().unwrap())?;
    fs::write(&base_path, vec![1u8; BLCKSZ * 2])?;

    let overlay = Overlay::new(base.path(), diff.path())?;
    overlay.truncate_pg_datafile(rel, 0)?;
    overlay.write_at(rel, BLCKSZ as u64 + 5, b"xy")?;

    let first = overlay.read_range(rel, 0, 16)?.expect("first block");
    assert_eq!(first, vec![0; 16]);

    let second = overlay
        .read_range(rel, BLCKSZ as u64, 8)?
        .expect("second block");
    assert_eq!(second, vec![0, 0, 0, 0, 0, b'x', b'y']);
    assert_eq!(overlay.logical_len_for(rel)?, Some(BLCKSZ as u64 + 7));
    Ok(())
}

#[test]
fn delta_extend_without_write_returns_zeroes() {
    let base = tempdir().unwrap();
    let diff = tempdir().unwrap();
    let rel = Path::new("base/1/16402");

    let base_path = base.path().join(rel);
    fs::create_dir_all(base_path.parent().unwrap()).unwrap();
    fs::write(&base_path, vec![0u8; BLCKSZ]).unwrap();

    let overlay = Overlay::new(base.path(), diff.path()).unwrap();
    overlay
        .truncate_pg_datafile(rel, (BLCKSZ as u64) * 2)
        .unwrap();

    // Second block should read as zeros, with no delta files created.
    let page = overlay
        .read_range(rel, BLCKSZ as u64, BLCKSZ)
        .unwrap()
        .expect("page");
    assert!(page.iter().all(|b| *b == 0));
    let (patch_path, full_path) = overlay.delta_paths(rel);
    assert!(!patch_path.exists());
    assert!(!full_path.exists());
}

#[test]
fn metadata_lookup_honors_database_prefixed_datafile_entries() -> pbkfs::Result<()> {
    let base = tempdir()?;
    let diff = tempdir()?;
    let root = base.path().join("FULL/database");
    fs::create_dir_all(root.join("base/1"))?;
    fs::write(root.join("base/1/2662"), vec![0u8; BLCKSZ])?;
    fs::write(root.join("base/1/2662_fsm"), vec![0u8; BLCKSZ])?;
    fs::write(
        base.path().join("FULL/backup_content.control"),
        concat!(
            r#"{"path":"database/base/1/2662","is_datafile":"1","compress_alg":"none","external_dir_num":"0","n_blocks":"1"}"#,
            "\n",
            r#"{"path":"database/base/1/2662_fsm","is_datafile":"0","compress_alg":"none","external_dir_num":"0","n_blocks":"1"}"#,
            "\n"
        ),
    )?;

    let overlay = Overlay::new_with_layers(
        root.clone(),
        diff.path(),
        vec![Layer {
            root,
            compression: None,
            incremental: false,
            backup_mode: BackupMode::Full,
        }],
    )?;

    assert!(overlay.top_layer_has_datafile(Path::new("base/1/2662")));
    assert!(overlay.is_pg_datafile(Path::new("base/1/2662")));
    assert!(!overlay.is_pg_datafile(Path::new("base/1/2662_fsm")));
    Ok(())
}

#[test]
fn delta_write_stores_patch_for_small_change() -> pbkfs::Result<()> {
    let base = tempdir()?;
    let diff = tempdir()?;
    let rel = Path::new("base/1/16402");

    // base datafile with zero page
    let base_path = base.path().join(rel);
    fs::create_dir_all(base_path.parent().unwrap())?;
    fs::write(&base_path, vec![0u8; BLCKSZ])?;

    let overlay = Overlay::new(base.path(), diff.path())?;

    // Write a tiny change (still block aligned).
    let mut page = vec![0u8; BLCKSZ];
    page[10] = 7;
    overlay.write_at(rel, 0, &page)?;

    // .patch should exist with PATCH kind, .full absent or empty hole.
    let (patch_path, full_path) = overlay.delta_paths(rel);
    assert!(patch_path.exists(), "patch file should be created");
    let patch_meta = fs::metadata(&patch_path)?;
    assert!(patch_meta.len() >= 512);
    let full_meta = fs::metadata(&full_path).ok();
    if let Some(meta) = full_meta {
        // full may exist but should not have a real page allocated
        assert!(meta.len() <= 4096 + 8192);
    }

    // Read returns modified page without needing diff copy.
    let read = overlay
        .read_range(rel, 0, BLCKSZ)?
        .expect("read should succeed");
    assert_eq!(read.len(), BLCKSZ);
    assert_eq!(read[10], 7);
    Ok(())
}

#[test]
fn delta_write_stores_full_for_large_change() -> pbkfs::Result<()> {
    let base = tempdir()?;
    let diff = tempdir()?;
    let rel = Path::new("base/1/16402");

    let base_path = base.path().join(rel);
    fs::create_dir_all(base_path.parent().unwrap())?;
    fs::write(&base_path, vec![0u8; BLCKSZ])?;

    let overlay = Overlay::new(base.path(), diff.path())?;

    // A compressible dense page would fit a PATCH_LZ4 slot.
    let page = delta_fixture::dense_page(1);
    overlay.write_at(rel, 0, &page)?;

    let (patch_path, full_path) = overlay.delta_paths(rel);
    assert!(patch_path.exists());
    assert!(full_path.exists());

    // Patch slot should be FULL_REF and full file should have data at block 0.
    let full_data = fs::read(&full_path)?;
    assert!(
        full_data.len() >= 4096 + BLCKSZ,
        "full file should contain at least one page"
    );

    let read = overlay
        .read_range(rel, 0, BLCKSZ)?
        .expect("read should succeed");
    assert_eq!(read, page);
    Ok(())
}

#[test]
fn delta_read_prefers_patch_without_materializing_full_page() -> pbkfs::Result<()> {
    let base = tempdir()?;
    let diff = tempdir()?;
    let rel = Path::new("base/1/16402");

    let base_path = base.path().join(rel);
    fs::create_dir_all(base_path.parent().unwrap())?;
    fs::write(&base_path, vec![0u8; BLCKSZ])?;

    let overlay = Overlay::new(base.path(), diff.path())?;

    // Write small patch then remove any diff datafile if created (should not be).
    let mut page = vec![0u8; BLCKSZ];
    page[20] = 5;
    overlay.write_at(rel, 0, &page)?;

    let diff_data = diff.path().join("data").join(rel);
    assert!(!diff_data.exists(), "diff datafile should remain absent");

    let read = overlay
        .read_range(rel, 0, BLCKSZ)?
        .expect("read should succeed");
    assert_eq!(read[20], 5);
    assert!(!diff_data.exists(), "read should not create diff copy");
    Ok(())
}

#[test]
fn unsupported_compression_algorithm_fails_fast() {
    let result = CompressionAlgorithm::from_pg_probackup("pglz");
    assert!(result.is_err());
}

#[test]
fn sparse_incremental_materializes_from_base() -> pbkfs::Result<()> {
    let base = tempdir()?;
    let inc = tempdir()?;
    let diff = tempdir()?;

    // Base full file with content
    let base_file = base.path().join("FULL1").join("database");
    let base_data = vec![b'A'; BLCKSZ * 2];
    fs::create_dir_all(&base_file)?;
    fs::write(base_file.join("tbl"), &base_data)?;

    // Incremental file writes only second block using pagemap-aware layout.
    let inc_db = inc.path().join("INC1").join("database");
    fs::create_dir_all(&inc_db)?;
    let inc_path = inc_db.join("tbl");
    let mut inc_file = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&inc_path)?;
    write_incremental_entry(&mut inc_file, 1, &vec![b'B'; BLCKSZ])?;
    fs::write(inc_path.with_extension("pagemap"), [0b00000010])?;

    // Build overlay with layers: inc then base
    let layers = vec![
        Layer {
            root: inc.path().join("INC1").join("database"),
            compression: None,
            incremental: true,
            backup_mode: BackupMode::Delta,
        },
        Layer {
            root: base.path().join("FULL1").join("database"),
            compression: None,
            incremental: false,
            backup_mode: BackupMode::Full,
        },
    ];
    let overlay = Overlay::new_with_layers(base.path(), diff.path(), layers)?;

    let materialized = overlay.read(Path::new("tbl"))?.expect("materialized file");
    assert_eq!(8192 * 2, materialized.len());
    assert_eq!(&base_data[..8192], &materialized[..8192]);
    assert_eq!(&vec![b'B'; 8192][..], &materialized[8192..]);

    Ok(())
}

#[test]
fn incremental_page_backup_reconstructs_full_file() -> pbkfs::Result<()> {
    let base = tempdir()?;
    let inc = tempdir()?;
    let diff = tempdir()?;

    let rel = Path::new("base/1/rel");

    // Base FULL content: three pages.
    let base_path = base.path().join("FULL").join("database").join(rel);
    fs::create_dir_all(base_path.parent().unwrap())?;
    let mut base_bytes = Vec::new();
    base_bytes.extend(vec![b'A'; BLCKSZ]);
    base_bytes.extend(vec![b'B'; BLCKSZ]);
    base_bytes.extend(vec![b'C'; BLCKSZ]);
    fs::write(&base_path, &base_bytes)?;

    // Incremental PAGE backup with changes to blocks 0 and 2.
    let inc_path = inc.path().join("INC").join("database").join(rel);
    fs::create_dir_all(inc_path.parent().unwrap())?;
    let mut inc_file = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&inc_path)?;
    let block0 = vec![b'X'; BLCKSZ];
    write_incremental_entry(&mut inc_file, 0, &block0)?;
    let block2 = vec![b'Y'; BLCKSZ];
    write_incremental_entry(&mut inc_file, 2, &block2)?;

    // Sidecar pagemap indicating blocks 0 and 2 changed.
    fs::write(inc_path.with_extension("pagemap"), [0b00000101])?;

    let layers = vec![
        Layer {
            root: inc.path().join("INC").join("database"),
            compression: None,
            incremental: true,
            backup_mode: BackupMode::Page,
        },
        Layer {
            root: base.path().join("FULL").join("database"),
            compression: None,
            incremental: false,
            backup_mode: BackupMode::Full,
        },
    ];

    let overlay = Overlay::new_with_layers(base.path(), diff.path(), layers)?;
    let result = overlay.read(rel)?.expect("materialized file");

    assert_eq!(&result[..BLCKSZ], &block0[..]);
    assert_eq!(&result[BLCKSZ..BLCKSZ * 2], &vec![b'B'; BLCKSZ][..]);
    assert_eq!(&result[BLCKSZ * 2..BLCKSZ * 3], &block2[..]);

    // Diff should contain reconstructed file.
    let diff_path = diff.path().join("data").join(rel);
    let diff_bytes = fs::read(diff_path)?;
    assert_eq!(result, diff_bytes);

    Ok(())
}

#[test]
fn page_mode_incremental_without_pagemap_falls_back() -> pbkfs::Result<()> {
    let base = tempdir()?;
    let inc = tempdir()?;
    let diff = tempdir()?;

    let rel = Path::new("base/16389/1259");

    // Base FULL content: two pages in pg_probackup page-stream format.
    let base_path = base.path().join("FULL").join("database").join(rel);
    fs::create_dir_all(base_path.parent().unwrap())?;
    let mut base_file = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&base_path)?;
    write_incremental_entry(&mut base_file, 0, &vec![b'A'; BLCKSZ])?;
    write_incremental_entry(&mut base_file, 1, &vec![b'B'; BLCKSZ])?;

    // Incremental PAGE-mode file without pagemap (pg_probackup skips pagemap
    // for main-fork relations). Contains only block 0.
    let inc_path = inc.path().join("INC").join("database").join(rel);
    fs::create_dir_all(inc_path.parent().unwrap())?;
    let mut inc_file = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&inc_path)?;
    let block0 = vec![b'X'; BLCKSZ];
    write_incremental_entry(&mut inc_file, 0, &block0)?;

    let layers = vec![
        Layer {
            root: inc.path().join("INC").join("database"),
            compression: None,
            incremental: true,
            backup_mode: BackupMode::Delta,
        },
        Layer {
            root: base.path().join("FULL").join("database"),
            compression: None,
            incremental: false,
            backup_mode: BackupMode::Full,
        },
    ];

    let overlay = Overlay::new_with_layers(base.path(), diff.path(), layers)?;

    let data = overlay.read_range(rel, 0, BLCKSZ * 2)?.expect("file data");

    assert_eq!(data.len(), BLCKSZ * 2);
    assert_eq!(&data[..BLCKSZ], &block0[..]);
    assert_eq!(&data[BLCKSZ..], &vec![b'B'; BLCKSZ][..]);

    // Non-materializing read should not leave a diff copy behind.
    let diff_path = diff.path().join("data").join(rel);
    assert!(!diff_path.exists());

    Ok(())
}

#[cfg(target_os = "linux")]
#[test]
fn datafile_metadata_defers_open_until_page_read() -> pbkfs::Result<()> {
    use std::{ffi::CString, io::ErrorKind, os::fd::FromRawFd};

    let base = tempdir()?;
    let diff = tempdir()?;
    let rel = Path::new("base/1/2662");
    let root = base.path().join("database");
    let path = root.join(rel);
    fs::create_dir_all(path.parent().unwrap())?;
    write_incremental_entry(&mut fs::File::create(&path)?, 0, &[42; BLCKSZ])?;
    fs::write(
        base.path().join("backup_content.control"),
        r#"{"path":"base/1/2662","is_datafile":"1","n_blocks":"1","full_size":"8192"}"#,
    )?;

    // SAFETY: inotify_init1 returns a new descriptor owned by this test.
    let fd = unsafe { libc::inotify_init1(libc::IN_NONBLOCK | libc::IN_CLOEXEC) };
    if fd < 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    // SAFETY: fd is valid and ownership is transferred exactly once.
    let mut events = unsafe { fs::File::from_raw_fd(fd) };
    let name = CString::new(path.as_os_str().as_encoded_bytes())?;
    // SAFETY: name is NUL-terminated and lives through the call.
    if unsafe { libc::inotify_add_watch(fd, name.as_ptr(), libc::IN_OPEN) } < 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    let overlay = Overlay::new(&root, diff.path())?;
    assert_eq!(overlay.logical_len_for(rel)?, Some(BLCKSZ as u64));
    let mut buf = [0; 256];
    assert_eq!(
        events.read(&mut buf).unwrap_err().kind(),
        ErrorKind::WouldBlock
    );
    assert_eq!(overlay.read_range(rel, 0, 1)?, Some(vec![42]));
    assert!(events.read(&mut buf)? > 0);
    Ok(())
}

#[test]
fn target_block_count_limits_an_inherited_datafile() -> pbkfs::Result<()> {
    let base = tempdir()?;
    let diff = tempdir()?;
    let rel = Path::new("base/1/2662");
    let full = base.path().join("FULL/database");
    let inc = base.path().join("DELTA/database");
    fs::create_dir_all(full.join("base/1"))?;
    fs::create_dir_all(&inc)?;
    let mut file = fs::File::create(full.join(rel))?;
    write_incremental_entry(&mut file, 0, &[42; BLCKSZ])?;
    write_incremental_entry(&mut file, 1, &[43; BLCKSZ])?;
    fs::write(
        base.path().join("DELTA/backup_content.control"),
        r#"{"path":"base/1/2662","is_datafile":"1","size":"-1","n_blocks":"1"}"#,
    )?;
    let layers = vec![
        Layer {
            root: inc,
            compression: None,
            incremental: true,
            backup_mode: BackupMode::Delta,
        },
        Layer {
            root: full,
            compression: None,
            incremental: false,
            backup_mode: BackupMode::Full,
        },
    ];
    let overlay = Overlay::new_with_layers(base.path(), diff.path(), layers)?;
    assert_eq!(overlay.logical_len_for(rel)?, Some(BLCKSZ as u64));
    assert_eq!(overlay.read_range(rel, 0, 1)?, Some(vec![42]));
    Ok(())
}

#[test]
fn page_mode_incremental_respects_full_size_metadata() -> pbkfs::Result<()> {
    let base = tempdir()?;
    let inc = tempdir()?;
    let diff = tempdir()?;

    let rel = Path::new("base/16389/16402");

    // Base FULL content: three pages in pg_probackup page-stream format.
    let base_path = base.path().join("FULL").join("database").join(rel);
    fs::create_dir_all(base_path.parent().unwrap())?;
    let mut base_file = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&base_path)?;
    write_incremental_entry(&mut base_file, 0, &vec![b'A'; BLCKSZ])?;
    write_incremental_entry(&mut base_file, 1, &vec![b'B'; BLCKSZ])?;
    let block2 = vec![b'C'; BLCKSZ];
    write_incremental_entry(&mut base_file, 2, &block2)?;

    // Incremental DELTA file with only block 0 changed in the page stream.
    let inc_root = inc.path().join("INC");
    let inc_path = inc_root.join("database").join(rel);
    fs::create_dir_all(inc_path.parent().unwrap())?;
    let mut inc_file = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&inc_path)?;
    let block0 = vec![b'X'; BLCKSZ];
    write_incremental_entry(&mut inc_file, 0, &block0)?;

    // pg_probackup writes backup_content.control next to database/ for the backup root.
    let bc_path = inc_root.join("backup_content.control");
    fs::write(
        &bc_path,
        format!(
            "{{\"path\":\"{}\", \"size\":\"{}\", \"mode\":\"33152\", \"is_datafile\":\"1\", \"is_cfs\":\"0\", \"crc\":\"0\", \"compress_alg\":\"none\", \"external_dir_num\":\"0\", \"dbOid\":\"16389\", \"full_size\":\"{}\", \"n_blocks\":\"3\"}}\n",
            rel.display(),
            inc_file.metadata()?.len(),
            BLCKSZ * 3
        ),
    )?;

    let layers = vec![
        Layer {
            root: inc_root.join("database"),
            compression: None,
            incremental: true,
            backup_mode: BackupMode::Delta,
        },
        Layer {
            root: base.path().join("FULL").join("database"),
            compression: None,
            incremental: false,
            backup_mode: BackupMode::Full,
        },
    ];

    let overlay = Overlay::new_with_layers(base.path(), diff.path(), layers)?;

    // Logical length should use metadata (3 blocks) even though the page stream has only block 0.
    let logical = overlay.logical_len_for(rel)?.expect("logical length");
    assert_eq!(logical, (BLCKSZ * 3) as u64);

    // Reading block 2 must succeed (falling back to base layer) and return base contents, not EOF.
    let data = overlay
        .read_range(rel, (BLCKSZ * 2) as u64, BLCKSZ)?
        .expect("data for block 2");
    assert_eq!(data.len(), BLCKSZ);
    assert_eq!(&data[..], &block2[..]);

    // Non-materializing read should not require a diff copy; if one appears,
    // it must match the data we just read.
    let diff_path = diff.path().join("data").join(rel);
    if diff_path.exists() {
        let diff_bytes = fs::read(&diff_path)?;
        assert_eq!(diff_bytes.len(), BLCKSZ * 3);
        assert_eq!(&diff_bytes[BLCKSZ * 2..], &block2[..]);
    }

    Ok(())
}

#[test]
fn compressed_incremental_pages_are_applied() -> pbkfs::Result<()> {
    let base = tempdir()?;
    let inc = tempdir()?;
    let diff = tempdir()?;

    let rel = Path::new("base/2/rel");

    // Base FULL content: two pages.
    let base_path = base.path().join("FULL").join("database").join(rel);
    fs::create_dir_all(base_path.parent().unwrap())?;
    let mut base_bytes = Vec::new();
    base_bytes.extend(vec![b'A'; BLCKSZ]);
    base_bytes.extend(vec![b'B'; BLCKSZ]);
    fs::write(&base_path, &base_bytes)?;

    // Incremental PAGE backup with block 1 compressed.
    let inc_path = inc.path().join("INC").join("database").join(rel);
    fs::create_dir_all(inc_path.parent().unwrap())?;
    let mut inc_file = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&inc_path)?;
    let block1 = vec![b'Z'; BLCKSZ];
    let compressed = compress_zlib_block(&block1)?;
    write_incremental_entry(&mut inc_file, 1, &compressed)?;

    fs::write(inc_path.with_extension("pagemap"), [0b00000010])?;

    let layers = vec![
        Layer {
            root: inc.path().join("INC").join("database"),
            compression: Some(CompressionAlgorithm::Zlib),
            incremental: true,
            backup_mode: BackupMode::Page,
        },
        Layer {
            root: base.path().join("FULL").join("database"),
            compression: None,
            incremental: false,
            backup_mode: BackupMode::Full,
        },
    ];

    let overlay = Overlay::new_with_layers(base.path(), diff.path(), layers)?;
    let result = overlay.read(rel)?.expect("materialized file");

    assert_eq!(&result[..BLCKSZ], &vec![b'A'; BLCKSZ][..]);
    assert_eq!(&result[BLCKSZ..BLCKSZ * 2], &block1[..]);

    Ok(())
}

#[test]
fn pagemap_mismatch_surfaces_error() {
    let base = tempdir().unwrap();
    let inc = tempdir().unwrap();
    let diff = tempdir().unwrap();

    let rel = Path::new("base/3/rel");

    // Base with two pages.
    let base_path = base.path().join("FULL").join("database").join(rel);
    fs::create_dir_all(base_path.parent().unwrap()).unwrap();
    let mut base_bytes = Vec::new();
    base_bytes.extend(vec![b'A'; BLCKSZ * 2]);
    fs::write(&base_path, &base_bytes).unwrap();

    // Incremental only contains block 1, but pagemap expects blocks 0 and 1.
    let inc_path = inc.path().join("INC").join("database").join(rel);
    fs::create_dir_all(inc_path.parent().unwrap()).unwrap();
    let mut inc_file = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&inc_path)
        .unwrap();
    write_incremental_entry(&mut inc_file, 1, &vec![b'Z'; BLCKSZ]).unwrap();
    fs::write(inc_path.with_extension("pagemap"), [0b00000011]).unwrap();

    let layers = vec![
        Layer {
            root: inc.path().join("INC").join("database"),
            compression: None,
            incremental: true,
            backup_mode: BackupMode::Page,
        },
        Layer {
            root: base.path().join("FULL").join("database"),
            compression: None,
            incremental: false,
            backup_mode: BackupMode::Full,
        },
    ];

    let overlay = Overlay::new_with_layers(base.path(), diff.path(), layers).unwrap();
    let err = overlay.read(rel).expect_err("expected failure");

    let has_incomplete = err
        .downcast_ref::<pbkfs::Error>()
        .map(|e| matches!(e, pbkfs::Error::IncompleteIncremental { .. }))
        .unwrap_or(false);
    assert!(has_incomplete, "expected IncompleteIncremental error");
}

#[cfg(target_os = "linux")]
#[test]
fn write_surfaces_enospc_from_diff_device() {
    let base = tempdir().unwrap();
    let diff = tempdir().unwrap();
    let overlay = Overlay::new(base.path(), diff.path()).unwrap();

    // Route the target to /dev/full so writes yield ENOSPC.
    let rel = Path::new("dev_full.bin");
    let target = diff.path().join("data").join(rel);
    fs::create_dir_all(target.parent().unwrap()).unwrap();
    std::os::unix::fs::symlink("/dev/full", &target).unwrap();

    let err = overlay
        .write(rel, b"payload")
        .expect_err("should propagate ENOSPC");
    let io_err = err
        .downcast_ref::<std::io::Error>()
        .expect("must be io error");
    let code = io_err.raw_os_error();
    assert!(code == Some(28) || code == Some(libc::EACCES));
}

#[cfg(target_family = "unix")]
#[test]
fn write_surfaces_eacces_when_diff_not_writable() {
    let base = tempdir().unwrap();
    let diff = tempdir().unwrap();
    let overlay = Overlay::new(base.path(), diff.path()).unwrap();

    // Make diff/data read-only to force EACCES on write.
    let diff_data = diff.path().join("data");
    fs::set_permissions(&diff_data, fs::Permissions::from_mode(0o555)).unwrap();

    let rel = Path::new("blocked/file.txt");
    let err = overlay
        .write(rel, b"cannot-write")
        .expect_err("should propagate EACCES");
    let io_err = err
        .downcast_ref::<std::io::Error>()
        .expect("must be io error");
    assert_eq!(io_err.kind(), std::io::ErrorKind::PermissionDenied);
}

#[test]
fn mixed_compression_chain_prefers_newest_layer() -> pbkfs::Result<()> {
    let compressed = tempdir()?;
    let base = tempdir()?;
    let diff = tempdir()?;

    // Newest layer: compressed zstd file
    let top_root = compressed.path().join("INC1").join("database");
    fs::create_dir_all(&top_root)?;
    let original = b"mixed-compression";
    let compressed_bytes = zstd::stream::encode_all(&original[..], 3)?;
    fs::write(top_root.join("tbl"), compressed_bytes)?;

    // Older layer: uncompressed base file with different contents
    let base_root = base.path().join("FULL1").join("database");
    fs::create_dir_all(&base_root)?;
    fs::write(base_root.join("tbl"), b"older-version")?;

    let layers = vec![
        Layer {
            root: top_root,
            compression: Some(CompressionAlgorithm::Zstd),
            incremental: false,
            backup_mode: BackupMode::Full,
        },
        Layer {
            root: base_root,
            compression: None,
            incremental: false,
            backup_mode: BackupMode::Full,
        },
    ];

    let overlay = Overlay::new_with_layers(base.path(), diff.path(), layers)?;
    let data = overlay
        .read(Path::new("tbl"))?
        .expect("should materialize from compressed top layer");

    assert_eq!(data.as_slice(), original);

    // Diff should now have decompressed bytes.
    let diff_path = overlay.diff_root().join("tbl");
    assert!(diff_path.exists());
    assert_eq!(fs::read(diff_path)?, original);

    Ok(())
}

#[test]
fn block_read_materializes_only_requested_blocks() -> pbkfs::Result<()> {
    let base = tempdir()?;
    let diff = tempdir()?;

    let rel = Path::new("tbl");

    // Three pages of distinct bytes so we can spot accidental full copy-up.
    let mut base_bytes = Vec::new();
    base_bytes.extend(vec![b'A'; BLCKSZ]);
    base_bytes.extend(vec![b'B'; BLCKSZ]);
    base_bytes.extend(vec![b'C'; BLCKSZ]);
    fs::write(base.path().join(rel), &base_bytes)?;

    let overlay = Overlay::new(base.path(), diff.path())?;

    // Read only the middle block.
    let middle = overlay
        .read_range(rel, BLCKSZ as u64, BLCKSZ)?
        .expect("block read");
    assert_eq!(vec![b'B'; BLCKSZ], middle);

    // Diff file should exist with block 1 written but block 0 still a hole.
    let diff_path = overlay.diff_root().join(rel);
    let meta = fs::metadata(&diff_path)?;
    assert_eq!(meta.len(), base_bytes.len() as u64);
    assert_eq!(overlay.logical_len_for(rel)?, Some(meta.len()));
    // Sparse indicator: allocated bytes smaller than logical length.
    assert!(meta.blocks() * 512 < meta.len());

    // First block in diff should remain zeroed (not copied from base).
    let mut first_block = vec![0u8; BLCKSZ];
    fs::File::open(&diff_path)?.read_exact(&mut first_block)?;
    assert_eq!(vec![0u8; BLCKSZ], first_block);

    Ok(())
}

#[test]
fn block_reads_respect_pagemap_and_remain_sparse() -> pbkfs::Result<()> {
    let base = tempdir()?;
    let inc = tempdir()?;
    let diff = tempdir()?;

    let rel = Path::new("delta/tbl");

    // Base with two blocks.
    let mut base_bytes = Vec::new();
    base_bytes.extend(vec![b'A'; BLCKSZ]);
    base_bytes.extend(vec![b'B'; BLCKSZ]);
    fs::create_dir_all(
        base.path()
            .join("FULL/database")
            .join(rel.parent().unwrap()),
    )?;
    fs::write(base.path().join("FULL/database").join(rel), &base_bytes)?;

    // Incremental changes only block 1.
    let inc_path = inc.path().join("INC/database").join(rel);
    fs::create_dir_all(inc_path.parent().unwrap())?;
    let mut inc_file = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&inc_path)?;
    write_incremental_entry(&mut inc_file, 1, &vec![b'Z'; BLCKSZ])?;
    fs::write(inc_path.with_extension("pagemap"), [0b00000010])?;

    let layers = vec![
        Layer {
            root: inc.path().join("INC").join("database"),
            compression: None,
            incremental: true,
            backup_mode: BackupMode::Delta,
        },
        Layer {
            root: base.path().join("FULL").join("database"),
            compression: None,
            incremental: false,
            backup_mode: BackupMode::Full,
        },
    ];

    let overlay = Overlay::new_with_layers(base.path(), diff.path(), layers)?;

    // Read block 0 only; should come from base, block 1 stays untouched.
    let blk0 = overlay.read_range(rel, 0, BLCKSZ)?.expect("block0");
    assert_eq!(vec![b'A'; BLCKSZ], blk0);

    // Block 1 should not be materialized yet (hole, zeros).
    let diff_path = overlay.diff_root().join(rel);
    let mut blk1 = vec![0u8; BLCKSZ];
    let read = fs::File::open(&diff_path)?.read_at(&mut blk1, BLCKSZ as u64)?;
    let slice = &blk1[..read];
    assert!(slice.iter().all(|b| *b == 0));

    // Now read block 1; should apply incremental page.
    let blk1_read = overlay
        .read_range(rel, BLCKSZ as u64, BLCKSZ)?
        .expect("block1");
    assert_eq!(vec![b'Z'; BLCKSZ], blk1_read);

    Ok(())
}

#[test]
fn datafile_reads_do_not_materialize_when_policy_disabled() -> pbkfs::Result<()> {
    let base = tempdir()?;
    let diff = tempdir()?;

    let rel = Path::new("base/1/12345");
    let base_root = base.path().join("FULL/database");
    fs::create_dir_all(base_root.join(rel.parent().unwrap()))?;
    let mut file = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(base_root.join(rel))?;
    write_incremental_entry(&mut file, 0, &vec![b'A'; BLCKSZ])?;
    write_incremental_entry(&mut file, 1, &vec![b'B'; BLCKSZ])?;

    let layers = vec![Layer {
        root: base_root,
        compression: None,
        incremental: false,
        backup_mode: BackupMode::Full,
    }];

    let overlay = Overlay::new_with_layers(base.path(), diff.path(), layers)?;

    assert!(
        !overlay.diff_root().join(rel).exists(),
        "diff should start empty for datafile"
    );

    let read = overlay.read_range(rel, 0, BLCKSZ * 2)?.expect("datafile");
    assert_eq!(read.len(), BLCKSZ * 2);

    let diff_path = overlay.diff_root().join(rel);
    if diff_path.exists() {
        let meta = fs::metadata(&diff_path)?;
        assert_eq!(meta.len(), 0, "materialize_on_read=0 must not copy blocks");
    }

    let metrics = overlay.metrics();
    assert_eq!(0, metrics.blocks_copied, "read should avoid copy-up");

    Ok(())
}

#[test]
fn write_at_updates_only_requested_range() -> pbkfs::Result<()> {
    let base = tempdir()?;
    let diff = tempdir()?;

    let rel = PathBuf::from("tbl");
    let base_path = base.path().join(&rel);
    fs::write(&base_path, vec![b'A'; BLCKSZ * 2])?;

    let overlay = Overlay::new(base.path(), diff.path())?;

    // Patch the second block without rewriting the first.
    overlay.write_at(&rel, BLCKSZ as u64, b"XYZ")?;

    let data = overlay.read(&rel)?.expect("patched file");
    assert_eq!(&data[..BLCKSZ], vec![b'A'; BLCKSZ]);
    assert_eq!(&data[BLCKSZ..BLCKSZ + 3], b"XYZ");
    assert!(data[BLCKSZ + 3..BLCKSZ + 8].iter().all(|b| *b == b'A'));

    Ok(())
}

#[test]
fn invalidate_cache_removes_cached_entries() -> pbkfs::Result<()> {
    let base = tempdir()?;
    let diff = tempdir()?;

    let rel = PathBuf::from("cache/me");
    fs::create_dir_all(
        base.path()
            .join("FULL/database")
            .join(rel.parent().unwrap()),
    )?;
    fs::write(
        base.path().join("FULL/database").join(&rel),
        vec![b'Q'; BLCKSZ],
    )?;

    let layers = vec![Layer {
        root: base.path().join("FULL/database"),
        compression: None,
        incremental: false,
        backup_mode: BackupMode::Full,
    }];
    let overlay = Overlay::new_with_layers(base.path(), diff.path(), layers)?;

    // Populate cache via a read.
    let _ = overlay.read_range(&rel, 0, BLCKSZ)?;
    assert!(overlay.debug_cache_keys().iter().any(|p| p == &rel));

    overlay.invalidate_cache(&rel);
    assert!(
        !overlay.debug_cache_keys().iter().any(|p| p == &rel),
        "cache entry should be dropped after invalidation"
    );

    Ok(())
}

#[test]
fn mixed_compression_block_decode() -> pbkfs::Result<()> {
    let base = tempdir()?;
    let inc = tempdir()?;
    let diff = tempdir()?;

    let rel = Path::new("comp/tbl");

    // Base block content.
    fs::create_dir_all(
        base.path()
            .join("FULL/database")
            .join(rel.parent().unwrap()),
    )?;
    fs::write(
        base.path().join("FULL/database").join(rel),
        vec![b'A'; BLCKSZ],
    )?;

    // Incremental top layer with zlib-compressed block 0.
    fs::create_dir_all(inc.path().join("INC/database").join(rel.parent().unwrap()))?;
    let inc_path = inc.path().join("INC/database").join(rel);
    let compressed = compress_zlib_block(&vec![b'Z'; BLCKSZ])?;
    let mut inc_file = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&inc_path)?;
    write_incremental_entry(&mut inc_file, 0, &compressed)?;
    fs::write(inc_path.with_extension("pagemap"), [0b00000001])?;

    let layers = vec![
        Layer {
            root: inc.path().join("INC").join("database"),
            compression: Some(CompressionAlgorithm::Zlib),
            incremental: true,
            backup_mode: BackupMode::Page,
        },
        Layer {
            root: base.path().join("FULL").join("database"),
            compression: None,
            incremental: false,
            backup_mode: BackupMode::Full,
        },
    ];

    let overlay = Overlay::new_with_layers(base.path(), diff.path(), layers)?;
    let blk = overlay.read_range(rel, 0, BLCKSZ)?.expect("block read");
    assert_eq!(vec![b'Z'; BLCKSZ], blk);

    Ok(())
}

#[test]
fn pg_probackup_lz4_page_stream_raw_block_decodes() -> pbkfs::Result<()> {
    let base = tempdir()?;
    let diff = tempdir()?;

    // Simulate a pg_probackup-style FULL datafile stored as a page stream:
    // [BackupPageHeader][payload] where payload is raw LZ4 block (no size prefix).
    let rel = Path::new("base/1/2662");
    let data_root = base.path().join("FULL").join("database");
    let full_path = data_root.join(rel);
    fs::create_dir_all(full_path.parent().unwrap())?;

    // Use highly compressible input so compressed_size < BLCKSZ and decode path is exercised.
    let page = vec![0u8; BLCKSZ];
    let compressed = lz4_flex::block::compress(&page);
    assert!(
        compressed.len() < BLCKSZ,
        "test requires compressed payload smaller than a page"
    );

    let mut file = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&full_path)?;
    write_incremental_entry(&mut file, 0, &compressed)?;

    // Provide a single FULL layer with LZ4 compression enabled so overlay attempts
    // to decompress per-page payloads.
    let layers = vec![Layer {
        root: data_root.clone(),
        compression: Some(CompressionAlgorithm::Lz4),
        incremental: false,
        backup_mode: BackupMode::Full,
    }];
    let overlay = Overlay::new_with_layers(base.path(), diff.path(), layers)?;

    // 1) Random page read via page stream indexing + per-page decompression.
    let decoded = overlay.read_range(rel, 0, BLCKSZ)?.expect("decoded page");
    assert_eq!(page, decoded);

    // 2) Full materialization into diff should produce a plain PostgreSQL file.
    overlay.ensure_copy_up(rel)?;
    let materialized = fs::read(diff.path().join("data").join(rel))?;
    assert_eq!(BLCKSZ, materialized.len());
    assert_eq!(page, materialized);

    Ok(())
}

#[test]
fn pg_probackup_zstd_page_stream_decodes() -> pbkfs::Result<()> {
    let base = tempdir()?;
    let diff = tempdir()?;

    // Simulate a pg_probackup-style FULL datafile stored as a page stream:
    // [BackupPageHeader][payload] where payload is a zstd frame (no size prefix).
    let rel = Path::new("base/1/2662");
    let data_root = base.path().join("FULL").join("database");
    let full_path = data_root.join(rel);
    fs::create_dir_all(full_path.parent().unwrap())?;

    // Use highly compressible input so compressed_size < BLCKSZ and the decode path is exercised.
    let page = vec![0u8; BLCKSZ];
    let compressed = zstd::stream::encode_all(&page[..], 1)?;
    assert!(
        compressed.len() < BLCKSZ,
        "test requires compressed payload smaller than a page"
    );

    let mut file = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&full_path)?;
    write_incremental_entry(&mut file, 0, &compressed)?;

    let layers = vec![Layer {
        root: data_root.clone(),
        compression: Some(CompressionAlgorithm::Zstd),
        incremental: false,
        backup_mode: BackupMode::Full,
    }];
    let overlay = Overlay::new_with_layers(base.path(), diff.path(), layers)?;

    // 1) Random page read via page stream indexing + per-page decompression.
    let decoded = overlay.read_range(rel, 0, BLCKSZ)?.expect("decoded page");
    assert_eq!(page, decoded);

    // 2) Full materialization into diff should produce a plain PostgreSQL file.
    overlay.ensure_copy_up(rel)?;
    let materialized = fs::read(diff.path().join("data").join(rel))?;
    assert_eq!(BLCKSZ, materialized.len());
    assert_eq!(page, materialized);

    Ok(())
}

#[test]
fn non_default_block_size_supported() -> pbkfs::Result<()> {
    let base = tempdir()?;
    let diff = tempdir()?;

    let rel = Path::new("custom/blksize.tbl");
    let block = 4096usize;

    // Two 4KiB pages.
    let mut base_bytes = Vec::new();
    base_bytes.extend(vec![b'X'; block]);
    base_bytes.extend(vec![b'Y'; block]);
    fs::create_dir_all(
        base.path()
            .join("FULL/database")
            .join(rel.parent().unwrap()),
    )?;
    fs::write(base.path().join("FULL/database").join(rel), &base_bytes)?;

    let overlay =
        Overlay::new_with_block_size(base.path().join("FULL/database"), diff.path(), block)?;
    let blk1 = overlay
        .read_range(rel, block as u64, block)?
        .expect("block1");
    assert_eq!(vec![b'Y'; block], blk1);

    Ok(())
}

#[test]
fn pg_datafile_range_read_does_not_extend_past_logical_len() -> pbkfs::Result<()> {
    let base = tempdir()?;
    let diff = tempdir()?;

    // Simulate a pg_probackup-style FULL datafile for relation "base/1/2662"
    // stored as a stream of BackupPageHeader + BLCKSZ page records.
    let rel = Path::new("base/1/2662");
    let data_root = base.path().join("FULL").join("database");
    let full_path = data_root.join(rel);
    fs::create_dir_all(full_path.parent().unwrap())?;

    // Build four pages with distinct byte patterns.
    let mut file = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&full_path)?;
    for block in 0u32..4 {
        let payload = vec![b'A' + (block as u8); BLCKSZ];
        write_incremental_entry(&mut file, block, &payload)?;
    }

    // pg_probackup records relation existence and datafile status in
    // backup_content.control. Create a minimal mock alongside the FULL root
    // so that Overlay::top_layer_has_datafile() and logical_len() behave as
    // they do for a real backup.
    let content_path = base.path().join("FULL").join("backup_content.control");
    fs::write(
        &content_path,
        concat!(
            r#"{"path":"base/1/2662","size":"-1","mode":"33152","is_datafile":"1","is_cfs":"0","crc":"0","compress_alg":"none","external_dir_num":"0","dbOid":"1","segno":"0","n_blocks":"4"}"#,
            "\n"
        ),
    )?;

    // Single FULL layer providing the per-page formatted datafile.
    let layers = vec![Layer {
        root: data_root.clone(),
        compression: None,
        incremental: false,
        backup_mode: BackupMode::Full,
    }];
    let overlay = Overlay::new_with_layers(base.path(), diff.path(), layers)?;

    // First, read the existing 4 * BLCKSZ bytes and ensure the payload matches.
    let first = overlay
        .read_range(rel, 0, BLCKSZ * 4)?
        .expect("existing range");
    assert_eq!(first.len(), BLCKSZ * 4);
    let diff_path = diff.path().join("data").join(rel);

    // Then, read a range starting exactly at logical EOF; we now serve zeros
    // (to avoid EIO during WAL replay) but should not extend the diff file.
    let beyond = overlay
        .read_range(rel, (BLCKSZ * 4) as u64, BLCKSZ)?
        .expect("beyond logical len");
    assert_eq!(beyond.len(), BLCKSZ);
    assert!(beyond.iter().all(|b| *b == 0));
    if diff_path.exists() {
        let meta_after = fs::metadata(&diff_path)?;
        assert_eq!(meta_after.len(), (BLCKSZ * 4) as u64);
    }

    Ok(())
}

#[test]
fn pg_datafile_delta_extends_logical_len() -> pbkfs::Result<()> {
    let base = tempdir()?;
    let diff = tempdir()?;

    // Build a single FULL datafile with one block.
    let rel = Path::new("base/1/2662");
    let data_root = base.path().join("FULL").join("database");
    fs::create_dir_all(data_root.join(rel.parent().unwrap()))?;
    let mut full_file = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(data_root.join(rel))?;
    write_incremental_entry(&mut full_file, 0, &vec![b'A'; BLCKSZ])?;

    // Minimal backup_content.control entry marking the relation as a datafile
    // with one block in the restored backup.
    let content_path = base.path().join("FULL").join("backup_content.control");
    fs::write(
        &content_path,
        concat!(
            r#"{"path":"base/1/2662","size":"-1","mode":"33152","is_datafile":"1","is_cfs":"0","crc":"0","compress_alg":"none","external_dir_num":"0","dbOid":"1","segno":"0","n_blocks":"1"}"#,
            "\n"
        ),
    )?;

    let layers = vec![Layer {
        root: data_root.clone(),
        compression: None,
        incremental: false,
        backup_mode: BackupMode::Full,
    }];
    let overlay = Overlay::new_with_layers(base.path(), diff.path(), layers)?;

    // Write a new block far beyond the base length via delta storage.
    let block_idx: u64 = 5;
    overlay.write_at(rel, block_idx * BLCKSZ as u64, &vec![b'Z'; BLCKSZ])?;

    // Logical length must include the newly written block (6 blocks total).
    let logical = overlay.logical_len_for(rel)?.expect("logical len");
    assert_eq!(logical, (block_idx + 1) * BLCKSZ as u64);

    Ok(())
}

#[test]
fn pg_datafile_zero_page_write_relies_on_cache() -> pbkfs::Result<()> {
    let base = tempdir()?;
    let diff = tempdir()?;

    // Base FULL datafile with a single block.
    let rel = Path::new("base/1/2662");
    let data_root = base.path().join("FULL").join("database");
    fs::create_dir_all(data_root.join(rel.parent().unwrap()))?;
    let mut full_file = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(data_root.join(rel))?;
    write_incremental_entry(&mut full_file, 0, &vec![b'A'; BLCKSZ])?;

    // Mark relation as a datafile with one block in backup metadata.
    let content_path = base.path().join("FULL").join("backup_content.control");
    fs::write(
        &content_path,
        concat!(
            r#"{"path":"base/1/2662","size":"-1","mode":"33152","is_datafile":"1","is_cfs":"0","crc":"0","compress_alg":"none","external_dir_num":"0","dbOid":"1","segno":"0","n_blocks":"1"}"#,
            "\n"
        ),
    )?;

    let layers = vec![Layer {
        root: data_root.clone(),
        compression: None,
        incremental: false,
        backup_mode: BackupMode::Full,
    }];
    let overlay = Overlay::new_with_layers(base.path(), diff.path(), layers)?;

    // Writing a zero-filled block far beyond the base length produces
    // DeltaDiff::Empty, so only cache-tracked max_written_end can extend EOF.
    let block_idx: u64 = 5;
    overlay.write_at(rel, block_idx * BLCKSZ as u64, &vec![0u8; BLCKSZ])?;

    let logical_with_cache = overlay.logical_len_for(rel)?.expect("logical len");
    assert_eq!(logical_with_cache, (block_idx + 1) * BLCKSZ as u64);

    // Dropping the cache simulates the FUSE invalidation that used to happen
    // before writes; logical length collapses back to metadata-only value.
    overlay.invalidate_cache(rel);
    let logical_after_invalidate = overlay
        .logical_len_for(rel)?
        .expect("logical len after invalidate");
    assert_eq!(
        logical_after_invalidate, BLCKSZ as u64,
        "cache invalidation must not run for datafiles"
    );

    Ok(())
}

#[test]
fn compressed_incremental_non_data_prefers_newest_layer() -> pbkfs::Result<()> {
    let base = tempdir()?;
    let inc_old = tempdir()?;
    let inc_new = tempdir()?;
    let diff = tempdir()?;

    let rel = Path::new("global/pg_control");

    // Old incremental layer with uncompressed contents.
    let old_root = inc_old.path().join("INC_OLD");
    fs::create_dir_all(old_root.join("global"))?;
    fs::write(old_root.join(rel), b"OLDER_CTRL")?;

    // Newest incremental layer: pg_control is stored as a plain control file
    // even when backup-level compression is enabled. We still mark the layer
    // as compressed in metadata to ensure the overlay special-cases this path.
    let new_root = inc_new.path().join("INC_NEW");
    fs::create_dir_all(new_root.join("global"))?;
    fs::write(new_root.join(rel), b"NEW_CTRL")?;

    // In real pg_probackup backups, pg_control is explicitly marked as
    // uncompressed (compress_alg = "none") in backup_content.control, even
    // when backup-level compression is enabled. Provide a minimal mock to
    // exercise the same behavior.
    let new_content = inc_new.path().join("backup_content.control");
    fs::write(
        &new_content,
        concat!(
            r#"{"path":"global/pg_control","size":"8192","mode":"33152","is_datafile":"0","is_cfs":"0","crc":"0","compress_alg":"none","external_dir_num":"0","dbOid":"0"}"#,
            "\n"
        ),
    )?;

    // Base FULL layer with different contents.
    let base_root = base.path().join("FULL");
    fs::create_dir_all(base_root.join("global"))?;
    fs::write(base_root.join(rel), b"BASE_CTRL")?;

    let layers = vec![
        Layer {
            root: new_root.clone(),
            compression: Some(CompressionAlgorithm::Zlib),
            incremental: true,
            backup_mode: BackupMode::Delta,
        },
        Layer {
            root: old_root.clone(),
            compression: None,
            incremental: true,
            backup_mode: BackupMode::Delta,
        },
        Layer {
            root: base_root.clone(),
            compression: None,
            incremental: false,
            backup_mode: BackupMode::Full,
        },
    ];

    let overlay = Overlay::new_with_layers(base.path(), diff.path(), layers)?;

    // Range read must materialize from the newest compressed incremental layer.
    let page = overlay
        .read_range(rel, 0, BLCKSZ)?
        .expect("pg_control contents");
    assert!(page.starts_with(b"NEW_CTRL"));

    let diff_path = diff.path().join("data").join(rel);
    let diff_bytes = fs::read(diff_path)?;
    assert!(diff_bytes.starts_with(b"NEW_CTRL"));

    Ok(())
}

fn write_incremental_entry(file: &mut fs::File, block: u32, payload: &[u8]) -> pbkfs::Result<()> {
    file.write_all(&block.to_le_bytes())?;
    let size = payload.len() as i32;
    file.write_all(&size.to_le_bytes())?;
    file.write_all(payload)?;
    Ok(())
}

fn compress_zlib_block(data: &[u8]) -> pbkfs::Result<Vec<u8>> {
    let mut encoder = ZlibEncoder::new(Vec::new(), Compression::fast());
    encoder.write_all(data)?;
    Ok(encoder.finish()?)
}

/// Regression test for sparse diff file reads.
///
/// When PostgreSQL writes to some blocks of a datafile, the diff file becomes
/// sparse (only written blocks contain data). Subsequent reads of blocks that
/// were NOT written to diff must still return data from the backup layer,
/// not zeros or short reads.
///
/// This test simulates the scenario that caused "read only 0 of 8192 bytes"
/// errors: a datafile with 10 blocks in backup, then a sparse diff file is
/// created with only blocks 0-1 containing data, then reading block 5 should
/// return data from backup, not zeros.
#[test]
fn sparse_diff_reads_unmaterialized_blocks_from_backup() -> pbkfs::Result<()> {
    let base = tempdir()?;
    let diff = tempdir()?;

    // Simulate a pg_probackup-style FULL datafile with 10 blocks.
    let rel = Path::new("base/16389/16402");
    let data_root = base.path().join("FULL").join("database");
    let full_path = data_root.join(rel);
    fs::create_dir_all(full_path.parent().unwrap())?;

    // Build 10 pages with distinct byte patterns (block N has byte 'A'+N).
    let mut file = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&full_path)?;
    for block in 0u32..10 {
        let payload = vec![b'A' + (block as u8); BLCKSZ];
        write_incremental_entry(&mut file, block, &payload)?;
    }

    // Create backup_content.control with n_blocks=10.
    let content_path = base.path().join("FULL").join("backup_content.control");
    fs::write(
        &content_path,
        concat!(
            r#"{"path":"base/16389/16402","size":"-1","mode":"33152","is_datafile":"1","is_cfs":"0","crc":"0","compress_alg":"none","external_dir_num":"0","dbOid":"16389","segno":"0","n_blocks":"10"}"#,
            "\n"
        ),
    )?;

    let layers = vec![Layer {
        root: data_root.clone(),
        compression: None,
        incremental: false,
        backup_mode: BackupMode::Full,
    }];
    let overlay = Overlay::new_with_layers(base.path(), diff.path(), layers)?;

    // Step 1: Create a sparse diff file with extended size but only some data.
    // This simulates what happens after PostgreSQL writes to a few blocks:
    // the diff file has the logical size but holes (zeros) in unmaterialized regions.
    let diff_path = diff.path().join("data").join(rel);
    fs::create_dir_all(diff_path.parent().unwrap())?;
    {
        let file = fs::OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&diff_path)?;
        // Write data only to block 0.
        file.write_at(&vec![b'X'; BLCKSZ], 0)?;
        // Extend file to logical size - blocks 1-9 are "holes" (contain zeros).
        file.set_len((BLCKSZ * 10) as u64)?;
    }

    // Step 2: Read block 5 which is a "hole" in the sparse diff file.
    // The bug was that when FUSE used a file handle on the sparse diff file,
    // read_at() would return zeros instead of data from backup.
    // With the fix, read_range() correctly reads from backup for unmaterialized blocks.
    let block5 = overlay
        .read_range(rel, (BLCKSZ * 5) as u64, BLCKSZ)?
        .expect("block 5");

    // Block 5 should have byte pattern 'F' (= 'A' + 5) from backup, not zeros.
    assert_eq!(block5.len(), BLCKSZ, "block 5 should be full BLCKSZ");
    assert_eq!(
        block5[0], b'F',
        "block 5 first byte should be 'F' from backup, not zero"
    );
    assert!(
        block5.iter().all(|&b| b == b'F'),
        "block 5 should be all 'F's from backup, got zeros or wrong data"
    );

    // Verify that other unmaterialized blocks also read correctly from backup.
    let block9 = overlay
        .read_range(rel, (BLCKSZ * 9) as u64, BLCKSZ)?
        .expect("block 9");
    assert_eq!(
        block9[0], b'J',
        "block 9 first byte should be 'J' from backup"
    );

    Ok(())
}

#[test]
fn delta_read_without_deltas_uses_base() -> pbkfs::Result<()> {
    let base = tempdir()?;
    let diff = tempdir()?;
    let rel = Path::new("base/16384/16402");

    let mut page = vec![1u8; BLCKSZ];
    page[0] = 7;
    let base_path = base.path().join(rel);
    fs::create_dir_all(base_path.parent().unwrap())?;
    fs::write(&base_path, &page)?;

    let overlay = Overlay::new(base.path(), diff.path())?;
    let read = overlay.read_range(rel, 0, BLCKSZ)?.expect("page present");
    assert_eq!(read, page);
    Ok(())
}

#[test]
fn delta_read_applies_patch_slot() -> pbkfs::Result<()> {
    let base = tempdir()?;
    let diff = tempdir()?;
    let rel = Path::new("base/16384/16403");

    let mut base_page = vec![3u8; BLCKSZ];
    base_page[100] = 4;
    let base_path = base.path().join(rel);
    fs::create_dir_all(base_path.parent().unwrap())?;
    fs::write(&base_path, &base_page)?;

    // Create .patch with a small delta.
    let (patch_path, _) = {
        let overlay = Overlay::new(base.path(), diff.path())?;
        overlay.delta_paths(rel)
    };
    create_patch(&patch_path)?;
    let mut new_page = [0u8; BLCKSZ];
    new_page.copy_from_slice(&base_page);
    new_page[200] = 9;
    let delta = pbkfs::fs::delta::compute_delta(&base_page.try_into().unwrap(), &new_page);
    let payload = delta.to_patch_bytes().unwrap();
    let patch_file = open_patch(&patch_path)?;
    write_patch_slot(&patch_file, 0, &payload)?;

    let overlay = Overlay::new(base.path(), diff.path())?;
    let read = overlay.read_range(rel, 0, BLCKSZ)?.expect("patched page");
    assert_eq!(read[200], 9);
    assert_eq!(read[100], 4);
    assert_eq!(read[0], 3);
    Ok(())
}

#[test]
fn delta_read_full_ref() -> pbkfs::Result<()> {
    let base = tempdir()?;
    let diff = tempdir()?;
    let rel = Path::new("base/16384/16404");

    let base_page = vec![5u8; BLCKSZ];
    let base_path = base.path().join(rel);
    fs::create_dir_all(base_path.parent().unwrap())?;
    fs::write(&base_path, &base_page)?;

    let (_, full_path) = {
        let overlay = Overlay::new(base.path(), diff.path())?;
        overlay.delta_paths(rel)
    };
    create_full(&full_path)?;
    let full_file = open_full(&full_path)?;
    let mut new_page = [0u8; BLCKSZ];
    new_page.fill(8);
    write_full_page(&full_file, 0, &new_page)?;
    let patch_path = full_path.with_extension("patch");
    create_patch(&patch_path)?;
    let patch_file = open_patch(&patch_path)?;
    write_full_ref_slot(&patch_file, 0)?;
    let bm = pbkfs::fs::delta::load_bitmap_from_patch(&patch_path)?;
    assert_eq!(bm.get(0), 0b01);

    let overlay = Overlay::new(base.path(), diff.path())?;
    let read = overlay.read_range(rel, 0, BLCKSZ)?.expect("full-ref page");
    assert_eq!(read, new_page);
    Ok(())
}

#[test]
fn full_without_patch_is_error() {
    let base = tempdir().unwrap();
    let diff = tempdir().unwrap();
    let rel = Path::new("base/16384/16405");

    let base_path = base.path().join(rel);
    fs::create_dir_all(base_path.parent().unwrap()).unwrap();
    fs::write(&base_path, vec![0u8; BLCKSZ]).unwrap();

    let (_, full_path) = {
        let overlay = Overlay::new(base.path(), diff.path()).unwrap();
        overlay.delta_paths(rel)
    };
    create_full(&full_path).unwrap();
    assert!(full_path.exists());
    let err = pbkfs::fs::delta::load_bitmap_from_patch(&full_path.with_extension("patch"))
        .expect_err("missing patch should error when full exists");
    let _ = err.downcast::<pbkfs::Error>().expect("invalid patch error");

    let overlay = Overlay::new(base.path(), diff.path()).unwrap();
    let err = overlay
        .read_range(rel, 0, BLCKSZ)
        .expect_err("should fail without patch");
    let err = err.downcast::<pbkfs::Error>().unwrap();
    match err {
        pbkfs::Error::InvalidPatchFile { .. } => {}
        other => panic!("unexpected error: {:?}", other),
    }
}

#[test]
fn datafile_rename_does_not_remove_destination_directory() -> pbkfs::Result<()> {
    let base = tempdir()?;
    let diff = tempdir()?;
    let src = Path::new("base/16384/16405");
    let dst = Path::new("base/16384/existing_dir");

    let src_path = base.path().join(src);
    fs::create_dir_all(src_path.parent().unwrap())?;
    fs::write(&src_path, vec![1u8; BLCKSZ])?;

    let overlay = Overlay::new(base.path(), diff.path())?;
    overlay.write_at(src, 0, &[2u8; BLCKSZ])?;

    let dst_dir = diff.path().join("data").join(dst);
    fs::create_dir_all(&dst_dir)?;
    fs::write(dst_dir.join("keep"), b"keep")?;

    let err = overlay
        .rename_pg_datafile(src, dst)
        .expect_err("rename over directory must fail");
    let io = err
        .downcast_ref::<std::io::Error>()
        .expect("rename should surface io error");
    assert_eq!(io.raw_os_error(), Some(libc::EISDIR));
    assert!(dst_dir.join("keep").exists());
    Ok(())
}

#[test]
fn truncate_zero_removes_delta_artifacts() -> pbkfs::Result<()> {
    let base = tempdir()?;
    let diff = tempdir()?;
    let rel = Path::new("base/16384/16406");
    let base_path = base.path().join(rel);
    fs::create_dir_all(base_path.parent().unwrap())?;
    fs::write(&base_path, vec![1u8; BLCKSZ])?;

    let overlay = Overlay::new(base.path(), diff.path())?;
    // Write a delta to create .patch and .full.
    overlay.write_at(rel, 0, &[2u8; BLCKSZ])?;

    let (patch_path, full_path) = overlay.delta_paths(rel);
    assert!(patch_path.exists());
    assert!(full_path.exists());

    overlay.truncate_pg_datafile(rel, 0)?;
    assert!(!patch_path.exists());
    assert!(!full_path.exists());

    // After truncation to zero, relation should read as zeros (empty).
    let reread = overlay.read_range(rel, 0, BLCKSZ)?.expect("page");
    assert!(reread.iter().all(|b| *b == 0));
    Ok(())
}

#[test]
fn extend_without_write_returns_zero() -> pbkfs::Result<()> {
    let base = tempdir()?;
    let diff = tempdir()?;
    let rel = Path::new("base/16384/16407");
    let base_path = base.path().join(rel);
    fs::create_dir_all(base_path.parent().unwrap())?;
    fs::write(&base_path, vec![0u8; BLCKSZ])?;

    let overlay = Overlay::new(base.path(), diff.path())?;
    overlay.truncate_pg_datafile(rel, (BLCKSZ * 2) as u64)?;

    let data = overlay
        .read_range(rel, BLCKSZ as u64, BLCKSZ)?
        .expect("extended block");
    assert_eq!(data, vec![0u8; BLCKSZ]);
    Ok(())
}

#[test]
fn is_pg_datafile_patterns() {
    let base = tempdir().unwrap();
    let diff = tempdir().unwrap();
    let overlay = Overlay::new(base.path(), diff.path()).unwrap();

    assert!(overlay.is_pg_datafile(Path::new("base/16389/16402")));
    assert!(overlay.is_pg_datafile(Path::new("base/16389/16402.1")));
    assert!(overlay.is_pg_datafile(Path::new("pg_tblspc/12345/PG_14_202107181/16384/16402_fsm")));
    assert!(!overlay.is_pg_datafile(Path::new("base/16389/16402_ptrack")));
    assert!(!overlay.is_pg_datafile(Path::new("config/postgresql.conf")));
}

mod header_map {
    use super::*;
    const REL: &str = "base/1/1234";
    const FULL: &[(u32, u32)] = &[(0, 0), (1, 8200), (0, 16400)];
    // CRC32C over the raw BackupPageHeader2 array, including its sentinel.
    const FULL_CRC: u32 = 474981651;

    fn layer(
        dir: &Path,
        records: &[(u32, u32)],
        crc: u32,
        incremental: bool,
    ) -> pbkfs::Result<Layer> {
        let root = dir.join("database");
        fs::create_dir_all(root.join("base/1"))?;
        let mut file = fs::File::create(root.join(REL))?;
        let mut raw = Vec::new();
        for (i, &(block, pos)) in records.iter().enumerate() {
            raw.extend([0; 8]);
            raw.extend(block.to_le_bytes());
            raw.extend(pos.to_le_bytes());
            raw.extend([0; 8]);
            if i + 1 < records.len() {
                write_incremental_entry(
                    &mut file,
                    block,
                    &[if incremental {
                        b'X'
                    } else {
                        b'A' + u8::try_from(block)?
                    }; BLCKSZ],
                )?;
            }
        }
        let bytes = compress_zlib_block(&raw)?;
        fs::write(
            dir.join("page_header_map"),
            [b"prefix".as_slice(), &bytes, b"suffix"].concat(),
        )?;
        let meta = serde_json::json!({"path":REL,"is_datafile":"1","n_blocks":(records.len()-1).max(2).to_string(),"n_headers":(records.len()-1).to_string(),"hdr_off":"6","hdr_size":bytes.len().to_string(),"hdr_crc":crc.to_string()});
        fs::write(dir.join("backup_content.control"), meta.to_string())?;
        Ok(Layer {
            root,
            compression: None,
            incremental,
            backup_mode: if incremental {
                BackupMode::Delta
            } else {
                BackupMode::Full
            },
        })
    }

    #[test]
    fn mapped_delta_inherits_full_pages_and_caches_both_indexes() -> pbkfs::Result<()> {
        let dir = tempdir()?;
        let full = layer(&dir.path().join("full"), FULL, FULL_CRC, false)?;
        let inc = layer(
            &dir.path().join("inc"),
            &[(1, 0), (0, 8200)],
            3222241841,
            true,
        )?;
        let overlay =
            Overlay::new_with_layers(dir.path(), dir.path().join("diff"), vec![inc, full])?;
        assert_eq!(overlay.read_range(REL, 0, 1)?, Some(vec![b'A']));
        for name in ["full", "inc"] {
            fs::remove_file(dir.path().join(name).join("page_header_map"))?;
        }
        assert_eq!(overlay.read_range(REL, BLCKSZ as u64, 1)?, Some(vec![b'X']));
        Ok(())
    }

    #[test]
    fn concurrent_first_read_spans_multiple_mapped_runs() -> pbkfs::Result<()> {
        let dir = tempdir()?;
        let records: Vec<_> = (0..=130).map(|i| (i, 8200 * i)).collect();
        let full = layer(dir.path(), &records, 550292382, false)?;
        let overlay = Overlay::new(&full.root, dir.path().join("diff"))?;
        let start = std::sync::Barrier::new(8);
        std::thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| {
                    start.wait();
                    let bytes = overlay.read_range(REL, 0, 130 * BLCKSZ).unwrap().unwrap();
                    assert_eq!(bytes.len(), 130 * BLCKSZ);
                    for (i, page) in bytes.as_chunks::<BLCKSZ>().0.iter().enumerate() {
                        assert!(page.iter().all(|b| *b == b'A' + i as u8));
                    }
                });
            }
        });
        assert!(!overlay.diff_root().join(REL).exists());
        Ok(())
    }

    #[test]
    fn mapped_ranges_preserve_partial_edges_and_local_changes() -> pbkfs::Result<()> {
        let dir = tempdir()?;
        let full = layer(dir.path(), FULL, FULL_CRC, false)?;
        let overlay = Overlay::new(&full.root, dir.path().join("diff"))?;
        let read = || overlay.read_range(REL, (BLCKSZ - 2) as u64, 5);
        assert_eq!(read()?, Some(b"AABBB".to_vec()));
        assert_eq!(
            overlay.read_range(REL, 3, 2 * BLCKSZ)?.unwrap().len(),
            2 * BLCKSZ - 3
        );
        overlay.write_at(REL, BLCKSZ as u64, b"Z")?;
        assert_eq!(read()?, Some(b"AAZBB".to_vec()));
        overlay.truncate_pg_datafile(Path::new(REL), 0)?;
        overlay.truncate_pg_datafile(Path::new(REL), (2 * BLCKSZ) as u64)?;
        assert_eq!(read()?, Some(vec![0; 5]));
        Ok(())
    }

    #[test]
    fn mapped_ranges_mix_full_patches_and_inherited_pages_after_remount() -> pbkfs::Result<()> {
        let dir = tempdir()?;
        let records: Vec<_> = (0..=130).map(|i| (i, 8200 * i)).collect();
        let full = layer(&dir.path().join("full"), &records, 550292382, false)?;
        let inc = layer(
            &dir.path().join("inc"),
            &[(1, 0), (0, 8200)],
            3222241841,
            true,
        )?;
        let control = inc.root.parent().unwrap().join("backup_content.control");
        let mut meta: serde_json::Value = serde_json::from_slice(&fs::read(&control)?)?;
        meta["n_blocks"] = "130".into();
        fs::write(control, meta.to_string())?;
        let open = || {
            Overlay::new_with_layers(
                dir.path(),
                dir.path().join("diff"),
                vec![inc.clone(), full.clone()],
            )
        };
        let view = open()?;
        let mut expected = view.read_range(REL, 0, 130 * BLCKSZ)?.unwrap();
        for (block, page) in [(127, delta_fixture::dense_page(77)), (128, [42; BLCKSZ])] {
            let start = block * BLCKSZ;
            view.write_at(REL, start as u64, &page)?;
            expected[start..start + BLCKSZ].copy_from_slice(&page);
        }
        view.write_at(REL, BLCKSZ as u64 + 9, b"delta")?;
        expected[BLCKSZ + 9..BLCKSZ + 14].copy_from_slice(b"delta");
        drop(view);
        // The local FULL shadows a corrupt backup header. Adjacent PATCHes still need their bases.
        fs::OpenOptions::new()
            .write(true)
            .open(full.root.join(REL))?
            .write_all_at(&999u32.to_le_bytes(), 127 * 8200)?;
        let view = open()?;
        // Both batches aligned, then each partial edge on its own.
        for (offset, end) in [
            (0, expected.len()),
            (3, expected.len()),
            (0, expected.len() - 6),
        ] {
            assert_eq!(
                view.read_range(REL, offset, end - offset as usize)?
                    .unwrap(),
                &expected[offset as usize..end]
            );
        }
        assert_eq!(
            view.read_range(REL, 3, expected.len() - 9)?.unwrap(),
            &expected[3..expected.len() - 6]
        );
        let (patch, _) = view.delta_paths(Path::new(REL));
        let file = fs::OpenOptions::new().read(true).write(true).open(patch)?;
        let checksum = 129 * 512 + 8;
        let mut b = [0];
        file.read_exact_at(&mut b, checksum)?;
        file.write_all_at(&[b[0] ^ 1], checksum)?;
        let err = view
            .read_range(REL, 127 * BLCKSZ as u64, BLCKSZ + 1)
            .unwrap_err();
        assert!(format!("{err:#}").contains("CRC32C"), "{err:#}");
        Ok(())
    }

    #[test]
    fn mapped_patch_rejects_truncated_tail_after_valid_change() -> pbkfs::Result<()> {
        let dir = tempdir()?;
        let layer = layer(&dir.path().join("full"), FULL, FULL_CRC, false)?;
        let view = Overlay::new_with_layers(dir.path(), dir.path().join("diff"), vec![layer])?;
        view.write_at(REL, 0, b"X")?;
        let (patch, _) = view.delta_paths(Path::new(REL));
        let file = open_patch(&patch)?;
        write_patch_slot(&file, 0, &[0, b'Y', 255])?;
        let err = view.read_range(REL, 0, 2 * BLCKSZ).unwrap_err();
        assert!(
            matches!(err.downcast_ref::<pbkfs::Error>(),Some(pbkfs::Error::CorruptedPatch{reason}) if reason=="truncated long delta"),
            "{err:#}"
        );
        write_patch_slot(&file, 0, &[1, b'Z'])?;
        assert_eq!(view.read_range(REL, 0, 3)?.unwrap(), b"AZA");
        Ok(())
    }

    #[test]
    fn mapped_range_reads_backup_after_reverting_the_last_patch() -> pbkfs::Result<()> {
        let dir = tempdir()?;
        let full = layer(dir.path(), FULL, FULL_CRC, false)?;
        let view = Overlay::new(&full.root, dir.path().join("diff"))?;
        view.write_at(REL, BLCKSZ as u64, b"X")?;
        view.write_at(REL, BLCKSZ as u64, b"B")?;
        assert_eq!(
            view.read_range(REL, BLCKSZ as u64 - 1, 2)?,
            Some(b"AB".to_vec())
        );
        Ok(())
    }

    #[test]
    fn mapped_full_rejects_short_reads_and_zeroes_missing_pages() -> pbkfs::Result<()> {
        let dir = tempdir()?;
        let layer = layer(&dir.path().join("full"), FULL, FULL_CRC, false)?;
        let view = Overlay::new_with_layers(dir.path(), dir.path().join("diff"), vec![layer])?;
        let page = delta_fixture::dense_page(33);
        view.write_at(REL, 0, &page)?;
        let (_, full) = view.delta_paths(Path::new(REL));
        let file = open_full(&full)?;
        assert_eq!(view.read_range(REL, 0, BLCKSZ)?.unwrap(), page);
        let offset = pbkfs::fs::delta::FULL_HEADER_SIZE;
        file.set_len(offset + BLCKSZ as u64 - 1)?;
        let err = view.read_range(REL, 0, BLCKSZ).unwrap_err();
        assert!(
            matches!(err.downcast_ref::<pbkfs::Error>(),Some(pbkfs::Error::InvalidFullFile{reason}) if reason=="short page"),
            "{err:#}"
        );
        file.set_len(offset)?;
        assert_eq!(view.read_range(REL, 0, BLCKSZ)?.unwrap(), [0; BLCKSZ]);
        Ok(())
    }

    #[test]
    fn mapped_read_never_tears_a_page_during_slot_transitions() -> pbkfs::Result<()> {
        let dir = tempdir()?;
        let full = layer(dir.path(), FULL, FULL_CRC, false)?;
        let view = Overlay::new(&full.root, dir.path().join("diff"))?;
        let mut small = [b'B'; BLCKSZ];
        small[9] = 0;
        let pages = [
            small,
            [7; BLCKSZ],
            delta_fixture::dense_page(18),
            [b'B'; BLCKSZ],
        ];
        let barrier = std::sync::Barrier::new(2);
        std::thread::scope(|scope| {
            scope.spawn(|| {
                barrier.wait();
                for page in pages.iter().cycle().take(160) {
                    view.write_at(REL, BLCKSZ as u64, page).unwrap();
                }
            });
            barrier.wait();
            for _ in 0..160 {
                let bytes = view
                    .read_range(REL, BLCKSZ as u64 - 1, BLCKSZ + 1)
                    .unwrap()
                    .unwrap();
                assert_eq!(bytes[0], b'A');
                assert!(pages.iter().any(|p| p[..] == bytes[1..]));
            }
        });
        Ok(())
    }

    #[test]
    fn mapped_range_validates_each_selected_header_only() -> pbkfs::Result<()> {
        let dir = tempdir()?;
        let full = layer(&dir.path().join("full"), FULL, FULL_CRC, false)?;
        fs::OpenOptions::new()
            .write(true)
            .open(full.root.join(REL))?
            .write_all_at(&42u32.to_le_bytes(), 8200)?;
        let overlay = Overlay::new(&full.root, dir.path().join("one"))?;
        let err = overlay.read_range(REL, 0, BLCKSZ + 1).unwrap_err();
        assert!(format!("{err:#}").contains("header mismatch for block 1"));
        let inc = layer(
            &dir.path().join("inc"),
            &[(1, 0), (0, 8200)],
            3222241841,
            true,
        )?;
        let overlay =
            Overlay::new_with_layers(dir.path(), dir.path().join("two"), vec![inc, full])?;
        assert_eq!(
            overlay.read_range(REL, BLCKSZ as u64 - 1, 2)?,
            Some(b"AX".to_vec())
        );
        Ok(())
    }

    #[test]
    fn failed_layer_probe_does_not_cache_an_incomplete_chain() -> pbkfs::Result<()> {
        let dir = tempdir()?;
        let full = layer(&dir.path().join("full"), FULL, FULL_CRC, false)?;
        let inc = layer(&dir.path().join("inc"), FULL, FULL_CRC, true)?;
        let path = inc.root.join(REL);
        let saved = path.with_extension("saved");
        fs::rename(&path, &saved)?;
        std::os::unix::fs::symlink(&path, &path)?;
        let view = Overlay::new_with_layers(dir.path(), dir.path().join("diff"), vec![inc, full])?;
        let err = view.read_range(REL, 0, 1).unwrap_err();
        assert_eq!(
            err.downcast_ref::<std::io::Error>().unwrap().raw_os_error(),
            Some(libc::ELOOP)
        );
        fs::rename(saved, &path)?;
        assert_eq!(view.read_range(REL, 0, 1)?, Some(b"X".to_vec()));
        Ok(())
    }

    #[test]
    fn mapped_ranges_honor_incremental_pagemap() -> pbkfs::Result<()> {
        let dir = tempdir()?;
        let full = layer(&dir.path().join("full"), FULL, FULL_CRC, false)?;
        let inc = layer(&dir.path().join("inc"), FULL, FULL_CRC, true)?;
        fs::write(inc.root.join(REL).with_extension("pagemap"), [1])?;
        let overlay =
            Overlay::new_with_layers(dir.path(), dir.path().join("diff"), vec![inc, full])?;
        assert_eq!(
            overlay.read_range(REL, BLCKSZ as u64 - 1, 2)?,
            Some(b"XB".to_vec())
        );
        Ok(())
    }

    #[test]
    fn mapped_read_skips_unrequested_headers_but_checks_requested_one() -> pbkfs::Result<()> {
        let dir = tempdir()?;
        let full = layer(dir.path(), FULL, FULL_CRC, false)?;
        fs::OpenOptions::new()
            .write(true)
            .open(full.root.join(REL))?
            .write_all_at(&0i32.to_le_bytes(), 4)?;
        let overlay = Overlay::new(&full.root, dir.path().join("diff"))?;
        assert_eq!(overlay.read_range(REL, BLCKSZ as u64, 1)?, Some(vec![b'B']));
        let err = overlay.read_range(REL, 0, 1).unwrap_err();
        assert!(err.to_string().contains("page_header_map"), "{err:#}");
        Ok(())
    }

    #[test]
    fn malformed_map_fields_and_short_or_trailing_data_are_errors() -> pbkfs::Result<()> {
        for (field, value) in [
            ("hdr_crc", serde_json::Value::Null),
            ("hdr_off", serde_json::json!("18446744073709551615")),
            ("n_headers", serde_json::json!("invalid")),
            ("hdr_size", serde_json::json!("1")),
            ("hdr_size", serde_json::json!("trailing")),
        ] {
            let dir = tempdir()?;
            let full = layer(dir.path(), FULL, FULL_CRC, false)?;
            let path = dir.path().join("backup_content.control");
            let mut meta: serde_json::Value = serde_json::from_slice(&fs::read(&path)?)?;
            if value == "trailing" {
                let len = meta[field].as_str().unwrap().parse::<usize>()?;
                meta[field] = (len + 1).to_string().into();
            } else {
                meta[field] = value;
            }
            fs::write(path, meta.to_string())?;
            let overlay = Overlay::new(&full.root, dir.path().join("diff"))?;
            let err = overlay.read_range(REL, 0, 1).unwrap_err();
            assert!(
                err.to_string().contains("page_header_map"),
                "{field}: {err:#}"
            );
        }
        Ok(())
    }

    #[test]
    fn invalid_maps_must_not_read_plain_bytes_or_an_older_layer() -> pbkfs::Result<()> {
        for (records, crc) in [
            (FULL, 0),
            (&[(0, 0), (1, 8201), (0, 16400)][..], 797122223),
            (&[(1, 0), (0, 8200), (0, 16400)][..], 3045154618),
        ] {
            let dir = tempdir()?;
            let full = layer(dir.path(), records, crc, false)?;
            let overlay = Overlay::new(&full.root, dir.path().join("diff"))?;
            let err = overlay.read_range(REL, 0, 1).unwrap_err();
            assert!(err.to_string().contains("page_header_map"), "{err:#}");
        }
        let dir = tempdir()?;
        let full = layer(&dir.path().join("full"), FULL, FULL_CRC, false)?;
        let inc = layer(
            &dir.path().join("inc"),
            &[(1, 0), (0, 8200)],
            3222241841,
            true,
        )?;
        fs::remove_file(dir.path().join("inc/page_header_map"))?;
        let overlay =
            Overlay::new_with_layers(dir.path(), dir.path().join("diff"), vec![inc, full])?;
        let err = overlay.read_range(REL, BLCKSZ as u64, 1).unwrap_err();
        assert!(err.to_string().contains("page_header_map"), "{err:#}");
        Ok(())
    }
}

#[test]
fn new_relation_reads_delta_and_preserves_zero_extension() -> pbkfs::Result<()> {
    let base = tempdir()?;
    let diff = tempdir()?;
    let rel = Path::new("base/1/51551");
    let path = diff.path().join(rel);
    fs::create_dir_all(path.parent().unwrap())?;
    fs::File::create(&path)?; // FUSE create leaves an empty backing file.
    let overlay = Overlay::new(base.path(), diff.path())?;
    let page = [0x53; BLCKSZ];
    overlay.write_at(rel, 0, &page)?;
    overlay.write_at(rel, BLCKSZ as u64 + 2, b"abc")?;
    overlay.write_at(rel, 2 * BLCKSZ as u64, &[0; BLCKSZ])?;
    overlay.fsync_path(rel, false)?;
    let mut expected = vec![0; BLCKSZ * 3];
    expected[..BLCKSZ].copy_from_slice(&page);
    expected[BLCKSZ + 2..BLCKSZ + 5].copy_from_slice(b"abc");
    for view in [overlay, Overlay::new(base.path(), diff.path())?] {
        assert_eq!(view.logical_len_for(rel)?, Some(expected.len() as u64));
        assert_eq!(view.read_range(rel, 0, expected.len())?.unwrap(), expected);
        assert_eq!(view.read(rel)?.unwrap(), expected);
    }
    Ok(())
}

#[test]
fn new_relation_survives_zero_truncate_and_reopen() -> pbkfs::Result<()> {
    let base = tempdir()?;
    let diff = tempdir()?;
    let rel = Path::new("base/1/51550");
    let path = diff.path().join(rel);
    fs::create_dir_all(path.parent().unwrap())?;
    fs::File::create(&path)?;
    let overlay = Overlay::new(base.path(), diff.path())?;
    overlay.write_at(rel, 0, &[9; BLCKSZ])?;
    overlay.truncate_pg_datafile(rel, 0)?;
    assert_eq!(fs::metadata(&path)?.len(), 0);
    let view = Overlay::new(base.path(), diff.path())?;
    view.ensure_copy_up(rel)?;
    view.fsync_path(rel, false)?;
    assert_eq!(view.logical_len_for(rel)?, Some(0));
    view.write_at(rel, 3, b"ok")?;
    assert_eq!(view.read_range(rel, 0, BLCKSZ)?.unwrap(), b"\0\0\0ok");
    Ok(())
}

#[test]
fn new_relation_write_first_after_remount_preserves_other_pages() -> pbkfs::Result<()> {
    let base = tempdir()?;
    let diff = tempdir()?;
    let rel = Path::new("base/1/51552");
    let path = diff.path().join(rel);
    fs::create_dir_all(path.parent().unwrap())?;
    fs::File::create(path)?;
    let overlay = Overlay::new(base.path(), diff.path())?;
    overlay.write_at(rel, 0, &[7; BLCKSZ])?;
    overlay.write_at(rel, BLCKSZ as u64, b"abcd")?;
    drop(overlay);
    let view = Overlay::new(base.path(), diff.path())?;
    view.write_at(rel, BLCKSZ as u64 + 1, b"X")?;
    assert_eq!(view.read_range(rel, BLCKSZ as u64, 4)?.unwrap(), b"aXcd");
    assert_eq!(view.read_range(rel, 0, 3)?.unwrap(), [7; 3]);
    Ok(())
}

mod deferred_delta_index {
    use super::*;

    const REL: &str = "base/1/2662.293";

    fn fixture() -> pbkfs::Result<(tempfile::TempDir, tempfile::TempDir)> {
        let base = tempdir()?;
        let diff = tempdir()?;
        let root = base.path().join("database");
        fs::create_dir_all(root.join("base/1"))?;
        let mut file = fs::File::create(root.join(REL))?;
        write_incremental_entry(&mut file, 0, &[42; BLCKSZ])?;
        write_incremental_entry(&mut file, 1, &[43; BLCKSZ])?;
        fs::write(
            base.path().join("backup_content.control"),
            format!(r#"{{"path":"{REL}","is_datafile":"1","n_blocks":"2"}}"#),
        )?;
        let writer = Overlay::new(&root, diff.path())?;
        writer.write_at(REL, 0, b"abc")?;
        writer.write_at(REL, BLCKSZ as u64, &[77; BLCKSZ])?;
        Ok((base, diff))
    }

    #[test]
    fn stat_does_not_load_a_covered_delta_before_concurrent_reads() -> pbkfs::Result<()> {
        let (base, diff) = fixture()?;
        let view = Overlay::new(base.path().join("database"), diff.path())?;
        assert_eq!(view.logical_len_for(REL)?, Some(2 * BLCKSZ as u64));
        assert_eq!(view.metrics().delta_bitmaps_loaded, 0);
        let mut expected = [42; BLCKSZ * 2];
        expected[..3].copy_from_slice(b"abc");
        expected[BLCKSZ..].fill(77);
        let start = std::sync::Barrier::new(4);
        std::thread::scope(|scope| {
            for _ in 0..4 {
                scope.spawn(|| {
                    start.wait();
                    assert_eq!(
                        view.read_range(REL, 0, expected.len()).unwrap().unwrap(),
                        expected
                    );
                });
            }
        });
        assert!(view.metrics().delta_bitmaps_loaded > 0);
        Ok(())
    }

    #[test]
    fn first_write_preserves_deferred_delta_after_remount() -> pbkfs::Result<()> {
        let (base, diff) = fixture()?;
        let root = base.path().join("database");
        let view = Overlay::new(&root, diff.path())?;
        assert_eq!(view.logical_len_for(REL)?, Some(2 * BLCKSZ as u64));
        assert_eq!(view.metrics().delta_bitmaps_loaded, 0);
        view.write_at(REL, 1, b"Z")?;
        let reopened = Overlay::new(root, diff.path())?;
        assert_eq!(reopened.read_range(REL, 0, 3)?.unwrap(), b"aZc");
        assert_eq!(reopened.read_range(REL, BLCKSZ as u64, 1)?.unwrap(), [77]);
        Ok(())
    }

    #[test]
    fn corrupt_deferred_delta_fails_first_read_and_write() -> pbkfs::Result<()> {
        let (base, diff) = fixture()?;
        let view = Overlay::new(base.path().join("database"), diff.path())?;
        let (patch, full) = view.delta_paths(Path::new(REL));
        // Leave a nonzero FULL page without its FULL_REF in the last slot.
        write_full_page(&open_full(&full)?, 1, &[77; BLCKSZ])?;
        pbkfs::fs::delta::write_empty_slot(&open_patch(&patch)?, 1)?;
        assert_eq!(view.logical_len_for(REL)?, Some(2 * BLCKSZ as u64));
        assert_eq!(view.metrics().delta_bitmaps_loaded, 0);
        for error in [
            view.read_range(REL, 0, 1).unwrap_err(),
            view.write_at(REL, 0, b"x").unwrap_err(),
        ] {
            assert!(matches!(
                error.downcast_ref::<pbkfs::Error>(),
                Some(pbkfs::Error::InvalidPatchFile { reason }) if reason.contains("without FULL_REF")
            ));
        }
        Ok(())
    }

    #[test]
    fn patch_extension_uses_last_populated_slot_not_sparse_file_length() -> pbkfs::Result<()> {
        let (base, diff) = fixture()?;
        let root = base.path().join("database");
        let writer = Overlay::new(&root, diff.path())?;
        writer.write_at(REL, (4 * BLCKSZ) as u64, b"x")?;
        let (patch, _) = writer.delta_paths(Path::new(REL));
        pbkfs::fs::delta::write_empty_slot(&open_patch(&patch)?, 7)?;
        let view = Overlay::new(root, diff.path())?;
        assert_eq!(view.logical_len_for(REL)?, Some(5 * BLCKSZ as u64));
        assert_eq!(view.metrics().delta_bitmaps_loaded, 1);
        assert_eq!(view.read_range(REL, (4 * BLCKSZ) as u64, 1)?.unwrap(), b"x");
        Ok(())
    }

    #[test]
    fn zero_truncate_discards_deferred_pages() -> pbkfs::Result<()> {
        let (base, diff) = fixture()?;
        let root = base.path().join("database");
        let view = Overlay::new(&root, diff.path())?;
        assert_eq!(view.logical_len_for(REL)?, Some(2 * BLCKSZ as u64));
        assert_eq!(view.metrics().delta_bitmaps_loaded, 0);
        view.truncate_pg_datafile(Path::new(REL), 0)?;
        let reopened = Overlay::new(root, diff.path())?;
        assert_eq!(reopened.logical_len_for(REL)?, Some(0));
        reopened.write_at(REL, 3, b"x")?;
        assert_eq!(reopened.read_range(REL, 0, 4)?.unwrap(), b"\0\0\0x");
        Ok(())
    }
}

mod partial_truncate {
    use super::*;

    const REL: &str = "base/1/2662.293";
    const B: u64 = BLCKSZ as u64;

    fn fixture() -> pbkfs::Result<(tempfile::TempDir, tempfile::TempDir)> {
        let base = tempdir()?;
        let diff = tempdir()?;
        let root = base.path().join("database");
        fs::create_dir_all(root.join("base/1"))?;
        let mut file = fs::File::create(root.join(REL))?;
        for block in 0..4 {
            write_incremental_entry(&mut file, block, &[42 + block as u8; BLCKSZ])?;
        }
        fs::write(
            base.path().join("backup_content.control"),
            format!(r#"{{"path":"{REL}","is_datafile":"1","n_blocks":"4"}}"#),
        )?;
        Ok((base, diff))
    }

    #[test]
    fn cached_lengths_follow_rename_unlink_and_reuse() -> pbkfs::Result<()> {
        let (base, diff) = fixture()?;
        let root = base.path().join("database");
        let view = Overlay::new(&root, diff.path())?;
        let rel = Path::new(REL);
        let replacement = Path::new("base/1/2663");
        assert_eq!(view.logical_len_for(rel)?, Some(4 * B));
        view.write_at(rel, 6 * B, b"grow")?;
        assert_eq!(view.logical_len_for(rel)?, Some(7 * B));
        view.unlink_pg_datafile(rel)?;
        assert_eq!(view.logical_len_for(rel)?, Some(4 * B));
        view.truncate_pg_datafile(replacement, 0)?;
        view.write_at(replacement, 1, b"abc")?;
        view.rename_pg_datafile(replacement, rel)?;
        assert_eq!(view.logical_len_for(replacement)?, None);
        assert_eq!(view.logical_len_for(rel)?, Some(4));
        assert_eq!(view.read_range(rel, 0, 5)?.unwrap(), b"\0abc");
        view.truncate_pg_datafile(rel, 2)?;
        view.write_at(rel, 5, b"z")?;
        for v in [view, Overlay::new(&root, diff.path())?] {
            assert_eq!(v.logical_len_for(rel)?, Some(6));
            assert_eq!(v.read_range(rel, 0, 7)?.unwrap(), b"\0a\0\0\0z");
        }
        Ok(())
    }

    #[test]
    fn cached_eof_tracks_concurrent_overwrites_and_extensions() -> pbkfs::Result<()> {
        let (base, diff) = fixture()?;
        let root = base.path().join("database");
        let view = Overlay::new(&root, diff.path())?;
        assert_eq!(view.logical_len_for(REL)?, Some(4 * B));
        std::thread::scope(|scope| -> pbkfs::Result<()> {
            let mut writers = Vec::new();
            for block in [1, 2, 4, 6, 8, 10] {
                let view = &view;
                writers.push(scope.spawn(move || -> pbkfs::Result<()> {
                    view.write_at(REL, block * B, b"x")?;
                    assert!(view.logical_len_for(REL)?.unwrap() >= (block + 1) * B);
                    Ok(())
                }));
            }
            for writer in writers {
                writer.join().unwrap()?;
            }
            Ok(())
        })?;
        for v in [view, Overlay::new(&root, diff.path())?] {
            assert_eq!(v.logical_len_for(REL)?, Some(11 * B));
            assert_eq!(v.read_range(REL, 10 * B, 1)?.unwrap(), b"x");
        }
        Ok(())
    }

    #[test]
    fn shrink_keeps_backup_prefix_and_never_restores_removed_blocks() -> pbkfs::Result<()> {
        let (base, diff) = fixture()?;
        let open = || Overlay::new(base.path().join("database"), diff.path());
        let view = open()?;
        let rel = Path::new(REL);
        view.truncate_pg_datafile(rel, 2 * B)?;
        assert_eq!(view.logical_len_for(rel)?, Some(2 * B));
        assert_eq!(view.read_range(rel, B, BLCKSZ)?.unwrap(), [43; BLCKSZ]);
        view.fsync_path(rel, false)?;
        drop(view);
        let view = open()?;
        assert_eq!(view.logical_len_for(rel)?, Some(2 * B));
        view.truncate_pg_datafile(rel, 4 * B)?;
        view.truncate_pg_datafile(rel, 3 * B)?;
        view.truncate_pg_datafile(rel, 4 * B)?;
        let (patch, full) = view.delta_paths(rel);
        assert!(!patch.exists() && !full.exists());
        let view = open()?;
        assert_eq!(
            view.read_range(rel, 2 * B, 2 * BLCKSZ)?.unwrap(),
            vec![0; 2 * BLCKSZ]
        );
        view.write_at(rel, B + 2, b"a")?;
        view.write_at(rel, 3 * B + 2, b"b")?;
        let view = open()?;
        assert_eq!(view.read_range(rel, B, 4)?.unwrap(), [43, 43, b'a', 43]);
        assert_eq!(view.read_range(rel, 3 * B, 4)?.unwrap(), [0, 0, b'b', 0]);
        Ok(())
    }

    #[test]
    fn reverting_a_retained_page_to_backup_bytes_keeps_it_visible() -> pbkfs::Result<()> {
        let (base, diff) = fixture()?;
        let open = || Overlay::new(base.path().join("database"), diff.path());
        let rel = Path::new(REL);
        let view = open()?;
        view.truncate_pg_datafile(rel, 2 * B)?;
        view.write_at(rel, B, b"abc")?;
        view.write_at(rel, B, &[43; 3])?;
        for reader in [view, open()?] {
            assert_eq!(reader.read_range(rel, B, 4)?.unwrap(), [43; 4]);
        }
        Ok(())
    }

    #[test]
    fn keep_full_and_patch_but_discard_later_slots_across_remount() -> pbkfs::Result<()> {
        let (base, diff) = fixture()?;
        let open = || Overlay::new(base.path().join("database"), diff.path());
        let rel = Path::new(REL);
        let view = open()?;
        view.write_at(rel, 0, b"abc")?;
        view.write_at(rel, B, &delta_fixture::dense_page(71))?;
        view.write_at(rel, 2 * B, b"old")?;
        view.write_at(rel, 3 * B, &delta_fixture::dense_page(72))?;
        drop(view);
        open()?.truncate_pg_datafile(rel, 2 * B)?;
        let view = open()?;
        view.write_at(rel, 3 * B + 3, b"z")?;
        let view = open()?;
        assert_eq!(view.logical_len_for(rel)?, Some(3 * B + 4));
        assert_eq!(view.read_range(rel, 0, 4)?.unwrap(), [97, 98, 99, 42]);
        assert_eq!(
            view.read_range(rel, B, BLCKSZ)?.unwrap(),
            delta_fixture::dense_page(71)
        );
        assert_eq!(view.read_range(rel, 2 * B, BLCKSZ)?.unwrap(), [0; BLCKSZ]);
        assert_eq!(view.read_range(rel, 3 * B, 4)?.unwrap(), b"\0\0\0z");
        Ok(())
    }

    #[test]
    fn shrink_inside_backup_patch_lz4_and_full_pages() -> pbkfs::Result<()> {
        for changed in [0, 1, 2, 3] {
            let (base, diff) = fixture()?;
            let open = || Overlay::new(base.path().join("database"), diff.path());
            let rel = Path::new(REL);
            let view = open()?;
            let mut expected = [43; BLCKSZ];
            if changed == 1 {
                view.write_at(rel, B + 8, b"abcdef")?;
                expected[8..14].copy_from_slice(b"abcdef");
            } else if changed == 2 {
                expected.fill(93);
                view.write_at(rel, B, &expected)?;
            } else if changed == 3 {
                expected = delta_fixture::dense_page(93);
                view.write_at(rel, B, &expected)?;
            }
            drop(view);
            open()?.truncate_pg_datafile(rel, B + 10)?;
            open()?.truncate_pg_datafile(rel, 3 * B)?;
            expected[10..].fill(0);
            let view = open()?;
            assert_eq!(view.read_range(rel, B, BLCKSZ)?.unwrap(), expected);
            view.write_at(rel, B + 17, b"z")?;
            expected[17] = b'z';
            let view = open()?;
            assert_eq!(view.read_range(rel, B, BLCKSZ)?.unwrap(), expected);
            assert_eq!(view.read_range(rel, 2 * B, BLCKSZ)?.unwrap(), [0; BLCKSZ]);
        }
        Ok(())
    }

    #[test]
    fn old_numeric_marker_still_hides_all_backup_pages() -> pbkfs::Result<()> {
        let (base, diff) = fixture()?;
        let root = base.path().join("database");
        fs::create_dir_all(diff.path().join("data/base/1"))?;
        let path = diff.path().join(format!("data/{REL}.pbkfs-truncate0"));
        fs::write(&path, "16384")?;
        let view = Overlay::new(&root, diff.path())?;
        let rel = Path::new(REL);
        assert_eq!(view.logical_len_for(rel)?, Some(2 * B));
        view.truncate_pg_datafile(rel, B)?;
        view.write_at(rel, B + 3, b"!")?;
        let view = Overlay::new(root, diff.path())?;
        assert_eq!(view.logical_len_for(rel)?, Some(B + 4));
        assert_eq!(view.read_range(rel, 0, BLCKSZ)?.unwrap(), [0; BLCKSZ]);
        assert_eq!(view.read_range(rel, B, 4)?.unwrap(), b"\0\0\0!");
        Ok(())
    }

    #[test]
    fn damaged_marker_is_not_an_empty_relation() -> pbkfs::Result<()> {
        let (base, diff) = fixture()?;
        let view = Overlay::new(base.path().join("database"), diff.path())?;
        fs::create_dir_all(diff.path().join("data/base/1"))?;
        let path = diff.path().join(format!("data/{REL}.pbkfs-truncate0"));
        for invalid in ["", "oops", "8192:16384", "8192:"] {
            fs::write(&path, invalid)?;
            assert!(view.logical_len_for(REL).is_err());
            assert!(view.read_range(REL, 0, 1).is_err());
            assert!(view.write_at(REL, 0, b"!").is_err());
            let (patch, full) = view.delta_paths(Path::new(REL));
            assert!(!patch.exists() && !full.exists());
        }
        Ok(())
    }
}

#[test]
fn datafile_rename_rejects_ordinary_paths_before_touching_siblings() -> pbkfs::Result<()> {
    let base = tempdir()?;
    let diff = tempdir()?;
    let overlay = Overlay::new(base.path(), diff.path())?;
    let rel = Path::new("base/1/33159");
    let ordinary = Path::new("base/1/notes");
    fs::create_dir_all(overlay.diff_root().join("base/1"))?;
    overlay.write_at(rel, 0, &[42; BLCKSZ])?;
    let sibling = overlay.diff_root().join("base/1/notes.patch");
    fs::write(&sibling, b"user data")?;
    for (src, dst) in [(rel, ordinary), (ordinary, rel)] {
        let err = overlay.rename_pg_datafile(src, dst).unwrap_err();
        assert_eq!(
            err.downcast_ref::<std::io::Error>().unwrap().raw_os_error(),
            Some(libc::EINVAL)
        );
    }
    assert_eq!(fs::read(sibling)?, b"user data");
    assert!(!overlay.diff_root().join(ordinary).try_exists()?);
    assert!(overlay.delta_paths(rel).0.is_file());
    Ok(())
}
