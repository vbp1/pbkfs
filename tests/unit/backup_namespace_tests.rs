use super::OverlayFs;
use crate::backup::metadata::BackupMode;
use crate::fs::overlay::{Layer, Overlay};
use std::{fs, path::Path};
use tempfile::tempdir;

fn with_chain(check: impl FnOnce(&OverlayFs) -> crate::Result<()>) -> crate::Result<()> {
    let store = tempdir()?;
    let diff = tempdir()?;
    let full = store.path().join("full/database");
    let inc = store.path().join("inc/database");
    for root in [&full, &inc] {
        fs::create_dir_all(root.join("base/5"))?;
        fs::create_dir(root.join("pg_wal"))?;
    }
    fs::write(full.join("pg_wal/old"), b"old")?;
    fs::write(inc.join("pg_wal/new"), b"new")?;
    fs::write(inc.join("database_map"), b"hidden")?;
    fs::write(full.join("PG_VERSION"), b"15\n")?;
    for name in [
        "100",
        "100_vm",
        "101",
        "101_fsm",
        "102.1",
        "postgresql.conf",
    ] {
        fs::write(full.join("base/5").join(name), b"")?;
    }
    fs::write(inc.join("base/5/103"), b"")?;
    fs::write(
        store.path().join("inc/backup_content.control"),
        concat!(
            "{\"path\":\"base/5/100\",\"is_datafile\":\"1\",\"n_blocks\":\"0\"}\n",
            "{\"path\":\"base/5/104\",\"is_datafile\":\"1\",\"n_blocks\":\"0\"}\n",
        ),
    )?;
    let layers = vec![
        Layer {
            root: inc,
            incremental: true,
            compression: None,
            backup_mode: BackupMode::Delta,
        },
        Layer {
            root: full,
            incremental: false,
            compression: None,
            backup_mode: BackupMode::Full,
        },
    ];
    let overlay = Overlay::new_with_layers(store.path(), diff.path(), layers)?;
    let (view, _) = OverlayFs::new(overlay);
    check(&view)
}

#[test]
fn only_latest_wal_is_visible_and_database_map_is_hidden() -> crate::Result<()> {
    with_chain(|view| {
        assert_eq!(
            view.visible_dir_entries(Path::new(""))?,
            ["PG_VERSION", "base", "pg_wal"]
        );
        assert!(view.stat_path(Path::new("database_map"))?.is_none());
        let name = std::ffi::OsStr::new("database_map");
        assert!(view.child_rel(1, name).is_none());
        assert!(view.child_rel(1, std::ffi::OsStr::new("visible")).is_some());
        assert!(!view.is_private_name(Path::new("base"), name));
        assert_eq!(view.visible_dir_entries(Path::new("pg_wal"))?, ["new"]);
        assert!(view.stat_path(Path::new("pg_wal/old"))?.is_none());
        assert!(view.stat_path(Path::new("pg_wal/new"))?.is_some());
        Ok(())
    })
}

#[test]
fn relation_names_follow_target_metadata_and_diff_whiteouts() -> crate::Result<()> {
    with_chain(|view| {
        let dir = Path::new("base/5");
        assert_eq!(
            view.visible_dir_entries(dir)?,
            ["100", "100_vm", "103", "104", "postgresql.conf"]
        );
        // Direct lookup predates the directory projection filter.
        assert!(view.stat_path(&dir.join("101"))?.is_some());
        assert!(view.stat_path(&dir.join("101_fsm"))?.is_some());
        let empty = view.stat_path(&dir.join("104"))?.expect("empty relation");
        assert_eq!(empty.0.size, 0);
        let local = view.overlay.diff_root().join(dir);
        fs::write(local.join(".wh.100"), b"")?;
        fs::write(local.join("103"), b"local")?;
        let (attr, from_diff) = view.stat_path(&dir.join("103"))?.expect("local version");
        assert!(from_diff);
        assert_eq!(attr.size, 5);
        let meta = fs::metadata(local.join("103"))?;
        assert_eq!(view.file_attr(&dir.join("103"), &meta, 0).size, 0);
        fs::write(local.join("103.patch"), b"")?;
        fs::write(local.join("105"), b"")?;
        assert_eq!(
            view.visible_dir_entries(dir)?,
            ["100_vm", "103", "104", "105", "postgresql.conf"]
        );
        assert!(view.stat_path(&dir.join("100"))?.is_none());
        Ok(())
    })
}

#[test]
fn lookup_and_enumeration_distinguish_failure_from_absence() -> crate::Result<()> {
    with_chain(|view| {
        let root = view.overlay.layer_roots()[0].0.clone();
        use std::os::unix::ffi::OsStringExt;
        let raw = std::ffi::OsString::from_vec([vec![b'x'; 254], vec![255]].concat());
        fs::write(root.join(&raw), b"x")?;
        assert!(view.visible_dir_entries(Path::new(""))?.contains(&raw));
        let len = libc::PATH_MAX as usize - view.overlay.diff_root().as_os_str().len() - 5;
        let deep = format!(
            "{}/f",
            "x/".repeat((len - 2) / 2) + &"z".repeat((len - 2) % 2)
        );
        assert!(view.whiteout_rel(Path::new(&deep)).is_none());
        let absent = Path::new("missing");
        let long = std::path::PathBuf::from("x".repeat(255));
        fs::write(root.join(&long), b"x")?;
        assert!(view.stat_path(&long)?.is_some());
        let err = view.needs_whiteout(&long).unwrap_err();
        assert_eq!(
            err.downcast_ref::<std::io::Error>().unwrap().raw_os_error(),
            Some(libc::ENAMETOOLONG)
        );
        std::os::unix::fs::symlink(".wh.failed", view.overlay.diff_root().join(".wh.failed"))?;
        let failed = Path::new("failed");
        assert_eq!(
            view.create_new_name(failed).unwrap_err().raw_os_error(),
            Some(libc::ELOOP)
        );
        assert!(view.stat_path(failed).is_err());
        assert!(view.stat_path(absent)?.is_none());
        std::os::unix::fs::symlink("loop", root.join("loop"))?;
        let err = view.stat_path(Path::new("loop/child")).unwrap_err();
        assert_eq!(
            err.downcast_ref::<std::io::Error>().unwrap().raw_os_error(),
            Some(libc::ELOOP)
        );
        assert_eq!(
            view.visible_dir_entries(Path::new("loop"))
                .unwrap_err()
                .raw_os_error(),
            Some(libc::ELOOP)
        );
        Ok(())
    })
}

#[test]
fn newer_directory_shadows_old_file() -> crate::Result<()> {
    with_chain(|view| {
        let roots = view.overlay.layer_roots();
        let dir = Path::new("conf.d");
        fs::write(roots[1].0.join(dir), b"old")?;
        fs::create_dir(roots[0].0.join(dir))?;
        fs::write(roots[0].0.join(dir).join("new"), b"new")?;
        assert_eq!(view.visible_dir_entries(dir)?, ["new"]);
        assert!(view.stat_path(&dir.join("missing"))?.is_none());
        Ok(())
    })
}

#[test]
fn probe_long_sidecars_and_missing_layers() -> crate::Result<()> {
    let tmp = tempdir()?;
    let mut dir = tmp.path().to_path_buf();
    for _ in 0..21 {
        dir.push("a".repeat(200));
        super::probe(&dir, |p| fs::create_dir(p))?;
    }
    let path = dir.join("123.pbkfs-truncate0");
    super::probe(&path, |p| fs::write(p, "0"))?;
    assert_eq!(super::probe(&path, |p| fs::read_to_string(p))?, "0");
    assert_eq!(super::probe(&dir, |p| fs::read_dir(p))?.count(), 1);
    assert!(!super::probe(&dir.join("missing"), Path::try_exists)?);
    super::probe(&path, |p| fs::remove_file(p))?;
    for _ in 0..21 {
        super::probe(&dir, |p| fs::remove_dir(p))?;
        dir.pop();
    }
    Ok(())
}
