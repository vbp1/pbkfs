use std::fs::File;

use pbkfs::binding::lock::{BindingRecord, BindingState, DiffDir};
use tempfile::tempdir;

#[test]
fn writes_and_reads_binding_record() -> pbkfs::Result<()> {
    let diff_root = tempdir()?;
    let diff = DiffDir::new(diff_root.path())?;
    diff.ensure_writable()?;

    let host = std::env::var("HOSTNAME").unwrap_or_else(|_| "localhost".to_string());
    let mut record = BindingRecord::new(
        "main",
        "FULL1",
        "/pbk_store",
        "/pbk_target",
        std::process::id() as i32,
        host,
        "0.1.0",
    );
    record.mark_stale();
    record.touch();
    record.write_to_diff(&diff)?;

    let loaded = BindingRecord::load_from_diff(&diff)?;
    assert_eq!(record.binding_id, loaded.binding_id);
    assert_eq!(BindingState::Stale, loaded.state);
    assert_eq!("FULL1", loaded.backup_id);
    assert!(
        !loaded.no_wal_used,
        "no_wal_used should default to false for new bindings"
    );

    Ok(())
}

#[test]
fn detects_non_writable_diff_dir() {
    let tmp = tempdir().unwrap();
    let file_path = tmp.path().join("not_writable");
    File::create(&file_path).unwrap();

    let diff = DiffDir::new(&file_path).unwrap();
    assert!(diff.ensure_writable().is_err());
}

#[test]
fn binding_persists_no_wal_flag() -> pbkfs::Result<()> {
    let diff_root = tempdir()?;
    let diff = DiffDir::new(diff_root.path())?;
    diff.ensure_writable()?;

    let host = std::env::var("HOSTNAME").unwrap_or_else(|_| "localhost".to_string());
    let mut record = BindingRecord::new(
        "main",
        "FULL1",
        "/pbk_store",
        "/pbk_target",
        std::process::id() as i32,
        host,
        "0.1.0",
    );
    record.no_wal_used = true;
    record.write_to_diff(&diff)?;

    let loaded = BindingRecord::load_from_diff(&diff)?;
    assert!(loaded.no_wal_used, "no_wal_used should round-trip via disk");

    Ok(())
}

#[test]
fn diff_format_is_independent_of_the_writer_version() -> pbkfs::Result<()> {
    let root = tempdir()?;
    let diff = DiffDir::new(root.path())?;
    let record = BindingRecord::new("main", "FULL1", "/store", "/mnt", 42, "host", "99.1.2");
    let mut json = serde_json::to_value(&record)?;
    assert_eq!(json["diff_format_version"], 2);
    json.as_object_mut().unwrap().remove("diff_format_version");
    let legacy = serde_json::to_vec(&json)?;
    std::fs::write(diff.binding_path(), &legacy)?;
    let old = diff.load_binding()?.unwrap();
    assert_eq!(old.diff_format_version, 1);
    assert_eq!(old.pbkfs_version, "99.1.2");
    assert_eq!(std::fs::read(diff.binding_path())?, legacy);
    for bad in [serde_json::Value::Null, "2".into(), (-1).into()] {
        json["diff_format_version"] = bad;
        std::fs::write(diff.binding_path(), serde_json::to_vec(&json)?)?;
        assert!(diff.load_binding().is_err());
    }
    Ok(())
}
