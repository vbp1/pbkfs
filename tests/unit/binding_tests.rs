use pbkfs::binding::{lock::cleanup_diff_dir, Binding, NativeBinding};
use std::{
    fs::{self, File},
    path::Path,
};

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
    assert!(!old.no_wal_used);
    assert_eq!(old.pbkfs_version, "99.1.2");
    assert_eq!(std::fs::read(diff.binding_path())?, legacy);
    for bad in [serde_json::Value::Null, "2".into(), (-1).into()] {
        json["diff_format_version"] = bad;
        std::fs::write(diff.binding_path(), serde_json::to_vec(&json)?)?;
        assert!(diff.load_binding().is_err());
    }
    Ok(())
}

fn native() -> pbkfs::Result<NativeBinding> {
    NativeBinding::new(
        &["/full".into(), "/i1".into()],
        &["a".repeat(64), "b".repeat(64)],
        Path::new("/mnt"),
        0,
        "host",
    )
}

#[test]
fn native_remount_requires_exact_source_and_is_not_a_legacy_binding() -> pbkfs::Result<()> {
    let root = tempdir()?;
    let diff = DiffDir::new(root.path())?;
    let first = native()?;
    Binding::PgBasebackup(first.clone()).write_to_diff(&diff)?;
    let bytes = fs::read(diff.binding_path())?;
    let json: serde_json::Value = serde_json::from_slice(&bytes)?;
    assert_eq!(json["diff_format_version"], 3);
    assert!(json["source"].get("external").is_none());
    assert_eq!(json["source"]["type"], "pg_basebackup");
    assert_eq!(json["source"]["roots"], serde_json::json!(["/full", "/i1"]));
    for key in [
        "instance_name",
        "backup_id",
        "pbk_store_path",
        "no_wal_used",
    ] {
        assert!(json.get(key).is_none());
    }
    assert!(serde_json::from_slice::<BindingRecord>(&bytes).is_err());
    assert!(BindingRecord::load_for_mount(root.path()).is_err());
    let legacy = BindingRecord::new("main", "FULL1", "/store", "/mnt", 1, "host", "1");
    assert!(legacy.write_to_diff(&diff).is_err());
    for change in 0..3 {
        let mut other = first.clone();
        match change {
            0 => other.source.roots.swap(0, 1),
            1 => other.source.identity.swap(0, 1),
            _ => other.source.identity[1] = "f".repeat(64),
        }
        assert!(Binding::PgBasebackup(other).write_to_diff(&diff).is_err());
        assert_eq!(fs::read(diff.binding_path())?, bytes);
    }
    let Some(Binding::PgBasebackup(mut reused)) = Binding::load(root.path())? else {
        panic!()
    };
    assert_eq!(reused, first);
    reused.header.refresh_for_reuse("/new-target", 123, "host");
    let updated = Binding::PgBasebackup(reused);
    updated.write_to_diff(&diff)?;
    assert_eq!(updated.binding_id, first.header.binding_id);
    assert_eq!(updated.diff_format_version, 3);
    assert_eq!(Binding::load(root.path())?, Some(updated));
    Ok(())
}

fn external_native() -> pbkfs::Result<NativeBinding> {
    NativeBinding::new_with_external(
        &["/full".into(), "/i1".into()],
        &["a".repeat(64), "b".repeat(64)],
        &["/config/postgresql.conf".into(), "/wal".into()],
        Path::new("/mnt"),
        0,
        "host",
    )
}

#[test]
fn external_binding_survives_interrupted_publication_and_remount() -> pbkfs::Result<()> {
    let root = tempdir()?;
    let diff = DiffDir::new(root.path())?;
    let first = Binding::PgBasebackup(external_native()?);
    let tmp = root.path().join(".pbkfs-binding.json.aborted.tmp");
    fs::write(&tmp, serde_json::to_vec(&first)?)?;
    assert!(Binding::load(root.path())?.is_none());
    first.write_to_diff(&diff)?;
    let bytes = fs::read(diff.binding_path())?;
    let json: serde_json::Value = serde_json::from_slice(&bytes)?;
    assert_eq!(json["diff_format_version"], 4);
    assert_eq!(
        json["source"]["external"],
        serde_json::json!(["/config/postgresql.conf", "/wal"])
    );
    assert!(serde_json::from_slice::<BindingRecord>(&bytes).is_err());
    let err = BindingRecord::load_for_mount(root.path()).unwrap_err();
    assert!(err.to_string().contains("version 4"), "{err}");

    fs::write(&tmp, b"{")?;
    let old_inode = root.path().join("old");
    fs::hard_link(diff.binding_path(), &old_inode)?;
    let Some(Binding::PgBasebackup(mut reused)) = Binding::load(root.path())? else {
        panic!()
    };
    reused.validate_chain_with_external(
        &reused.source.roots,
        &reused.source.identity,
        &reused.source.external,
    )?;
    reused
        .header
        .refresh_for_reuse("/new-target", 0, "new-host");
    let updated = Binding::PgBasebackup(reused);
    updated.write_to_diff(&diff)?;
    assert_eq!(updated.binding_id, first.binding_id);
    assert_eq!(updated.diff_format_version, 4);
    assert_eq!(Binding::load(root.path())?, Some(updated));
    assert_eq!(fs::read(old_inode)?, bytes);
    Ok(())
}

#[test]
fn native_binding_rejects_changes_to_external_paths_version_or_type() -> pbkfs::Result<()> {
    let root = tempdir()?;
    let diff = DiffDir::new(root.path())?;
    let first = external_native()?;
    Binding::PgBasebackup(first.clone()).write_to_diff(&diff)?;
    let bytes = fs::read(diff.binding_path())?;
    let mut legacy = BindingRecord::new("main", "FULL", "/store", "/mnt", 0, "host", "1");
    legacy.binding_id = first.header.binding_id;
    assert!(legacy.write_to_diff(&diff).is_err());
    let mut plain = native()?;
    plain.header.binding_id = first.header.binding_id;
    assert!(Binding::PgBasebackup(plain.clone())
        .write_to_diff(&diff)
        .is_err());
    for external in [
        vec![],
        vec!["/wal".into()],
        vec!["/other".into(), "/wal".into()],
        vec!["/config/postgresql.conf/".into(), "/wal".into()],
    ] {
        assert!(first
            .validate_chain_with_external(&first.source.roots, &first.source.identity, &external)
            .is_err());
        let mut changed = first.clone();
        changed.source.external = external;
        assert!(Binding::PgBasebackup(changed).write_to_diff(&diff).is_err());
    }
    assert_eq!(fs::read(diff.binding_path())?, bytes);

    let other = tempdir()?;
    let v3 = DiffDir::new(other.path())?;
    let original = Binding::PgBasebackup(plain);
    original.write_to_diff(&v3)?;
    assert!(Binding::PgBasebackup(first).write_to_diff(&v3).is_err());
    assert_eq!(Binding::load(other.path())?, Some(original));
    Ok(())
}

fn s3_native() -> pbkfs::Result<NativeBinding> {
    NativeBinding::new(
        &["s3://bucket/full".into(), "s3://bucket/inc".into()],
        &["a".repeat(64), "b".repeat(64)],
        Path::new("/mnt"),
        0,
        "host",
    )
}

#[test]
fn s3_binding_survives_interrupted_publication_and_remount() -> pbkfs::Result<()> {
    let root = tempdir()?;
    let diff = DiffDir::new(root.path())?;
    let first = s3_native()?;
    let tmp = root.path().join(".pbkfs-binding.json.aborted.tmp");
    fs::write(&tmp, serde_json::to_vec(&first)?)?;
    assert!(Binding::load(root.path())?.is_none());
    Binding::PgBasebackup(first.clone()).write_to_diff(&diff)?;
    let bytes = fs::read(diff.binding_path())?;
    let json: serde_json::Value = serde_json::from_slice(&bytes)?;
    assert_eq!(json["diff_format_version"], 5);
    assert_eq!(
        json["source"],
        serde_json::json!({
            "type": "pg_basebackup_s3",
            "roots": ["s3://bucket/full", "s3://bucket/inc"],
            "identity": ["a".repeat(64), "b".repeat(64)],
        })
    );
    assert!(BindingRecord::load_for_mount(root.path()).is_err());
    assert!(serde_json::from_slice::<BindingRecord>(&bytes).is_err());

    fs::write(&tmp, b"{")?;
    let old_inode = root.path().join("old");
    fs::hard_link(diff.binding_path(), &old_inode)?;
    let Some(Binding::PgBasebackup(mut reused)) = Binding::load(root.path())? else {
        panic!()
    };
    assert_eq!(reused, first);
    reused.validate_chain(&first.source.roots, &first.source.identity)?;
    reused
        .header
        .refresh_for_reuse("/new-target", 0, "new-host");
    let updated = Binding::PgBasebackup(reused);
    updated.write_to_diff(&diff)?;
    assert_eq!(updated.diff_format_version, 5);
    assert_eq!(updated.binding_id, first.header.binding_id);
    assert_eq!(Binding::load(root.path())?, Some(updated));
    assert_eq!(fs::read(old_inode)?, bytes);
    Ok(())
}

#[test]
fn s3_reuse_requires_exact_uri_bytes_order_and_layer_identities() -> pbkfs::Result<()> {
    let root = tempdir()?;
    let diff = DiffDir::new(root.path())?;
    let first = s3_native()?;
    Binding::PgBasebackup(first.clone()).write_to_diff(&diff)?;
    let bytes = fs::read(diff.binding_path())?;
    for uri in ["s3:/bucket/full", "s3://bucket/full/", "s3://bucket/./full"] {
        let mut changed = first.clone();
        changed.source.roots[0] = uri.into();
        assert_eq!(changed.source.roots, first.source.roots); // Path normalizes these.
        assert_ne!(changed, first);
        assert!(first
            .validate_chain(&changed.source.roots, &first.source.identity)
            .is_err());
        assert!(diff
            .lock()?
            .check_available(Some(&Binding::PgBasebackup(changed)))
            .is_err());
    }
    for change in 0..4 {
        let mut other = first.clone();
        match change {
            0 => other.source.roots.swap(0, 1),
            1 => other.source.roots[1] = "s3://bucket/other".into(),
            2 => other.source.identity.swap(0, 1),
            _ => other.source.identity[0] = "c".repeat(64),
        }
        assert!(first
            .validate_chain(&other.source.roots, &other.source.identity)
            .is_err());
        assert!(Binding::PgBasebackup(other).write_to_diff(&diff).is_err());
        assert_eq!(fs::read(diff.binding_path())?, bytes);
    }
    Ok(())
}

#[test]
fn s3_binding_cannot_replace_or_be_replaced_by_a_local_source() -> pbkfs::Result<()> {
    let s3 = Binding::PgBasebackup(s3_native()?);
    let mut legacy = BindingRecord::new("main", "FULL", "/store", "/mnt", 0, "host", "1");
    legacy.binding_id = s3.binding_id;
    let mut plain = native()?;
    plain.header.binding_id = s3.binding_id;
    let mut external = external_native()?;
    external.header.binding_id = s3.binding_id;
    for local in [
        Binding::PgProbackup(legacy),
        Binding::PgBasebackup(plain),
        Binding::PgBasebackup(external),
    ] {
        for (first, other) in [(&s3, &local), (&local, &s3)] {
            let root = tempdir()?;
            let diff = DiffDir::new(root.path())?;
            first.write_to_diff(&diff)?;
            assert!(other.write_to_diff(&diff).is_err());
            assert_eq!(Binding::load(root.path())?.as_ref(), Some(first));
        }
    }
    Ok(())
}

#[test]
fn new_s3_binding_rejects_mixed_chains_and_external_targets() -> pbkfs::Result<()> {
    let s3 = s3_native()?;
    for roots in [
        ["/full".into(), "s3://bucket/inc".into()],
        ["s3://bucket/full".into(), "/inc".into()],
        ["s3://bucket/full".into(), "s3:/bucket/inc".into()],
    ] {
        assert!(
            NativeBinding::new(&roots, &s3.source.identity, Path::new("/mnt"), 0, "host").is_err()
        );
    }
    assert!(NativeBinding::new_with_external(
        &s3.source.roots,
        &s3.source.identity,
        &["/wal".into()],
        Path::new("/mnt"),
        0,
        "host",
    )
    .is_err());
    Ok(())
}

#[test]
fn malformed_s3_binding_blocks_load_and_cleanup() -> pbkfs::Result<()> {
    use serde_json::json;
    let root = tempdir()?;
    let diff = DiffDir::new(root.path())?;
    fs::write(diff.lock_path(), "keep")?;
    let first = s3_native()?;
    for (field, value) in [
        ("diff_format_version", json!(2)),
        ("diff_format_version", json!(3)),
        ("diff_format_version", json!(4)),
        ("diff_format_version", json!(6)),
        ("pbk_store_path", json!("/store")),
        ("source/type", json!("pg_basebackup")),
        ("source/roots", json!(["/full", "/inc"])),
        ("source/roots", json!(["/full", "s3://bucket/inc"])),
        ("source/roots", json!(["s3://bucket/full", "/inc"])),
        (
            "source/roots",
            json!(["s3://bucket/full", "s3://bucket/full"]),
        ),
        (
            "source/roots",
            json!(["s3://bucket/full", "s3://bucket/../inc"]),
        ),
        ("source/identity", json!(["a".repeat(64)])),
        ("source/identity", json!(["a".repeat(64), "z".repeat(64)])),
        ("source/external", json!(null)),
        ("source/external", json!([])),
        ("source/external", json!(["/wal"])),
        ("source/endpoint", json!("not part of a binding")),
    ] {
        let mut record = serde_json::to_value(&first)?;
        if let Some(key) = field.strip_prefix("source/") {
            record["source"][key] = value;
        } else {
            record[field] = value;
        }
        let bytes = serde_json::to_vec(&record)?;
        fs::write(diff.binding_path(), &bytes)?;
        assert!(Binding::load(root.path()).is_err(), "{record}");
        for force in [false, true] {
            assert!(cleanup_diff_dir(&diff, force).is_err(), "{record}");
            assert_eq!(fs::read(diff.binding_path())?, bytes);
            assert_eq!(fs::read(diff.lock_path())?, b"keep");
        }
    }
    Ok(())
}

#[test]
fn s3_cli_preserves_order_and_rejects_invalid_remounts_before_loading_layers() -> pbkfs::Result<()>
{
    use pbkfs::cli::{mount::mount, parse_args, Command};
    let root = tempdir()?;
    let target = tempdir()?;
    let diff = DiffDir::new(root.path())?;
    let first = s3_native()?;
    Binding::PgBasebackup(first.clone()).write_to_diff(&diff)?;
    let before = fs::read(diff.binding_path())?;
    let dirty = root.path().join(pbkfs::fs::overlay::DIRTY_MARKER);
    fs::write(&dirty, "keep")?;
    for mode in ["--console", "--wait"] {
        let cli = parse_args([
            "pbkfs",
            "mount",
            mode,
            "--pg-basebackup",
            "s3://bucket/full",
            "--pg-basebackup",
            "s3://bucket/inc",
        ])?;
        let Command::Mount(args) = cli.command else {
            panic!()
        };
        let mut args = *args;
        first.validate_chain(&args.pg_basebackup, &first.source.identity)?;
        args.diff_dir = Some(root.path().into());
        args.mnt_path = Some(target.path().into());
        args.pg_basebackup.reverse();
        let err = mount(args.clone()).unwrap_err();
        assert!(err.to_string().contains("paths or order"), "{err:#}");
        args.pg_basebackup = vec!["/full".into()];
        let err = mount(args.clone()).unwrap_err();
        assert!(err.to_string().contains("source type"), "{err:#}");
        // With no source arguments the binding selects the S3 chain again.
        args.pg_basebackup.clear();
        args.force = true;
        let err = mount(args.clone()).unwrap_err();
        assert!(err.to_string().contains("--force"), "{err:#}");
        args.force = false;
        args.perf_unsafe = true;
        let err = mount(args.clone()).unwrap_err();
        assert!(err.to_string().contains("--perf-unsafe"), "{err:#}");
        args.perf_unsafe = false;
        args.pg_external.push("/wal".into());
        let err = mount(args).unwrap_err();
        assert!(err.to_string().contains("--pg-external"), "{err:#}");
        assert_eq!(fs::read(diff.binding_path())?, before);
        assert_eq!(fs::read(&dirty)?, b"keep");
        assert_eq!(fs::read_dir(root.path())?.count(), 2);
    }
    Ok(())
}

#[test]
fn s3_cleanup_is_offline_and_disallows_force() -> pbkfs::Result<()> {
    let root = tempdir()?;
    let diff = DiffDir::new(root.path())?;
    Binding::PgBasebackup(s3_native()?).write_to_diff(&diff)?;
    fs::write(diff.lock_path(), "stale")?;
    fs::create_dir(root.path().join("data"))?;
    let before = fs::read(diff.binding_path())?;
    let err = cleanup_diff_dir(&diff, true).unwrap_err();
    assert!(err.to_string().contains("--force"), "{err:#}");
    assert_eq!(fs::read(diff.binding_path())?, before);
    assert_eq!(fs::read(diff.lock_path())?, b"stale");
    cleanup_diff_dir(&diff, false)?;
    assert_eq!(fs::read_dir(root.path())?.count(), 0);
    Ok(())
}

#[test]
fn malformed_external_paths_block_load_and_forced_cleanup() -> pbkfs::Result<()> {
    use serde_json::json;
    let root = tempdir()?;
    let diff = DiffDir::new(root.path())?;
    fs::write(diff.lock_path(), "keep")?;
    for (version, external) in [
        (3, json!([])),
        (3, json!(null)),
        (3, json!(["/wal"])),
        (4, json!([])),
        (4, json!(null)),
        (4, json!("/wal")),
        (4, json!(["relative"])),
        (4, json!(["/a/../wal"])),
        (4, json!(["/wal", "/config"])),
        (4, json!(["/wal", "/wal"])),
        (4, json!(["/wal", "/wal/nested"])),
        (4, json!(["/full"])),
        (4, json!(["/i1/wal"])),
        (4, json!(["/"])),
    ] {
        let mut record = serde_json::to_value(native()?)?;
        record["diff_format_version"] = version.into();
        record["source"]["external"] = external;
        let bytes = serde_json::to_vec(&record)?;
        fs::write(diff.binding_path(), &bytes)?;
        assert!(Binding::load(root.path()).is_err(), "{record}");
        assert!(cleanup_diff_dir(&diff, true).is_err(), "{record}");
        assert_eq!(fs::read(diff.binding_path())?, bytes);
        assert_eq!(fs::read(diff.lock_path())?, b"keep");
    }
    Ok(())
}

#[test]
fn damaged_or_unknown_binding_blocks_mutations_even_with_force() -> pbkfs::Result<()> {
    let root = tempdir()?;
    let diff = DiffDir::new(root.path())?;
    let binding = Binding::PgBasebackup(native()?);
    let witness = root.path().join(".pbkfs_write_test");
    fs::write(&witness, "keep")?;
    for (field, value) in [
        ("/diff_format_version", 5.into()),
        ("/diff_format_version", 4.into()),
        ("/diff_format_version", 2.into()),
        ("/source/type", "unknown".into()),
        ("/source/identity/0", "bad".into()),
        ("/source/identity", serde_json::json!([])),
        ("/source/roots/0", "relative".into()),
        ("/source/roots/0", "/i1/nested".into()),
    ] {
        let mut json = serde_json::to_value(&binding)?;
        *json.pointer_mut(field).unwrap() = value;
        let bytes = serde_json::to_vec(&json)?;
        fs::write(diff.binding_path(), &bytes)?;
        fs::write(diff.lock_path(), "keep")?;
        assert!(Binding::load(root.path()).is_err());
        assert!(binding.write_to_diff(&diff).is_err());
        assert!(diff.write_lock(uuid::Uuid::new_v4()).is_err());
        assert!(cleanup_diff_dir(&DiffDir::new(root.path())?, true).is_err());
        assert_eq!(fs::read(diff.binding_path())?, bytes);
        assert_eq!(fs::read(diff.lock_path())?, b"keep");
        assert_eq!(fs::read(&witness)?, b"keep");
    }
    Ok(())
}

#[test]
fn directory_lock_serializes_recovery_and_publication() -> pbkfs::Result<()> {
    let root = tempdir()?;
    let diff = DiffDir::new(root.path())?;
    let mut first = native()?;
    let old = Binding::PgBasebackup(first.clone());
    old.write_to_diff(&diff)?;
    diff.write_lock(uuid::Uuid::new_v4())?;
    let held = diff.lock()?;
    held.check_available(Some(&old))?;
    assert!(diff.lock().is_err());
    first
        .header
        .refresh_for_reuse("/mnt", std::process::id() as i32, "host");
    let active = Binding::PgBasebackup(first);
    held.write_binding(&active)?;
    let mount_id = uuid::Uuid::new_v4();
    held.write_lock(mount_id)?;
    drop(held);
    assert!(diff.lock()?.check_available(Some(&old)).is_err());
    let error = diff.lock()?.check_available(Some(&active)).unwrap_err();
    assert!(matches!(
        error.downcast_ref(),
        Some(pbkfs::Error::BindingInUse(_))
    ));
    assert!(diff.write_lock(uuid::Uuid::new_v4()).is_err());
    assert!(!diff.lock()?.remove_marker(uuid::Uuid::new_v4())?);
    assert!(diff.lock_path().exists());
    assert!(diff.lock()?.remove_marker(mount_id)?);
    assert!(!diff.lock_path().exists());
    Ok(())
}

#[test]
fn interrupted_upgrade_ignores_partial_temp_and_replaces_inode() -> pbkfs::Result<()> {
    let root = tempdir()?;
    let diff = DiffDir::new(root.path())?;
    let mut json = serde_json::to_value(BindingRecord::new(
        "main", "FULL", "/store", "/mnt", 0, "host", "1",
    ))?;
    json.as_object_mut().unwrap().remove("diff_format_version");
    json.as_object_mut().unwrap().remove("no_wal_used");
    let legacy = serde_json::to_vec(&json)?;
    fs::write(diff.binding_path(), &legacy)?;
    let old_inode = root.path().join("old");
    fs::hard_link(diff.binding_path(), &old_inode)?;
    fs::write(root.path().join(".pbkfs-binding.json.aborted.tmp"), b"{")?;
    let mut record = BindingRecord::load_from_diff(&diff)?;
    assert_eq!(record.diff_format_version, 1);
    assert!(!record.no_wal_used);
    record.refresh_for_reuse("/mnt", 99, "new");
    record.write_to_diff(&diff)?;
    assert_eq!(fs::read(old_inode)?, legacy);
    assert_eq!(BindingRecord::load_from_diff(&diff)?.diff_format_version, 2);
    assert!(Binding::PgBasebackup(native()?)
        .write_to_diff(&diff)
        .is_err());
    Ok(())
}

#[test]
fn cleanup_checks_both_trees_before_removing_even_the_lock() -> pbkfs::Result<()> {
    let root = tempdir()?;
    let full = root.path().join("full");
    let inc = root.path().join("inc");
    let diff = DiffDir::new(root.path().join("diff"))?;
    fs::create_dir(&full)?;
    fs::create_dir_all(inc.join("base/5"))?;
    fs::create_dir_all(diff.path.join("data/nested"))?;
    let input = inc.join("base/5/123");
    let output = diff.path.join("data/nested/alias");
    fs::write(&input, "keep")?;
    // Two different names and parents, one (device, inode). No mount privileges needed.
    fs::hard_link(&input, &output)?;
    fs::write(diff.lock_path(), "stale")?;
    let native = NativeBinding::new(
        &[full, inc.clone()],
        &["a".repeat(64), "b".repeat(64)],
        Path::new("/mnt"),
        0,
        "host",
    )?;
    let legacy = BindingRecord::new("main", "FULL", inc, "/mnt", 0, "host", "1");
    for binding in [Binding::PgBasebackup(native), Binding::PgProbackup(legacy)] {
        let bytes = serde_json::to_vec(&binding)?;
        fs::write(diff.binding_path(), &bytes)?;
        for force in [false, true] {
            let err = cleanup_diff_dir(&diff, force).unwrap_err();
            assert!(err.to_string().contains("overlap"), "{err:#}");
            assert_eq!(fs::read(diff.binding_path())?, bytes);
            assert_eq!(fs::read(diff.lock_path())?, b"stale");
            assert_eq!(fs::read(&output)?, b"keep");
            assert_eq!(fs::read(&input)?, b"keep");
        }
    }
    Ok(())
}

#[test]
fn cleanup_protects_external_files_and_directory_contents() -> pbkfs::Result<()> {
    let root = tempdir()?;
    let full = root.path().join("full");
    let config = root.path().join("config");
    let wal = root.path().join("wal");
    let segment = wal.join("segment");
    let diff = DiffDir::new(root.path().join("diff"))?;
    fs::create_dir(&full)?;
    fs::create_dir(&wal)?;
    fs::write(&config, "config")?;
    fs::write(&segment, "wal")?;
    let binding = NativeBinding::new_with_external(
        &[full],
        &["a".repeat(64)],
        &[config.clone(), wal],
        Path::new("/mnt"),
        0,
        "host",
    )?;
    Binding::PgBasebackup(binding).write_to_diff(&diff)?;
    let before = fs::read(diff.binding_path())?;
    fs::write(diff.lock_path(), "stale")?;
    let alias = diff.path.join("alias");
    for input in [&config, &segment] {
        fs::hard_link(input, &alias)?;
        for force in [false, true] {
            let err = cleanup_diff_dir(&diff, force).unwrap_err();
            assert!(err.to_string().contains("overlap"), "{err:#}");
            assert_eq!(fs::read(diff.binding_path())?, before);
            assert_eq!(fs::read(diff.lock_path())?, b"stale");
            assert_eq!(fs::read(&alias)?, fs::read(input)?);
        }
        fs::remove_file(&alias)?;
    }
    cleanup_diff_dir(&diff, false)?;
    assert_eq!(fs::read_dir(&diff.path)?.count(), 0);
    assert_eq!(fs::read(config)?, b"config");
    assert_eq!(fs::read(segment)?, b"wal");
    Ok(())
}

#[test]
fn cleanup_rechecks_recorded_paths_and_propagates_resolution_errors() -> pbkfs::Result<()> {
    use std::os::unix::fs::symlink;
    let root = tempdir()?;
    let source = root.path().join("source");
    let diff = DiffDir::new(root.path().join("parent/diff"))?;
    let nested = diff.path.join("data/base");
    fs::create_dir_all(&nested)?;
    let binding = NativeBinding::new(
        std::slice::from_ref(&source),
        &["a".repeat(64)],
        Path::new("/mnt"),
        0,
        "host",
    )?;
    let bytes = serde_json::to_vec(&binding)?;
    fs::write(diff.binding_path(), &bytes)?;
    fs::write(diff.lock_path(), "stale")?;
    for path in [diff.path.as_path(), &nested, diff.path.parent().unwrap()] {
        symlink(path, &source)?;
        let err = cleanup_diff_dir(&diff, true).unwrap_err();
        assert!(err.to_string().contains("overlap"), "{err:#}");
        fs::remove_file(&source)?;
    }
    symlink(&source, &source)?;
    let err = cleanup_diff_dir(&diff, true).unwrap_err();
    assert_eq!(
        err.downcast_ref::<std::io::Error>().unwrap().raw_os_error(),
        Some(libc::ELOOP)
    );
    assert_eq!(fs::read(diff.binding_path())?, bytes);
    assert_eq!(fs::read(diff.lock_path())?, b"stale");
    assert!(nested.is_dir());
    Ok(())
}
