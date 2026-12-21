use super::*;
use crate::binding::{lock::cleanup_diff_dir, Binding, BindingRecord, DiffDir, BINDING_FILE};
use std::fs;
fn sample() -> Binding {
    Binding::PgProbackupS3(EnterpriseBinding {
        header: BindingHeader::new(
            6,
            "/target".into(),
            std::process::id() as i32,
            "test".into(),
            "test".into(),
        ),
        source: EnterpriseIdentity {
            kind: Kind::Enterprise,
            store: "s3://bucket/repo".into(),
            instance: "db".into(),
            chain: vec!["D1".into(), "F1".into()],
            sha256: "ab".repeat(32),
        },
    })
}
#[test]
fn binding_round_trip_does_not_adopt_a_temporary_file() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let diff = DiffDir::new(dir.path())?;
    let binding = sample();
    let tmp = dir.path().join(".pbkfs-binding.json.tmp");
    fs::write(&tmp, b"partial")?;
    assert!(Binding::load(dir.path())?.is_none());
    binding.write_to_diff(&diff)?;
    assert_eq!(Binding::load(dir.path())?, Some(binding.clone()));
    assert!(BindingRecord::load_for_mount(dir.path()).is_err());
    let Binding::PgProbackupS3(mut changed) = binding.clone() else {
        unreachable!()
    };
    changed.source.sha256 = "cd".repeat(32);
    assert!(Binding::PgProbackupS3(changed)
        .write_to_diff(&diff)
        .is_err());
    assert!(cleanup_diff_dir(&diff, true).is_err());
    assert_eq!(Binding::load(dir.path())?, Some(binding));
    Ok(())
}
#[test]
fn mixed_unknown_and_invalid_versions_cannot_be_cleaned_up() -> Result<()> {
    use serde_json::json;
    let dir = tempfile::tempdir()?;
    let diff = DiffDir::new(dir.path())?;
    let path = dir.path().join(BINDING_FILE);
    for (name, value) in [
        ("diff_format_version", json!(7)),
        ("diff_format_version", json!(5)),
        ("backup_id", json!("A")),
        ("chain", json!(["A", "A"])),
        ("sha256", json!("short")),
        ("type", json!("pg_basebackup_s3")),
        ("store", json!("s3://bucket/../x")),
    ] {
        let mut doc = serde_json::to_value(sample())?;
        if matches!(name, "diff_format_version" | "backup_id") {
            doc[name] = value
        } else {
            doc["source"][name] = value
        }
        let bytes = serde_json::to_vec(&doc)?;
        fs::write(&path, &bytes)?;
        assert!(Binding::load(dir.path()).is_err(), "{name}");
        assert!(cleanup_diff_dir(&diff, true).is_err());
        assert_eq!(fs::read(&path)?, bytes);
    }
    Ok(())
}
