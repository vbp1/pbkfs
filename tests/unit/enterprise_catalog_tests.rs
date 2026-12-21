use super::*;
const PAGE:&str="program-version = 2.8.5\nserver-version = 16\nfrom-replica = false\nstatus = OK\nbackup-mode = PAGE\nparent-backup-id = 'TQEMPH'\ncompress-alg = lz4\nblock-size = 8192\nxlog-block-size = 8192\nchecksum-version = 1\nstream = false\ntimelineid = 1\nstart-lsn = 0/FF000028\nstop-lsn = 1/1000000\ncontent-crc = 123\n";
#[test]
fn archive_stops_at_exclusive_boundary_across_log_id() -> Result<()> {
    let c = Control::parse(PAGE.as_bytes())?;
    assert!(!c.stream);
    let wal = c.segments(16 << 20)?;
    assert_eq!(wal.len(), 2);
    assert_eq!(wal[0].0, "0000000100000000000000FF");
    assert_eq!(wal[1].0, "000000010000000100000000");
    Ok(())
}
#[test]
fn malformed_control_does_not_select_a_parent() {
    for (from, to) in [
        ("OK", "ERROR"),
        ("PAGE", "FULL"),
        ("2.8.5", "2.8.4"),
        ("parent-backup-id", "other"),
        ("1/1000000", "0/0"),
        ("8192", "4096"),
        ("OK", "OK\nstatus = OK"),
    ] {
        assert!(
            Control::parse(PAGE.replace(from, to).as_bytes()).is_err(),
            "{to}"
        );
    }
}
#[test]
fn no_path_normalization_or_missing_page_maps() {
    for s in ["", "/pg_wal", "../data", "base//5", "a/./b", "pg_wal/"] {
        assert!(!path_ok(s));
    }
    let entry=br#"{"path":"base/5/99","kind":"reg","mode":"384","size":"70","n_blocks":"1","external_dir_num":"0","is_cfs":"0","compress_alg":"lz4","is_datafile":"1"}"#;
    let err = parse_layer(entry, &mut BTreeMap::new(), true, &mut 0).unwrap_err();
    assert!(err.to_string().contains("page map"));
}
#[test]
fn inheritance_cannot_skip_a_deleted_or_truncated_parent() {
    let make = |n| {
        HashMap::from([(
            "base/5/99".into(),
            File {
                mode: 384,
                len: n,
                data: true,
                body: Body::Inherited,
            },
        )])
    };
    assert!(validate_inheritance(&make(8192), &Layer::new()).is_err());
    assert!(validate_inheritance(&make(16384), &make(8192)).is_err());
    assert!(validate_inheritance(&make(8192), &make(16384)).is_ok());
}
