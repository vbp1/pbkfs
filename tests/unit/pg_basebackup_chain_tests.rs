use super::*;
use serde_json::json;
use std::io::Write;
use std::os::unix::fs::symlink;
use tempfile::TempDir;

const SYSTEM: u64 = 0xfedcba9876543210;
const WAL_SIZE: u64 = 1 << 24;

fn put32(buf: &mut [u8], offset: usize, value: u32) {
    buf[offset..offset + 4].copy_from_slice(&value.to_le_bytes());
}

pub(super) fn control(root: &Path, change: impl FnOnce(&mut [u8])) {
    let mut bytes = [0; 8192];
    bytes[..8].copy_from_slice(&SYSTEM.to_le_bytes());
    for (offset, value) in [
        (8, 1800),
        (12, 202506291),
        (48, 1),
        (204, 8),
        (216, 8192),
        (220, 131072),
        (224, 8192),
        (228, WAL_SIZE as u32),
        (232, 64),
        (236, 32),
        (240, 1996),
        (244, 2048),
        (248, 1),
        (252, 1),
        (256, 1),
    ] {
        put32(&mut bytes, offset, value);
    }
    bytes[208..216].copy_from_slice(&1234567.0f64.to_le_bytes());
    change(&mut bytes);
    let crc = crc32c::crc32c(&bytes[..292]);
    put32(&mut bytes, 292, crc);
    fs::write(root.join(CONTROL), bytes).unwrap();
}

fn wal(root: &Path, number: u32) -> PathBuf {
    let path = root.join(format!("pg_wal/0000000100000000{number:08X}"));
    let mut header = [0; 40];
    put32(&mut header, 0, 0x0002d118);
    put32(&mut header, 4, 1);
    header[8..16].copy_from_slice(&(u64::from(number) * WAL_SIZE).to_le_bytes());
    header[24..32].copy_from_slice(&SYSTEM.to_le_bytes());
    put32(&mut header, 32, WAL_SIZE as u32);
    put32(&mut header, 36, 8192);
    let mut file = File::create(&path).unwrap();
    file.write_all(&header).unwrap();
    file.set_len(WAL_SIZE).unwrap();
    path
}

fn sign(root: &Path, body: &str) {
    let hash = Sha256::digest(body.as_bytes());
    fs::write(
        root.join(MANIFEST),
        format!("{body}\"Manifest-Checksum\": \"{hash:x}\"}}\n"),
    )
    .unwrap();
}

fn manifest(root: &Path, number: u32, edit: impl FnOnce(&mut Vec<serde_json::Value>)) {
    let mut files = Vec::new();
    for item in WalkDir::new(root).sort_by_file_name() {
        let item = item.unwrap();
        let rel = item.path().strip_prefix(root).unwrap();
        if !item.file_type().is_file() || rel == Path::new(MANIFEST) || rel.starts_with("pg_wal") {
            continue;
        }
        let name = rel.to_str().unwrap();
        let mut entry = json!({"Path": name, "Size": item.metadata().unwrap().len(),
            "Last-Modified": "2026-01-01 12:00:00 GMT"});
        if matches!(name, LABEL | CONTROL | VERSION) {
            let bytes = fs::read(item.path()).unwrap();
            if name == VERSION {
                entry["Checksum-Algorithm"] = json!("SHA256");
                entry["Checksum"] = json!(format!("{:x}", Sha256::digest(bytes)));
            } else {
                entry["Checksum-Algorithm"] = json!("CRC32C");
                entry["Checksum"] = json!(crc32c::crc32c(&bytes)
                    .to_le_bytes()
                    .iter()
                    .map(|byte| format!("{byte:02x}"))
                    .collect::<Vec<_>>()
                    .join(""));
            }
        }
        files.push(entry);
    }
    edit(&mut files);
    let ranges = json!([{"Timeline": 1, "Start-LSN": format!("0/{number:X}000028"),
        "End-LSN": format!("0/{:X}000000", number + 1)}]);
    sign(root, &format!("{{ \"PostgreSQL-Backup-Manifest-Version\": 2,\n\"System-Identifier\": {SYSTEM},\n\"Files\": {},\n\"WAL-Ranges\": {ranges},\n", json!(files)));
}

pub(super) fn refresh(roots: &[PathBuf]) {
    for (i, root) in roots.iter().enumerate() {
        manifest(root, i as u32 + 1, |_| {});
    }
}

pub(super) fn fixture(count: u32) -> (TempDir, Vec<PathBuf>) {
    let tmp = tempfile::tempdir().unwrap();
    let mut roots = Vec::new();
    for n in 1..=count {
        let root = tmp.path().join(format!("layer-{n}"));
        for dir in ["base/5", "global", "pg_wal/archive_status", "pg_tblspc"] {
            fs::create_dir_all(root.join(dir)).unwrap();
        }
        control(&root, |_| {});
        wal(&root, n);
        fs::write(root.join(VERSION), "18\n").unwrap();
        let mut label = format!(
            "START WAL LOCATION: 0/{n:X}000028 (file 0000000100000000{n:08X})\n\
            CHECKPOINT LOCATION: 0/{n:X}000080\nBACKUP METHOD: streamed\nBACKUP FROM: primary\n\
            START TIME: 2026-01-01 12:00:00 UTC\nLABEL: layer {n}\nSTART TIMELINE: 1\n"
        );
        if n > 1 {
            label.push_str(&format!(
                "INCREMENTAL FROM LSN: 0/{:X}000028\nINCREMENTAL FROM TLI: 1\n",
                n - 1
            ));
        }
        fs::write(root.join(LABEL), label).unwrap();
        roots.push(root);
    }
    refresh(&roots);
    (tmp, roots)
}

fn rejected(roots: &[PathBuf], reason: &str) {
    let err = Chain::load(roots).unwrap_err();
    assert!(
        format!("{err:#}").contains(reason),
        "expected {reason:?}, got {err:#}"
    );
}

#[test]
fn custom_wal_segment_crosses_log_id_independently_of_data_page() -> Result<()> {
    let (_tmp, roots) = fixture(1);
    let root = &roots[0];
    control(root, |d| {
        put32(d, 224, 4096);
        put32(d, 228, 4 << 20);
    });
    let cluster = Cluster::parse(b"18\n", &fs::read(root.join(CONTROL))?)?;
    let range = WalRange::new(cluster, 1, "0/FFC00028", "1/1000")?;
    let mut files = HashMap::new();
    for (name, start) in [
        ("0000000100000000000003FF", 0xffc00000u64),
        ("000000010000000100000000", 1 << 32),
    ] {
        let path = Path::new("pg_wal").join(name);
        let mut header = [0; 40];
        put32(&mut header, 0, 0x0002d118);
        put32(&mut header, 4, 1);
        header[8..16].copy_from_slice(&start.to_le_bytes());
        header[24..32].copy_from_slice(&SYSTEM.to_le_bytes());
        put32(&mut header, 32, 4 << 20);
        put32(&mut header, 36, 4096);
        let mut f = File::create(root.join(&path))?;
        f.write_all(&header)?;
        f.set_len(4 << 20)?;
        files.insert(path, 4 << 20);
    }
    range.check_segments(&files, cluster, |path| {
        open_input(&root.join(path)).map(Input::Plain)
    })?;
    Ok(())
}

fn discover(base: &Path, tip: &Path) -> Result<Chain> {
    Chain::load_selected(&[tip.to_owned()], &[], Some(base), None, None)
}

#[test]
fn discovery_uses_cluster_timeline_and_lsn_not_path_order() -> Result<()> {
    let (tmp, mut roots) = fixture(4);
    let base = tmp.path();
    for (path, name) in roots.iter_mut().zip(["2026/z", "b", "2026/a", "last"]) {
        let dest = base.join(name);
        fs::create_dir_all(dest.parent().unwrap())?;
        fs::rename(&*path, &dest)?;
        *path = dest;
    }
    let manifest = fs::read_to_string(roots[1].join(MANIFEST))?;
    let body = manifest.split_once("\"Manifest-Checksum\"").unwrap().0;
    for (dir, other) in [
        ("foreign", body.replace(&SYSTEM.to_string(), "42")),
        ("sibling", body.replace("\"Timeline\":1", "\"Timeline\":2")),
    ] {
        fs::create_dir(base.join(dir))?;
        sign(&base.join(dir), &other);
    }
    symlink(&roots[1], base.join("alias"))?;
    for (i, tip) in roots.iter().enumerate() {
        let manual = Chain::load(&roots[..=i])?;
        let found = discover(base, tip)?;
        assert_eq!(found.roots(), manual.roots());
        assert_eq!(found.identity(), manual.identity());
        check_bound_scope(base, std::slice::from_ref(tip), found.roots())?;
    }
    assert!(check_bound_scope(base, &roots[1..2], &roots).is_err());
    assert!(check_bound_scope(&base.join("2026"), &roots[2..3], &roots[..3]).is_err());
    assert!(discover(&base.join("2026"), &roots[1]).is_err());
    Ok(())
}

#[test]
fn discovery_does_not_guess_or_skip_broken_manifests() -> Result<()> {
    let (tmp, roots) = fixture(3);
    let base = tmp.path();
    let tip = &roots[2];
    let copy = base.join("copy");
    fs::create_dir(&copy)?;
    let duplicate = copy.join(MANIFEST);
    let original = roots[1].join(MANIFEST);
    fs::copy(&original, &duplicate)?;
    let failure = || format!("{:#}", discover(base, tip).unwrap_err());
    let error = failure();
    assert!(
        error.contains("ambiguous parent")
            && error.contains("LSN 0/2000028")
            && error.contains("copy"),
        "{error}"
    );
    Chain::load(&roots)?;
    fs::write(&duplicate, "invalid")?;
    assert!(failure().contains("invalid backup_manifest"));
    // No search is necessary for a FULL, even in a damaged repository.
    discover(base, &roots[0])?;
    fs::remove_file(&duplicate)?;
    symlink(&original, &duplicate)?;
    assert!(failure().contains("regular file"));
    fs::remove_file(duplicate)?;
    fs::remove_file(original)?;
    assert!(failure().contains("missing parent"));
    Ok(())
}

#[test]
fn discovery_rejects_a_cycle_and_revalidates_the_selected_parent() -> Result<()> {
    let (tmp, roots) = fixture(2);
    let label = roots[1].join(LABEL);
    let raw = fs::read_to_string(&label)?;
    fs::write(&label, raw.replace("0/1000028", "0/2000028"))?;
    refresh(&roots);
    let failure = || format!("{:#}", discover(tmp.path(), &roots[1]).unwrap_err());
    assert!(failure().contains("duplicate backup root"));
    fs::write(label, raw)?;
    refresh(&roots);
    fs::write(roots[0].join(CONTROL), b"bad")?;
    assert!(failure().contains(CONTROL));
    Ok(())
}

#[cfg(feature = "s3")]
#[test]
fn discovery_ignores_nested_manifest_objects_but_not_sibling_layers() {
    let keys = std::collections::BTreeMap::from([
        ("cluster/full/backup_manifest".to_owned(), ()),
        ("cluster/full/archive/saved/backup_manifest".to_owned(), ()),
        ("cluster/full2/backup_manifest".to_owned(), ()),
    ]);
    assert!(!discovery::nested("cluster/full", &keys));
    assert!(discovery::nested("cluster/full/archive/saved", &keys));
    assert!(!discovery::nested("cluster/full2", &keys));
}

#[test]
fn discovery_restricts_s3_to_the_requested_prefix_before_io() {
    let base = Path::new("s3://bucket/store");
    let roots = [base.join("x/full"), base.join("tip")];
    check_bound_scope(base, &roots[1..], &roots).unwrap();
    for name in [
        "s3://bucket/store2/last",
        "s3://other/store/last",
        "s3://bucket/store/../last",
        "/local",
    ] {
        let err = discover(base, Path::new(name)).unwrap_err();
        assert!(!format!("{err:#}").contains("S3 support requires"));
        assert!(discovery::scope(base, &[name.into()]).is_err());
    }
}

#[test]
fn canonical_roots_and_bound_metadata_in_input_order() {
    let (_tmp, mut roots) = fixture(3);
    let expected = Chain::load(&roots).unwrap();
    roots[0] = roots[0].join("global/..");
    let chain = Chain::load(&roots).unwrap();
    assert_eq!(chain.roots(), expected.roots());
    assert_eq!(chain.identity(), expected.identity());
    assert_eq!(chain.identity().len(), 3);
    assert!(chain.identity().iter().all(|s| s.len() == 64));
    let label = roots[1].join(LABEL);
    let original = fs::read_to_string(&label).unwrap();
    fs::write(&label, original.replace("layer", "other")).unwrap();
    rejected(&roots, "CRC32C checksum mismatch for backup_label");
    refresh(&roots);
    let changed = Chain::load(&roots).unwrap();
    assert_ne!(changed.identity()[1], expected.identity()[1]);
    assert_eq!(changed.identity()[2], expected.identity()[2]);
    // The internal CRC is itself included in the manifest's CRC32C.
    // Bind the actual control bytes independently of that checksum.
    control(&roots[0], |d| d[257] = 1);
    assert_ne!(
        Chain::load(&roots).unwrap().identity()[0],
        expected.identity()[0]
    );
    let mut bytes = fs::read(roots[0].join(CONTROL)).unwrap();
    bytes[4096] ^= 1;
    fs::write(roots[0].join(CONTROL), bytes).unwrap();
    rejected(&roots, "CRC32C checksum mismatch for global/pg_control");
}

fn move_to_timeline(root: &Path, n: u32, timeline: u32, parent: u32) {
    use std::os::unix::fs::FileExt;
    control(root, |d| put32(d, 48, timeline));
    let old = wal(root, n);
    let new = root.join(format!("pg_wal/{timeline:08X}00000000{n:08X}"));
    fs::rename(old, &new).unwrap();
    File::options()
        .write(true)
        .open(new)
        .unwrap()
        .write_all_at(&timeline.to_le_bytes(), 4)
        .unwrap();
    let label = fs::read_to_string(root.join(LABEL))
        .unwrap()
        .replace("file 00000001", &format!("file {timeline:08X}"))
        .replace("START TIMELINE: 1", &format!("START TIMELINE: {timeline}"))
        .replace(
            "INCREMENTAL FROM TLI: 1",
            &format!("INCREMENTAL FROM TLI: {parent}"),
        );
    fs::write(root.join(LABEL), label).unwrap();
    manifest(root, n, |_| {});
    let text = fs::read_to_string(root.join(MANIFEST)).unwrap();
    let (body, _) = text.split_once("\"Manifest-Checksum\"").unwrap();
    sign(
        root,
        &body.replace("\"Timeline\":1", &format!("\"Timeline\":{timeline}")),
    );
}

#[test]
fn history_must_cover_every_ancestor_and_is_bound_to_the_diff() {
    let (_tmp, roots) = fixture(3);
    move_to_timeline(&roots[1], 2, 3, 1);
    move_to_timeline(&roots[2], 3, 5, 3);
    let intermediate = roots[1].join("pg_wal/00000003.history");
    fs::write(&intermediate, "# branch history\n1\t0/2000000\tpromotion\n").unwrap();
    let history = roots[2].join("pg_wal/00000005.history");
    rejected(&roots, "00000005.history");
    let valid = "# branch history\n1\t0/2000000\tpromotion\n\n3 0/3000000\n";
    fs::write(&history, valid).unwrap();
    let before = Chain::load(&roots).unwrap();
    assert_eq!(
        discover(_tmp.path(), &roots[2]).unwrap().identity(),
        before.identity()
    );
    fs::write(&intermediate, "1 0/2000001\n").unwrap();
    rejected(&roots, "conflicting timeline history");
    assert!(
        format!("{:#}", discover(_tmp.path(), &roots[2]).unwrap_err())
            .contains("conflicting timeline history")
    );
    fs::write(
        &intermediate,
        "# branch history\n1\t0/2000000\tafter LSN 0/2000000\n",
    )
    .unwrap();
    rejected(&roots, "conflicting timeline history");
    fs::remove_file(&intermediate).unwrap();
    rejected(&roots, "00000003.history");
    fs::write(&intermediate, "# branch history\n1\t0/2000000\tpromotion\n").unwrap();
    fs::write(&history, format!("{valid}# comment\n")).unwrap();
    let after = Chain::load(&roots).unwrap();
    assert_ne!(before.identity()[2], after.identity()[2]);
    for (raw, error) in [
        ("", "empty timeline"),
        ("1 0/2000000\n2 0/3000000", "not an ancestor"),
        ("1 0/1FFFFFF\n3 0/3000000", "exceeds switchpoint"),
        ("1 0/2000029\n3 0/3000000", "starts before"),
        ("1 0/2000000\n3 0/3000029", "starts before"),
        ("1 0/2000000\n1 0/3000000", "history order"),
        ("1 0/2000000\n3 0/1FFFFFF", "exceeds switchpoint"),
        ("1 0/2000000\n5 0/3000000", "history order"),
        ("1 0/2000000\n3 missing", "LSN"),
    ] {
        fs::write(&history, raw).unwrap();
        rejected(&roots, error);
    }
}

#[test]
fn pitr_can_fork_before_an_earlier_switch_but_not_reuse_discarded_wal() {
    let (_tmp, roots) = fixture(1);
    move_to_timeline(&roots[0], 1, 3, 0);
    let path = roots[0].join("pg_wal/00000003.history");
    fs::write(&path, "1\t0/5000000\tfirst\n\n2\t0/1000000\tpitr\n").unwrap();
    Chain::load(&roots).unwrap();

    let (_tmp, roots) = fixture(2);
    move_to_timeline(&roots[1], 2, 3, 1);
    let path = roots[1].join("pg_wal/00000003.history");
    fs::write(&path, "1\t0/5000000\tfirst\n\n2\t0/2000000\tpitr\n").unwrap();
    Chain::load(&roots).unwrap();
    fs::write(&path, "1\t0/5000000\tfirst\n\n2\t0/1FFFFFF\tpitr\n").unwrap();
    rejected(&roots, "exceeds switchpoint");
}

#[test]
fn full_first_and_exact_parent_start_on_one_timeline() {
    let (_tmp, roots) = fixture(3);
    rejected(&[], "FULL");
    rejected(&roots[1..], "parent");
    rejected(&[roots[0].clone(), roots[2].clone()], "parent");
    rejected(&[roots[0].clone(), roots[0].clone()], "duplicate");
    let label = roots[1].join(LABEL);
    let raw = fs::read_to_string(&label).unwrap();
    for (from, to) in [
        ("0/1000028", "0/2000000"),
        ("0/1000028", "0/1000028junk"),
        ("0/2000028", "0/2000029"),
        ("START TIMELINE: 1", "START TIMELINE: 2"),
        ("INCREMENTAL FROM TLI: 1", "INCREMENTAL FROM TLI: 2"),
        ("INCREMENTAL FROM TLI: 1\n", ""),
        ("LABEL: layer 2", "LABEL: layer 2\nSTART TIMELINE: 1"),
    ] {
        fs::write(&label, raw.replace(from, to)).unwrap();
        refresh(&roots);
        assert!(Chain::load(&roots).is_err(), "accepted {from} -> {to}");
    }
}

#[test]
fn verify_control_crc_geometry_and_cluster_before_accepting_an_increment() {
    let (_tmp, roots) = fixture(2);
    let root = &roots[1];
    let path = root.join(CONTROL);
    let mut bytes = fs::read(&path).unwrap();
    bytes[290] ^= 1;
    fs::write(path, bytes).unwrap();
    refresh(&roots);
    rejected(&roots, "pg_control CRC32C");
    for (offset, value, reason) in [
        (0, 1, "System-Identifier"),
        (8, 1700, "pg_control_version"),
        (12, 0, "catalog_version_no"),
        (48, 2, "timeline"),
        (204, 4, "maxAlign"),
        (216, 4096, "blcksz"),
        (220, 0, "relseg_size"),
        (220, 1, "incompatible cluster"),
        (228, 1, "xlog_seg_size"),
        (252, 0, "incompatible cluster"),
        (252, 2, "data_checksum_version"),
    ] {
        control(root, |d| put32(d, offset, value));
        refresh(&roots);
        rejected(&roots, reason);
    }
    fs::write(root.join(VERSION), "20\n").unwrap();
    rejected(&roots, "PG_VERSION");
}

#[test]
fn reject_modified_manifest_duplicate_and_unsafe_names_and_untracked_files() {
    let (_tmp, roots) = fixture(1);
    let root = &roots[0];
    let file = root.join(MANIFEST);
    let text = fs::read_to_string(&file).unwrap();
    fs::write(&file, text.replace("GMT", "UTC")).unwrap();
    rejected(&roots, "SHA256");
    manifest(root, 1, |files| files.push(files[0].clone()));
    rejected(&roots, "duplicate");
    for name in ["../PG_VERSION", "./PG_VERSION", "/PG_VERSION", "base//5/1"] {
        manifest(root, 1, |files| files[0]["Path"] = json!(name));
        rejected(&roots, "invalid manifest path");
    }
    manifest(root, 1, |files| files[0]["Size"] = json!(1));
    rejected(&roots, "size mismatch");
    manifest(root, 1, |files| {
        for file in files {
            let fields = file.as_object_mut().unwrap();
            fields.remove("Checksum");
            fields.remove("Checksum-Algorithm");
        }
    });
    Chain::load(&roots).unwrap();
    manifest(root, 1, |files| files[0]["Checksum"] = json!(null));
    rejected(&roots, "missing manifest checksum");
    refresh(&roots);
    let extra = root.join("postgresql.conf");
    fs::write(&extra, "").unwrap();
    rejected(&roots, "not listed");
    refresh(&roots);
    fs::remove_file(extra).unwrap();
    rejected(&roots, "missing manifest file");
}

#[test]
fn reject_links_special_files_and_tablespaces_even_in_an_old_layer() {
    let (tmp, roots) = fixture(2);
    let link = tmp.path().join("link");
    symlink(&roots[0], &link).unwrap();
    rejected(&[link], "symlinks");
    let path = roots[0].join("extra");
    symlink("missing", &path).unwrap();
    rejected(&roots, "link or special");
    fs::remove_file(&path).unwrap();
    fs::hard_link(roots[0].join(VERSION), &path).unwrap();
    rejected(&roots, "hard link");
    fs::remove_file(&path).unwrap();
    let socket = std::os::unix::net::UnixListener::bind(&path).unwrap();
    rejected(&roots, "link or special");
    drop(socket);
    fs::remove_file(path).unwrap();
    fs::create_dir(roots[0].join("pg_tblspc/123")).unwrap();
    rejected(&roots, "tablespaces");
}

#[test]
fn final_wal_must_cover_half_open_range_with_the_right_headers() {
    let (_tmp, roots) = fixture(2);
    let root = &roots[1];
    fs::remove_file(wal(&roots[0], 1)).unwrap();
    Chain::load(&roots).unwrap(); // end exactly on a segment boundary
    let text = fs::read_to_string(root.join(MANIFEST)).unwrap();
    let (prefix, _) = text.split_once("\"Manifest-Checksum\"").unwrap();
    sign(root, &prefix.replace("0/3000000", "0/3000001"));
    wal(&roots[0], 3);
    rejected(&roots, "missing required WAL");
    let file = wal(root, 3);
    Chain::load(&roots).unwrap();
    File::options()
        .write(true)
        .open(&file)
        .unwrap()
        .set_len(40)
        .unwrap();
    rejected(&roots, "invalid WAL size");
    File::create(&file).unwrap().set_len(WAL_SIZE).unwrap();
    rejected(&roots, "WAL header");
}

#[test]
fn castagnoli_check_value_and_little_endian_manifest_order() {
    assert_eq!(crc32c::crc32c(b"123456789"), 0xe3069283);
    let (_tmp, roots) = fixture(1);
    let root = &roots[0];
    manifest(root, 1, |files| {
        let entry = files.iter_mut().find(|f| f["Path"] == CONTROL).unwrap();
        let crc = crc32c::crc32c(&fs::read(root.join(CONTROL)).unwrap());
        entry["Checksum"] = json!(format!("{crc:08x}"));
    });
    rejected(&roots, "CRC32C checksum mismatch");
}

#[test]
fn signed_manifest_still_requires_v2_and_one_consistent_range() {
    let (_tmp, roots) = fixture(1);
    let root = &roots[0];
    let text = fs::read_to_string(root.join(MANIFEST)).unwrap();
    let (prefix, _) = text.split_once("\"Manifest-Checksum\"").unwrap();
    for (from, to) in [
        ("Manifest-Version\": 2", "Manifest-Version\": 1"),
        ("\"Timeline\":1", "\"Timeline\":0"),
        ("0/2000000", "0/1000028"),
        ("0/1000028", "0/1000028extra"),
        (
            "\"WAL-Ranges\": [",
            "\"WAL-Ranges\": [{\"Timeline\":1,\"Start-LSN\":\"0/1\",\"End-LSN\":\"0/2\"},",
        ),
    ] {
        assert!(prefix.contains(from));
        sign(root, &prefix.replace(from, to));
        rejected(&roots, MANIFEST);
    }
}

#[test]
fn exact_parent_start_is_not_enough_if_wal_overlaps() {
    let (_tmp, roots) = fixture(2);
    let raw = fs::read_to_string(roots[0].join(MANIFEST)).unwrap();
    let (body, _) = raw.rsplit_once("\"Manifest-Checksum\"").unwrap();
    sign(&roots[0], &body.replace("0/2000000", "0/2000028"));
    Chain::load(&roots).unwrap();
    sign(&roots[0], &body.replace("0/2000000", "0/2000029"));
    rejected(&roots, "overlap");
}

#[test]
fn recovery_settings_are_bound_after_client_side_changes() {
    let (_tmp, roots) = fixture(2);
    let config = roots[0].join("postgresql.auto.conf");
    fs::write(&config, "").unwrap();
    refresh(&roots);
    fs::write(&config, "primary_conninfo = 'host=a'\n").unwrap();
    fs::write(roots[0].join("standby.signal"), "").unwrap();
    let before = Chain::load(&roots).unwrap();
    fs::write(&config, "primary_conninfo = 'host=b'\n").unwrap();
    let after = Chain::load(&roots).unwrap();
    assert_ne!(before.identity()[0], after.identity()[0]);
    fs::remove_file(roots[0].join("standby.signal")).unwrap();
    assert_ne!(
        Chain::load(&roots).unwrap().identity()[0],
        after.identity()[0]
    );
}

fn versioned_layer(root: &Path, number: u32, major: u32, change: impl FnOnce(&mut [u8])) {
    use std::os::unix::fs::FileExt;
    control(root, |_| {});
    let mut bytes = fs::read(root.join(CONTROL)).unwrap();
    let (crc_offset, magic) = match major {
        17 => {
            put32(&mut bytes, 8, 1700);
            put32(&mut bytes, 12, 202406281);
            (288, 0xd116u16)
        }
        19 => {
            put32(&mut bytes, 8, 1905);
            put32(&mut bytes, 12, 202610061);
            bytes[204..].fill(0);
            for (offset, value) in [
                (212, 8),
                (224, 8192),
                (228, 131072),
                (232, 32),
                (236, 8192),
                (240, WAL_SIZE as u32),
                (244, 64),
                (248, 32),
                (252, 1996),
                (256, 2048),
                (260, 1),
                (264, 0),
                (268, 1),
                (272, 1),
            ] {
                put32(&mut bytes, offset, value);
            }
            bytes[216..224].copy_from_slice(&1234567.0f64.to_le_bytes());
            (308, 0xd122u16)
        }
        _ => panic!("unexpected major {major}"),
    };
    change(&mut bytes);
    let crc = crc32c::crc32c(&bytes[..crc_offset]);
    put32(&mut bytes, crc_offset, crc);
    fs::write(root.join(CONTROL), bytes).unwrap();
    fs::write(root.join(VERSION), format!("{major}\n")).unwrap();
    File::options()
        .write(true)
        .open(wal(root, number))
        .unwrap()
        .write_all_at(&magic.to_le_bytes(), 0)
        .unwrap();
    manifest(root, number, |_| {});
}

#[test]
fn version_selects_control_and_wal_layout_for_every_layer() {
    use std::os::unix::fs::FileExt;
    for major in [17, 19] {
        let (_tmp, roots) = fixture(2);
        versioned_layer(&roots[0], 1, major, |_| {});
        Chain::load(&roots[..1]).unwrap();
        rejected(&roots, "incompatible cluster");
        versioned_layer(&roots[1], 2, major, |_| {});
        Chain::load(&roots).unwrap();
        let path = wal(&roots[1], 2); // PG18 magic
        rejected(&roots, "WAL header");
        if major == 19 {
            File::options()
                .write(true)
                .open(path)
                .unwrap()
                .write_all_at(&0x000ad122u32.to_le_bytes(), 0)
                .unwrap();
            rejected(&roots, "WAL header");
        }
        fs::write(roots[1].join(VERSION), "18\n").unwrap();
        refresh(&roots);
        rejected(&roots, "pg_control CRC32C");
    }
}

#[test]
fn pg19_validates_geometry_and_uses_active_checksum_setting() {
    let (_tmp, roots) = fixture(2);
    versioned_layer(&roots[0], 1, 19, |_| {});
    for (offset, value, reason) in [
        (232, 16, "slru_pages_per_segment"),
        (236, 4000, "xlog_blcksz"),
        (236, 4096, "incompatible cluster"),
        (264, 2, "data_checksum_version_init"),
        (268, 2, "data_checksum_version"),
        (268, 0, "incompatible cluster"),
    ] {
        versioned_layer(&roots[1], 2, 19, |bytes| put32(bytes, offset, value));
        rejected(&roots, reason);
    }
}

#[test]
fn first_wal_segment_may_have_a_prefix_from_an_older_timeline() -> anyhow::Result<()> {
    use std::os::unix::fs::FileExt;
    let (_tmp, roots) = fixture(1);
    let root = &roots[0];
    let mut cluster = Cluster::parse(b"18\n", &fs::read(root.join(CONTROL))?)?;
    cluster.timeline = 2;
    let wal_range = WalRange::new(cluster, 2, "0/1002018", "0/1004000")?;
    let rel = PathBuf::from("pg_wal/000000020000000000000001");
    let path = root.join(&rel);
    fs::rename(wal(root, 1), &path)?;
    let segments = HashMap::from([(rel, WAL_SIZE)]);
    let open = |p: &Path| open_input(&root.join(p)).map(Input::Plain);
    let check = || wal_range.check_segments(&segments, cluster, open);
    assert!(check().is_err());
    let file = File::options().write(true).open(path)?;
    let mut page = [0; 24];
    put32(&mut page, 0, 0xd118);
    put32(&mut page, 4, 2);
    page[8..16].copy_from_slice(&(WAL_SIZE + 8192).to_le_bytes());
    file.write_all_at(&page, 8192)?;
    check()?;
    file.write_all_at(&1u32.to_le_bytes(), 8192 + 4)?;
    assert!(check().is_err());
    for start in ["0/1002030", "0/1000040"] {
        WalRange::new(cluster, 2, start, "0/1004000")?.check_segments(&segments, cluster, open)?;
    }
    file.write_all_at(&3u32.to_le_bytes(), 4)?;
    assert!(check().is_err());
    Ok(())
}
