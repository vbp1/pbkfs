use super::*;

const MAP: &str = "tablespace_map";
#[derive(Clone, Copy, Debug, PartialEq)]
enum Format {
    Plain,
    Tar,
    Gzip,
    Lz4,
    Zstd,
}
use Format::*;
impl Format {
    fn suffix(self) -> &'static str {
        match self {
            Gzip => ".gz",
            Lz4 => ".lz4",
            Zstd => ".zst",
            _ => "",
        }
    }
    fn codec(self) -> Option<&'static str> {
        match self {
            Gzip => Some("gzip"),
            Lz4 => Some("lz4"),
            Zstd => Some("zstd"),
            _ => None,
        }
    }
}
// Independent reference reader for the short regular-file and directory
// headers produced by these fixtures. Never restore links, modes or owners.
fn extract(path: &Path, dest: &Path, format: Format) -> Result<()> {
    let file = File::open(path)?;
    let mut reader: Box<dyn Read> = match format {
        Gzip => Box::new(flate2::read::MultiGzDecoder::new(file)),
        Lz4 => Box::new(lz4_flex::frame::FrameDecoder::new(file)),
        Zstd => Box::new(zstd::Decoder::new(file)?),
        _ => Box::new(file),
    };
    fs::create_dir_all(dest)?;
    let mut header = [0; 512];
    loop {
        reader
            .read_exact(&mut header)
            .with_context(|| format!("tar header in {path:?}"))?;
        if header == [0; 512] {
            break;
        }
        let field = |bytes: &[u8]| -> Result<String> {
            Ok(
                std::str::from_utf8(bytes.split(|&x| x == 0).next().unwrap())?
                    .trim_end()
                    .to_owned(),
            )
        };
        let name = field(&header[..100])?;
        // PostgreSQL emits synthetic WAL directories with a leading ./ .
        let name = match (header[156], name.as_str()) {
            (b'5', "./pg_wal/archive_status/" | "./pg_wal/summaries/") => &name[2..],
            _ => &name,
        };
        ensure!(
            !name.is_empty()
                && Path::new(name)
                    .components()
                    .all(|c| matches!(c, std::path::Component::Normal(_))),
            "unsafe member {name:?}"
        );
        let size = u64::from_str_radix(&field(&header[124..136])?, 8)?;
        let checksum = u64::from_str_radix(&field(&header[148..156])?, 8)?;
        header[148..156].fill(b' ');
        ensure!(
            header.iter().map(|&n| u64::from(n)).sum::<u64>() == checksum,
            "bad header {name}"
        );
        let member = dest.join(name);
        match header[156] {
            b'5' if size == 0 => fs::create_dir_all(&member)?,
            b'0' | 0 => {
                fs::create_dir_all(member.parent().unwrap())?;
                let mut file = File::create_new(&member)?;
                ensure!(
                    io::copy(&mut reader.by_ref().take(size), &mut file)? == size,
                    "short {member:?}"
                );
                reader.read_exact(&mut header[..((512 - size % 512) % 512) as usize])?;
            }
            _ => bail!("unexpected member {member:?}"),
        }
    }
    let mut trailer = Vec::new();
    reader.read_to_end(&mut trailer)?;
    ensure!(trailer.iter().all(|&x| x == 0), "trailing data {path:?}");
    Ok(())
}
fn unpack(lab: &Lab, path: &Path, format: Format, oid: &str, stream: bool) -> Result<PathBuf> {
    if format == Plain {
        lab.verify(path)?;
        return Ok(path.to_owned());
    }
    if lab.major >= 18 {
        let mut cmd = lab.pg("pg_verifybackup");
        cmd.arg("-Ft");
        if lab.major == 18 {
            cmd.arg("-n");
        }
        run(cmd.arg(path))?;
    }
    let id = path.file_name().unwrap().to_str().unwrap();
    let data = lab.root.join(format!("plain-{id}"));
    let space = lab.root.join(format!("space-{id}"));
    let base = format!("base.tar{}", format.suffix());
    let ts = format!("{oid}.tar{}", format.suffix());
    let wal_format = if format == Gzip { Gzip } else { Tar };
    let wal = format!("pg_wal.tar{}", wal_format.suffix());
    let mut expected = BTreeSet::from([base.clone(), ts.clone(), MANIFEST.to_owned()]);
    if stream {
        expected.insert(wal.clone());
    }
    ensure!(names(path)? == expected, "wrong tar layout: {path:?}");
    extract(&path.join(base), &data, format)?;
    if stream {
        extract(&path.join(wal), &data.join("pg_wal"), wal_format)?;
    }
    extract(&path.join(ts), &space, format)?;
    ensure!(
        fs::read_to_string(data.join(MAP))? == format!("{oid} {}/space\n", lab.root.display()),
        "unexpected tablespace map"
    );
    symlink(space, data.join("pg_tblspc").join(oid))?;
    fs::copy(path.join(MANIFEST), data.join(MANIFEST))?;
    lab.verify(&data)?;
    Ok(data)
}
fn reject_damaged(lab: &Lab, full: &Path, inc: &Path, format: Format) -> Result<()> {
    let bad = lab.root.join("bad");
    copy_tree(inc, &bad)?;
    let file = File::options()
        .write(true)
        .open(bad.join(format!("base.tar{}", format.suffix())))?;
    let reason = if format == Tar {
        file.write_all_at(b"0000000\0", 148)?;
        "tar checksum"
    } else {
        file.set_len(file.metadata()?.len() - 1)?;
        "read tar index"
    };
    lab.reject(&mut lab.mount_cmd(&[full.to_owned(), bad], false), reason)
}
fn check_sample(lab: &Lab, changed: bool) -> Result<()> {
    let value = lab.sql("SELECT pg_is_in_recovery(),count(*),sum(i) FROM sample;")?;
    ensure!(
        value
            == if changed {
                "f|5001|12512499"
            } else {
                "f|5000|12502497"
            },
        "unexpected sample {value}"
    );
    Ok(())
}
fn update_sample(lab: &Lab) -> Result<()> {
    lab.sql("UPDATE sample SET i=3 WHERE i=0; INSERT INTO sample VALUES (9999); CHECKPOINT;")?;
    Ok(())
}
fn check_external(lab: &Lab, layers: &[PathBuf; 2], gold: &Path, oid: &str) -> Result<()> {
    let [full, inc] = layers;
    let ts = Path::new("pg_tblspc").join(oid);
    let mount = |cmd: &mut Command| -> Result<Worker> {
        let worker = lab.mount(cmd)?;
        lab.link(&ts)?;
        let mut external = names(&lab.inputs)?
            .into_iter()
            .map(|n| lab.inputs.join(n))
            .filter(|p| !layers.contains(p))
            .collect::<Vec<_>>();
        external.sort();
        let binding = record(&lab.diff.join(BINDING))?;
        ensure!(
            binding["diff_format_version"] == 4 && binding["source"]["external"] == json!(external),
            "wrong external targets {binding}"
        );
        Ok(worker)
    };
    let before = snapshot(&lab.inputs)?;
    lab.reject(
        lab.command(layers, false)
            .arg("-D")
            .arg(&lab.mnt)
            .arg("-d")
            .arg(lab.inputs.join("ts-FULL/diff")),
        "overlap",
    )?;
    for roots in [layers.as_slice(), &[]] {
        let worker = mount(&mut lab.mount_cmd(roots, false))?;
        compare(gold, &lab.mnt)?;
        lab.unmount(worker)?;
    }
    lab.cleanup()?;
    before.check(&lab.inputs)?;
    for path in [full, inc] {
        let wal = path.join("pg_wal");
        let dest = lab.inputs.join(format!(
            "wal-{}",
            path.file_name().unwrap().to_str().unwrap()
        ));
        fs::rename(&wal, &dest)?;
        symlink(dest, wal)?;
        lab.verify(path)?;
    }
    symlink("pg_ident.conf", inc.join("ident-alias"))?;
    let before = snapshot(&lab.inputs)?;
    let worker = mount(&mut lab.mount_cmd(layers, false))?;
    lab.link("pg_wal")?;
    lab.link("ident-alias")?;
    ensure!(
        lab.mnt.join("ident-alias").canonicalize()? == lab.mnt.join("pg_ident.conf"),
        "wrong alias"
    );
    compare(&gold.join("pg_wal"), &lab.mnt.join("pg_wal"))?;
    lab.unmount(worker)?;
    lab.cleanup()?;
    before.check(&lab.inputs)?;
    let config = "postgresql.conf";
    let auto = "postgresql.auto.conf";
    for name in [config, auto] {
        let p = inc.join(name);
        let dest = lab.inputs.join(name);
        fs::rename(&p, &dest)?;
        symlink(dest, p)?;
    }
    let before = snapshot(&lab.inputs)?;
    lab.reject(&mut lab.mount_cmd(layers, false), "--pg-external")?;
    for restart in [false, true] {
        let worker = if restart {
            mount(&mut lab.mount_cmd(&[], false))?
        } else {
            let worker = mount(
                lab.mount_cmd(layers, false)
                    .arg("--pg-external")
                    .arg(lab.inputs.join(config))
                    .arg("--pg-external")
                    .arg(lab.inputs.join(auto)),
            )?;
            lab.link(auto)?;
            worker
        };
        let location = lab.link(&ts)?;
        lab.link("pg_wal")?;
        lab.link(config)?;
        ensure!(
            fs::read(lab.mnt.join(config))? == fs::read(lab.inputs.join(config))?,
            "wrong config"
        );
        let pg = lab.start(
            &lab.mnt,
            if restart {
                ""
            } else {
                "completed backup recovery"
            },
        )?;
        ensure!(
            Path::new(&lab.sql(&format!("SELECT pg_tablespace_location({oid})"))?) == location,
            "wrong tablespace location"
        );
        check_sample(lab, restart)?;
        if restart {
            ensure!(lab.sql("SHOW work_mem")? == "13MB", "lost ALTER SYSTEM")
        } else {
            update_sample(lab)?;
            lab.sql("ALTER SYSTEM SET work_mem TO '13MB'")?;
            ensure!(
                lab.mnt.join(auto).symlink_metadata()?.is_file(),
                "ALTER SYSTEM did not replace link"
            )
        }
        stop(pg, libc::SIGINT)?;
        lab.unmount(worker)?;
    }
    lab.cleanup()?;
    before.check(&lab.inputs)
}
fn ranges(lab: &Lab, gold: &Path, rel: &Path, offsets: [u64; 2]) -> Result<()> {
    let reference = File::open(gold.join(rel))?;
    let mounted = File::open(lab.mnt.join(rel))?;
    for offset in offsets {
        let mut a = [0; 64];
        let mut b = [0; 64];
        reference.read_exact_at(&mut a, offset)?;
        mounted.read_exact_at(&mut b, offset)?;
        ensure!(a == b, "range mismatch {rel:?} at {offset}");
    }
    Ok(())
}
fn exercise(
    lab: &Lab,
    roots: &[PathBuf; 2],
    gold: &Path,
    relation: &Path,
    stream: bool,
    mode: u32,
    cache: bool,
) -> Result<()> {
    let binding = lab.diff.join(BINDING);
    let mount = |remount: bool| -> Result<Worker> {
        let mut cmd = if remount {
            lab.mount_cmd(&[], false)
        } else if stream {
            let mut cmd = lab.mount_cmd(&roots[1..], false);
            cmd.arg("--backup-root");
            if lab.server.is_some() {
                cmd.arg(minio::ROOT);
            } else {
                cmd.arg(&lab.inputs);
            }
            cmd
        } else {
            lab.mount_cmd(roots, false)
        };
        if cache {
            cmd.args(["--s3-compressed-cache", "1MiB"]);
        }
        let saved = remount.then(|| record(&binding)).transpose()?;
        let worker = lab.mount(&mut cmd)?;
        if let Some(server) = &lab.server {
            server.check_binding(&binding, roots, saved)?;
        }
        lab.link(relation.components().take(2).collect::<PathBuf>())?;
        ensure!(
            matches!(lab.mnt.join(MAP).symlink_metadata(),Err(e) if e.kind()==io::ErrorKind::NotFound),
            "tablespace_map leaked"
        );
        ensure!(
            lab.mnt.join("restore.sh").metadata()?.mode() & 0o777 == mode,
            "restore.sh mode changed"
        );
        Ok(worker)
    };
    let worker = mount(false)?;
    if lab.server.is_some() {
        ranges(lab, gold, relation, [65536 - 17, lab.block - 17])?;
        if stream {
            let seg = names(&gold.join("pg_wal"))?
                .into_iter()
                .find(|s| s.len() == 24 && s.bytes().all(|b| b.is_ascii_hexdigit()))
                .context("missing WAL segment")?;
            ranges(
                lab,
                gold,
                &Path::new("pg_wal").join(seg),
                [((u64::from(lab.wal) << 20) - 64).min(2 << 20) - 17, 0],
            )?;
        }
    }
    compare(gold, &lab.mnt)?;
    if gold.join(MAP).try_exists()? {
        fs::remove_file(gold.join(MAP))?;
    }
    for data in [gold, &lab.mnt] {
        let pg = lab.start(data, "completed backup recovery")?;
        check_sample(lab, false)?;
        if data == lab.mnt {
            update_sample(lab)?;
        }
        stop(pg, libc::SIGINT)?;
    }
    let pg = lab.start(&lab.mnt, "")?;
    check_sample(lab, true)?;
    stop(pg, libc::SIGINT)?;
    lab.unmount(worker)?;
    if lab.server.is_some() {
        lab.reject(
            lab.mount_cmd(&[], false).arg("--perf-unsafe"),
            "--perf-unsafe is not supported",
        )?;
        ensure!(!lab.diff.join(".pbkfs-dirty").try_exists()?, "dirty marker");
    }
    let worker = mount(true)?;
    let pg = lab.start(&lab.mnt, "")?;
    check_sample(lab, true)?;
    stop(pg, libc::SIGINT)?;
    lab.unmount(worker)
}
fn case(lab: &mut Lab, format: Format, remote: bool, indexed: bool) -> Result<()> {
    lab.reset(&format!("{format:?} S3={remote} indexed={indexed}"))?;
    let space = lab.root.join("space");
    fs::create_dir(&space)?;
    let pg = lab.init("primary")?;
    let relation = PathBuf::from(lab.sql(&format!(
        "CREATE TABLESPACE external LOCATION '{}';
        CREATE TABLE sample TABLESPACE external AS SELECT i FROM generate_series(1,5000)i;
        VACUUM FREEZE sample; CHECKPOINT; SELECT pg_relation_filepath('sample');",
        space.display()
    ))?);
    let oid = relation
        .strip_prefix("pg_tblspc")?
        .iter()
        .next()
        .and_then(|s| s.to_str())
        .context("tablespace oid")?;
    oid.parse::<u32>()?;
    let script = lab.root.join("primary/restore.sh");
    fs::write(&script, "#!/bin/sh\nexit 1\n")?;
    fs::set_permissions(&script, fs::Permissions::from_mode(0o700))?;
    let layers = ["FULL", "fetch", "stream"].map(|s| lab.inputs.join(s));
    let full = &layers[0];
    let external = format == Plain && !remote;
    for (n, path) in layers.iter().enumerate() {
        if external && n == 1 {
            continue;
        }
        let mut cmd = lab.pg("pg_basebackup");
        cmd.arg(if n == 1 { "-Xfetch" } else { "-Xs" })
            .args(["-c", "fast", "-D"])
            .arg(path);
        if format == Plain {
            let dest = lab.inputs.join(format!(
                "ts-{}",
                path.file_name().unwrap().to_str().unwrap()
            ));
            cmd.args(["-Fp", "-T"])
                .arg(format!("{}={}", space.display(), dest.display()));
        } else {
            cmd.arg("-Ft");
        }
        if let Some(codec) = format.codec() {
            cmd.arg("-Z").arg(codec);
        }
        if n > 0 {
            cmd.arg("-i").arg(full.join(MANIFEST));
        }
        run(&mut cmd)?;
        if n == 0 {
            lab.sql("UPDATE sample SET i=0 WHERE i=3; CHECKPOINT;")?;
        }
    }
    stop(pg, libc::SIGINT)?;
    let before = snapshot(&lab.inputs)?;
    let base = unpack(lab, full, format, oid, true)?;
    if format != Plain {
        reject_damaged(lab, full, &layers[1], format)?;
    }
    if remote {
        minio::prepare(lab, &layers, indexed)?;
    }
    for (n, inc) in layers.iter().enumerate().skip(1) {
        let stream = n == 2;
        if external && !stream {
            continue;
        }
        eprintln!("FULL + {inc:?}");
        let plain = unpack(lab, inc, format, oid, stream)?;
        ensure!(
            plain.join(incremental(&relation)).is_file(),
            "missing tablespace incremental"
        );
        let link = Path::new("pg_tblspc").join(oid);
        let old = fs::read_link(plain.join(&link))?;
        let target = lab.root.join(format!("ts-gold{n}"));
        let gold = lab.root.join(format!("gold{n}"));
        run(lab
            .pg("pg_combinebackup")
            .arg("-T")
            .arg(format!("{}={}", old.display(), target.display()))
            .arg("-o")
            .arg(&gold)
            .arg(&base)
            .arg(&plain))?;
        ensure!(
            gold.join(&link).canonicalize()? == target,
            "wrong reference tablespace"
        );
        lab.verify(&gold)?;
        let local = [full.clone(), inc.clone()];
        before.check(&lab.inputs)?;
        if external {
            return check_external(lab, &local, &gold, oid);
        }
        let mode = if format == Plain && remote && !indexed {
            0o600
        } else if format == Plain {
            plain.join("restore.sh").metadata()?.mode() & 0o777
        } else {
            0o700
        };
        if remote {
            let uri = |p: &Path| {
                PathBuf::from(format!(
                    "{}/{}",
                    minio::ROOT,
                    p.file_name().unwrap().to_str().unwrap()
                ))
            };
            let roots = [uri(full), uri(inc)];
            minio::serve(
                lab,
                |lab| {
                    let compressed = format.codec().is_some();
                    let cache = compressed && stream;
                    exercise(lab, &roots, &gold, &relation, stream, mode, cache)?;
                    let entries = names(&lab.diff)?;
                    let prefixes = entries
                        .iter()
                        .filter(|s| {
                            [".pbkfs-prefix-v1-", ".pbkfs-seek-v1-", ".pbkfs-range-v1-"]
                                .iter()
                                .any(|tag| s.starts_with(tag))
                        })
                        .collect::<Vec<_>>();
                    let metadata = entries
                        .iter()
                        .filter(|s| s.starts_with(".pbkfs-meta-v1-"))
                        .collect::<Vec<_>>();
                    let expected_metadata = match (indexed, format) {
                        (true, _) | (false, Tar) => 0,
                        (false, Plain) => 1, // Only the incremental layer has maps.
                        _ => 2,
                    };
                    ensure!(
                        metadata.len() == expected_metadata,
                        "wrong metadata cache count"
                    );
                    ensure!(
                        cache != prefixes.is_empty(),
                        "wrong compressed prefix cache count"
                    );
                    let mut used = 0;
                    for p in &prefixes {
                        used += fs::metadata(lab.diff.join(p))?.len();
                    }
                    ensure!(
                        used <= 1 << 20,
                        "compressed cache exceeds chain limit: {used}"
                    );
                    if stream && !indexed && matches!(format, Plain | Gzip) {
                        let path = lab.diff.join(metadata[0]);
                        let mut bad = fs::read(&path)?;
                        bad[0] ^= 1;
                        fs::write(&path, bad)?;
                        lab.reject(
                            &mut lab.mount_cmd(&[], false),
                            "invalid metadata cache checksum",
                        )?;
                        fs::remove_file(&path)?;
                        let worker = lab.mount(&mut lab.mount_cmd(&[], false))?;
                        let pg = lab.start(&lab.mnt, "")?;
                        check_sample(lab, true)?;
                        stop(pg, libc::SIGINT)?;
                        lab.unmount(worker)?;
                        ensure!(
                            path.is_file() && prefixes.iter().all(|p| lab.diff.join(p).is_file()),
                            "remount lost caches"
                        );
                    }
                    if !indexed && format == Plain && stream {
                        lab.server
                            .as_ref()
                            .context("missing MinIO")?
                            .reject_new_etag(lab, &relation)?;
                    }
                    let caches = names(&lab.diff)?
                        .into_iter()
                        .filter(|n| n.starts_with(".pbkfs-tar-v1-"))
                        .collect::<Vec<_>>();
                    if !indexed && format != Plain {
                        ensure!(caches.len() == 2, "missing local tar caches");
                        let file = lab.diff.join(&caches[0]);
                        if format == Tar && stream {
                            lab.reject(
                                lab.mount_cmd(&[], false).arg("--log-file").arg(&file),
                                "paths must not overlap",
                            )?;
                            let original = fs::read(&file)?;
                            let mut broken = original.clone();
                            broken[32] ^= 1;
                            fs::write(&file, broken)?;
                            lab.reject(
                                &mut lab.mount_cmd(&[], false),
                                "invalid tar cache checksum",
                            )?;
                            fs::remove_file(&file)?;
                            let worker = lab.mount(&mut lab.mount_cmd(&[], false))?;
                            let pg = lab.start(&lab.mnt, "")?;
                            check_sample(lab, true)?;
                            stop(pg, libc::SIGINT)?;
                            lab.unmount(worker)?;
                            ensure!(fs::read(file)? == original, "tar cache not rebuilt");
                        }
                    } else {
                        ensure!(caches.is_empty(), "unexpected local cache");
                    }
                    Ok(())
                },
                |lab| {
                    lab.reject(
                        &mut lab.mount_cmd(&[uri(full), uri(&layers[3 - n])], false),
                        "paths or order differ from binding",
                    )?;
                    lab.reject(
                        &mut lab.mount_cmd(&[], false),
                        "identity differs from binding",
                    )
                },
            )?;
        } else {
            exercise(lab, &local, &gold, &relation, stream, mode, false)?;
        }
        lab.cleanup()?;
        before.check(&lab.inputs)?;
    }
    Ok(())
}
pub(super) fn archives(lab: &mut Lab, remote: bool) -> Result<()> {
    if remote {
        minio::preflight(lab)?;
    }
    for format in [Plain, Tar, Gzip, Lz4, Zstd] {
        case(lab, format, remote, false).with_context(|| format!("{format:?}, S3={remote}"))?;
        if remote {
            case(lab, format, true, true).with_context(|| format!("indexed {format:?}"))?;
        }
    }
    Ok(())
}
