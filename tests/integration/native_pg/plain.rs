use super::*;
use std::os::fd::AsRawFd;

fn lsn(s: &str) -> Result<u64> {
    let (a, b) = s.split_once('/').context("invalid LSN")?;
    Ok((u64::from(u32::from_str_radix(a, 16)?) << 32) | u64::from(u32::from_str_radix(b, 16)?))
}
fn backup(lab: &Lab, layer: &Path, parent: Option<&Path>) -> Command {
    let mut cmd = lab.pg("pg_basebackup");
    cmd.args(["-Fp", "-Xs", "-c", "fast", "-D"]).arg(layer);
    if let Some(base) = parent {
        cmd.arg("-i").arg(base.join(MANIFEST));
    }
    cmd
}
fn make_chain(
    lab: &mut Lab,
    [full, i1, i2]: &[PathBuf; 3],
    foreign: &Path,
    large: bool,
    promote: bool,
) -> Result<PathBuf> {
    let mut pg = lab.init("primary")?;
    let rows = if large { 1_000_000 } else { 210_000 };
    lab.sql(&format!(
        "CREATE TABLE hot(id int primary key, v int, p text) WITH (fillfactor=70);
        INSERT INTO hot SELECT i,0,repeat('h',500) FROM generate_series(1,40000)i;
        CREATE TABLE dim AS SELECT i,'x'||i AS name FROM generate_series(0,9)i;
        CREATE TABLE bulk AS SELECT i,repeat('b',1000) AS p FROM generate_series(1,{rows})i;
        CREATE TABLE tail AS SELECT i,repeat('t',600) AS p FROM generate_series(1,24000)i;
        CREATE TABLE gone AS SELECT 42 AS i;
        CREATE TABLE renewed AS SELECT 1 AS i;
        CREATE TABLE replay AS SELECT 0 AS v;
        VACUUM FREEZE ANALYZE; CHECKPOINT;"
    ))?;
    let hot = PathBuf::from(lab.sql("SELECT pg_relation_filepath('hot')")?);
    let replay = PathBuf::from(lab.sql("SELECT pg_relation_filepath('replay')")?);
    if large {
        ensure!(
            lab.sql("SELECT i,ctid FROM bulk WHERE i IN (917504,917505) ORDER BY i")?
                == "917504|(131071,7)\n917505|(131072,1)",
            "wrong 1 GiB boundary"
        )
    }
    if promote {
        let replica = lab.root.join("replica");
        run(backup(lab, &replica, None).arg("-R"))?;
        lab.port += 1;
        let standby = lab.start(&replica, "")?;
        ensure!(
            lab.sql("SELECT pg_is_in_recovery()")? == "t",
            "not a standby"
        );
        lab.port -= 1;
        run(&mut backup(lab, full, None))?;
        let manifest = record(&full.join(MANIFEST))?;
        let end = manifest["WAL-Ranges"][0]["End-LSN"]
            .as_str()
            .context("FULL end")?;
        lsn(end)?;
        lab.port += 1;
        until(90, "standby behind FULL", || {
            Ok(lab.sql(&format!("SELECT pg_last_wal_replay_lsn() >= '{end}'"))? == "t")
        })?;
        stop(pg, libc::SIGINT)?;
        run(lab.pg("pg_ctl").args(["promote", "-w", "-D"]).arg(replica))?;
        pg = standby;
        ensure!(
            lab.sql("SELECT pg_is_in_recovery()")? == "f",
            "not promoted"
        );
        lab.sql("CHECKPOINT")?;
    } else {
        run(&mut backup(lab, full, None))?;
    }
    if large {
        lab.sql("UPDATE bulk SET p=repeat('m',1000) WHERE i=917504")?;
    }
    lab.sql(
        "UPDATE hot SET v=1 WHERE id IN (100,20000); DELETE FROM tail WHERE i>6000;
        VACUUM (TRUNCATE TRUE) tail; DROP TABLE gone;
        CREATE TABLE fresh AS SELECT i FROM generate_series(1,321)i;
        TRUNCATE renewed; INSERT INTO renewed VALUES(2),(3); CHECKPOINT;",
    )?;
    run(&mut backup(lab, i1, Some(full)))?;
    if promote {
        let label = fs::read_to_string(i1.join("backup_label"))?;
        ensure!(
            label.contains("START TIMELINE: 2\n") && label.contains("INCREMENTAL FROM TLI: 1\n"),
            "wrong timeline {label}"
        );
        fs::read(i1.join("pg_wal/00000002.history"))?;
    }
    lab.sql(
        "UPDATE hot SET v=1 WHERE id=100; UPDATE hot SET v=2 WHERE id IN (20000,32000);
        INSERT INTO tail SELECT i,repeat('r',600) FROM generate_series(6001,8000)i;
        UPDATE bulk SET p=repeat('s',1000) WHERE i IN (60000,917505); CHECKPOINT;",
    )?;
    let mut inc = backup(lab, i2, Some(i1)).arg("--max-rate=2048k").spawn()?;
    until(90, "I2 streaming", || {
        alive(&mut inc)?;
        Ok(
            lab.sql("SELECT count(*) FROM pg_stat_progress_basebackup WHERE backup_streamed>0")?
                == "1",
        )
    })?;
    let flush = lsn(&lab.sql("UPDATE replay SET v=77; SELECT pg_current_wal_flush_lsn()")?)?;
    ensure!(wait(&mut inc, 300)?.success(), "I2 failed");
    stop(pg, libc::SIGINT)?;
    // Only WAL can supply the update: both incremental block maps must be empty.
    for layer in [i1, i2] {
        ensure!(
            fs::read(layer.join(incremental(&replay)))?
                == [0xD3AE1F0Du32, 0, 1].map(u32::to_ne_bytes).concat(),
            "expected empty replay map"
        )
    }
    let manifest = record(&i2.join(MANIFEST))?;
    let ranges = manifest["WAL-Ranges"].as_array().context("WAL-Ranges")?;
    ensure!(ranges.len() == 1, "expected one WAL range");
    let field = |key: &str| lsn(ranges[0][key].as_str().context("WAL LSN")?);
    ensure!(
        field("Start-LSN")? < flush && flush <= field("End-LSN")?,
        "WAL-only update outside I2"
    );
    let other = lab.init("other")?;
    run(&mut backup(lab, foreign, None))?;
    stop(other, libc::SIGINT)?;
    Ok(hot)
}
fn invalid(lab: &Lab, chain: &[PathBuf], console: bool, reason: &str) -> Result<()> {
    lab.reject(lab.mount_cmd(chain, console).arg("--force"), reason)
}
fn failures(lab: &Lab, [full, i1, i2]: &[PathBuf; 3], foreign: &Path, hot: &Path) -> Result<()> {
    let search = lab.root.join("search");
    let tip = search.join("tip");
    copy_tree(i2, &tip)?;
    let discover = |console, reason| {
        lab.reject(
            lab.mount_cmd(std::slice::from_ref(&tip), console)
                .arg("--backup-root")
                .arg(&search),
            reason,
        )
    };
    discover(false, "missing parent")?;
    for name in ["one", "two"] {
        let dir = search.join(name);
        fs::create_dir(&dir)?;
        fs::copy(i1.join(MANIFEST), dir.join(MANIFEST))?;
    }
    discover(true, "ambiguous parent")?;
    fs::remove_dir_all(search)?;
    let order = "expected FULL then incremental backups in order";
    lab.reject(&mut lab.mount_cmd(&[i1.clone(), i2.clone()], false), order)?;
    let gap = [full.clone(), i2.clone()];
    invalid(lab, &gap, true, order)?;
    invalid(
        lab,
        &[foreign.to_owned(), i1.clone(), i2.clone()],
        false,
        order,
    )?;
    let dirty = lab.diff.join(".pbkfs-dirty");
    fs::write(&dirty, "preserve")?;
    invalid(lab, &gap, false, order)?;
    fs::remove_file(dirty)?;
    let bad = lab.root.join("damaged");
    copy_tree(i2, &bad)?;
    let chain = [full.clone(), i1.clone(), bad.clone()];
    let history = bad.join("pg_wal/00000002.history");
    if history.try_exists()? {
        let save = fs::read(&history)?;
        fs::remove_file(&history)?;
        invalid(lab, &chain, false, "missing pg_wal/00000002.history")?;
        fs::write(&history, "1\t0/1\n")?;
        invalid(lab, &chain, false, "exceeds switchpoint")?;
        fs::write(history, save)?;
    }
    let path = bad.join(incremental(hot));
    File::options()
        .write(true)
        .open(&path)?
        .write_all_at(&[0; 4], 0)?;
    invalid(lab, &chain, false, "bad incremental magic")?;
    fs::copy(i2.join(incremental(hot)), &path)?;
    let control = bad.join("global/pg_control");
    let mut data = fs::read(&control)?;
    data[100] ^= 1;
    fs::write(&control, data)?;
    invalid(lab, &chain, true, "pg_control CRC32C mismatch")?;
    fs::copy(i2.join("global/pg_control"), control)?;
    let wal = bad.join("pg_wal");
    let save = lab.root.join("saved_wal");
    fs::rename(&wal, &save)?;
    fs::create_dir(&wal)?;
    lab.reject(&mut lab.mount_cmd(&chain, false), "missing required WAL")?;
    fs::remove_dir(&wal)?;
    fs::rename(save, wal)?;
    lab.verify(&bad)?;
    let mut bytes = [0; 16];
    let file = File::options().read(true).write(true).open(&path)?;
    file.read_exact_at(&mut bytes, 0)?;
    let word = |i: usize| u32::from_ne_bytes(bytes[i..i + 4].try_into().unwrap());
    let count = u64::from(word(4));
    let page = u64::from(word(12));
    ensure!(word(0) == 0xD3AE1F0D && count > 0, "expected mapped pages");
    let worker = lab.mount(&mut lab.mount_cmd(&chain, true))?;
    file.set_len(file.metadata()?.len() - count * lab.block + 100)?;
    let result =
        File::open(lab.mnt.join(hot))?.read_at(&mut vec![0; lab.block as usize], page * lab.block);
    ensure!(
        result.as_ref().err().and_then(io::Error::raw_os_error) == Some(libc::EIO),
        "expected EIO, got {result:?}"
    );
    lab.unmount(worker)?;
    invalid(lab, &[], false, "size mismatch")?;
    fs::rename(bad, lab.root.join("missing"))?;
    lab.reject(&mut lab.mount_cmd(&[], false), "invalid pg_basebackup root")?;
    Ok(())
}
fn clone_available(lab: &Lab) -> Result<bool> {
    let mut src = tempfile::tempfile_in(&lab.root)?;
    let dst = tempfile::tempfile_in(&lab.root)?;
    src.write_all(&vec![1; lab.block as usize])?;
    // SAFETY: both descriptors remain open for the duration of FICLONE.
    if unsafe { libc::ioctl(dst.as_raw_fd(), libc::FICLONE, src.as_raw_fd()) } == 0 {
        return Ok(true);
    }
    let err = io::Error::last_os_error();
    if matches!(err.raw_os_error(), Some(libc::EOPNOTSUPP | libc::ENOTTY)) {
        eprintln!("SKIP optional --clone benchmark: {err}");
        return Ok(false);
    }
    Err(err.into())
}
fn measure(
    lab: &Lab,
    mode: &str,
    start: Instant,
    path: &Path,
    large: bool,
) -> Result<(Child, String, Vec<u8>)> {
    let prepared = start.elapsed();
    let pg = lab.start(path, "completed backup recovery")?;
    let ready = start.elapsed();
    ensure!(
        lab.sql("SELECT id,v,left(p,1) FROM hot WHERE id=20000")? == "20000|2|h",
        "wrong key"
    );
    let key = start.elapsed();
    let dump = output(
        lab.pg("psql").args([
            "-XAtq",
            "-v",
            "ON_ERROR_STOP=1",
            "-c",
            "COPY (SELECT * FROM hot ORDER BY id) TO STDOUT",
        ]),
        None,
    )?;
    eprintln!("{mode}: prepare {prepared:?}, ready {ready:?}, to key {key:?}, through COPY {:?}; {} bytes",start.elapsed(),dump.len());
    ensure!(
        dump.iter().filter(|&&b| b == b'\n').count() == 40000,
        "incomplete COPY"
    );
    let result = lab.sql(
        "SELECT pg_is_in_recovery(),pg_last_wal_replay_lsn(),v FROM replay;
        SELECT id,v,name FROM hot JOIN dim ON id%10=i WHERE id IN (1,100,20000,32000) ORDER BY 1;
        SELECT count(*),sum(id),sum(v) FROM hot;
        SELECT count(*),sum(i),sum(length(p)) FROM tail;
        SELECT to_regclass('gone'),to_regclass('fresh'),array_agg(i ORDER BY i) FROM renewed;
        SELECT count(*),sum(i) FROM fresh;
        SELECT i,left(p,1) FROM bulk WHERE i IN (60000,917504,917505) ORDER BY 1;",
    )?;
    let (replay, rows) = result.split_once('\n').context("missing rows")?;
    lsn(replay
        .strip_prefix("f|")
        .and_then(|s| s.strip_suffix("|77"))
        .context("missing WAL-only update")?)?;
    let extra = if large { "\n917504|m\n917505|s" } else { "" };
    ensure!(rows==format!("1|0|x1\n100|1|x0\n20000|2|x0\n32000|2|x0\n40000|800020000|5\n8000|32004000|4800000\n|fresh|{{2,3}}\n321|51681\n60000|s{extra}"),"unexpected SQL: {result}");
    Ok((pg, result, dump))
}
fn check(lab: &Lab, value: u32) -> Result<()> {
    ensure!(
        lab.sql("SELECT pg_relation_size('local_change')")? == lab.block.to_string(),
        "wrong local page size"
    );
    ensure!(lab.sql("SELECT hot.v,local_change.v,pg_is_in_recovery() FROM hot,local_change WHERE hot.id=20000")?==format!("{value}|123|f"),"lost writes");
    Ok(())
}
fn recovery(lab: &Lab, chain: &[PathBuf], large: bool) -> Result<()> {
    let mut reference = None;
    for mode in ["combine", "clone", "pbkfs"] {
        if mode == "clone" && !clone_available(lab)? {
            continue;
        }
        let start = Instant::now();
        let mut data = lab.root.join(mode);
        let worker = if mode == "pbkfs" {
            data = lab.mnt.clone();
            Some(lab.mount(&mut lab.mount_cmd(chain, false))?)
        } else {
            let mut cmd = lab.pg("pg_combinebackup");
            if mode == "clone" {
                cmd.arg("--clone");
            }
            run(cmd.arg("-o").arg(&data).args(chain))?;
            None
        };
        let (pg, result, dump) = measure(lab, mode, start, &data, large)?;
        if let Some((sql, copy)) = &reference {
            ensure!(
                &result == sql && &dump == copy,
                "SQL or COPY differs for {mode}"
            )
        } else {
            reference = Some((result, dump));
        }
        let Some(worker) = worker else {
            stop(pg, libc::SIGINT)?;
            fs::remove_dir_all(data)?;
            continue;
        };
        lab.stat(&worker)?;
        lab.reject(
            lab.command(chain, false)
                .arg("-D")
                .arg(lab.root.join("second"))
                .arg("-d")
                .arg(&lab.diff),
            "diff directory already in use",
        )?;
        lab.reject(
            lab.cmd(PBKFS).args(["cleanup", "-d"]).arg(&lab.diff),
            "Cleanup blocked",
        )?;
        lab.stat(&worker)?;
        lab.sql("UPDATE hot SET v=456 WHERE id=20000; CREATE TABLE local_change AS SELECT 123 AS v; CHECKPOINT;")?;
        stop(pg, libc::SIGINT)?;
        let pg = lab.start(&data, "")?;
        check(lab, 456)?;
        stop(pg, libc::SIGINT)?;
        lab.unmount(worker)?;
    }
    invalid(
        lab,
        &chain[..2],
        false,
        "paths or order differ from binding",
    )?;
    let worker = lab.mount(&mut lab.mount_cmd(&[], true))?;
    let pg = lab.start(&lab.mnt, "")?;
    check(lab, 456)?;
    lab.sql("CHECKPOINT; UPDATE hot SET v=789 WHERE id=20000;")?;
    stop(pg, libc::SIGQUIT)?;
    lab.crash(worker)?;
    invalid(
        lab,
        &chain[..1],
        false,
        "paths or order differ from binding",
    )?;
    let worker = lab.mount(&mut lab.mount_cmd(&[], false))?;
    let pg = lab.start(&lab.mnt, "automatic recovery in progress")?;
    check(lab, 789)?;
    stop(pg, libc::SIGINT)?;
    lab.unmount(worker)?;
    lab.cleanup()
}
pub(super) fn run_case(lab: &mut Lab, promote: bool) -> Result<()> {
    let size = option("PBKFS_E2E_LARGE", 0)?;
    ensure!(size <= 1, "invalid PBKFS_E2E_LARGE={size}");
    let large = size == 1;
    lab.reset(if promote {
        "FULL -> I1 -> I2 across promotion"
    } else {
        "FULL -> I1 -> I2"
    })?;
    let chain = ["FULL", "I1", "I2"].map(|p| lab.inputs.join(p));
    let foreign = lab.inputs.join("foreign");
    let hot = make_chain(lab, &chain, &foreign, large, promote)?;
    let before = snapshot(&lab.inputs)?;
    for layer in chain.iter().chain([&foreign]) {
        let start = Instant::now();
        lab.verify(layer)?;
        eprintln!("verify {layer:?}: {:?}", start.elapsed());
    }
    let gold = lab.root.join("gold");
    run(lab.pg("pg_combinebackup").arg("-o").arg(&gold).args(&chain))?;
    lab.verify(&gold)?;
    for (name, layers, reference) in [
        ("single", &chain[..1], &chain[0]),
        ("bytes", &chain[..], &gold),
        ("discover", &chain[2..], &gold),
    ] {
        let mut cmd = lab.mount_cmd(layers, true);
        if name == "discover" {
            cmd.arg("--backup-root").arg(&lab.inputs);
        }
        let worker = lab.mount(&mut cmd)?;
        lab.stat(&worker)?;
        compare(reference, &lab.mnt)?;
        lab.unmount(worker)?;
        let binding = lab.diff.join(BINDING);
        if name == "discover" {
            ensure!(
                record(&binding)?["source"]["roots"] == json!(chain),
                "wrong chain"
            );
            lab.reject(
                lab.mount_cmd(&chain[..1], false)
                    .arg("--backup-root")
                    .arg(&lab.inputs),
                "must match the bound chain",
            )?;
            let worker = lab.mount(
                lab.mount_cmd(layers, false)
                    .arg("--backup-root")
                    .arg(&lab.inputs),
            )?;
            lab.unmount(worker)?;
        }
        if name == "bytes" {
            let saved = fs::read(&binding)?;
            let mut future = record(&binding)?;
            future["diff_format_version"] = json!(999);
            fs::write(&binding, serde_json::to_vec(&future)?)?;
            invalid(lab, &chain, false, "unsupported diff format version 999")?;
            fs::write(binding, saved)?;
            let stage = lab
                .diff
                .join(".pbkfs-rename-17847952-83b0-4832-9b12-d1c9c7f3a104");
            fs::create_dir(&stage)?;
            invalid(lab, &[], false, "interrupted relation rename")?;
            fs::remove_dir(stage)?;
        }
        lab.cleanup()?;
    }
    fs::remove_dir_all(gold)?;
    failures(lab, &chain, &foreign, &hot)?;
    fs::rename(&lab.diff, lab.root.join("invalid"))?;
    fs::create_dir(&lab.diff)?;
    recovery(lab, &chain, large)?;
    before.check(&lab.inputs)
}
