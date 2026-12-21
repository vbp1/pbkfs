"""Real plain PostgreSQL 17–19 backup chain vs. pbkfs, with private PGDATA and socket."""

import argparse
import ctypes
import errno
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import signal
import stat
import struct
import subprocess as sp
import sys
import tempfile
from time import monotonic, sleep


PBKFS = Path(os.environ.get("PBKFS_BIN", ""))
BLOCK = 8192
WAL_MIB = 16
MANIFEST = Path("backup_manifest")


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def run(*args, **kwargs):
    return sp.run(args, check=True, timeout=300, **kwargs)


def sql(query):
    # Separate statements (in particular VACUUM and CHECKPOINT) get separate transactions.
    return run("psql", "-XAtq", "-v", "ON_ERROR_STOP=1", input=query, text=True,
               stdout=sp.PIPE).stdout.rstrip("\n")


def wait_for(test, description, timeout=90):
    deadline = monotonic() + timeout
    while not test():
        if monotonic() >= deadline:
            raise TimeoutError(description)
        sleep(0.01)


def alive(process):
    if process.poll() is not None:
        raise RuntimeError(f"{process.args} exited early: {process.returncode}")


def children():
    return set(map(int, Path("/proc/thread-self/children").read_text().split()))


def mounts(root):
    # Works even for a disconnected FUSE endpoint, where stat returns ENOTCONN.
    lines = Path("/proc/self/mountinfo").read_bytes().splitlines()
    targets = (Path(os.fsdecode(line.split()[4])) for line in lines)
    return {target for target in targets if target == root or root in target.parents}


def dispose(root, fusermount):
    # This single-threaded process is a subreaper. Only signal our own unreaped
    # children, never a PID taken from a stale file or a system-wide process list.
    for sig in (signal.SIGTERM, signal.SIGKILL):
        signalled = set()
        deadline = monotonic() + 5
        while children() and monotonic() < deadline:
            for pid in children():
                if os.waitpid(pid, os.WNOHANG)[0]:
                    signalled.discard(pid)
                elif pid not in signalled:
                    os.kill(pid, sig)
                    signalled.add(pid)
            sleep(0.05)
    for target in mounts(root):
        if target in (root / "mnt", root / "second"):
            run(fusermount, "-u", "-z", target)
    require(not children() and not mounts(root), f"unsafe to remove {root}: {children()}, {mounts(root)}")
    os.chdir("/")
    shutil.rmtree(root)


def start_pg(data, recovery=None):
    # Keep the actual postmaster as a child, including across failed starts.
    with open("postgres.log", "wb") as log:
        pg = sp.Popen(["postgres", "-D", data, "-c", "listen_addresses=",
                       "-k", os.environ["PGHOST"], "-p", os.environ["PGPORT"]],
                      stdout=log, stderr=sp.STDOUT, start_new_session=True)

    def ready():
        alive(pg)
        try:
            lines = (data / "postmaster.pid").read_text().splitlines()
        except FileNotFoundError:
            return False
        return len(lines) >= 8 and lines[0] == str(pg.pid) and lines[7].strip() == "ready"

    wait_for(ready, f"starting PostgreSQL on {data}")
    if recovery:
        log = Path("postgres.log").read_text()
        require(recovery in log and "redo done at" in log, f"missing {recovery} on {data}")
    return pg


def stop_pg(pg, immediate=False):
    alive(pg)
    pg.send_signal(signal.SIGQUIT if immediate else signal.SIGINT)
    status = pg.wait(timeout=90)
    require(status == 0, f"postgres exited with status {status}")


def primary(data):
    run("initdb", "-D", data, "-U", "postgres", "--locale=C", "-E", "UTF8",
        "--data-checksums", "--auth=trust", f"--wal-segsize={WAL_MIB}")
    with (data / "postgresql.conf").open("a") as config:
        config.write("""
wal_level = replica
summarize_wal = on
shared_buffers = '32MB'
autovacuum = off
fsync = on
synchronous_commit = on
""")
    return start_pg(data)


def incremental(rel):
    return rel.with_name("INCREMENTAL." + rel.name)


def lsn(value):
    hi, lo = value.split("/")
    return (int(hi, 16) << 32) + int(lo, 16)


def make_chain(chain, foreign, large, promote):
    full, i1, i2 = chain
    base = ["pg_basebackup", "-Fp", "-Xs", "-c", "fast", "-D"]
    pg = primary(Path.cwd() / "primary")
    require(sql("SELECT current_setting('block_size')::int") == str(BLOCK), "wrong block size")
    rows = 1_000_000 if large else 210_000
    print(f"Generating FULL -> I1 -> I2, bulk rows={rows}")
    sql(f"""
        CREATE TABLE hot(id int primary key, v int, p text) WITH (fillfactor=70);
        INSERT INTO hot SELECT i,0,repeat('h',500) FROM generate_series(1,40000)i;
        CREATE TABLE dim AS SELECT i,'x'||i AS name FROM generate_series(0,9)i;
        CREATE TABLE bulk AS SELECT i,repeat('b',1000) AS p FROM generate_series(1,{rows})i;
        CREATE TABLE tail AS SELECT i,repeat('t',600) AS p FROM generate_series(1,24000)i;
        CREATE TABLE gone AS SELECT 42 AS i;
        CREATE TABLE renewed AS SELECT 1 AS i;
        CREATE TABLE replay AS SELECT 0 AS v;
        VACUUM FREEZE ANALYZE;
        CHECKPOINT;
    """)
    hot = Path(sql("SELECT pg_relation_filepath('hot')"))
    replay = Path(sql("SELECT pg_relation_filepath('replay')"))
    if large:
        edges = sql("SELECT i,ctid FROM bulk WHERE i IN (917504,917505) ORDER BY i")
        require(edges == "917504|(131071,7)\n917505|(131072,1)", f"unexpected 1 GiB boundary: {edges}")
    if promote:
        replica = Path.cwd() / "replica"
        run(*base, replica, "-R")
        os.environ["PGPORT"] = "55488"
        standby = start_pg(replica)
        require(sql("SELECT pg_is_in_recovery()") == "t", "expected a standby")
        os.environ["PGPORT"] = "55487"
    run(*base, full)
    if promote:
        end = json.loads((full / MANIFEST).read_bytes())["WAL-Ranges"][0]["End-LSN"]
        os.environ["PGPORT"] = "55488"
        wait_for(lambda: sql(f"SELECT pg_last_wal_replay_lsn() >= '{end}'") == "t", "standby behind FULL")
        stop_pg(pg)
        run("pg_ctl", "promote", "-w", "-D", replica)
        pg = standby
        require(sql("SELECT pg_is_in_recovery()") == "f", "standby was not promoted")
        sql("CHECKPOINT")
    if large:
        sql("UPDATE bulk SET p=repeat('m',1000) WHERE i=917504")
    sql("""
        UPDATE hot SET v=1 WHERE id IN (100,20000);
        DELETE FROM tail WHERE i>6000;
        VACUUM (TRUNCATE TRUE) tail;
        DROP TABLE gone;
        CREATE TABLE fresh AS SELECT i FROM generate_series(1,321)i;
        TRUNCATE renewed;
        INSERT INTO renewed VALUES(2),(3);
        CHECKPOINT;
    """)
    run(*base, i1, "-i", full / MANIFEST)
    if promote:
        label = (i1 / "backup_label").read_text()
        require("START TIMELINE: 2\n" in label and "INCREMENTAL FROM TLI: 1\n" in label,
                "expected timeline 1 -> 2")
        print("Promoted standby before I1:", (i1 / "pg_wal/00000002.history").read_text())
    sql("""
        -- Keep a changed page in segment zero even on small-segment builds.
        UPDATE hot SET v=1 WHERE id=100;
        UPDATE hot SET v=2 WHERE id IN (20000,32000);
        INSERT INTO tail SELECT i,repeat('r',600) FROM generate_series(6001,8000)i;
        UPDATE bulk SET p=repeat('s',1000) WHERE i IN (60000,917505);
        CHECKPOINT;
    """)
    backup = sp.Popen([*base, i2, "-i", i1 / MANIFEST, "--max-rate=2048k"])

    def streaming():
        alive(backup)
        return sql("SELECT count(*) FROM pg_stat_progress_basebackup WHERE backup_streamed>0") == "1"

    wait_for(streaming, "I2 never started streaming")
    flush = sql("UPDATE replay SET v=77; SELECT pg_current_wal_flush_lsn()")
    status = backup.wait(timeout=300)
    require(status == 0, f"pg_basebackup I2 exited with status {status}")
    stop_pg(pg)
    # The update must be recovered from I2 WAL, not from a copied heap page.
    for layer in (i1, i2):
        path = layer / incremental(replay)
        require(path.read_bytes() == struct.pack("=III", 0xD3AE1F0D, 0, 1), f"expected empty map: {path}")
    wal, = json.loads((i2 / MANIFEST).read_bytes())["WAL-Ranges"]
    require(lsn(wal["Start-LSN"]) < lsn(flush) <= lsn(wal["End-LSN"]), f"commit {flush} outside {wal}")
    print(f"WAL-only update flushed at {flush}, I2 {wal}")
    pg = primary(Path.cwd() / "other")
    run(*base, foreign)
    stop_pg(pg)
    return hot


def tree(root, snapshot=False):
    # Do not suppress errors enumerating or looking up children on FUSE.
    result = {}

    def visit(path):
        info = path.lstat()
        rel = path.relative_to(root)
        directory = stat.S_ISDIR(info.st_mode)
        if not directory and not stat.S_ISREG(info.st_mode):
            raise RuntimeError(f"unexpected file type: {path}")
        value = None if directory else info.st_size
        if snapshot:
            digest = hashlib.sha256()
            if not directory:
                with path.open("rb") as src:
                    for chunk in iter(lambda: src.read(1024 * 1024), b""):
                        digest.update(chunk)
            value = (value, info.st_mode, info.st_mtime_ns, info.st_ctime_ns, digest.hexdigest())
        result[rel] = value
        if directory:
            for child in path.iterdir():
                visit(child)

    visit(root)
    return result


def same_tree(expected, actual, label):
    for name in sorted(expected.keys() | actual.keys()):
        if name not in expected or name not in actual or expected[name] != actual[name]:
            raise RuntimeError(f"{label}: {name}: expected {expected.get(name, 'absent')}, "
                               f"got {actual.get(name, 'absent')}")


def compare(gold, target, diff):
    expected = tree(gold)
    del expected[MANIFEST]
    # Console mode exposes precisely two extra worker files. Compare these
    # against their backing files too; do not filter arbitrary dotfiles.
    controls = {Path(".pbkfs/worker.pid"), Path(".pbkfs/stat")}
    expected[Path(".pbkfs")] = None
    for rel in controls:
        expected[rel] = (diff / "data" / rel).stat().st_size
    same_tree(expected, tree(target), "mounted namespace")
    count = total = 0
    for rel, size in expected.items():
        if size is None:
            continue
        source = (diff / "data" if rel in controls else gold) / rel
        with source.open("rb") as a, (target / rel).open("rb") as b:
            offset = 0
            while True:
                left, right = a.read(131072), b.read(131072)
                if left != right:
                    common = next((i for i, pair in enumerate(zip(left, right)) if pair[0] != pair[1]),
                                  min(len(left), len(right)))
                    raise RuntimeError(f"byte mismatch: {rel} offset {offset + common}")
                if not left:
                    break
                offset += len(left)
            require(offset == size, f"short read: {rel}: {offset} of {size}")
        if rel not in controls:
            count += 1
            total += size
    print(f"Identical to {gold.name} except backup_manifest: {count} files, {total} bytes")


def mount_cmd(target, diff, sources, console=False):
    options = [arg for path in sources for arg in ("--pg-basebackup", path)]
    return [PBKFS, "mount", *options, "-D", target, "-d", diff, "--console" if console else "--wait"]


class Mount:
    def __init__(self, root, name):
        self.root = root
        self.target = root / "mnt"
        self.diff = root / name
        self.diff.mkdir()

    def start(self, sources=(), console=False, backup_root=None):
        args = mount_cmd(self.target, self.diff, sources, console)
        if backup_root is not None:
            args.extend(["--backup-root", backup_root])
        if console:
            self.process = sp.Popen(args, start_new_session=True)

            def ready():
                alive(self.process)
                return self.target in mounts(self.root) and (self.target / ".pbkfs/stat").is_file()

            wait_for(ready, "console mount")
        else:
            self.process = None
            run(*args)
        require(self.target in mounts(self.root), f"not mounted on return: {args}")
        require((self.target / "PG_VERSION").read_bytes() == f"{EXPECTED_MAJOR}\n".encode(), "wrong PG_VERSION")
        record = json.loads((self.target / ".pbkfs/worker.pid").read_bytes())
        self.pid = record["pid"]
        require(self.pid in children() and record["diff_dir"] == str(self.diff), record)
        if console:
            require(self.pid == self.process.pid, "--console forked a worker")

    def stat(self):
        stats = run(PBKFS, "stat", "-D", self.target, "--format", "json", stdout=sp.PIPE)
        require(json.loads(stats.stdout)["pid"] == self.pid, "wrong stat worker")

    def stop(self):
        # unmount waits for /proc/PID to disappear, so reap concurrently even
        # on hosts whose PID 1 does not reap orphaned daemon processes.
        cmd = sp.Popen([PBKFS, "unmount", "-D", self.target, "-d", self.diff])

        def exited():
            if self.process:
                status = self.process.poll()
            else:
                pid, raw = os.waitpid(self.pid, os.WNOHANG)
                status = os.waitstatus_to_exitcode(raw) if pid else None
            if status is not None:
                require(status == 0, f"worker exited with status {status}")
                return True
            require(cmd.poll() in (None, 0), f"unmount failed: {cmd.returncode}")
            return False

        wait_for(exited, "worker did not exit", 40)
        require(cmd.wait(timeout=40) == 0, f"unmount failed: {cmd.returncode}")
        require(self.target not in mounts(self.root), "unmount left a live mount")
        require(not (self.diff / ".pbkfs-lock").exists(), "stale lock after clean unmount")

    def crash(self, fusermount):
        alive(self.process)
        self.process.kill()
        require(self.process.wait(timeout=30) == -signal.SIGKILL, "worker did not crash")
        if self.target in mounts(self.root):
            run(fusermount, "-u", self.target)
        require(self.target not in mounts(self.root), "crashed mount still attached")
        require((self.diff / ".pbkfs-lock").is_file(), "missing stale lock after crash")

    def cleanup(self):
        run(PBKFS, "cleanup", "-d", self.diff)
        require(not any(self.diff.iterdir()), f"cleanup left files in {self.diff}")


def reject(label, args):
    print(f"Expect rejection: {label}")
    before = children()
    try:
        result = sp.run(args, stderr=sp.PIPE, timeout=45)
    except sp.TimeoutExpired as exc:
        sys.stderr.buffer.write(exc.stderr or b"")
        raise
    sys.stderr.buffer.write(result.stderr)
    require(result.returncode == 1 and b"pbkfs error:" in result.stderr,
            f"{label}: expected pbkfs failure, got {result.returncode}: {args}")
    # A failed --wait launcher may also leave an exited child to reap.
    for pid in children() - before:
        wait_for(lambda: os.waitpid(pid, os.WNOHANG)[0], f"{label}: worker still running", 5)


def invalid_mount(mount, label, sources, *extra, console=False):
    before = tree(mount.diff, snapshot=True)
    args = mount_cmd(mount.target, mount.diff, sources, console)
    reject(label, [*args, *extra])
    require(not mounts(mount.root), f"{label}: mounted despite error")
    same_tree(before, tree(mount.diff, snapshot=True), label)


def failures(root, chain, foreign, hot):
    full, i1, i2 = chain
    check = Mount(root, "invalid")
    search = root / "search"
    search.mkdir()
    tip = search / "tip"
    shutil.copytree(i2, tip)
    invalid_mount(check, "missing discovered parent", [tip], "--backup-root", search)
    for name in ("one", "two"):
        (search / name).mkdir()
        shutil.copyfile(i1 / "backup_manifest", search / name / "backup_manifest")
    invalid_mount(check, "ambiguous discovered parent", [tip], "--backup-root", search, console=True)
    shutil.rmtree(search)
    invalid_mount(check, "no FULL", [i1, i2])
    invalid_mount(check, "missing parent", [full, i2], "--force", console=True)
    invalid_mount(check, "different cluster", [foreign, i1, i2], "--force")
    dirty = check.diff / ".pbkfs-dirty"
    dirty.write_text("must survive failed validation")
    invalid_mount(check, "invalid source with dirty marker", [full, i2], "--force")
    dirty.unlink()
    bad = root / "damaged"
    copy_chain = [full, i1, bad]
    shutil.copytree(i2, bad)
    history = bad / "pg_wal/00000002.history"
    if (i2 / "pg_wal/00000002.history").is_file():
        saved = history.read_bytes()
        history.unlink()
        invalid_mount(check, "missing timeline history", copy_chain, "--force")
        history.write_bytes(b"1\t0/1\n")
        invalid_mount(check, "branch before FULL ended", copy_chain, "--force")
        history.write_bytes(saved)
    path = bad / incremental(hot)
    with path.open("r+b") as file:
        file.write(bytes(4))
    invalid_mount(check, "bad incremental magic", copy_chain, "--force")
    shutil.copyfile(i2 / incremental(hot), path)
    control = bad / "global/pg_control"
    with control.open("r+b") as file:
        file.seek(100)
        byte = file.read(1)[0]
        file.seek(100)
        file.write(bytes([byte ^ 1]))
    invalid_mount(check, "pg_control CRC", copy_chain, "--force", console=True)
    shutil.copyfile(i2 / "global/pg_control", control)
    (bad / "pg_wal").rename(root / "saved_wal")
    (bad / "pg_wal").mkdir()
    invalid_mount(check, "missing final WAL", copy_chain)
    (bad / "pg_wal").rmdir()
    (root / "saved_wal").rename(bad / "pg_wal")
    run("pg_verifybackup", bad)

    # Damage a private copy *after* indexing, before the first relation read.
    # The first mapped block must fail, not return zeros or an older version.
    with path.open("rb") as file:
        magic, count, _, block = struct.unpack("=IIII", file.read(16))
    require(magic == 0xD3AE1F0D and count > 0, f"no changed pages in {path}")
    check.start(copy_chain, console=True)
    with path.open("r+b") as file:
        file.truncate(path.stat().st_size - count * BLOCK + 100)
    with (check.target / hot).open("rb", buffering=0) as file:
        try:
            data = os.pread(file.fileno(), BLOCK, block * BLOCK)
        except OSError as exc:
            if exc.errno != errno.EIO:
                raise
            print(f"Expected short-read failure: {exc}")
        else:
            raise RuntimeError(f"short page {block} returned {len(data)} bytes instead of EIO")
    check.stop()
    invalid_mount(check, "damaged bound layer", (), "--force")
    bad.rename(root / "missing")
    invalid_mount(check, "missing bound layer", ())


def clone_available():
    # Same Linux ioctl as pg_combinebackup --clone, on the test filesystem.
    with tempfile.TemporaryFile(dir=".") as src, tempfile.TemporaryFile(dir=".") as dst:
        src.write(b"x" * BLOCK)
        src.flush()
        try:
            fcntl.ioctl(dst, getattr(fcntl, "FICLONE", 0x40049409), src.fileno())
        except OSError as exc:
            if exc.errno not in (errno.EOPNOTSUPP, errno.ENOTTY):
                raise
            print(f"SKIP pg_combinebackup --clone: FICLONE: {exc}")
            return False
    return True


def measure(mode, data, chain, large, mount=None):
    print(f"Measuring {mode} (warm OS cache, verification excluded)")
    begin = monotonic()
    if mount:
        mount.start(chain)
    else:
        options = ["--clone"] if mode == "clone" else []
        run("pg_combinebackup", *options, "-o", data, *chain)
    prepared = monotonic()
    pg = start_pg(data, "completed backup recovery")
    ready = monotonic()
    key = sql("SELECT id,v,left(p,1) FROM hot WHERE id=20000")
    first = monotonic()
    dump = Path(mode + ".dump")
    with dump.open("wb") as output:
        run("psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-c",
            "COPY (SELECT * FROM hot ORDER BY id) TO STDOUT", stdout=output)
    copied = monotonic()
    print(f"{mode} ms: prepare={(prepared-begin)*1000:.1f} start={(ready-prepared)*1000:.1f} "
          f"key={(first-ready)*1000:.1f} to_key={(first-begin)*1000:.1f} "
          f"COPY={(copied-first)*1000:.1f} to_key_and_COPY={(copied-begin)*1000:.1f}")
    result = sql("""
        SELECT pg_is_in_recovery(),pg_last_wal_replay_lsn(),v FROM replay;
        SELECT id,v,name FROM hot JOIN dim ON id%10=i WHERE id IN (1,100,20000,32000) ORDER BY 1;
        SELECT count(*),sum(id),sum(v) FROM hot;
        SELECT count(*),sum(i),sum(length(p)) FROM tail;
        SELECT to_regclass('gone'),to_regclass('fresh'),array_agg(i ORDER BY i) FROM renewed;
        SELECT count(*),sum(i) FROM fresh;
        SELECT i,left(p,1) FROM bulk WHERE i IN (60000,917504,917505) ORDER BY 1;
    """)
    print(key, result, sep="\n")
    lines = result.splitlines()
    require(key == "20000|2|h" and re.fullmatch(r"f\|[0-9A-F]+/[0-9A-F]+\|77", lines[0]),
            "wrong key or missing WAL-only update")
    expected = ["1|0|x1", "100|1|x0", "20000|2|x0", "32000|2|x0", "40000|800020000|5",
                "8000|32004000|4800000", "|fresh|{2,3}", "321|51681", "60000|s"]
    if large:
        expected += ["917504|m", "917505|s"]
    require(lines[1:] == expected, f"unexpected SQL results on {mode}")
    contents = dump.read_bytes()
    print(f"{mode} COPY bytes={len(contents)} sha256={hashlib.sha256(contents).hexdigest()}")
    require(contents.count(b"\n") == 40000, "incomplete COPY")
    if mode == "combine":
        Path("reference.sql").write_text(result)
    else:
        require(result == Path("reference.sql").read_text(), f"{mode} SQL differs from combine")
        require(contents == Path("combine.dump").read_bytes(), f"{mode} COPY differs from combine")
    return pg


def check_write(expected):
    size = int(sql("SELECT pg_relation_size('local_change')"))
    require(size == BLOCK, f"one-page local relation: expected {BLOCK} bytes, got {size}")
    value = sql("SELECT hot.v,local_change.v,pg_is_in_recovery() FROM hot,local_change WHERE hot.id=20000")
    require(value == f"{expected}|123|f", f"expected {expected}|123|f after restart, got {value}")
    print(f"Recovered local changes: {value}")


def exercise(root, large, fusermount, promote):
    inputs = root / "inputs"
    inputs.mkdir()
    chain = [inputs / name for name in ("FULL", "I1", "I2")]
    foreign = inputs / "foreign"
    hot = make_chain(chain, foreign, large, promote)
    before = tree(inputs, snapshot=True)
    for layer in [*chain, foreign]:
        hashes = hashlib.sha256()
        for name, (size, _, _, _, digest) in sorted(before.items()):
            if name.parts[:1] == (layer.name,) and size is not None:
                hashes.update(f"{digest}  {name}\n".encode())
        print(f"{layer.name} SHA-256 of sorted file hashes and paths: {hashes.hexdigest()}")
    total = 0
    for layer in [*chain, foreign]:
        start = monotonic()
        run("pg_verifybackup", layer)
        elapsed = (monotonic() - start) * 1000
        print(f"verify {layer.name} ms={elapsed:.1f}")
        if layer in chain:
            total += elapsed
    print(f"verify chain ms={total:.1f}")

    gold = root / "gold"
    run("pg_combinebackup", "-o", gold, *chain)
    run("pg_verifybackup", gold)
    for name, sources, reference in [("single", chain[:1], chain[0]), ("bytes", chain, gold),
                                     ("discover", chain[-1:], gold)]:
        probe = Mount(root, name)
        probe.start(sources, console=True, backup_root=inputs if name == "discover" else None)
        probe.stat()
        compare(reference, probe.target, probe.diff)
        probe.stop()
        if name == "discover":
            record = json.loads((probe.diff / ".pbkfs-binding.json").read_bytes())
            require(record["source"]["roots"] == list(map(str, chain)), "wrong discovered chain")
            invalid_mount(probe, "bound tip mismatch", chain[:1], "--backup-root", inputs)
            probe.start(sources, backup_root=inputs)
            probe.stop()
        if name == "bytes":
            binding = probe.diff / ".pbkfs-binding.json"
            saved = binding.read_bytes()
            future = json.loads(saved)
            future["diff_format_version"] = 999
            binding.write_text(json.dumps(future))
            invalid_mount(probe, "unsupported diff version", chain, "--force")
            binding.write_bytes(saved)
            stage = probe.diff / ".pbkfs-rename-17847952-83b0-4832-9b12-d1c9c7f3a104"
            stage.mkdir()
            invalid_mount(probe, "interrupted relation rename", (), "--force")
            stage.rmdir()
        probe.cleanup()
    shutil.rmtree(gold)
    failures(root, chain, foreign, hot)

    modes = ["combine"]
    if clone_available():
        modes.append("clone")
    for mode in modes:
        data = root / mode
        stop_pg(measure(mode, data, chain, large))
        shutil.rmtree(data)

    mount = Mount(root, "diff")
    pg = measure("pbkfs", mount.target, chain, large, mount)
    mount.stat()
    reject("second owner", mount_cmd(root / "second", mount.diff, chain))
    reject("cleanup of live diff", [PBKFS, "cleanup", "-d", mount.diff])
    mount.stat()
    sql("UPDATE hot SET v=456 WHERE id=20000; CREATE TABLE local_change AS SELECT 123 AS v; CHECKPOINT;")
    stop_pg(pg)
    pg = start_pg(mount.target)
    check_write(456)
    stop_pg(pg)
    mount.stop()
    invalid_mount(mount, "different valid chain", chain[:2], "--force")

    # Diff-only CLI: the binding must reopen the original immutable sources.
    mount.start(console=True)
    pg = start_pg(mount.target)
    check_write(456)
    sql("CHECKPOINT; UPDATE hot SET v=789 WHERE id=20000;")
    stop_pg(pg, immediate=True)
    mount.crash(fusermount)
    invalid_mount(mount, "wrong source with stale lock", chain[:1], "--force")
    mount.start()
    pg = start_pg(mount.target, "automatic recovery in progress")
    check_write(789)
    stop_pg(pg)
    mount.stop()
    mount.cleanup()
    same_tree(before, tree(inputs, snapshot=True), "source changed")
    print(f"Source paths, metadata and SHA-256 unchanged: {len(before)} entries")


def interrupted(sig, frame):
    raise InterruptedError(f"received {signal.Signals(sig).name}")


def main():
    global EXPECTED_MAJOR, BLOCK, WAL_MIB
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--promote", action="store_true", help="take I1 and I2 on a promoted standby")
    parser.add_argument("--large", action="store_true", help="1M rows, update both sides of the 1 GiB boundary")
    parser.add_argument("--major", choices=("17", "18", "19"), default="18", help="expected PostgreSQL major version")
    parser.add_argument("--block-kib", type=int, choices=(1, 2, 4, 8, 16, 32), default=8)
    parser.add_argument("--wal-mib", type=int, choices=[2 ** n for n in range(11)], default=16)
    args = parser.parse_args()
    BLOCK, WAL_MIB = args.block_kib * 1024, args.wal_mib
    EXPECTED_MAJOR = args.major
    require(sys.platform == "linux" and os.geteuid() != 0, "requires a non-root Linux user")
    require(sys.version_info >= (3, 9), "requires Python 3.9+")
    require(PBKFS.is_absolute() and PBKFS.is_file() and os.access(PBKFS, os.X_OK),
            f"PBKFS_BIN={PBKFS}: expected absolute path to an executable")
    os.environ["PATH"] = os.pathsep.join(os.path.abspath(p) for p in os.get_exec_path())
    fusermount = shutil.which("fusermount3") or shutil.which("fusermount")
    if not fusermount or not os.access("/dev/fuse", os.R_OK | os.W_OK):
        print("SKIP: need fusermount3 or fusermount and read/write /dev/fuse", file=sys.stderr)
        sys.exit(77)
    for key in list(os.environ):
        if key.startswith(("PG", "PBKFS_")) or key == "RUST_LOG":
            del os.environ[key]
    os.environ["LC_ALL"] = "C"
    for tool in ("postgres", "initdb", "psql", "pg_basebackup", "pg_combinebackup", "pg_verifybackup", "pg_waldump", "pg_ctl"):
        version = run(tool, "--version", stdout=sp.PIPE, text=True).stdout.strip()
        require(re.search(rf"\(PostgreSQL\) {EXPECTED_MAJOR}\b", version), f"need PostgreSQL {EXPECTED_MAJOR}, got {version}")
        print(version)
    help_text = run(PBKFS, "mount", "--help", stdout=sp.PIPE).stdout
    require(b"--pg-basebackup" in help_text, f"{PBKFS} lacks mount --pg-basebackup")
    # PR_SET_CHILD_SUBREAPER: adopt the daemon even if its launcher times out.
    libc = ctypes.CDLL(None, use_errno=True)
    if libc.prctl(36, 1, 0, 0, 0) != 0:
        raise OSError(ctypes.get_errno(), "PR_SET_CHILD_SUBREAPER")
    require(not children(), "unexpected child processes")
    parent = Path(os.environ.get("TMPDIR", "/tmp")).resolve(strict=True)
    require(re.fullmatch(r"/[a-zA-Z0-9_./-]*", str(parent)), f"need a simple TMPDIR path: {parent}")
    os.umask(0o077)
    root = Path(tempfile.mkdtemp(prefix=f"pbkfs-pg{EXPECTED_MAJOR}-", dir=parent))
    signals = (signal.SIGINT, signal.SIGTERM, signal.SIGHUP)
    try:
        for sig in signals:
            signal.signal(sig, interrupted)
        print(f"Workspace: {root}")
        os.chdir(root)
        for name in ("sock", "mnt", "second"):
            (root / name).mkdir()
        require(len(str(root / "sock/.s.PGSQL.55487")) < 108, "TMPDIR too long for Unix socket")
        os.environ.update(HOME=str(root), TMPDIR=str(root), PGHOST=str(root / "sock"),
                          PGPORT="55487", PGUSER="postgres", PGDATABASE="postgres")
        exercise(root, args.large, fusermount, args.promote)
        require(not mounts(root) and not children(), f"leaked resources: {mounts(root)}, {children()}")
    except BaseException:
        for log in (root / "postgres.log", root / "diff/data/.pbkfs/pbkfs.log"):
            if log.is_file():
                print(f"--- {log} ---", file=sys.stderr)
                sys.stderr.buffer.write(log.read_bytes())
        raise
    finally:
        for sig in signals:
            signal.signal(sig, signal.SIG_IGN)
        dispose(root, fusermount)
    print("PASS pg_basebackup e2e")


if __name__ == "__main__":
    main()
