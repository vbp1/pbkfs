#!/usr/bin/env bash
# Standalone Linux test: PBKFS_BIN=/pbkfs bash /pg_external_e2e.sh (PostgreSQL 17–19).
set -euo pipefail
exec python3 -I -B -u - <<'PY'
import ctypes
import hashlib
import json
import os
from pathlib import Path
import shutil
import signal
import stat
import subprocess as sp
import sys
import tempfile
from time import monotonic, sleep


def require(ok, message):
    if not ok:
        raise RuntimeError(message)


def run(*args, **kwargs):
    return sp.run(args, check=True, timeout=180, **kwargs)


def sql(query):
    return run('psql', '-XAtq', '-v', 'ON_ERROR_STOP=1', input=query,
               text=True, stdout=sp.PIPE).stdout.strip()


def start(data):
    with log.open('wb') as out:
        pg = sp.Popen(['postgres', '-D', data, '-c', 'listen_addresses=',
                       '-k', root, '-p', os.environ['PGPORT']], stdout=out, stderr=sp.STDOUT)
    deadline = monotonic() + 90
    while pg.poll() is None and monotonic() < deadline:
        try:
            lines = (data / 'postmaster.pid').read_text().splitlines()
        except FileNotFoundError:
            lines = []
        if len(lines) >= 8 and lines[0] == str(pg.pid) and lines[7].strip() == 'ready':
            return pg
        sleep(0.05)
    raise RuntimeError(f'PostgreSQL did not start on {data}: {pg.returncode}')


def stop(pg):
    pg.send_signal(signal.SIGINT)
    require(pg.wait(timeout=90) == 0, f'postgres exited with {pg.returncode}')


def children():
    return set(map(int, Path('/proc/thread-self/children').read_text().split()))


def mounts():
    paths = (Path(line.split()[4]) for line in Path('/proc/self/mountinfo').read_text().splitlines())
    return {p for p in paths if p.is_relative_to(root)}


def dispose():
    # Reap only our own children, including orphaned workers in a PID namespace.
    for sig in (signal.SIGTERM, signal.SIGKILL):
        deadline = monotonic() + 5
        sent = set()
        while children() and monotonic() < deadline:
            for pid in children():
                if os.waitpid(pid, os.WNOHANG)[0]:
                    sent.discard(pid)
                elif pid not in sent:
                    os.kill(pid, sig)
                    sent.add(pid)
            sleep(0.05)
    if mnt in mounts():
        run(fusermount, '-u', '-z', mnt)
    require(not children() and not mounts(), f'unsafe to remove {root}: {children()}, {mounts()}')
    os.chdir('/')
    shutil.rmtree(root)


def snapshot():
    # All physical targets are siblings of FULL and I1. Record links without following them.
    entries = {}

    def visit(path):
        st = path.lstat()
        if stat.S_ISDIR(st.st_mode):
            value = None
            for child in path.iterdir():
                visit(child)
        elif stat.S_ISLNK(st.st_mode):
            value = os.readlink(path)
        else:
            require(stat.S_ISREG(st.st_mode), f'unexpected source: {path}')
            value = hashlib.sha256(path.read_bytes()).digest()
        entries[path] = (st.st_mode, st.st_size, st.st_mtime_ns, st.st_ctime_ns, value)

    visit(inputs)
    return entries


def cleanup(before):
    run(pbkfs, 'cleanup', '-d', diff)
    require(not any(diff.iterdir()), 'cleanup left files in diff')
    after = snapshot()
    for path in before.keys() | after.keys():
        require(before.get(path) == after.get(path), f'source changed: {path}')


def reject(destination, reason):
    result = sp.run([pbkfs, 'mount', '-d', destination, '-D', mnt, '--wait', *chain],
                    stderr=sp.PIPE, text=True, timeout=45)
    print(result.stderr, end='')
    require(result.returncode == 1 and 'pbkfs error:' in result.stderr and reason in result.stderr,
            f'expected {reason} rejection, exit {result.returncode}')
    require(not mounts() and not any(diff.iterdir()), 'rejected mount left state')
    deadline = monotonic() + 5
    for pid in children():
        while not os.waitpid(pid, os.WNOHANG)[0]:
            require(monotonic() < deadline, f'rejected mount left worker {pid}')
            sleep(0.02)


def mount(*options):
    run(pbkfs, 'mount', '-d', diff, '-D', mnt, '--wait', *options)
    require(mounts() == {mnt}, f'expected one mount, got {mounts()}')
    binding = json.loads((diff / '.pbkfs-binding.json').read_bytes())
    expected = sorted(str(p) for p in inputs.iterdir() if p not in (full, inc))
    require(binding['diff_format_version'] == 4 and binding['source']['external'] == expected,
            f'expected v4 with {expected}, got {binding}')


def unmount():
    # The CLI waits for /proc/PID to disappear, so reap the daemon concurrently.
    pid = json.loads((mnt / '.pbkfs/worker.pid').read_bytes())['pid']
    require(pid in children(), f'unknown worker {pid}')
    cmd = sp.Popen([pbkfs, 'unmount', '-D', mnt, '-d', diff])
    deadline = monotonic() + 40
    while True:
        done, status = os.waitpid(pid, os.WNOHANG)
        if done:
            break
        require(cmd.poll() in (None, 0) and monotonic() < deadline, f'unmount failed: {cmd.returncode}')
        sleep(0.02)
    require(cmd.wait(timeout=40) == 0 and status == 0 and not mounts(), 'unclean unmount')


def link(rel):
    path = mnt / rel
    target = os.readlink(path)
    require(not os.path.isabs(target) and mnt in path.resolve(strict=True).parents,
            f'link escapes mount: {rel} -> {target}')
    print(f'{rel} -> {target}')
    return target


def compare(path):
    # Follow the reference tablespace link, comparing through the logical PGDATA paths.
    for child in path.iterdir():
        rel = child.relative_to(gold)
        if rel == Path('backup_manifest'):
            continue
        actual = mnt / rel
        if child.is_dir():
            require(actual.is_dir(), f'missing directory: {rel}')
            compare(child)
        else:
            require(child.stat().st_size == actual.stat().st_size and
                    child.read_bytes() == actual.read_bytes(), f'file differs: {rel}')


def exercise():
    primary, space = root / 'primary', root / 'space'
    for path in (inputs, space, mnt, diff):
        path.mkdir()
    run('initdb', '-D', primary, '-U', 'postgres', '--locale=C', '-E', 'UTF8',
        '--auth=trust', '--data-checksums', stdout=sp.DEVNULL)
    with (primary / 'postgresql.conf').open('a') as conf:
        conf.write('\nsummarize_wal=on\nautovacuum=off\n')
    pg = start(primary)
    relation = Path(sql(f"""
        CREATE TABLESPACE external LOCATION '{space}';
        CREATE TABLE sample TABLESPACE external AS SELECT i FROM generate_series(1,5000)i;
        VACUUM FREEZE sample;
        CHECKPOINT;
        SELECT pg_relation_filepath('sample');
    """))
    tablespace = Path(*relation.parts[:2])
    require(tablespace.parent == Path('pg_tblspc') and tablespace.name.isdigit(), relation)
    base = ['pg_basebackup', '-Fp', '-Xs', '-c', 'fast', '-D']
    run(*base, full, '-T', f'{space}={inputs}/ts-full')
    sql('UPDATE sample SET i=0 WHERE i=3; CHECKPOINT;')
    run(*base, inc, '-T', f'{space}={inputs}/ts-inc', '-i', full / 'backup_manifest')
    stop(pg)
    delta = inc / relation.with_name('INCREMENTAL.' + relation.name)
    require(delta.is_file(), f'missing tablespace incremental: {delta}')

    print('Compare FULL + I1 with pg_combinebackup before moving WAL or config')
    before = snapshot()
    run('pg_combinebackup', '-T', f'{inputs}/ts-inc={root}/ts-gold', '-o', gold, full, inc)
    for layer in (full, inc, gold):
        run('pg_verifybackup', layer)
    reject(inputs / 'ts-full/diff', 'overlap')
    mount(*chain)
    link(tablespace)
    compare(gold)
    unmount()
    mount()
    link(tablespace)
    compare(gold)
    unmount()
    cleanup(before)

    print('Automatic tablespace and WAL targets')
    for layer in (full, inc):
        wal = layer / 'pg_wal'
        target = wal.rename(inputs / f'wal-{layer.name}')
        wal.symlink_to(target)
        run('pg_verifybackup', layer)
    # An internal alias needs no permission and must not enter source.external.
    (inc / 'ident-alias').symlink_to('pg_ident.conf')
    before = snapshot()
    mount(*chain)
    link(tablespace)
    link('pg_wal')
    link('ident-alias')
    require((mnt / 'ident-alias').samefile(mnt / 'pg_ident.conf'), 'wrong internal link')
    compare(gold / 'pg_wal')
    unmount()
    cleanup(before)

    print('Explicit config target, recovery and diff-only restart')
    config = inputs / 'postgresql.conf'
    (inc / config.name).rename(config)
    (inc / config.name).symlink_to(config)
    auto = inputs / 'postgresql.auto.conf'
    (inc / auto.name).rename(auto)
    (inc / auto.name).symlink_to(auto)
    before = snapshot()
    reject(diff, '--pg-external')
    for restart in (False, True):
        if restart:
            mount()
        else:
            mount(*chain, '--pg-external', config, '--pg-external', auto)
            link(auto.name)
        location = link(tablespace)
        link('pg_wal')
        link(config.name)
        require((mnt / config.name).read_bytes() == config.read_bytes(), 'wrong config')
        pg = start(mnt)
        if not restart:
            recovery = log.read_text()
            require('completed backup recovery' in recovery and 'redo done at' in recovery,
                    'missing WAL recovery')
        result = sql(f"""
            SELECT pg_tablespace_location({tablespace.name});
            SELECT pg_is_in_recovery(),count(*),sum(i) FROM sample;
        """)
        expected = 'f|5001|12512499' if restart else 'f|5000|12502497'
        require(result == f'{location}\n{expected}', f'unexpected SQL result: {result}')
        if not restart:
            sql('INSERT INTO sample VALUES (9999); UPDATE sample SET i=3 WHERE i=0; CHECKPOINT;')
            sql("ALTER SYSTEM SET work_mem TO '13MB'")
            require(not (mnt / auto.name).is_symlink(), 'ALTER SYSTEM did not replace the symlink')
        else:
            require(sql('SHOW work_mem') == '13MB', 'lost ALTER SYSTEM setting')
        stop(pg)
        unmount()
    cleanup(before)


pbkfs = Path(os.environ['PBKFS_BIN'])
fusermount = shutil.which('fusermount3') or shutil.which('fusermount')
require(os.geteuid() and fusermount and os.access('/dev/fuse', os.R_OK | os.W_OK),
        'requires a non-root user with FUSE access')
require(pbkfs.is_absolute() and pbkfs.is_file() and os.access(pbkfs, os.X_OK), pbkfs)
require(not children() and ctypes.CDLL(None).prctl(36, 1, 0, 0, 0) == 0, 'need child subreaper')
for key in list(os.environ):
    if key.startswith(('PG', 'PBKFS_')):
        del os.environ[key]
os.umask(0o077)
root = Path(tempfile.mkdtemp(prefix='pbkfs-pg-', dir='/tmp'))
inputs, gold, diff, mnt, log = (root / name for name in ('inputs', 'gold', 'diff', 'mnt', 'postgres.log'))
full, inc = inputs / 'FULL', inputs / 'I1'
chain = ['--pg-basebackup', full, '--pg-basebackup', inc]


def interrupted(sig, frame):
    raise InterruptedError(f'received signal {sig}')


signals = (signal.SIGINT, signal.SIGTERM, signal.SIGHUP)
try:
    for sig in signals:
        signal.signal(sig, interrupted)
    os.chdir(root)
    os.environ.update(LC_ALL='C', HOME=str(root), TMPDIR=str(root), PGHOST=str(root),
                      PGPORT='55487', PGUSER='postgres', PGDATABASE='postgres')
    exercise()
    require(not children() and not mounts(), 'leaked worker or mount')
except BaseException:
    for path in (log, diff / 'data/.pbkfs/pbkfs.log'):
        if path.is_file():
            print(path.read_text()[-4000:], file=sys.stderr)
    raise
finally:
    for sig in signals:
        signal.signal(sig, signal.SIG_IGN)
    dispose()
print('PASS pg_external_e2e')
PY
