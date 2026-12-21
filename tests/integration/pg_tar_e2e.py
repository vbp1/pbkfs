"""Standalone Linux E2E: PostgreSQL 17–19 tar or S3 plain backups vs. a writable pbkfs mount."""

import argparse
from contextlib import contextmanager, nullcontext
import ctypes
from ctypes import POINTER, byref, c_char_p, c_size_t, c_uint, c_void_p
import gzip
import hashlib
import io
import json
import os
from pathlib import Path
import secrets
import shutil
import signal
import socket
import subprocess as sp
import sys
import tarfile
import tempfile
from time import monotonic, sleep


MANIFEST = 'backup_manifest'
MAP = 'tablespace_map'
BUCKET = 'pbkfs-test'
S3_SOCKET = ('127.0.0.1', 19845)
S3_ADDR = '%s:%d' % S3_SOCKET
INDEX = 'pbkfs-index.json'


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
    # As a subreaper we own the daemon and any orphaned PostgreSQL processes.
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


def snapshot(directory):
    entries = {directory: directory.stat().st_ctime_ns}
    for layer in directory.iterdir():
        require(not layer.is_symlink() and layer.is_dir(), layer)
        entries[layer] = layer.stat().st_ctime_ns
        if args.plain:
            for base, dirs, files in os.walk(layer, followlinks=True):
                for name in dirs + files:
                    path = Path(base) / name
                    entries[path] = (path.lstat().st_ctime_ns, path.stat().st_ctime_ns,
                                     hashlib.sha256(path.read_bytes()).digest() if path.is_file() else None)
            continue
        for path in layer.iterdir():
            require(not path.is_symlink() and path.is_file(), path)
            entries[path] = (path.stat().st_ctime_ns, hashlib.sha256(path.read_bytes()).digest())
    return entries


def bind(fn, result, *args):
    fn.restype = result
    fn.argtypes = args
    return fn


def decoder_check(archive, is_error, error_name):
    bind(is_error, c_uint, c_size_t)
    bind(error_name, c_char_p, c_size_t)

    def check(code):
        if is_error(code):
            raise RuntimeError(f'{archive}: {error_name(code).decode()}')
        return code

    return check


def decode_lz4(archive, src, dst, out):
    check = decoder_check(archive, lib.LZ4F_isError, lib.LZ4F_getErrorName)
    create = bind(lib.LZ4F_createDecompressionContext, c_size_t, POINTER(c_void_p), c_uint)
    free = bind(lib.LZ4F_freeDecompressionContext, c_size_t, c_void_p)
    decode = bind(lib.LZ4F_decompress, c_size_t, c_void_p, c_void_p, POINTER(c_size_t),
                  c_void_p, POINTER(c_size_t), c_void_p)
    ctx = c_void_p()
    check(create(byref(ctx), 100))  # LZ4F_VERSION
    try:
        pos = 0
        while True:
            consumed, produced = c_size_t(len(src) - pos), c_size_t(len(dst))
            remaining = check(decode(ctx, dst, byref(produced), byref(src, pos), byref(consumed), None))
            pos += consumed.value
            out.write(dst[:produced.value])
            if not remaining:
                require(pos == len(src), f'trailing data in {archive}')
                break
            require(consumed.value or produced.value, f'truncated LZ4 frame in {archive}')
    finally:
        status = free(ctx)
    require(status == 0, f'incomplete LZ4 frame in {archive}: {status}')


class ZstdBuffer(ctypes.Structure):
    # ZSTD_inBuffer and ZSTD_outBuffer share the same layout.
    _fields_ = [('data', c_void_p), ('size', c_size_t), ('pos', c_size_t)]


def decode_zstd(archive, src, dst, out):
    check = decoder_check(archive, lib.ZSTD_isError, lib.ZSTD_getErrorName)
    create = bind(lib.ZSTD_createDStream, c_void_p)
    init = bind(lib.ZSTD_initDStream, c_size_t, c_void_p)
    free = bind(lib.ZSTD_freeDStream, c_size_t, c_void_p)
    decode = bind(lib.ZSTD_decompressStream, c_size_t, c_void_p, POINTER(ZstdBuffer), POINTER(ZstdBuffer))
    ctx = create()
    require(ctx, 'ZSTD_createDStream failed')
    try:
        check(init(ctx))
        source = ZstdBuffer(ctypes.addressof(src), len(src), 0)
        while True:
            pos = source.pos
            target = ZstdBuffer(ctypes.addressof(dst), len(dst), 0)
            remaining = check(decode(ctx, byref(target), byref(source)))
            out.write(dst[:target.pos])
            if not remaining:
                require(source.pos == source.size, f'trailing data in {archive}')
                break
            require(source.pos > pos or target.pos, f'truncated zstd frame in {archive}')
    finally:
        status = free(ctx)
    check(status)


def tar_input(archive):
    if archive.suffix == '.tar':
        return archive.open('rb')
    # Read through the codec trailer even if tar ends earlier. WAL can span gzip members.
    data = archive.read_bytes()
    if archive.suffix == '.gz':
        return io.BytesIO(gzip.decompress(data))
    out = io.BytesIO()
    decode = {'.lz4': decode_lz4, '.zst': decode_zstd}[archive.suffix]
    decode(archive, ctypes.create_string_buffer(data, len(data)), ctypes.create_string_buffer(1 << 20), out)
    out.seek(0)
    return out


def extract(archive, dest):
    # Only materialize directories and new regular files. No links, ownership or modes from tar.
    dest.mkdir(exist_ok=True)
    with tar_input(archive) as raw, tarfile.open(fileobj=raw, mode='r:') as tar:
        for member in tar:
            rel = Path(member.name)
            require(rel.parts and not rel.is_absolute() and '..' not in rel.parts,
                    f'unsafe path in {archive}: {member.name!r}')
            path = dest / rel
            if member.isdir():
                path.mkdir(parents=True, exist_ok=True)
            else:
                require(member.isfile(), f'unexpected member in {archive}: {member.name}')
                path.parent.mkdir(parents=True, exist_ok=True)
                with tar.extractfile(member) as src, path.open('xb') as out:
                    shutil.copyfileobj(src, out)


def unpack(layer, oid, major, stream):
    if args.plain:
        run('pg_verifybackup', layer)
        return layer
    data, space = root / f'plain-{layer.name}', root / f'space-{layer.name}'
    if major >= 18:
        # PG18's pg_waldump cannot read tar. Verify WAL on the unpacked copy below.
        run('pg_verifybackup', '-Ft', *(['-n'] if major == 18 else []), layer)
    base = layer / f'base.tar{suffix}'
    tablespace = layer / f'{oid}.tar{suffix}'
    # pg_basebackup only compresses separately streamed WAL with gzip.
    wal = layer / ('pg_wal.tar.gz' if codec == 'gzip' else 'pg_wal.tar')
    expected = {base, tablespace, layer / MANIFEST} | ({wal} if stream else set())
    require(set(layer.iterdir()) == expected, f'unexpected archive layout in {layer}: expected {expected}')
    extract(base, data)
    if stream:
        extract(wal, data / 'pg_wal')
    extract(tablespace, space)
    # Never restore to the location in tablespace_map. Keep the map intact for its checksum.
    require((data / MAP).read_text() == f'{oid} {root}/space\n', f'unexpected {layer}/{MAP}')
    (data / 'pg_tblspc' / oid).symlink_to(space)
    shutil.copyfile(layer / MANIFEST, data / MANIFEST)
    run('pg_verifybackup', data)
    return data


def compare(gold, rel=Path()):
    # Traverse the mapped tablespace through pg_tblspc, not its private backing directory.
    expected = {p.name for p in (gold / rel).iterdir()}
    actual = {p.name for p in (mnt / rel).iterdir()}
    if rel == Path():
        expected -= {MANIFEST, MAP}
        actual -= {'.pbkfs', '.pbkfs-spaces'}
    require(expected == actual, f'namespace mismatch in {rel}: {expected ^ actual}')
    for name in expected:
        path = rel / name
        if (gold / path).is_dir():
            compare(gold, path)
        else:
            source, mounted = gold / path, mnt / path
            require(source.stat().st_size == mounted.stat().st_size and
                    source.read_bytes() == mounted.read_bytes(), f'file differs: {path}')


def prepare_s3(fetch, stream):
    origin, swapped = root / 'origin' / BUCKET, root / 'swapped' / BUCKET
    for layer in (full, fetch, stream):
        index = run(pbkfs, 'pg-index', layer, stdout=sp.PIPE).stdout
        json.loads(index)
        dest = origin / layer.name
        shutil.copytree(layer, dest)
        (dest / INDEX).write_bytes(index)
    require((origin / fetch.name / INDEX).read_bytes() != (origin / stream.name / INDEX).read_bytes(),
            'expected distinct incremental indexes')
    # A second immutable origin lets us change the URI and index independently.
    # Link only between the two S3 fixtures, never to the local reference.
    for src, dst in ((full, full), (fetch, stream), (stream, fetch)):
        shutil.copytree(origin / src.name, swapped / dst.name, copy_function=os.link)
    return origin, swapped


def s3_snapshot(bucket):
    require(set(bucket.parent.iterdir()) == {bucket}, f'unexpected buckets in {bucket.parent}')
    return bucket.parent.stat().st_ctime_ns, snapshot(bucket)


def redact(text):
    if args.s3:
        for key in ('AWS_ACCESS_KEY_ID', 'AWS_SECRET_ACCESS_KEY'):
            text = text.replace(s3_env[key], '<redacted>')
    return text


@contextmanager
def serve_s3(bucket):
    user, password = s3_env['AWS_ACCESS_KEY_ID'], s3_env['AWS_SECRET_ACCESS_KEY']
    data = Path(tempfile.mkdtemp(dir=root))
    admin = dict(os.environ, MC_HOST_lab=f'http://{user}:{password}@{S3_ADDR}',
                 MC_CONFIG_DIR=str(data / 'mc'))

    def mc(*cmd):
        result = sp.run(['/mc', *cmd], env=admin, stdout=sp.PIPE, stderr=sp.STDOUT,
                        timeout=120, text=True)
        require(result.returncode == 0, redact(result.stdout))

    def hashes(base):
        return {p.relative_to(base): hashlib.sha256(p.read_bytes()).digest()
                for p in base.rglob('*') if p.is_file()}

    with (root / 'minio.log').open('wb') as out:
        server = sp.Popen(['/minio', 'server', '--address', S3_ADDR, data / 'store'],
                          env=dict(os.environ, MINIO_BROWSER='off', MINIO_ROOT_USER=user,
                                   MINIO_ROOT_PASSWORD=password), stdout=out, stderr=sp.STDOUT)
    try:
        deadline = monotonic() + 10
        while True:
            require(server.poll() is None, f'minio exited: {server.returncode}')
            with socket.socket() as sock:
                sock.settimeout(1)
                try:
                    sock.connect(S3_SOCKET)
                    break
                except ConnectionRefusedError:
                    if monotonic() >= deadline:
                        raise
            sleep(0.05)
        dest = f'lab/{BUCKET}'
        mc('ready', 'lab')
        mc('mb', dest)
        mc('mirror', bucket, f'{dest}/backups')
        yield
        mc('mirror', f'{dest}/backups', data / 'after')
        require(hashes(data / 'after') == hashes(bucket), 'S3 objects changed')
        require(server.poll() is None, f'minio exited: {server.returncode}')
    finally:
        server.terminate()
        try:
            server.wait(timeout=10)
        except sp.TimeoutExpired:
            server.kill()
            server.wait()
            raise


def s3_uri(layer):
    return f's3://{BUCKET}/backups/{layer.name}'


def mount_cmd(*layers, discover=False):
    chain = [arg for layer in layers for arg in ('--pg-basebackup', layer)]
    if discover:
        base = f's3://{BUCKET}/backups' if args.s3 else inputs
        chain = ['--pg-basebackup', layers[-1], '--backup-root', base]
    return [pbkfs, 'mount', *chain, '-d', diff, '-D', mnt, '--wait']


def reject_bad_archive(inc):
    bad = root / 'bad'
    shutil.copytree(inc, bad)
    with (bad / f'base.tar{suffix}').open('r+b') as archive:
        if codec:
            archive.truncate(archive.seek(0, os.SEEK_END) - 1)
            expected = 'read tar index'
        else:
            archive.seek(148)  # First header's checksum field; leave every payload intact.
            archive.write(b'0000000\0')
            expected = 'tar checksum'
    before = diff.stat().st_ctime_ns
    result = sp.run(mount_cmd(full, bad), stderr=sp.PIPE, text=True, timeout=45)
    print(result.stderr, end='')
    require(result.returncode == 1 and 'pbkfs error:' in result.stderr and expected in result.stderr,
            f'expected {expected} rejection, exit {result.returncode}')
    reap_rejected(set())
    require(not mounts() and not any(diff.iterdir()) and diff.stat().st_ctime_ns == before,
            'rejected mount touched diff or left a mount')


def reap_rejected(existing):
    deadline = monotonic() + 5
    for pid in children() - existing:
        while not os.waitpid(pid, os.WNOHANG)[0]:
            require(monotonic() < deadline, f'rejected mount left worker {pid}')
            sleep(0.02)


def s3_mount(*layers, reject=None, flags=(), discover=False):
    binding = diff / '.pbkfs-binding.json'
    existing = children()  # minio belongs to serve_s3, not the failed launcher.
    before = binding.read_bytes() if reject or not layers else None
    result = sp.run([*mount_cmd(*layers, discover=discover), *flags], env=s3_env, stdout=sp.PIPE, stderr=sp.STDOUT,
                    text=True, timeout=45 if reject else 180)
    output = redact(result.stdout)
    print(output, end='')
    if reject:
        require(result.returncode == 1 and 'pbkfs error:' in output and reject in output,
                f'expected {reject!r}, exit {result.returncode}')
        reap_rejected(existing)
        require(not mounts() and binding.read_bytes() == before and not (diff / '.pbkfs-lock').exists(),
                'rejected S3 mount left a mount, lock or changed binding')
        return
    result.check_returncode()
    record = binding.read_text()
    require(record == redact(record), 'S3 credentials persisted in binding')
    bound = json.loads(record)
    source = bound['source']
    require(bound['diff_format_version'] == 5 and source['type'] == 'pg_basebackup_s3',
            'expected S3 binding v5')
    if layers:
        require(source['roots'] == list(layers), 'wrong bound S3 chain')
    else:
        previous = json.loads(before)
        require(bound['binding_id'] == previous['binding_id'] and source == previous['source'],
                'S3 binding changed on remount')


def mount(oid, *layers, discover=False):
    if args.s3:
        s3_mount(*(s3_uri(layer) for layer in layers), discover=discover)
    else:
        run(*mount_cmd(*layers, discover=discover))
    require(mounts() == {mnt}, f'expected one mount, got {mounts()}')
    link = mnt / 'pg_tblspc' / oid
    require(not os.path.isabs(os.readlink(link)) and mnt in link.resolve(strict=True).parents,
            f'tablespace escapes mount: {link}')
    require(not os.path.lexists(mnt / MAP), 'tablespace_map must not reach PostgreSQL')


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


def check_sql(expected):
    result = sql('SELECT pg_is_in_recovery(), count(*), sum(i) FROM sample;')
    require(result == expected, f'expected {expected}, got {result}')


def compare_ranges(gold, path, offsets):
    with (gold / path).open('rb') as ref, (mnt / path).open('rb') as actual:
        for offset in offsets:
            expected = os.pread(ref.fileno(), 64, offset)
            require(len(expected) == 64 and os.pread(actual.fileno(), 64, offset) == expected,
                    f'range differs: {path} at {offset}')


def exercise(inc, plain_full, relation, major, stream):
    oid = relation.parts[1]
    plain = unpack(inc, oid, major, stream)
    delta = plain / relation.with_name('INCREMENTAL.' + relation.name)
    require(delta.is_file(), f'missing tablespace incremental: {delta}')
    gold = root / f'gold-{inc.name}'
    space = (plain / 'pg_tblspc' / oid).readlink()
    target = root / f'gold-{inc.name}-space'
    run('pg_combinebackup', '-T', f'{space}={target}', '-o', gold, plain_full, plain)
    require((gold / 'pg_tblspc' / oid).samefile(target), f'wrong tablespace in {gold}')
    run('pg_verifybackup', gold)
    mode = (plain / 'restore.sh').stat().st_mode & 0o777 if args.plain else 0o700
    mount(oid, full, inc, discover=stream)
    require((mnt / 'restore.sh').stat().st_mode & 0o777 == mode, 'restore.sh mode changed')
    if args.s3:
        # Nonsequential, unaligned reads across page boundaries before the full scan.
        compare_ranges(gold, relation, (8 * 8192 - 17, 8192 - 17))
        if stream:
            # Seek between distinct 1 MiB chunks in uncompressed pg_wal.tar.
            segments = sorted((gold / 'pg_wal').glob('[0-9A-F]' * 24))
            require(segments, 'no streamed WAL segments')
            compare_ranges(gold, segments[0].relative_to(gold), ((2 << 20) - 17, 0))
    compare(gold)
    # Only the reference needs editing. The mount must already hide the original map.
    if not args.plain:
        (gold / MAP).unlink()
    for data in (gold, mnt):
        pg = start(data)
        recovery = log.read_text()
        require('completed backup recovery' in recovery and 'redo done at' in recovery,
                f'missing WAL recovery on {data}')
        check_sql('f|5000|12502497')
        if data == mnt:
            sql('UPDATE sample SET i=3 WHERE i=0; INSERT INTO sample VALUES (9999); CHECKPOINT;')
        stop(pg)
    for remount in (False, True):
        if remount:
            if args.s3:
                s3_mount(flags=('--perf-unsafe',), reject='--perf-unsafe is not supported')
                require(not (diff / '.pbkfs-dirty').exists(), 'unexpected dirty marker')
            mount(oid)
            require((mnt / 'restore.sh').stat().st_mode & 0o777 == mode, 'restore.sh mode changed on remount')
        pg = start(mnt)
        check_sql('f|5001|12512499')
        stop(pg)
        unmount()


def main():
    primary, space = root / 'primary', root / 'space'
    for path in (inputs, space, mnt, diff):
        path.mkdir()
    run('initdb', '-D', primary, '-U', 'postgres', '--locale=C', '-E', 'UTF8',
        '--auth=trust', '--data-checksums', stdout=sp.DEVNULL)
    major = int((primary / 'PG_VERSION').read_text())
    require(major in (17, 18, 19), f'unexpected PostgreSQL {major}')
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
    require(relation.parts[0] == 'pg_tblspc' and relation.parts[1].isdigit(), relation)
    compression = ['-Z', codec] if codec else []
    def backup(layer, mode, *extra):
        layout = ['-Fp', '-T', f'{space}={root}/space-{layer.name}'] if args.plain else ['-Ft']
        run('pg_basebackup', *layout, *compression, '-c', 'fast', '-D', layer, mode, *extra)

    script = primary / 'restore.sh'
    script.write_text('#!/bin/sh\nexit 1\n')
    script.chmod(0o700)
    backup(full, '-Xs')
    sql('UPDATE sample SET i=0 WHERE i=3; CHECKPOINT;')
    # Both I1 backups depend directly on FULL. Only the last layer supplies recovery WAL.
    fetch = inputs / 'I1-fetch'
    stream = inputs / 'I1-stream'
    cases = [(fetch, '-Xfetch'), (stream, '-Xs')]
    for inc, mode in cases:
        backup(inc, mode, '-i', full / MANIFEST)
    stop(pg)
    before = snapshot(inputs)
    plain_full = unpack(full, relation.parts[1], major, stream=True)
    if not args.plain:
        reject_bad_archive(fetch)
    if args.s3:
        origin, swapped = prepare_s3(fetch, stream)
        snapshots = {bucket: s3_snapshot(bucket) for bucket in (origin, swapped)}
    for inc, mode in cases:
        print(f'PostgreSQL {major}: FULL + I1 {mode}', *compression, flush=True)
        with serve_s3(origin) if args.s3 else nullcontext():
            exercise(inc, plain_full, relation, major, stream=mode == '-Xs')
        if args.s3:
            with serve_s3(swapped):
                # Same index at a different URI, then a different valid index at the bound URI.
                other = stream if inc == fetch else fetch
                s3_mount(s3_uri(full), s3_uri(other), reject='paths or order differ from binding')
                s3_mount(reject='identity differs from binding')
        run(pbkfs, 'cleanup', '-d', diff)
        require(not any(diff.iterdir()), 'cleanup left files in diff')
        require(snapshot(inputs) == before, f'input files or SHA-256 changed after {mode}')
        if args.s3:
            for bucket, saved in snapshots.items():
                require(s3_snapshot(bucket) == saved, f'S3 origin changed after {mode}: {bucket}')


def interrupted(sig, frame):
    raise InterruptedError(f'received signal {sig}')


suffixes = {'gzip': '.gz', 'lz4': '.lz4', 'zstd': '.zst'}
parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument('codec', nargs='?', choices=suffixes, help='pg_basebackup -Z compression')
parser.add_argument('--s3', action='store_true', help='serve indexed tar copies via /minio and /mc on loopback')
parser.add_argument('--plain', action='store_true', help='use -Fp instead of tar with --s3')
args = parser.parse_args()
if args.plain and (not args.s3 or args.codec):
    parser.error('--plain requires --s3 and no compression')
codec = args.codec
suffix = suffixes[codec] if codec else ''
if codec in ('lz4', 'zstd'):
    lib = ctypes.CDLL(f'lib{codec}.so.1')
pbkfs = Path(os.environ['PBKFS_BIN'])
fusermount = shutil.which('fusermount3') or shutil.which('fusermount')
require(os.geteuid() and fusermount and os.access('/dev/fuse', os.R_OK | os.W_OK),
        'requires a non-root user with FUSE access')
require(pbkfs.is_absolute() and pbkfs.is_file() and os.access(pbkfs, os.X_OK), pbkfs)
require(not children() and ctypes.CDLL(None).prctl(36, 1, 0, 0, 0) == 0, 'need child subreaper')
if args.s3:
    for tool in ('/minio', '/mc'):
        require(Path(tool).is_file() and os.access(tool, os.X_OK), f'--s3 requires {tool}')
for key in list(os.environ):
    if args.s3 and (key.startswith(('AWS_', 'MC_', 'MINIO_')) or key.lower().endswith('_proxy')):
        del os.environ[key]
    elif key.startswith(('PG', 'PBKFS_')):
        del os.environ[key]
os.umask(0o077)
root = Path(tempfile.mkdtemp(prefix='pbkfs-pg-', dir='/tmp'))
inputs, diff, mnt, log = (root / name for name in ('inputs', 'diff', 'mnt', 'postgres.log'))
full = inputs / 'FULL'
signals = (signal.SIGINT, signal.SIGTERM, signal.SIGHUP)
try:
    for sig in signals:
        signal.signal(sig, interrupted)
    os.chdir(root)
    os.environ.update(LC_ALL='C', HOME=str(root), TMPDIR=str(root), PGHOST=str(root),
                      PGPORT='55487', PGUSER='postgres', PGDATABASE='postgres')
    if args.s3:
        s3_env = dict(os.environ, AWS_REGION='us-east-1', AWS_ENDPOINT_URL_S3=f'http://{S3_ADDR}',
                      AWS_ACCESS_KEY_ID=secrets.token_hex(10), AWS_SECRET_ACCESS_KEY=secrets.token_hex(20),
                      AWS_EC2_METADATA_DISABLED='true')
    main()
    require(not children() and not mounts(), 'leaked worker or mount')
except BaseException:
    for path in (log, diff / 'data/.pbkfs/pbkfs.log', root / 'minio.log'):
        if path.is_file():
            print(redact(path.read_text())[-4000:], file=sys.stderr)
    raise
finally:
    for sig in signals:
        signal.signal(sig, signal.SIG_IGN)
    dispose()
print('PASS pg_tar_e2e')
