# pbkfs

pbkfs is a Rust FUSE filesystem that mounts pg_probackup or PostgreSQL 17–19 pg_basebackup backups (plain or tar) as a PostgreSQL-ready data directory with copy-on-write diffs. Source directories stay immutable; all writes flow to a writable `pbk_diff`, enabling fast analysis or recovery drills without restoring full copies.

## Current Status

- CLI commands: `mount`, `unmount`, `cleanup`, `stat`. Builds with the `s3`
  feature also provide [`pg-index`](#s3-for-pg_basebackup).
- Supports FULL and incremental chains from pg_probackup (including mixed compression) or PostgreSQL 17–19 plain and tar backups. Each diff belongs to one source chain and one live mount at a time.
- Target platform: Linux with libfuse3-compatible tooling.

## Prerequisites
- Rust 1.100.1 or later. Development and release builds use the version pinned in `rust-toolchain.toml`.
- libfuse3 / FUSE userspace tools installed.
- For local pg_probackup: pg_probackup ≥ 2.5 with a populated `pbk_store`;
  PostgreSQL 14–17 for validation.
- For native backups: matching PostgreSQL 17–19 tools for verification and recovery. See [native acceptance tests](specs/013-pg-basebackup/acceptance.md).

## Build & Validate

All builds support local `pg_probackup` and `pg_basebackup` sources. Enable
`s3` for [remote native backups](#s3-for-pg_basebackup), `pg-index` and the
optional local seek index. Each command writes `target/release/pbkfs`.

| CLI allocator | Local only | Local and S3 |
| --- | --- | --- |
| mimalloc (default) | `cargo build --release --locked` | `cargo build --release --locked --features s3` |
| System | `cargo build --release --locked --no-default-features` | `cargo build --release --locked --no-default-features --features s3` |

The `pbkfs` library does not set a global allocator. The [release workflow](.github/workflows/release.yml)
publishes two static Linux x86-64 binaries, both with mimalloc:

- `pbkfs-<tag>-linux-x86_64` for local backups.
- `pbkfs-<tag>-linux-x86_64-s3` for local backups and S3.

Both static binaries require `getrandom(2)` (Linux 3.17 or later) so UUID
generation works even when no file descriptors are available.
Both files are listed in `checksums.txt`. The S3 build still requires an
explicit disk budget to enable local seek indexes.

```bash
cargo fmt
cargo clippy --all-targets --all-features
cargo test
cargo audit
```

### Real pg_basebackup tests

The Rust tests create disposable clusters, backups, mounts and diffs. They
skip by default. Run as a non-root Linux user with `/dev/fuse` access,
`fusermount3` or `fusermount`, and a short, absolute `TMPDIR` with space
for several copies. The local test covers promotion, crash recovery,
existing tablespaces, external WAL and all four tar variants. Put matching
PostgreSQL 17, 18 or 19 tools in `PATH`
or set `POSTGRES_BIN_DIR` to their absolute directory. Use a build with
gzip, LZ4 and Zstandard support. An explicitly enabled test fails if a
prerequisite is missing. Neither suite needs Python or pg_probackup.

```bash
PBKFS_E2E_PG_BASEBACKUP=1 cargo test --test integration_pg_basebackup_e2e_tests -- --nocapture
PBKFS_E2E_S3=1 cargo test --features s3 --test integration_pg_basebackup_s3_e2e_tests -- --nocapture
```

The S3 suite starts a private MinIO server on loopback. Install `minio`
and `mc` in `PATH` or set `PBKFS_MINIO_BIN` and `PBKFS_MC_BIN` to absolute
executable paths. No external bucket or AWS credentials are needed. Use
`--release` for faster hashing and compression. See [test settings and
coverage](specs/013-pg-basebackup/acceptance.md).

### Real pg_probackup Enterprise test

Run this opt-in test as a non-root user on an isolated Linux host with
FUSE, Postgres Pro Enterprise 16, pg_probackup Enterprise 2.8.5, MinIO and
`mc`. It creates a private PostgreSQL cluster, MinIO bucket, FULL → PAGE →
DELTA chain and reference restores. No existing repository or credentials
are needed. The default profile tests all three targets and deliberately
kills **only the test mount** after an immediate PostgreSQL stop.

```bash
PBKFS_E2E_ENTERPRISE=1 cargo test --locked --release --features s3 \
    --test integration_enterprise_s3_e2e_tests -- --nocapture
```

See [prerequisites and load profiles](specs/014-enterprise-s3/acceptance.md#automated-suite)
for disk requirements, tool paths, random payloads and the 16 GiB test.
CI builds and tests both feature configurations without starting Enterprise.

## Usage

Run `pbkfs --help` for the command list and `pbkfs mount --help` for
examples. Select one source for a new diff:

- [Local pg_basebackup](#postgresql-1719-native-backups): specify the final
  backup and `--backup-root`, or list the chain from FULL to the final layer.
- [S3 pg_basebackup](#s3-for-pg_basebackup): use the original backup prefixes
  with a read-only account and the `s3` feature. No extra objects required.
- [S3 pg_probackup Enterprise](#s3-for-pg_probackup-enterprise): use the
  repository URI, instance and backup ID directly. No extra index is needed.
- [Local pg_probackup](#pg_probackup-store): store, instance and backup ID.

See [how reads and writes are routed](ARCHITECTURE.md#request-routing).

pbkfs supports two mount modes:
- **Background (default):** `pbkfs mount` forks a worker and returns after it starts. Use `--wait`/`--timeout` to wait for mount completion.
- **Console:** add `--console` to keep the mount in the foreground (useful for interactive debugging).

**Diff ownership:** While mounted, change files only through the mount point,
never directly in `pbk_diff`. PBKFS reuses file descriptors, including a
read-only `pg_xact` descriptor, between requests. It checks delta headers
and file identity on physical open, not on each write. External changes or
header damage may go unnoticed until reopen. Slot CRC32C checks remain enabled.

**Thread settings:** By default a mount uses up to four FUSE receivers and
up to eight workers. Each pool is limited independently by the number of CPUs
available to the process. To override the defaults, set `PBKFS_FUSE_RECEIVERS`
and/or `PBKFS_FS_WORKERS` to positive integers before mounting. Set
`PBKFS_FUSE_RECEIVERS=1` for single-threaded request reception. The shared
queue holds 32 tasks per worker unless `PBKFS_FS_QUEUE` sets its total capacity.

**FUSE background requests:** PBKFS requests a limit of 64 pending background
operations and a congestion threshold of 48. These kernel settings are separate
from the worker queue. To tune them before mounting, set
`PBKFS_FUSE_MAX_BACKGROUND` and/or `PBKFS_FUSE_CONGESTION_THRESHOLD` to integers
from 1 to 65535. The threshold defaults to three quarters of the limit (rounded
down, minimum 1) and cannot exceed it. For the previous 16/12 settings, set
`PBKFS_FUSE_MAX_BACKGROUND=16` and leave the threshold unset. The kernel may
cap the effective values. PBKFS does not change the kernel's readahead window.

### PostgreSQL 17–19 native backups

Use local or [S3](#s3-for-pg_basebackup), immutable, trusted `pg_basebackup` directories on Linux x86-64:
a FULL, then its direct incremental descendants in order. Use the same
cluster, checksum setting, page sizes and segment sizes throughout the chain.
PBKFS reads data and WAL geometry from `global/pg_control`. Start PostgreSQL
with a matching build. Real-server tests cover data and WAL pages of 4, 8
and 16 KiB, 128-page and standard 1 GiB relation segments, and 4, 16 and
32 MiB WAL segments. See [format limits](ARCHITECTURE.md#native-postgresql-1719-source).
Keep the manifest in each directory and all required WAL
in the last one. Use plain or tar directories, including PostgreSQL gzip, LZ4
and Zstandard compression.
Use one PostgreSQL major version throughout the chain, including the server
used to start the mount. No `pg_probackup` is needed.

A standby may be promoted **between** backups. Keep one WAL range per backup.
If the chain changes timelines, retain the corresponding `pg_wal/XXXXXXXX.history`
file in every layer on a timeline above 1 (eight uppercase hexadecimal digits).
Keep these files unedited. PBKFS checks the parent timeline and start LSN,
full history prefixes, branch points, and WAL ranges.
Use backups from a single known lineage: two independently promoted replicas
can have identical timeline IDs, fork points and LSNs but different data.
History files alone cannot establish provenance in that case.

Verify **each** backup with the matching PostgreSQL tools before use. Mount
validates metadata and structure, not all page bytes or WAL records. A matching
binding is not a substitute for verification. Use per-file checksums when
creating backups. With `--manifest-checksums=NONE`, the manifest cannot detect
same-size changes to relation contents. Keep inputs and mount topology unchanged
for the lifetime of the diff. The first mount needs an empty target and a fresh,
separate diff. Run PBKFS and PostgreSQL as the same non-root OS user.

```bash
pg_verifybackup /backups/FULL
pg_verifybackup /backups/I1
pg_verifybackup /backups/I2
pbkfs mount --wait -D /mnt/pgdata -d /data/pbk_diff \
  --pg-basebackup /backups/I2 --backup-root /backups
```

**Automatic selection.** Supply exactly one final backup below `--backup-root`.
For an incremental backup, PBKFS searches that directory recursively, without
following symlinks or descending into backup directories. Use a dedicated
repository of verified, immutable layers. Each `backup_manifest` marks a layer.
Discovery stops if a manifest cannot be read, its checksum fails or its lookup
fields cannot be parsed. PBKFS matches the system identifier, parent timeline
and start LSN, never directory names or dates.
A missing or ambiguous parent stops the mount before any diff changes.

The binding records the resolved chain, not the search root. On remount omit
both flags. Repeating the command checks that the bound layers are below the
root and end at the requested backup, without scanning for other parents.

**Explicit selection.** For backups in different directories or duplicate
copies of a parent, omit `--backup-root` and list the exact chain:

```bash
pbkfs mount --wait -D /mnt/pgdata -d /data/pbk_diff \
  --pg-basebackup /backups/FULL \
  --pg-basebackup /backups/I1 \
  --pg-basebackup /backups/I2
```

For FULL alone supply only `--pg-basebackup /backups/FULL` with a fresh diff.
For foreground operation replace `--wait` with `--console`. Do not combine
these paths with `-B`, `-I`, `-i` or `--no-wal`. On first access the mount
presents the logical files of the newest backup, without `backup_manifest` or
incremental containers. PostgreSQL performs WAL recovery when it starts.

**PostgreSQL tar directories.** Pass the layer directory to `--pg-basebackup`,
not the path of an individual archive. Keep `backup_manifest`, `base.tar`,
any `<oid>.tar` tablespaces and (for streamed WAL) `pg_wal.tar` together.
Fetched WAL lives in `base.tar`. Use the original PostgreSQL archives, not
repacked tar files. PBKFS indexes headers and reads file ranges in place. It
uses tablespace OIDs, never the original locations in `tablespace_map`.
Use a fresh diff if you change the packaging of a layer.

For compressed tar files keep the original `.tar.gz`, `.tar.lz4` or `.tar.zst`
suffix. The WAL archive can use different compression or none. Each local mount
streams through every compressed archive to index it and validate its end.
PBKFS does not unpack files on disk. It caches up to 64 MiB of decompressed
blocks in memory across the chain, in addition to the index and decoder
buffers. A miss may replay a stream from the beginning. Prefer plain or
uncompressed tar for large random-access workloads.

For PostgreSQL 17, verify a separately unpacked reference with the matching
`pg_verifybackup`. PostgreSQL 18 can check the tar files with `-Ft -n` but
requires an unpacked reference to check WAL. PostgreSQL 19 also verifies
WAL in tar format. See [the verification example](tests/integration/native_pg/archive.rs).

**Tablespaces, WAL and symbolic links.** For plain backups keep the original
`pg_tblspc/<oid>` and `pg_wal` links and each layer's separate, immutable
backup targets. PBKFS discovers those targets automatically. Never point them
at a live cluster. It exposes relative links within the same FUSE mount;
all changes, including WAL and tablespace pages, use the same `pbk_diff`.
Do not move the virtual `.pbkfs-spaces`, `.pbkfs-wal` or `.pbkfs-link-*` entries.

An extra link to an existing visible file or directory in the same backup
needs no flag. For other external files or directories pass `--pg-external`
once per exact absolute canonical target, not its parent. For example, if
`postgresql.conf` in the FULL now points at `/backups/full-config/postgresql.conf`:

```bash
pbkfs mount --wait -D /mnt/pgdata -d /data/pbk_diff \
  --pg-basebackup /backups/FULL --pg-external /backups/full-config/postgresql.conf
```

The manifest must still describe the original files. Keep external targets
separate from each other, the layers, the mount, the log and the diff. Nested
links in external targets, dangling links, hard links and additional links
in relation, WAL or required metadata paths are not supported. The mount does
not rewrite absolute paths in configuration files or WAL records. Use an
isolated recovery host without access to the original live directories. Only
existing tablespaces are supported. Do not run `CREATE TABLESPACE` on the
mount or use a backup that needs to replay that operation: PostgreSQL can
touch the absolute path from WAL before attempting to recreate the link,
which PBKFS does not support.

**Example: recover a table or selected rows.** Use a disposable, isolated
host without network access to production. Review the restored server and
recovery settings before startup, especially `standby.signal`, `primary_conninfo`,
`restore_command` and archiving. Use a private socket directory, an unused port,
and output paths outside the backups, mount and diff. The example assumes
`app.public.orders` exists and the connecting role can read it.

```bash
pg_ctl -D /mnt/pgdata -l /data/recovery.log \
  -o "-k /data/private-socket -p 55487 -c listen_addresses=''" start
psql -X -h /data/private-socket -p 55487 -d app -c \
  'COPY public.orders TO STDOUT WITH (FORMAT csv, HEADER)' > /data/orders.csv
psql -X -h /data/private-socket -p 55487 -d app -c \
  'COPY (SELECT * FROM public.orders WHERE id IN (7, 42)) TO STDOUT WITH (FORMAT csv, HEADER)' > /data/rows.csv
pg_ctl -D /mnt/pgdata -m fast stop
pbkfs unmount -D /mnt/pgdata --wait
```

Check the export before importing it into a separate database. To resume with
all changes, use `pbkfs mount --wait -D /mnt/pgdata -d /data/pbk_diff`.
The binding supplies the same absolute backup paths. Do not run `cleanup`
unless you intend to discard every local write.

### pg_probackup store

**Initial mount (requires instance and backup id when `pbk_diff` has no binding yet):**
```bash
pbkfs mount \
  -B /pgbackups \
  --mnt-path /mnt/pbkfs-main \
  --instance main \
  -i SBOL94 \
  --diff-dir /var/lib/pbkfs/diff-main \
  --console
```
- Validates the FULL→incremental chain, writes binding metadata to `pbk_diff`, and mounts FUSE at `mnt-path`.
- Use `--force` only to mount a chain marked corrupt, or to override an existing `.pbkfs-dirty` marker from a previous `--perf-unsafe` run.

**Background mount (wait for completion):**
```bash
pbkfs mount \
  -B /pgbackups \
  --mnt-path /mnt/pbkfs-main \
  --instance main \
  -i SBOL94 \
  --diff-dir /var/lib/pbkfs/diff-main \
  --wait
```

**Remount using existing diff binding (instance/backup flags are optional but must match if provided):**
```bash
pbkfs mount \
  -B /pgbackups \
  --mnt-path /mnt/pbkfs-main \
  --diff-dir /var/lib/pbkfs/diff-main
```

Before reusing a diff with a different binary, check
[diff format compatibility](#diff-format-compatibility).

**Unmount:**
```bash
pbkfs unmount --mnt-path /mnt/pbkfs-main
```

**Dump mount statistics:**
```bash
pbkfs stat --mnt-path /mnt/pbkfs-main
pbkfs stat --mnt-path /mnt/pbkfs-main --format json
pbkfs stat --mnt-path /mnt/pbkfs-main --counters-reset
```

**Cleanup diff directory:**
```bash
pbkfs cleanup --diff-dir /var/lib/pbkfs/diff-main          # safe cleanup
pbkfs cleanup --diff-dir /var/lib/pbkfs/diff-main --force  # force wipe even if the diff looks in-use (dangerous)
```

## Private diff files

PBKFS reserves `.patch`, `.full` and `.pbkfs-truncate0` names appended to
PostgreSQL relation paths, including segments, even before the first write.
These files, `.wh.*` deletion markers and internal temporary files are not
accessible through the mount. Use the relation path itself. Ordinary files
such as `notes.patch` and `docs/123.full` remain visible, as does `.pbkfs/stat`.

Renaming a relation to an ordinary file name or an ordinary file to a relation
name fails with `EINVAL`. This prevents overwriting unrelated files or reusing
stale deltas. Renames within the same storage kind are unaffected.

## S3 for pg_probackup Enterprise

Build with `cargo build --release --locked --features s3`. Configure the
[same S3 client and environment](#s3-for-pg_basebackup) as for native backups.
Use a read-only account with ListBucket and GetObject access to the selected
backup prefixes and any required archived WAL. PBKFS reads the original
catalog and page maps. Do not run `pg-index` or upload extra objects.

Validate the chain with pg_probackup first. Protect it and its required WAL
against overwrite, merge, deletion and expiration for the entire lifetime of
`pbk_diff`. PBKFS does not create remote locks. Conditional reads detect
changes on a GET, not while reading previously cached data.

```bash
pbkfs mount --wait -B s3://bucket/repo -I main -i SBOL94 -D /mnt/main -d /data/diff-main
pbkfs stat -D /mnt/main --format json
```

Use the repository prefix above `backups/` and `wal/`. For a remount, supply
just `-D` and `-d` with the same S3 environment. Supply any nondefault cache
options again. Never use `--force`, `--no-wal` or `--perf-unsafe` here.

**Scope:** pg_probackup Enterprise 2.8.5, Postgres Pro Enterprise 16 on
little-endian x86-64, 8 KiB pages, 1 GiB relation segments. Use an `OK`
FULL on the primary, optionally followed by PAGE or DELTA layers on the
same timeline. The reader accepts LZ4 and uncompressed pages. Use complete
uncompressed WAL segments, streamed or archived. Only the segments needed
for the selected backup are exposed. This is not archive replay to the latest
time or a PITR interface. Replica backups, external directories, user
tablespaces and CFS are unsupported. See the
[acceptance record](specs/014-enterprise-s3/acceptance.md) for tested inputs.

| Option | Default | Allowed values |
| --- | --- | --- |
| `--s3-cache-memory` | `256MiB` | `1MiB` to `16GiB` |
| `--s3-cache-disk` | `0` | Up to `1TiB` |
| `--s3-cache-dir` | unset | Required exactly when disk caching is enabled |
| `--s3-read-window` | `1MiB` | `256KiB`, `1MiB`, `4MiB` |
| `--s3-prefetch-depth` | `4` | `1`, `2`, `4`, `8` |

Use whole windows for each budget. Allocate at least twice the prefetch depth
in RAM windows. The RAM limit covers cached physical
ranges, not metadata, decoded pages, I/O buffers or total process memory.
Choose a separate existing directory on a filesystem supporting `O_TMPFILE`.
The anonymous cache file lasts only for this mount. Cache I/O errors fail
reads. Check `s3.transport` and `s3.cache` in JSON statistics for request
attempts, traffic by category, cache hits and useful prefetches.

### MinIO example with local disk cache

Supply the read-only account's `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`
through the mount worker's environment. Supply `AWS_SESSION_TOKEN` for
session credentials. Do not put credentials in the URI. Example for a
MinIO API listening on the same host, with an existing repository under
`backups/repo/` (bucket `backups`, prefix `repo`):

```bash
export AWS_REGION=us-east-1
export AWS_ENDPOINT_URL_S3=http://127.0.0.1:9000
pbkfs mount --wait -B s3://backups/repo -I main -i SBOL94 \
    -D /mnt/main -d /data/diff-main \
    --s3-cache-memory 1GiB --s3-cache-disk 20GiB \
    --s3-cache-dir /mnt/nvme/pbkfs-cache
pbkfs stat -D /mnt/main --format json
```

Use the API port, not the web console. Remote endpoints require HTTPS;
HTTP is allowed only on `127.0.0.1`. The endpoint must be an origin with
no path. Replace the instance and backup ID, start with an empty mount
point and use separate writable directories for diff and cache. Stop
PostgreSQL before `pbkfs unmount --wait -D /mnt/main`.

### Reading Enterprise S3 statistics

`pbkfs stat -D /mnt/main --format json --counters-reset` reports the
current counters, then resets them without dropping cached ranges. For
comparisons, take snapshots around a workload with no outstanding reads.
These are per-mount observations, not an atomic snapshot across threads.

| `s3.transport` | Meaning |
| --- | --- |
| `list`, `head`, `get` | HTTP attempts, including LIST pages, HEAD operations and ranged GETs respectively. |
| `get_retries`, `get_errors` | Extra GET attempts over logical reads; logical range reads that ended in error. |
| `bytes` | GET response body bytes read, excluding LIST responses and HTTP overhead. |
| `data_bytes`, `metadata_bytes`, `wal_bytes` | Breakdown of `bytes` by object role. |
| `get_us`, `active` | Cumulative microseconds spent on logical reads including waiting for a slot; transport slots in use now. Concurrent times overlap. |

| `s3.cache` | Meaning |
| --- | --- |
| `window_bytes`, `slots` | Maximum range size and total RAM slots. Even a short range takes one slot. |
| `occupied`, `pending` | Ready RAM entries and fills queued or running. Neither is a byte count. |
| `reserved`, `predictions`, `depth` | Slots reserved for prefetch, outstanding or unused predictions, current adaptive depth. |
| `disk_slots`, `disk_occupied` | Configured and populated disk slots. Both are zero when disabled. |
| `disk_hits`, `disk_writes` | Successful reads from the disk cache and ranges stored on eviction from RAM. |
| `counters.hits`, `counters.misses` | RAM hits (including first use of prefetched data) and demand fills from the source after both levels missed. |
| `counters.joined` | Waits for an in-flight range. A waiter may wake more than once. These are not new GETs. |
| `counters.scheduled`, `counters.used`, `counters.wasted` | Predictions queued, first used, or evicted unused. Pending and resident predictions need not have an outcome yet. |
| `counters.errors` | Failed cache fills, including background fills. Check the mount log for the underlying error. |

### Troubleshooting Enterprise mounts

- **Missing S3 flags:** verify that `pbkfs mount --help` lists the cache
  options. Build with `--features s3`.
- **Access denied or missing objects:** check the endpoint, region, account,
  repository prefix and permissions for every parent and required WAL.
- **`pg_probackup_s3 identity changed` or an ETag mismatch:** stop using the
  mount. Check for replacement, expiration or merge. Restore the original
  protected source before reusing the diff. For a different source use a
  new diff. Do not edit the binding or use `--force`.
- **`opening anonymous disk cache`, disk I/O or CRC errors:** check free
  space, permissions and `O_TMPFILE` support. Stop PostgreSQL and remount
  with a working cache directory, or omit both disk options to disable it.
  A broken cache is not silently bypassed.

## S3 for pg_basebackup

Build with `cargo build --release --locked --features s3`. The optional Rust
client reads objects directly, without a separate mount, CLI or local replica.
It requires `AWS_REGION`, `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` in
the worker environment. Set `AWS_SESSION_TOKEN` for temporary credentials;
they must remain valid throughout the mount. Requests use path-style URLs
at `https://s3.<region>.amazonaws.com` or `AWS_ENDPOINT_URL_S3` (HTTPS origin
without a path; HTTP only on 127.0.0.1 for tests). Allow ListBucket for each
prefix and GetObject for its objects. Only use a trusted, immutable bucket.

**Mount existing backups directly.** PBKFS never writes to S3. No `pg-index`,
local replica or upload is required. Each layer must contain the original
`backup_manifest` and either the plain files or the complete set of PostgreSQL
archives. Verify backups independently before use. Keep each prefix unchanged
for the lifetime of the diff; a network error or changed object can interrupt
PostgreSQL.

Specify the final layer and a narrow search prefix, or list the layers in
order. Use ASCII letters, digits, `-._~` and single separators in prefixes;
omit the trailing slash. Discovery lists the search prefix and reads candidate
manifests, not unrelated archives. Allow LIST on that prefix and GET on those
manifests as well as on the selected layers.

```bash
pbkfs mount --wait --pg-basebackup s3://my-backups/cluster/I1 \
  --backup-root s3://my-backups/cluster -D /mnt/pgdata -d /data/pbk_diff
# After unmounting, reuse with the same endpoint and credentials available:
pbkfs mount --wait -D /mnt/pgdata -d /data/pbk_diff
```

No mixed local/remote chains, `--pg-external`, `--force` or `--perf-unsafe`.

| Source without a PBKFS index | Initial mount | Remount |
| --- | --- | --- |
| Plain | List keys, read metadata and fetch incremental maps in parallel | Recheck inventory and metadata, reuse saved maps |
| Tar | Read 512-byte headers via Range GET | Reuse cached headers |
| Gzip, LZ4, Zstandard | Stream each archive to EOF | Reuse headers and cached validation reads |

Every mount checks inventory, recovery metadata and incremental maps.
For direct plain backups, PBKFS reads each missing map in one range GET,
with up to eight requests in flight per chain. Uncompressed tar scans skip
file contents. For compressed archives, PBKFS reads up to 1 MiB per GET.
Uncached reads may replay the stream from the start.

PBKFS automatically saves plain incremental headers or decoded validation
records from compressed archives in `pbk_diff/.pbkfs-meta-v1-*` (up to
16 MiB of records per layer). No cache option or S3 write access is needed.
Remounts still list the objects and read the manifest. Maps that did not
fit are fetched again. The cache never serves relation pages.

**Optional local seek index and compressed data cache.** To speed up random
reads of gzip, LZ4 and Zstandard streams, specify a positive whole number in
`MiB` or `GiB`. For example, after unmounting the chain above:

```bash
pbkfs mount --wait --s3-compressed-cache 2GiB -D /mnt/pgdata -d /data/pbk_diff
```

Use the same option on the first mount and on remount. Without it PBKFS
does not build, read or delete this optional cache. The automatic tar header
and validation caches above are separate. No S3 upload or `pg-index` command
is needed for local seeking.

The first direct mount still scans the compressed archive. A background
worker uses the same input to save decoder checkpoints. It never requests
more data from S3. Reads can start from a verified checkpoint as soon as its
interval is available. If the queue or budget fills, coverage can be partial.
Reads outside those intervals use the normal streaming decoder and may
restart at byte zero. A partial index remains usable but is not extended on
remount. To rebuild it, unmount and remove only the corresponding seek file.
Enabling this option only on remount does not force a new scan: the worker
needs a sequential read from the start.

One budget covers the whole chain: checkpoint files (`.pbkfs-seek-v1-*`),
temporary overflow (up to 64 MiB after binding), and compressed bytes. Streams
with checkpoints and room for whole chunks keep recently read ranges
(`.pbkfs-range-v1-*`); otherwise they keep a contiguous prefix
(`.pbkfs-prefix-v1-*`). PBKFS counts file lengths including checksums. Allow
extra space for filesystem allocation, headers, validation records and
PostgreSQL writes. Use a Linux filesystem supporting `O_TMPFILE` and a
mounted `/proc` for the optional index.

Reducing the limit can remove entire indexes or data files that no longer fit.
A cache from another chain blocks mounting with the option; inspect the diff
or use a fresh one. If space or quota runs out during indexing, PBKFS warns,
stops building and keeps already published intervals. On a compressed data
cache write running out of space or quota it releases the data files, warns
and reads from S3. Other I/O errors or failed checksum checks are errors.

For plain backups, store the actual contents of `pg_tblspc/<oid>` and `pg_wal`
under those keys, not symlinks. Custom links are unsupported. Object keys
cannot describe arbitrary empty directories or POSIX attributes. PBKFS creates
standard PostgreSQL directories and object parents, with `0700` directories,
`0600` files and epoch timestamps. **An empty tablespace with no objects
under its OID is invisible in direct plain mode.** Use tar or an indexed
plain backup for such tablespaces, custom empty directories or file modes.
For large random reads prefer plain or uncompressed tar.

Protect the diff like the backup: snapshots and compressed data can contain database pages.
The `.pbkfs-tar-v1-*` files hold only tar headers. If any of these caches
is damaged, unmount and remove only the affected cache files from the diff.
PBKFS rebuilds them as needed. Do not remove the binding or local changes.
`cleanup` removes the entire diff, including PostgreSQL writes.

**Integrity.** PBKFS validates the manifest, checks critical metadata, pins
object sizes and ETags and checks conditional Range GET responses. ETags are
not content checksums. Without a precomputed index PBKFS cannot verify a
SHA-256 digest for each data range; it does not hash every relation on mount.

**Optional checksums.** A backup publisher can run `pbkfs pg-index` on a
verified local layer to record its metadata and SHA-256 per physical MiB.
It reads the entire layer, writes JSON to stdout and never uploads anything.
For example, save the result outside the layer:

```bash
pbkfs pg-index /backups/FULL > /staging/FULL.json
```

After success the publisher can upload the original files to a fresh prefix
and publish the JSON last as `pbkfs-index.json` beside `backup_manifest`.
If present, the index must be valid and at most 128 MiB. Adding, removing or
changing it invalidates an existing binding. See the
[mount sequence](ARCHITECTURE.md#s3-index-publication-and-reuse).

## Diff format compatibility

Before upgrading, stop PostgreSQL, unmount PBKFS and keep a copy of the entire
`pbk_diff` directory if you may need to roll back. Use that copy with the old
binary and the same backup chain. It will not include later writes.

- **Mount:** In `.pbkfs-binding.json`, `diff_format_version` 1 (also if
  missing) and 2 identify local pg_probackup diffs. Mount writes 2. Version 3 is
  only for pg_basebackup: it records the ordered canonical paths and SHA256
  identities of all backups. Reuse requires the same paths and identities.
  Version 4 is required for a chain with external targets. It additionally
  records their canonical paths and checks them on reuse and cleanup. You
  can omit all source flags on remount. There is no conversion between v3
  and v4. Version 5 is only for `pg_basebackup_s3`: it records ordered URIs
  and layer identities, not credentials. Older readers cannot mount or clean
  up v5. Version 6 is only for `pg_probackup_s3`. It binds the repository,
  instance, selected chain and object inventory, including necessary WAL.
  A changed identity blocks reuse. Older binaries cannot use v6. There is no
  conversion between S3 and local formats or between v5 and v6. Use a fresh
  diff when changing the layout. `pbkfs_version` identifies the binary only.
- **Recovery:** PBKFS syncs a temporary binding, replaces the binding atomically
  and syncs its directory before mounting. After interruption only the published
  binding counts. Never promote a leftover temporary file. `--force` cannot
  override an incompatible format or a source mismatch.
- **Interrupted native relation rename, replacement or partial-block truncate:**
  A `.pbkfs-rename-*` directory in
  the root of a v3–v6 diff blocks remount even with `--force`. Keep the
  entire diff for investigation. Restore a known consistent copy of the diff
  or start with a fresh one; a fresh diff will not contain your local writes.
  Do not remove the directory to force reuse.
- **Write:** Each `.patch` starts at v2. Only the first `PATCH_LZ4` write to
  that file upgrades it to v3. Both versions can coexist in a single diff.
  The `.full` format stays at v1.
- **Downgrade:** Do not open a v3 or v4 diff with a pg_probackup-only binary.
  A v3-only native reader cannot mount or clean up a v4 diff.
  Older binaries may mount a pg_probackup diff but fail when they encounter
  a v3 patch or a two-field truncate marker. Do not edit version fields to
  bypass a compatibility error. Use a compatible binary or the saved copy.

See [on-disk format versions](ARCHITECTURE.md#on-disk-format-versions) for
validation and upgrade rules.

## CLI Notes (selected options)

- `pg-index ROOT` (S3 builds only): generate the optional index for one verified
  local plain or tar directory. See [publication steps](#s3-for-pg_basebackup).
- `mount`:
  - Both sources require `-D/--mnt-path` and `-d/--diff-dir`.
  - pg_probackup: `-B/--pbk-store`, plus `-I/--instance` and `-i/--backup-id` for a fresh diff.
  - Native: use `--pg-basebackup PATH --backup-root ROOT` for discovery or
    repeat `--pg-basebackup PATH` in chain order. Omit both on reuse.
  - `--pg-external PATH`: allow an extra local link target by exact path.
    Standard `pg_tblspc` and `pg_wal` targets are discovered automatically.
  - Mode: `--console` (foreground) vs default background; in background you can add `--wait` or `--timeout <sec>`.
  - Durability/perf: `--perf-unsafe` (skips fsync; leaves `.pbkfs-dirty` until unmount), `--no-wal` (pg_probackup only; WAL writes are virtual; diff dir becomes non-reusable).
  - Logging (background): `--log-file`, `--log-format text|json`, `--log-sink file|journald`, `--debug`.
  - Files created under the mount root (stored in diff layer and visible via FUSE): `.pbkfs/worker.pid`, `.pbkfs/stat` (and `.pbkfs/pbkfs.log` by default in background mode with `--log-sink file`).
- `unmount`: `-D/--mnt-path` is required; `-d/--diff-dir` is a hint for broken mount endpoints; after SIGTERM the CLI waits up to 30 seconds for the worker to exit.
  - `--timeout SECONDS` sets a positive wait time. `--force` allows SIGKILL and lazy detach after the timeout if needed.
  - `--wait` waits indefinitely for worker exit. Ctrl-C stops the CLI, not an unmount already in progress. It cannot be combined with `--timeout` or `--force`.
  - Example: `pbkfs unmount -D /mnt/pbkfs-main --wait`. Stop PostgreSQL first: a busy mount may keep the worker running.
- `cleanup`: discards every local change and clears the binding. Unmount first.
  `--force` bypasses the active-owner check and is forbidden for S3 diffs.
- `stat`: signals the worker (SIGUSR1/SIGUSR2) and prints the refreshed `.pbkfs/stat`; `--format text|json`, `--counters-reset`.

## Logging & Exit Codes
- Console mode logs to stderr via `tracing`; set `RUST_LOG=debug` to increase verbosity (or use `pbkfs mount --debug`).
- Background mode logs to a file by default (`.pbkfs/pbkfs.log` under the mount root) unless `--log-sink journald` is selected.
- Exit codes: `0` on success; non-zero with `pbkfs error: ...` on stderr for failures.

## References
- Architecture: `ARCHITECTURE.md`
