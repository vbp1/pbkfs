# Enterprise S3 acceptance

## Scope

Use the [Enterprise mount](../../README.md#s3-for-pg_probackup-enterprise)
with the [v6 binding](../../ARCHITECTURE.md#enterprise-s3-catalog-and-binding-v6).
The source is a prevalidated, immutable 2.8.5 Enterprise repository. No
PBKFS index, local replica, sidecar filesystem or bucket writes are needed.

Tested on Linux x86-64 with Rust 1.85.1, real FUSE, a private MinIO endpoint,
Postgres Pro Enterprise 16.6.1 and pg_probackup Enterprise 2.8.5. Use an
isolated account for generating the chain and a read-only account for PBKFS.
Keep the source, MinIO data, reference restores, cache and diff on a single
scratch volume. The test PostgreSQL owner must have access to `/dev/fuse`.

## Automated suite

Run from the repository root as an unprivileged user on an isolated Linux
x86-64 host with `/dev/fuse` access. Provide Bash, GNU coreutils, `awk`,
`jq`, `openssl`, Python 3 (loopback port selection), `mountpoint`,
`fusermount3`, MinIO server and MinIO Client with `admin accesskey create`
support. Install matching PostgreSQL tools and pg_probackup as above.
Put the executables in `PATH` or set `POSTGRES_BIN_DIR`, `PG_PROBACKUP_BIN`,
`PBKFS_MINIO_BIN` and `PBKFS_MC_BIN` to absolute paths. Use a short writable
`TMPDIR` (up to 50 characters, no spaces, default `/tmp`) on one volume
with `O_TMPFILE` support. Do not use a production host.

```bash
PBKFS_E2E_ENTERPRISE=1 TMPDIR=/scratch \
    cargo test --locked --release --features s3 \
    --test integration_enterprise_s3_e2e_tests -- --nocapture
```

The [Cargo test](../../tests/integration/enterprise_s3_e2e_tests.rs) skips
when the gate is unset. An explicit request fails on missing prerequisites,
missing S3 support or an invalid gate. The [runner](../../tests/integration/enterprise_s3/run.sh)
starts a loopback-only MinIO and generates temporary writer and reader
credentials. PBKFS gets only `ListBucket` and `GetObject`. PostgreSQL uses
private Unix sockets. No external AWS or PostgreSQL settings are inherited.
The test validates the backup modes, WAL modes, codecs and statuses, then
compares the selected mounts with pg_probackup restores, checks remounts
and compares `(key, size, ETag)` inventories. Scratch data is removed on
exit. If a mount or database cannot be stopped, inspect the reported
scratch directory and detach the mount before removing any files.

Set `PBKFS_ENTERPRISE_PROFILE` alongside the gate. Select a single profile
per invocation. Free space checks use decimal GB, excluding build artifacts.

| Profile | Initial rows | Minimum free | Workload |
| --- | ---: | ---: | --- |
| `small` (default) | 300000 | 5 GB | Repeated text, LZ4, all three targets and crash recovery on DELTA. |
| `noise` | 300000 | 5 GB | Random 640-byte payloads, LZ4, same checks. Requires `pgcrypto`. |
| `raw` | 300000 | 5 GB | Random payloads without compression, same checks. Requires `pgcrypto`. |
| `10gb` | 9600000 | 60 GB | Moderately compressible data, DELTA mount, default cache. |
| `100gb` | 96000000 | 600 GB | Same workload with 10 times as many rows. |
| `ram16` | 96000000 | 600 GB | DELTA, 16 GiB RAM budget, full slot occupancy including the prefetch reserve. Requires 32 GiB available memory. |

The large profiles still create all three backups but restore and mount only
DELTA. Allow hours on slower hardware. They omit the separate crash cycle.
The [measurement script](../../tests/integration/enterprise_s3/measure.sh)
prints mount time, elapsed time **from before mount** through the first
point query, aggregate time, GET counts and bytes, and cache statistics.
Save stdout and stderr outside the temporary directory for comparisons.
No network settings are changed. See the latency methodology below for
controlled RTT runs in a separate network namespace.

For exactly 16 GiB of payload, not just occupied slots, run the separate
ignored library test on an otherwise idle host with 32 GiB available:

```bash
cargo test --locked --release --features s3 --lib \
    storage::cache::tests::fill_sixteen_gib_and_evict -- --ignored --exact
```

The manual steps below are for reproducing the fixture or testing an
already prepared repository. They are not prerequisites for the Cargo suite.

## Fixture and reference

Create an isolated UTF-8 cluster with page checksums, archiving to the test
repository, no TCP listeners and a private Unix socket. Create these tables
in the `postgres` database. Use 300000 initial rows for the small fixture.

```sql
CREATE TABLE fact(id int PRIMARY KEY, rev int, payload text) WITH (fillfactor=75);
CREATE TABLE dim(id int PRIMARY KEY REFERENCES fact, label text);
CREATE TABLE small(id int PRIMARY KEY);
INSERT INTO fact SELECT i,0,repeat(md5(i::text),20)
  FROM generate_series(1,300000) i;
INSERT INTO dim VALUES (100,'page'),(10000,'both'),(20000,'delta'),(90000,'full');
INSERT INTO small SELECT generate_series(1,1000);
VACUUM ANALYZE;
```

1. Take a streamed FULL with LZ4 level 1. Use the same codec for both
   incrementals. Wait for each backup to reach `OK`.
2. Set `rev=1` for keys 100 and 10000, delete 120000 through 120009 and
   append 1000 rows with `rev=1`. Truncate `small` and insert 11 through 17.
   Take a PAGE backup using archive WAL, without streaming.
3. Set `rev=2` for 10000 and 20000, append another 1000 rows with `rev=2`
   and insert 21 into `small`. Take a streamed DELTA.
4. Restore each target independently with pg_probackup. For PAGE use
   `--recovery-target=immediate` and promote at the target. An unrestricted
   archive restore can apply later changes from the DELTA workload.
5. Start each restored cluster on a private socket with archiving disabled.
   Keep a fresh English PostgreSQL log as `REF.log`. Capture `point`, `hot`,
   `join`, `copy` and `agg` from the corresponding SQL in the
   [acceptance script](../../tests/integration/enterprise_s3.sh) with
   `psql -XAt -v ON_ERROR_STOP=1`. Save each as `REF.<name>`. Stop the
   reference before running PBKFS. Only copy these outputs and the log, not
   the database, into the test account.

For the larger fixture use 9600000 initial rows. Concatenate ten MD5 strings
of the decimal row ID followed by `:0` through `:9`, then repeat the result
twice. Apply this expression to the appended rows too. Save the output of
[the point queries](../../tests/integration/enterprise_s3_points.sql) as
`REF.client0` through `REF.client3` using `client_id` 0 through 3 and
`rows=9600000` as psql variables. Set `PBKFS_E2E_ENTERPRISE_ROWS=9600000`
for the test to compare four concurrent clients against those files.

## Run

Build with `--features s3`. Set `PBKFS_BIN` to its absolute path and use the
read-only S3 environment. Put the matching PostgreSQL tools, `jq` and
`mountpoint` in `PATH`. Choose an unused port and a new short absolute work
path per run. Replace the example URI, instance, target and reference prefix.

```bash
PBKFS_E2E_ENTERPRISE=1 PGPORT=52904 bash tests/integration/enterprise_s3.sh \
    s3://bucket/repo lab TQEMPK /scratch/REF /scratch/run1
```

The script compares SQL outputs and both recovery log positions, reads
statistics before the update, then checks an update after remount using only
`-D` and `-d`. It rejects `--force` and a changed digest without replacing
the binding. Keep the resulting logs until inspection. Independently compare
sorted `(key, size, ETag)` listings before and after each suite. Do not use
source data or credentials from production.

## Release build results, 2026-12-21

The small fixture used 16 MiB RAM and 64 MiB disk cache, 1 MiB windows and
depth 4. Each target matched the reference SQL, consistency LSN and final
redo LSN. Each used 18 of 18 prefetches. No GET failed. The two positions
were identical for each target. The listing of 905 objects was unchanged.

| Target | Both LSNs | LIST | GET | WAL bytes | Disk hits |
| --- | --- | ---: | ---: | ---: | ---: |
| FULL TQEMPH | `0/110001A0` | 1 | 227 | 16777256 | 5 |
| PAGE TQEMPJ | `0/140000C0` | 3 | 256 | 33554512 | 7 |
| DELTA TQEMPK | `0/160001A0` | 3 | 247 | 16777256 | 6 |

WAL totals include the 40-byte header check per segment. The stats cover
mount through aggregate, not a measurement of time or bytes to first SQL.

### Ten-segment fixture

The initial database was 10057216000 bytes, the final database 10059214848
bytes. The FULL recorded 10073515257 bytes of PGDATA and 3491034550 bytes
of backup data (2.89:1). pg_probackup validated FULL `TQEO2W`, PAGE
`TQEO3G`, DELTA `TQEO3H` and the required DELTA WAL. Both recovery
positions were `2/A40001A0` for the DELTA reference and both PBKFS runs.
The before/after inventory of 1571 keys, sizes and ETags matched.

- With 16 MiB RAM and 64 MiB disk, the five SQL outputs and four batches of
  64 keys matched. All 3202 prefetches were consumed. There were 16 disk
  hits, 4123 GETs, three LISTs and no GET errors through the aggregate.
  An update survived remount. A different identity failed before a binding
  rewrite, including when testing a copy of the original binding.
- With defaults (256 MiB RAM, 1 MiB window, depth 4, no disk), mount through
  first point result took 1.004 seconds in a single run. Three LISTs and
  172 GETs delivered 20229934 bytes of GET bodies: 847134 data, 2605544
  metadata and 16777256 WAL. The final aggregate matched. Through that
  query, 3532 GETs delivered 3403446527 bytes. All 3189 prefetches were
  consumed. This run did not include the four client batches.

These are functional checks on loopback without a cold host cache guarantee,
not performance thresholds. The release binary had SHA-256
`cb1c358b2b40f51df581a85ef50c82ed0859e0ce2ea4260442854427346b250c`.

### Extended qualification, 2026-12-21

The integrated test tree included the open-identity change from `9dc69c0`
and native backup code from `f51dc69`. The stripped release binary used for
Enterprise had SHA-256
`2d58a31257c275ac2681a951a80e16663493241a3f308e865ecb722a15af08cc`.

#### Random payloads and no compression

Use the small fixture with a `bytea` payload, `pgcrypto` and a fresh
`gen_random_bytes(640)` per inserted row, including both append steps.
Use two independent chains: LZ4 level 1 and no compression. The payload is
incompressible, not the entire database: empty space, metadata and repeated
page structures can still compress. Both DELTA targets matched the restore
at `0/160001A0` for both log positions, including SQL comparisons, remount
and cleanup. Each repository retained its 905 keys with unchanged sizes and
ETags. Counts include startup and all reads through the aggregate.

| Codec | FULL data bytes | GETs | Disk hits | Used / scheduled |
| --- | ---: | ---: | ---: | ---: |
| LZ4 | 214459714 | 693 | 96 | 194 / 194 |
| None | 339198601 | 805 | 145 | 301 / 301 |

#### Memory and interruption

The opt-in `storage::cache::tests::fill_sixteen_gib_and_evict` filled
65536 windows of 256 KiB each, including the speculative partition. It
checked the byte count, touched each window and verified LRU eviction on
promotion. Run it separately with at least 32 GiB available. Unlike counting
occupied slots, this test excludes short windows and checks 16 GiB of actual
payload. The sampled process high-water mark was 16824872 KiB.

On a separate mount of the uncompressed chain, verify that disk cache writes
occur, issue a checkpoint, commit an update and stop the isolated database
in immediate mode. Kill only the test FUSE process with SIGKILL. The stale
lock remained, the cache directory was empty and a remount using the same
diff succeeded. PostgreSQL ran automatic recovery (redo ended at `0/17151DA0`)
and the committed value matched. This does not simulate power loss.

#### NFS regression

Under a read-only bind mount in a private mount namespace, compare
`PG_VERSION` and 512 consecutive relation pages against data independently
decoded from the backup records using liblz4. All pages matched. A local
file survived remount with the same store and diff and did not appear on
NFS. The three metadata files and the source `PG_VERSION` retained their
checksums. No database was started on the NFS copy.

#### 100 GB with simulated latency

Use the ten-segment fixture's payload expression with 96 million initial
rows. FULL `TQEQG4` recorded 100512228592 bytes of PGDATA and 34850233034
data bytes. After PAGE `TQEQKG` and DELTA `TQEQKH` the database size was
100497936384 bytes. Validate the chain and restore DELTA with pg_probackup.
Both reference positions were `1A/270001A0`. The aggregate on the restored
database took 78.89 s, excluding restore and startup.

Mount DELTA with defaults, a fresh diff and a fresh process for each row.
Use a private network namespace for both MinIO and the reader. Add half
the target round-trip time in each direction on loopback with netem and
measure the mean of ten pings before each run. Start timing just before
mount. Stop the first timer after the point query. Compare the repeated
point query, JOIN, COPY, four concurrent batches of 64 keys, the aggregate
and both LSNs against the reference. Measure the aggregate separately, using
the difference of S3 counters before and after it. Do not count shutdown,
unmount or cleanup as scan time. Each row is a single run, not a median.

| RTT measured (ms) | Mount (s) | Through first SQL (s) | Scan (s) | Scan GETs | Scan GET bytes |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 0.018 | 0.094 | 1.046 | 96.916 | 80237 | 34732922481 |
| 1.030 | 0.107 | 1.297 | 102.541 | 60255 | 34509179415 |
| 5.022 | 0.175 | 2.102 | 158.940 | 40913 | 34033366618 |
| 10.030 | 0.282 | 3.234 | 270.605 | 36499 | 33859869185 |

Each first answer used 171 GETs for 21685154 bytes (850396 data,
4057502 metadata and 16777256 WAL). All SQL outputs and both log positions
matched. No GET or cache errors were recorded. All four listings matched
the original 7674 keys, sizes and ETags. These measurements do not simulate
bandwidth limits, a cold host page cache or a real WAN.

With `--s3-cache-memory 16GiB`, repeat the scan without added latency and
read the first 2 MiB of distinct 1 GiB relation segments to trigger separate
prefetches. After two such reads, 16384 of 16384 slots were occupied,
including all 16 speculative slots. No fills were pending, SQL and both LSNs
matched and the inventory was unchanged. The first attempt used 3 MiB reads
and stopped at 16383: each new stream also consumed a prediction. No code
change or relaxed assertion was needed. The process peaked at 7790028 KiB;
small exact ranges also occupy a slot. Only the separate full-window test
above demonstrates 16 GiB of cache payload.

#### Native source regression

Both the local and loopback MinIO pg_basebackup suites ran with their gates
enabled on PostgreSQL 17.11, 18.6 and 19.0. All six runs passed. The eleven
open-identity cases passed, including relation cache behavior on reopen and
mutation. The integrated build passed formatting and Clippy with and without
S3. Library, binding, overlay and CLI tests had 295 passes with S3 and 271
without. Ignored cases are not counted as passes.
