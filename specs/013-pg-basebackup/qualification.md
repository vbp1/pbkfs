# Native backup qualification

## Direct plain S3 incremental maps, 2026-12-22

Compared `a36ee43` with parallel reads and cached headers, using the same
PostgreSQL 18.6 plain FULL and one increment, MinIO on loopback, FUSE, Rust
1.100.1, static release builds with `s3` and mimalloc. Both layers passed
`pg_verifybackup` before upload. No `pbkfs-index.json` or compressed cache.
Each layer had 3,973 objects; 2,666 incremental objects included 53 nonempty
maps. This workload stresses object count, not the size of the database.

A separate MinIO trace covered mount through unmount **without** starting
PostgreSQL. Both versions listed the same inventory (eight LIST requests)
and issued the same 11 non-map GETs on every mount. The old version read
2,613 empty headers once and 53 nonempty headers twice on both mounts.
The new version fetched every header exactly once on first mount and none
on remount. Total GETs: 2,730 to 2,677 on first mount and 2,730 to 11 on
remount. The added metadata file occupied 561,540 bytes in this fixture.

A separate compatibility check reused a v5 diff created by the baseline.
A file written through FUSE survived five more mounts (baseline, optimized
cache fill, optimized cache hit, baseline, optimized). Only `owner_pid` and
`last_used_at` changed in the binding; each matched its actual process and
mount window. The old binary ignored the cache and left its SHA-256 intact.

The following are medians of three trials per configuration, alternating
binaries. First mount used a fresh diff; repeat reused it after a clean stop.
The client and server page caches were not flushed. The 4 ms setting used
`netem` on the isolated loopback interface (2 ms each way). Times in seconds
are cumulative from starting PBKFS. Mount readiness was polled via
`/proc/mounts` with a 10 ms sleep. SQL includes startup and WAL replay;
COPY includes the preceding SQL. GETs count PBKFS range requests **through
shutdown**, including further SQL checks, excluding LIST. Values show
baseline to optimized.

| Added RTT | Mount | Mount ready (s) | First SQL (s) | COPY (s) | GETs |
| --- | --- | ---: | ---: | ---: | ---: |
| 0 ms | First | 2.201 → 0.687 | 6.720 → 5.071 | 6.841 → 5.191 | 2,973 → 2,920 |
| 0 ms | Repeat | 2.173 → 0.428 | 3.019 → 1.284 | 3.142 → 1.405 | 2,927 → 204 |
| 4 ms | First | 13.620 → 2.142 | 18.607 → 7.220 | 18.773 → 7.389 | 2,973 → 2,920 |
| 4 ms | Repeat | 13.636 → 0.543 | 14.873 → 1.761 | 15.038 → 1.929 | 2,923 → 204 |

All 24 runs matched the original row, changed and unchanged relation samples,
and the ordered 100,000-row COPY byte for byte. All 12 initial starts replayed
to `0/14000000`. A first mount still needs one GET per incremental object:
concurrency mainly reduces waiting, not transferred bytes. Uncached headers
still need GETs if a layer exceeds the metadata budget. These results are not
measurements on AWS or a rerun of the 1 TB workload.

After rebasing onto `e2fcfbf`, a fresh FULL and increment reproduced the
mount-only MinIO counts against that revision: 2,730 to 2,677 GETs on
first mount and 2,730 to 11 on remount, with eight LISTs in each case.
The five-mount compatibility check also passed. The latency table above
is from the original comparison against `a36ee43`.

## Local seek indexes on S3, 2026-12-21

PostgreSQL 18.6, loopback MinIO, direct FULL with fetched WAL, 700,000 rows
(112 MiB relation). MinIO traced archive GETs separately during mount and
when reading the relation's last 8 KiB. Each page was compared with the
original relation after a checkpoint. The first mount used a 16 MiB limit
and waited two seconds before reading. Four subsequent mounts reused the
same diff: first and second reads with 16 MiB, option omitted with a dangling
symlink in place of the seek file, and original seek file restored with the
limit reduced to 1 MiB. The first read after remount used the seek index
but had no cached ranges. The next remount reused the saved ranges.

| Format | First scan GETs | Seek file (bytes) | Page GETs at 16 MiB | Warm ranges | Option omitted | Reduced to 1 MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| gzip | 23 | 174513 | 1 | 0 | 20 | 1 |
| LZ4 | 37 | 324313 | 1 | 0 | 32 | 1 |
| Zstandard | 21 | 2226924 | 2 | 0 | 19 | 19 |

All 15 pages matched. Each remount fetched the manifest and no archive bytes
before the page read. The reduced limit retained the gzip and LZ4 seek files
but removed the oversized Zstandard index. These are request counts for one
layout, not measurements of mount latency or AWS performance.

A separate first-mount test used a 21,558,938-byte Zstandard archive, a
fresh diff per run and the same release executable. Time `mount --wait`
through successful exit, excluding a one-second wait after readiness, a
byte-checked read and unmount. Alternate a 16 MiB budget and no option.
After one warmup pair, ten pairs gave medians of 201.0 ms without the option
and 207.2 ms with it (+3.1%). Median paired overhead was 3.3%; 3 pairs
exceeded 5% (maximum 11.8%). Each mount fetched 21 archive ranges, with
no extra GETs for the worker. Index files varied in size; readiness does
not imply full index coverage. These are loopback measurements, not SQL
startup times or a latency guarantee.

[Restart tests](../../tests/unit/pg_seek_tests.rs) disallow reads from byte
zero, check continuous coverage after the first point and verify rejection
of changed, truncated and misplaced records. [Queue tests](../../tests/unit/pg_seek_queue_tests.rs)
check activation and overflow accounting. [Data cache tests](../../tests/unit/pg_s3_cache_tests.rs)
check LRU eviction and payload corruption.

## Compressed S3 reads, 2026-12-21

The `f51dc69` S3 suite used a 1 MiB chain limit with streamed WAL in each compressed
format, both with and without an index. With fetched WAL it omits the option
and checks for the absence of prefix files. The direct gzip case corrupts
one metadata cache, expects rejection without any writes, deletes that cache
and verifies reconstruction and the previous SQL update. The [unit tests](../../tests/unit/pg_s3_cache_tests.rs)
cover exact metadata ranges, checksums, sharing the budget, partial chunks,
shrinking, unexpected files, quota errors and failed cache removal.

A separate PostgreSQL 18.6 / loopback MinIO run used a direct gzip FULL
with fetched WAL. The table held 700,000 rows (112 MiB), larger than the
64 MiB decoded cache. MinIO traced GETs during each mount and the subsequent
read of the last 8 KiB. Each read matched the separately unpacked table.
The archive was 23,938,076 bytes. Counts below exclude LIST and the one
manifest GET per mount.

| Mount | Compressed cache limit | Archive GETs to mount | Archive GETs to read | Prefix file bytes after unmount |
| --- | --- | ---: | ---: | ---: |
| First scan | 64 MiB | 23 | 0 | 0 |
| Remount, populate prefix | 64 MiB | 0 | 20 | 20,972,192 |
| Reuse prefix | 64 MiB | 0 | 0 | 20,972,192 |
| Shrink | 1 MiB | 0 | 20 | 1,048,576 |
| Disabled | omitted | 0 | 20 | 1,048,576 |

The first scan left the requested page in RAM. The next mount reused
validation metadata but had to fill the disk cache on demand. Disabling
it did not remove existing files. Adding an unrelated v1 prefix then
caused two consecutive mount failures with unchanged diff file hashes.
On a separate 8 MiB tmpfs, a real ENOSPC during prefix writes produced a
warning, released all prefixes and returned the correct page. These are
single runs on MinIO, not AWS latency or throughput estimates.

## Read-only S3 regression suite, 2026-12-21

The [S3 suite](../../tests/integration/native_pg/archive.rs) runs each
format and WAL mode twice: direct reads of the original backup and reads
with a publisher-supplied v1 index. Only the fixture administrator writes
to MinIO. The mount user has `ListBucket` and `GetObject` only. Direct
plain tests change a relation byte without changing its length, key or
manifest and check that the old diff cannot be reused. Direct tar tests
reject a log path collision and corrupt cache, then delete the cache and
check its reconstruction and the previously written SQL sample.

The PostgreSQL 18.6 MinIO run passed both modes across all five formats
and both WAL modes. The local suite also passed with S3 compiled in.
These checks cover MinIO on loopback, not AWS.

## Rust integration tests, 2026-12-21

Run the [two opt-in Cargo targets](../../README.md#real-pg_basebackup-tests)
separately. Each owns its child processes, starts PostgreSQL on a private
Unix socket, compares the mounted tree with PostgreSQL tools and checks
that no mounts or children remain. The S3 target starts MinIO on loopback
and tests a different incremental at the same URI without changing the
endpoint or credentials. It checks the object contents after each phase.

On Linux x86-64 offload, Cargo built the targets with Rust 1.85.1. The
default (gates unset) and invalid-configuration checks ran through Cargo.
The real runs used the resulting optimized test executables and matching
`pbkfs` in private PID, mount and network namespaces without Python.
`POSTGRES_BIN_DIR=/no/such/bin` and explicitly requesting S3 without the
feature both failed as expected. Interrupting a PostgreSQL 17 run during
a mount returned an error and left no processes, mounts or temporary tree.

| PostgreSQL | Local suite | MinIO: plain and four tar formats, two WAL modes each |
| --- | --- | --- |
| 17.11 | Passed, 210,000 rows | 10/10 |
| 18.6 | Passed, 1,000,000 rows | 10/10 |
| 19.0 | Passed, 210,000 rows | 10/10 |

All 30 MinIO cases matched the reference and rejected the substituted
backup on remount. The clients used MinIO RELEASE.2025-09-07T16-13-09Z
and mc RELEASE.2025-08-13T08-35-41Z. No AWS account was used.

The PostgreSQL 18.6 local run used the default feature set without S3 and
`PBKFS_E2E_LARGE=1`. Both explicit and discovered chains matched 997 files
on one timeline and 1,000 across promotion. Both recovery comparisons
matched all 20,348,894 COPY bytes. The filesystem did not support FICLONE,
so no optional clone timings were collected.

## Automatic chain selection, 2026-12-21

On offload, four real FUSE runs used PostgreSQL 18.6 and the same Rust 1.85.1
debug binary with `s3` enabled. The plain promotion
case mounted FULL → I1 → I2 both explicitly and via I2 plus `--backup-root`.
Both mounts matched `pg_combinebackup` (999 files, 325,848,262 bytes, excluding
the generated manifest). The discovered binding contained the ordered chain.
Repeating the command worked. A different tip, missing parent or ambiguous
parent failed without changing the diff.

The archive and S3 cases covered local Zstandard, MinIO plain and MinIO
Zstandard. They used explicit selection for fetched WAL and discovery for
streamed WAL. Comparison with the reference, WAL recovery, SQL, writes,
restart, remount and unchanged source content passed. Nested S3 manifest
keys were tested separately in a unit test. AWS S3 and other PostgreSQL
versions were not part of this discovery run.

## PostgreSQL 17–19, 2026-12-21

Linux x86-64, Rust 1.85.1 release build, real FUSE on offload. Each run used
one PostgreSQL distribution for the server and all utilities. With its `bin`
first in `PATH`, follow the [prerequisites](acceptance.md) and run this command
for the matching major (17, 18 or 19):

```bash
PBKFS_E2E_PG_MAJOR=17 PBKFS_E2E_PG_BASEBACKUP=1 cargo test --release --test integration_pg_basebackup_e2e_tests -- --nocapture
```

The test verified FULL → I1 → I2 with `pg_verifybackup` and compared mounted
files against FULL and `pg_combinebackup`, excluding the generated manifest.
The server replayed a WAL-only update. Recovery LSN, SQL and ordered COPY
matched the reference. Local changes survived restart, remount and worker
termination. Input paths, metadata and SHA-256 sums remained unchanged.

| PostgreSQL | FULL files | Combined files | Combined bytes | Input entries |
|---|---:|---:|---:|---:|
| 17.11 | 997 | 994 | 325247942 | 4064 |
| 18.6 | 999 | 996 | 325847601 | 4072 |
| 19.0 | 1000 | 997 | 326041539 | 4076 |

Each fixture had 210,000 bulk rows and data checksums enabled. The control file
layout was checked against real `initdb` clusters and `catalog/pg_control.h`,
`catalog/catversion.h` and `access/xlog_internal.h` at `REL_17_11`, `REL_18_6`
and `REL_19_0`. The tests do not qualify other architectures or build geometries.
No change to on-disk PBKFS formats is required.

## Timeline changes between layers

The same test also exercises a promotion between FULL and I1.
The standby starts before FULL and replays its end LSN before promotion.
I1 and I2 are taken on timeline 2. The test asserts the parent label and
compares the mounted files with the matching `pg_combinebackup` output.
Missing history and a branch before the end of FULL must leave the diff intact.

| PostgreSQL | Combined files | Combined bytes | Unchanged input entries |
|---|---:|---:|---:|
| 17.11 | 997 | 325248603 | 4070 |
| 18.6 | 999 | 325848262 | 4078 |
| 19.0 | 1000 | 326042200 | 4082 |

All three promoted runs and all three single-timeline runs passed, including
SQL, COPY, restart, remount and worker termination. A separate offload experiment
on each version used a second streaming standby to take I2 on timeline 3.
After recovery on the mount, count and sum matched 5000 and 12502491.
Changing only the promotion reason in the intermediate history caused rejection
before writing to an empty diff. The committed unit test covers this case,
conflicting switchpoints, missing histories, skipped IDs and WAL boundaries.
PostgreSQL's `writeTimeLineHistory` copies the parent bytes and appends a newline
before the next record. Keep those bytes intact. Identical histories, LSNs and
system identifiers cannot distinguish two independently diverged data sets.

## Point-in-time recovery before a previous fork

On 17.11, 18.6 and 19.0, restore the same FULL first to a late restore point,
then to an earlier one with `recovery_target_timeline=latest` and the later
history in the archive. The second recovery produced timeline 3 with decreasing
switch LSNs. A fresh FULL passed `pg_verifybackup` and booted on PBKFS with
one row (sum 1), not the two rows (sum 3) at the later point. The unit test
also rejects a parent whose WAL extends one byte beyond the earlier fork.

## External targets in one mount

The local Cargo suite includes [external targets](../../tests/integration/native_pg/archive.rs) with a pre-existing tablespace.

The test passed on 17.11, 18.6 and 19.0. FULL and I1 used distinct external
tablespace directories. Every reference file except the generated manifest
matched `pg_combinebackup -T` through the logical PGDATA paths. After moving
WAL separately, both layers passed `pg_verifybackup` and the mounted WAL
matched the original reference. Only relative links inside the mount were
returned. A diff under the tablespace and unapproved external configuration
files were rejected before writes.

After WAL recovery, SQL returned 5000 rows (sum 12502497). After INSERT,
UPDATE, CHECKPOINT, ALTER SYSTEM and remount using only the bound diff,
SQL returned 5001 rows (sum 12512499) and `work_mem` was 13 MB. Cleanup left
the input trees, link targets, metadata and file hashes intact. A unit test
checks manifests listing internal aliases, including a file link below a
directory link. `CREATE TABLESPACE` runs only on the source cluster before
FULL. The mount does not support creating or replaying new tablespace links.

## PostgreSQL tar directories

The local Cargo suite exercises both WAL layouts for each archive format.

On PostgreSQL 17.11, 18.6 and 19.0, FULL with streamed WAL and both I1
variants (`-Xs` and `-Xfetch`) matched the separately unpacked and combined
reference, including tablespace content. The generated manifest and consumed
tablespace map are not PGDATA files. Both servers completed WAL recovery.
SQL, writes, restart, remount, cleanup, unchanged source hashes and rejection
of a corrupt header before modifying the diff passed for each major version.

The Rust reference extractor uses `flate2`, `lz4_flex` and `zstd` without
the PBKFS backup reader. All twelve major/format combinations passed both
WAL layouts, including rejection of a compressed archive shortened by one
byte before changing the diff. Unit tests also exercised cache eviction,
backward reads and truncated frames. Static review found no P0/P1 issues.
