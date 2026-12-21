# Native backup qualification

## Automatic chain selection, 2026-12-21

On offload, four real FUSE runs used PostgreSQL 18.6 and the same Rust 1.85.1
debug binary with `s3` enabled. The plain `pg_basebackup_e2e.py` promotion
case mounted FULL → I1 → I2 both explicitly and via I2 plus `--backup-root`.
Both mounts matched `pg_combinebackup` (999 files, 325,848,262 bytes, excluding
the generated manifest). The discovered binding contained the ordered chain.
Repeating the command worked. A different tip, missing parent or ambiguous
parent failed without changing the diff.

The `pg_tar_e2e.py` cases covered local Zstandard, MinIO plain and MinIO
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
PBKFS_BIN="$PWD/target/release/pbkfs" bash tests/integration/pg_basebackup_e2e.sh --major 17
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

Run the same test with `--promote` (for example, `--major 19 --promote`).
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

Use a disposable Linux environment with real FUSE, Python 3, a non-root user
and the matching PostgreSQL tools first in `PATH`:

```bash
PBKFS_BIN="$PWD/target/release/pbkfs" bash tests/integration/pg_external_e2e.sh
```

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

With the same prerequisites as the external-target test, run:

```bash
PBKFS_BIN="$PWD/target/release/pbkfs" python3 -IB tests/integration/pg_tar_e2e.py
```

On PostgreSQL 17.11, 18.6 and 19.0, FULL with streamed WAL and both I1
variants (`-Xs` and `-Xfetch`) matched the separately unpacked and combined
reference, including tablespace content. The generated manifest and consumed
tablespace map are not PGDATA files. Both servers completed WAL recovery.
SQL, writes, restart, remount, cleanup, unchanged source hashes and rejection
of a corrupt header before modifying the diff passed for each major version.

Repeat the command with `gzip`, `lz4` or `zstd` as its final argument. The
reference extractor needs Python gzip and the system `liblz4.so.1` and
`libzstd.so.1` libraries. All twelve major/format combinations passed both
WAL layouts, including rejection of a compressed archive shortened by one
byte before changing the diff. Unit tests also exercised cache eviction,
backward reads and truncated frames. Static review found no P0/P1 issues.
