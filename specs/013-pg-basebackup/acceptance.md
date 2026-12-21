# Native PostgreSQL backup acceptance

See [version, timeline, tablespace and archive qualification](qualification.md),
[MinIO and transport measurements](#optional-s3-transport) and
[nonstandard builds](#nonstandard-geometry).

## PostgreSQL 18 plain backup baseline

Tested the source through `cabb8ea` on 2026-12-21 on Linux x86-64 offload,
Rust 1.85.1, release profile, PostgreSQL 18.6, real FUSE. Run as a non-root
user with [the real test prerequisites](../../README.md#real-pg_basebackup-tests).
The Rust suite runs both a single timeline and a promoted replica, then
external targets and all local archive variants. `PBKFS_E2E_PG_MAJOR`
optionally pins the expected major (otherwise detected from `postgres`).
`PBKFS_E2E_LARGE=1` selects one million rows instead of 210,000 for the
plain chains and requires the default 8 KiB pages and 1 GiB segments:

```bash
PBKFS_E2E_PG_BASEBACKUP=1 cargo test --release --test integration_pg_basebackup_e2e_tests -- --nocapture
PBKFS_E2E_LARGE=1 PBKFS_E2E_PG_BASEBACKUP=1 cargo test --release --test integration_pg_basebackup_e2e_tests -- --nocapture
```

The [test](../../tests/integration/native_pg/plain.rs) creates private
clusters and sockets, generates FULL → I1 → I2 and a different cluster, and
runs pg_verifybackup. Both fixture sizes passed in the baseline. The large
case updates rows on opposite sides of the 1 GiB relation segment boundary.
See the [Rust test results](qualification.md#rust-integration-tests-2026-12-21)
for the subsequent Cargo migration.

## Correctness

- Mounted FULL matched 999 / 1,000 files (small / large). The chain matched
  all 996 / 997 files of pg_combinebackup, 325,847,601 / 1,250,658,865 bytes.
  Excluded only the generated manifest; compared PBKFS control files against
  their diff counterparts. A separate four-increment reader comparison matched
  974 files, including a run with `-R` and `--manifest-checksums=NONE`.
- WAL replay, recovery LSN, joins, aggregates, changed and dropped tables and
  ordered COPY agreed. Large case: replay `0/8B000000`; 40,000 COPY rows,
  20,348,894 bytes; SHA-256 `752fc8e1c2aad02efbbd0d4b9f4dfe2d722f71f25411fa0685640e164ceca84d`.
- Both CLI modes, stat, single ownership, unmount, restart and source-free
  remount passed. The local change 456 and the new table survived restart.
  After an immediate server stop and SIGKILL of the console worker, automatic
  recovery returned 789 and the same table. Input paths, metadata and file
  hashes were unchanged across 4,072 / 4,075 entries.
- Rejected missing parents, wrong clusters, malformed headers, CRC errors,
  missing WAL, future binding versions, different bound chains, stale-lock
  mismatches and an interrupted rename directory. The negative tests compare
  diff snapshots before and after rejection. A truncated page failed on read.
- Targeted Rust checks: 26 native, 5 namespace, 90 overlay, 47 delta, 9 delta
  recovery, 10 open identity, 7 performance smoke, 10 binding, 4 cleanup,
  34 CLI contract (including the separate user/mount namespace test), 19
  PostgreSQL mount (including the separate real catalog test). The existing
  real pg_probackup 2.5.15 / PostgreSQL 15.15 test passed for both FULL and
  DELTA against ordinary restore. Formatting and all-target, all-feature
  Clippy with warnings denied passed. This was not an unfiltered test run.

## Latency

One warm-cache run per fixture in tmpfs. Milliseconds from before preparation;
`key` includes setup, recovery and one point query. The last column includes
that query and ordered COPY. Verification was separate (231.6 / 531.9 ms).

| Bulk rows | Method | Prepare | Start | Through key | Through key and COPY |
| ---: | --- | ---: | ---: | ---: | ---: |
| 210,000 | pg_combinebackup | 365.3 | 52.7 | 432.5 | 547.6 |
| 210,000 | PBKFS | 67.0 | 448.6 | 544.2 | 709.6 |
| 1,000,000 | pg_combinebackup | 1267.0 | 53.0 | 1334.4 | 1450.3 |
| 1,000,000 | PBKFS | 67.1 | 436.2 | 531.2 | 696.5 |

The large fixture benefited from avoiding a complete copy. On the smaller one
startup through FUSE outweighed that saving. `FICLONE` returned `EOPNOTSUPP`;
there is no clone measurement. The legacy 8-thread, 64-block smoke check took
8 ms both before and after extraction. This is not a throughput guarantee.

## Optional S3 transport

The S3 test runs plain, tar, gzip, LZ4 and Zstandard on loopback (tested
with MinIO RELEASE.2025-09-07T16-13-09Z). `minio` and `mc` are test-only
tools. Each case uses fresh storage and generated credentials.

```bash
PBKFS_E2E_S3=1 cargo test --release --features s3 --test integration_pg_basebackup_s3_e2e_tests -- --nocapture
```

PostgreSQL 17.11, 18.6 and 19.0 passed all five variants with both fetched
and streamed WAL, including byte comparison, an existing tablespace, SQL,
writes, file modes, remount, rejection of a changed URI or index and
unchanged S3 contents. The [qualification report](qualification.md) lists
the tested versions. The HTTP tests check connection reuse and reject
malformed responses. This does not qualify AWS, credential rotation, TLS
deployment or end-to-end performance against Enterprise.

### S3 transport comparison

A separate loopback MinIO run read the same 64 MiB object sequentially
through the shared client and the Enterprise prototype (`client.rs` SHA-256
`239dac1128d8adda42c6f41cbedf5c8282bccfc218f1cae2e9a8547f2ccfabec`).
Seven passes per client per range size, alternating order. Each timed pass
included byte comparison against the in-memory original. Median milliseconds:

| Range | Shared | Enterprise |
| --- | ---: | ---: |
| 256 KiB | 347.192 | 355.305 |
| 1 MiB | 119.879 | 121.315 |
| 4 MiB | 75.347 | 76.103 |

The small differences do not establish a throughput advantage. This omits
index generation, FUSE, decompression, PostgreSQL and WAN latency.

## Nonstandard geometry

PostgreSQL 18.6 on x86-64, plain FULL → I1 → I2. The custom builds used
128 pages per relation segment and matched the WAL page to the data page.
The middle row is the standard build. For a matching custom server and
tools, set `PBKFS_E2E_BLOCK_KIB` (expected page size, default 8) and
`PBKFS_E2E_WAL_MIB` (initdb WAL segment size, default 16).

| Data / WAL page (KiB) | Relation segment (pages) | WAL segment (MiB) | FULL files | Combined files | Unchanged source entries |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 4 | 128 | 4 | 1123 | 1119 | 4449 |
| 8 | 131072 | 16 | 999 | 996 | 4072 |
| 16 | 128 | 32 | 1123 | 1119 | 4437 |

All three matched the original FULL and `pg_combinebackup` byte for byte
except the manifest. SQL, COPY, exact one-page relation length, restart,
remount, recovery after interruption and source SHA-256 checks passed.
The geometry changes passed rustfmt, Clippy with warnings denied (with and
without S3), and 224 targeted tests: 74 native, 4 transport, 90 Overlay,
21 binding and 35 CLI, including the separately isolated bind mount test.
Unit tests cover WAL naming across 4 GiB, partial slots, a detached handle,
empty and nonempty legacy whole-file diffs, retry after failed marker
publication, rollback of an overlapping PATCH-to-FULL write and a failed
extension followed by a sparse write. Denied whole-file replacement preserved
prior data with a read-only file or an unreadable parent directory. Reverting
one byte on a legacy page left the FULL file at header size. A Linux memfd
seal forced a FULL_REF write to fail after a FULL write; the relation was
readable on reopen. For synthetic 2 KiB pages, sealed memfd patch files
reproduced the two in-place truncate failures before the fix. Staging now
rejects the symlink to the memfd before replacement. The original bytes
survive, and retrying with a regular file then regrowing returns zeros.
A separate child process limited file size to force EFBIG during preparation
of the boundary page, then verified the original data, retried and checked
that PATCH, PATCH_LZ4 and FULL slots survived the shrink and regrowth.
Child processes also checked whole-file replacement with umask 0177 and
reopening after EMFILE with only two free descriptors. With RLIMIT_FSIZE set
to 12,289 bytes, a one-byte write into the second FULL page followed by
EFBIG preserved both original pages on rollback, including the untouched
first byte. A diff root of 4,042 bytes remained usable after a replacement
failed because a staging path was too long. Another rollback test checked
allocation on a sparse file. These checks do not simulate a full
disk or a second error during rollback. The runs do not cover every accepted
dimension, mismatched data and WAL page sizes, or power failure.

## Limits

The final external filesystem review confirmed the fix for a failed length
marker followed by PATCH removal. The bind-mount alias regression passed in a
private namespace, but the external follow-up review of binding and CLI did not
return a report. Recheck before release. If an interrupted relation rename,
whole-file replacement or partial-block truncate leaves a staging directory,
restore a consistent saved diff or start with a fresh one. The test checks
refusal with a leftover staging directory, not power-loss durability.
