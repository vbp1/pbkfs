# PostgreSQL 18 plain backup acceptance

Tested the source through `cabb8ea` on 2026-12-21 on Linux x86-64 offload,
Rust 1.85.1, release profile, PostgreSQL 18.6, real FUSE. Run as a non-root
user with read/write access to `/dev/fuse`, PostgreSQL 18 tools, Python 3.9+
and fusermount3 in PATH. Use an isolated host with room for several copies of
the test data in TMPDIR. From the repository root after a release build:

```bash
PBKFS_BIN="$PWD/target/release/pbkfs" bash tests/integration/pg_basebackup_e2e.sh
PBKFS_BIN="$PWD/target/release/pbkfs" bash tests/integration/pg_basebackup_e2e.sh --large
```

The [test](../../tests/integration/pg_basebackup_e2e.py) creates private
clusters and sockets, generates FULL → I1 → I2 and a different cluster, and
runs pg_verifybackup. Exit 77 means the FUSE prerequisites are missing, not
a pass. Both fixture sizes passed. The large case updates rows on opposite
sides of the 1 GiB relation segment boundary.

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

On isolated loopback MinIO RELEASE.2025-09-07T16-13-09Z, run
`tests/integration/pg_tar_e2e.py` with `--s3` and either `--plain`, no
additional arguments (tar), `gzip`, `lz4` or `zstd`. Use a release binary
built with `--features s3`, `/minio`, `/mc`, matching PostgreSQL tools and
FUSE. The client does not use either test executable.

PostgreSQL 18.6 passed all five variants with both fetched and streamed WAL,
including byte comparison, existing tablespace, SQL, writes, file modes,
remount, rejection of a changed URI or index and unchanged S3 contents.
Before the file-mode fix, 17.11 passed tar and Zstandard and 19.0 passed tar
and LZ4. A concurrent run hit the process limit on PostgreSQL startup; the
isolated repeat passed. The HTTP tests check connection reuse and reject
malformed responses. This does not qualify AWS, credential rotation, TLS
deployment or performance relative to the Enterprise research prototype.

## Limits

The final external filesystem review confirmed the fix for a failed length
marker followed by PATCH removal. The bind-mount alias regression passed in a
private namespace, but the external follow-up review of binding and CLI did not
return a report. Recheck before release. A process crash during a multi-file
relation rename requires a consistent saved diff or a fresh one; the test
checks refusal with a leftover staging directory, not power-loss durability.
