# Mount native PostgreSQL backups in PBKFS

Branch: `feat/pg-basebackup`, branched from `main` at `8ff4750c938f906efc07df83fe88e7705722ec5e` (0.2.5).

See [acceptance results](acceptance.md) for test coverage, measured timings and release limitations. The implementation and documentation are complete for the scope below; publication is a separate decision.

## Goal and accepted scope

Mount an existing local PostgreSQL 17, 18 or 19 plain or tar FULL, optionally followed by one or more incremental backups, as writable PGDATA without running pg_probackup, combining the chain on disk or modifying any input. Allow promotions between layers with consistent history files. Use one timeline per layer, 8192-byte blocks, standard 1 GiB segments, consistent data checksums and the WAL supplied by the final backup. Do not infer the parent from directory names. Expose existing tablespaces and external WAL as relative links inside one mount. Exclude CREATE TABLESPACE on the mount, including replay of that operation. Require explicit authorization for additional external targets, bind all external paths in v4 and keep local writes in one diff. Index PostgreSQL tar headers without extracting payloads. Use a shared bounded cache for compressed layers and range reads for S3. Qualify nonstandard geometry separately.

The first mount accepts repeated `--pg-basebackup` paths from oldest to newest instead of `--pbk-store`, `--instance` and `--backup-id`. The target and diff options stay unchanged. On reuse, require the same source identity. Validate structure and chain membership every time; run full data verification separately with the matching pg_verifybackup. Use trusted, previously verified immutable inputs. Never treat a successful mount as a data integrity check.

The separate experiment in the primary checkout (`specs/research/pg-basebackup-experiment/report.md`, `src/experiment.sh 1000000` via bash on offload) checked all bytes of 997 files against pg_combinebackup on 18.6, excluding the generated manifest, plus WAL recovery and SQL. First result on the larger fixture: 638 ms vs 3914 ms, warm caches. The experiment's in-memory namespace did not support remount; do not import that write layer.

## 1. Establish the compatibility baseline

- Pin source and compiler using the branch, Cargo.lock and rust-toolchain.toml. Keep build and test work on the offload host, isolated from ongoing measurements. Use separate matching PostgreSQL images for isolated synthetic chains. See [version qualification](qualification.md). Do not reuse a running database or write into an existing backup store.
- Capture the release profile `unit_fs_overlay_tests` and `integration_mount_perf_tests` before changes. The latter is a smoke check, not a throughput benchmark. Preserve the source input hashes and output in `logs/`. Compare identical workloads after extraction. Require the real pg_probackup e2e separately for the completed adapter.
- Characterize the current FUSE projection via `tests/unit/backup_namespace_tests.rs` before moving it: metadata-only empty relations, obsolete relations and forks, top-layer WAL, hidden database_map, diff precedence and whiteouts. Instantiate the existing FUSE adapter without requiring a kernel mount for this unit check.

## 2. Extract the immutable source incrementally

1. Move the pg_probackup namespace rules from `src/fs/fuse.rs` to a private source view under `src/fs/overlay/`. Directory enumeration contributes logical child names. Lookup distinguishes existing backed entries, metadata-only relations, missing files and errors. Keep whiteouts, local filenames, inode allocation, synthetic WAL state and directory locking in FUSE. Preserve public Overlay constructors and existing mount behavior.
2. Separate source length from effective length: `Overlay::logical_len`, `unmarked_datafile_len` and `datafile_logical_len` must still respect diff-only files, local extension and truncate markers under the same locks. Never report a physical page stream length as the restored file length.
3. Route immutable range reads and page reads through the same source, including partial writes, patch dictionaries, copy-up, sparse holes, and `overlay/detached.rs`. Keep the mapped batch optimization for pg_probackup. The source owns page maps, decompression and lower-layer cache identity; Overlay owns modified pages, bitmaps, locking, truncate barriers and durability. Keep the fast path free of per-page dynamic dispatch and repeated metadata I/O.
4. Audit all direct uses of layer roots and raw paths in FUSE, including handles and WAL. Preserve the old format's behavior. The native adapter must not open an incremental container as a regular file, materialize an entire relation for a range read or substitute a zero for an I/O error. Require fallible lookup and length handling through the FUSE reply before enabling the native CLI.

## Delivery gates

- Parse `PG_VERSION`, `global/pg_control` (including CRC), manifest v2 and `backup_label`. Check the system identifier, timeline and parent start LSN. Reject unsupported inputs before touching the diff, worker files, stale locks or dirty markers. No `--force` override of source validation.
- Use the final namespace only. Translate `INCREMENTAL.` in eligible directories, strip the two incremental parent lines from the final label, omit the input manifest. Validate header length, alignment, strict block ordering, file size and full-file ancestry. Match upstream latest-limit reconstruction, not the minimum limit across the history. Separate missing, EOF, structural zero and failed read. Differential-test against pg_combinebackup, including truncation, re-growth, VM, empty maps and segment boundaries.
- Add a versioned source binding to `src/binding/` after reviewing `ARCHITECTURE.md`. Preserve pg_probackup v1/v2 reads and write behavior. Reject mismatched sources and unknown versions before mutations. Test interruption, older readers, recovery, remount and single ownership. No delta slot format change planned.
- Wire both CLI modes, cleanup, unmount, stat and diagnostics. Exercise real mounted PG18 SQL, COPY, restart, unmount/remount, crash recovery, unchanged input hashes and the separate existing pg_probackup e2e. Any unexplained byte discrepancy blocks delivery. Compare key and table retrieval with normal combine and reflinks where supported; measure verification separately. Update README.md and ARCHITECTURE.md with the binding change. No publication or release without separate approval.
