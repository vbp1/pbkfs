# pbkfs utility scripts (`utils/`)

This directory contains small helper tools used during development and
debugging of pbkfs. They are not part of the public CLI surface, but can
be handy when investigating issues with mounted backups or delta storage.

## `compare_trees.sh`

Compares two directory trees for structural and content differences.
Primarily used to validate that a pbkfs-mounted backup matches a
`pg_probackup restore` of the same backup.

- **What it does**
  - Lists all paths under each directory (files and subdirectories).
  - Reports entries that exist only in the first or only in the second tree.
  - For files present in both trees:
    - compares file types (regular file, directory, symlink, …),
    - for regular files, compares contents byte-by-byte via `cmp`.

- **Usage**

  ```bash
  utils/compare_trees.sh DIR1 DIR2
  ```

  Example to compare a pbkfs mount with a `pg_probackup restore`:

  ```bash
  utils/compare_trees.sh postgres/pbk_target postgres/pbk_restore
  ```

  The script exits with a non-zero status if arguments are invalid; it
  prints differences but does not change any data.

## `analyze_pg_delta.py`

Analyzes per-page differences between a base PostgreSQL relation file and
its pbkfs delta representation (`.patch` / `.full`) in the diff directory.
This is useful when investigating why a particular relation produces a
large `.full` file or many FULLREF slots.

- **What it does**
  - Reads every 8 KiB page from the base relation file.
  - Reconstructs the current logical page by applying:
    - `PATCH` slots from the `.patch` file, or
    - `FULLREF` slots referencing pages in the `.full` file.
  - For each page, computes:
    - `diff_bytes`: how many bytes differ from the base page,
    - `patch_len`: the size of the patch payload that would be needed
      (Σ(4 + segment_len) over contiguous diff segments),
    - `segments`: number of contiguous diff segments,
    - `kind`: 0 = empty, 1 = PATCH, 2 = FULLREF.
  - Validates the pbkfs invariant:
    - pages stored as FULLREF must have `patch_len` greater than the
      maximum payload size (`PATCH_SLOT_SIZE - 8`, i.e. 504 bytes).
  - Prints percentile statistics (70/80/90/95) for `diff_bytes` and
    `patch_len`, and separate stats for FULLREF pages only.

- **Usage**

  ```bash
  utils/analyze_pg_delta.py \
      --base  postgres/pbk_restore/base/16389/16402 \
      --patch postgres/pbk_diff/data/base/16389/16402.patch \
      --full  postgres/pbk_diff/data/base/16389/16402.full
  ```

  You can point it at any relation, as long as:

  - `--base` points to the restored relation file (e.g. from
    `pg_probackup restore`),
  - `--patch` / `--full` point to the corresponding delta files in the
    pbkfs diff directory (usually under `.../pbk_diff/data/...`).

  The script does **not** modify any files; it only reads them and prints
  summary statistics and potential invariant violations.

## `pgtest.sh`

Runs a quick pgbench smoke test against a `pbkfs mount` created from an
existing `pg_probackup` store under this repo (by default
`postgres/pbk_store`). Useful for local debugging of mount correctness
and performance regressions.

- **Usage**

  ```bash
  PBK_INSTANCE=main-checksums PBK_BACKUP_ID=T6ZTYL \
    POSTGRES_BIN_DIR=$HOME/postgres_bin/bin \
    ./utils/pgtest.sh
  ```

- **Environment**
  - Required: `PBK_INSTANCE`, `PBK_BACKUP_ID`
  - Optional:
    - `POSTGRES_BIN_DIR` (added to `PATH`, must contain `pg_ctl`, `psql`, `pgbench`)
    - `PBK_STORE_REL`, `PBK_TARGET_REL`, `PBK_DIFF_REL` (defaults: `postgres/pbk_store`, `postgres/pbk_target`, `postgres/pbk_diff`)
    - `PBKFS_LOG` (default: `/tmp/pbkfs_debug.log`)
    - `PBK_MOUNT_TIMEOUT_SECS` (default: `30`)

## Real PostgreSQL e2e Cargo test

`integration_real_postgres_e2e_tests` is a gated Cargo test that uses a
real `pg_probackup` catalog and real PostgreSQL binaries. It is disabled
by default so regular `cargo test` does not depend on host-local backup
data, FUSE, or PostgreSQL tooling. With the local `postgres/pbk_store`
fixtures it runs both `main/T68JRR` and `main-checksums/T6ZTYL`; set
`PBKFS_E2E_INSTANCE` and `PBKFS_E2E_BACKUP_ID` together to run only one
scenario.

Example:

```bash
PBKFS_E2E_REAL_PG=1 \
POSTGRES_BIN_DIR="$HOME/postgres_bin/bin" \
PG_PROBACKUP_BIN="$HOME/pg_probackup/bin/pg_probackup" \
PBKFS_E2E_STORE=postgres/pbk_store \
cargo test --test integration_real_postgres_e2e_tests -- --nocapture
```

The test mounts the chosen backup with `pbkfs`, starts PostgreSQL on the
mountpoint, restores the same backup with `pg_probackup restore`, starts
PostgreSQL on the restored data directory, and compares deterministic
`SELECT` results from both instances.
