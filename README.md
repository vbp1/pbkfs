# pbkfs

pbkfs is a Rust FUSE filesystem that mounts pg_probackup backups as a PostgreSQL-ready data directory with copy-on-write diffs. Backups in `pbk_store` stay immutable; all writes flow to a writable `pbk_diff`, enabling fast analysis or recovery drills without restoring full copies.

## Current Status
- CLI commands implemented: `mount`, `unmount`, `cleanup`, `stat`.
- Supports FULL and incremental backup chains (including mixed compression) with binding metadata stored in `pbk_diff` to enforce single-use semantics.
- Target platform: Linux with libfuse3-compatible tooling.

## Prerequisites
- Rust 1.100.1 for development and releases (pinned in `rust-toolchain.toml`).
  The minimum supported Rust version is 1.85.1.
- libfuse3 / FUSE userspace tools installed.
- pg_probackup ≥ 2.5 with a populated `pbk_store`.
- PostgreSQL 14–17 available for validation.

## Build & Validate

The CLI uses mimalloc by default. To use the system allocator, build with
`cargo build --release --no-default-features`. The `pbkfs` library does not
set a global allocator.

```bash
cargo fmt
cargo clippy --all-targets --all-features
cargo test
cargo audit
```

## Usage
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

## Diff format compatibility

Before upgrading, stop PostgreSQL, unmount PBKFS and keep a copy of the entire
`pbk_diff` directory if you may need to roll back. Use that copy with the old
binary and the same backup chain. It will not include later writes.

- **Mount:** In `.pbkfs-binding.json`, `diff_format_version` 1 (also if
  missing) and 2 identify pg_probackup diffs. Mount writes 2. Version 3 is
  only for pg_basebackup: it records the ordered canonical paths and SHA256
  identities of all backups. Reuse requires the same paths and identities.
  Neither format converts to the other. `pbkfs_version` is the binary version.
- **Recovery:** PBKFS syncs a temporary binding, replaces the binding atomically
  and syncs its directory before mounting. After interruption only the published
  binding counts. Never promote a leftover temporary file. `--force` cannot
  override an incompatible format or a source mismatch.
- **Interrupted native relation rename:** A `.pbkfs-rename-*` directory in
  the root of a v3 diff blocks remount, including with `--force`. Keep the
  entire diff for investigation. Restore a known consistent copy of the diff
  or start with a fresh one; a fresh diff will not contain your local writes.
  Do not remove the directory to force reuse.
- **Write:** Each `.patch` starts at v2. Only the first `PATCH_LZ4` write to
  that file upgrades it to v3. Both versions can coexist in a single diff.
  The `.full` format stays at v1.
- **Downgrade:** Do not open a v3 diff with a pg_probackup-only binary.
  Older binaries may mount a pg_probackup diff but fail when they encounter
  a v3 patch or a two-field truncate marker. Do not edit version fields to
  bypass a compatibility error. Use a compatible binary or the saved copy.

See [on-disk format versions](ARCHITECTURE.md#on-disk-format-versions) for
validation and upgrade rules.

## CLI Notes (selected options)
- `mount`:
  - Required in all cases: `-B/--pbk-store`, `-D/--mnt-path`, `-d/--diff-dir`.
  - Required for a fresh diff dir: `-I/--instance`, `-i/--backup-id`.
  - Mode: `--console` (foreground) vs default background; in background you can add `--wait` or `--timeout <sec>`.
  - Durability/perf: `--perf-unsafe` (skips fsync; leaves `.pbkfs-dirty` until unmount), `--no-wal` (WAL writes are virtual; diff dir becomes non-reusable).
  - Logging (background): `--log-file`, `--log-format text|json`, `--log-sink file|journald`, `--debug`.
  - Files created under the mount root (stored in diff layer and visible via FUSE): `.pbkfs/worker.pid`, `.pbkfs/stat` (and `.pbkfs/pbkfs.log` by default in background mode with `--log-sink file`).
- `unmount`: `-D/--mnt-path` is required; `-d/--diff-dir` is a hint for broken mount endpoints; after SIGTERM the CLI waits up to 30 seconds for the worker to exit.
  - `--timeout SECONDS` sets a positive wait time. `--force` allows SIGKILL and lazy detach after the timeout if needed.
  - `--wait` waits indefinitely for worker exit. Ctrl-C stops the CLI, not an unmount already in progress. It cannot be combined with `--timeout` or `--force`.
  - Example: `pbkfs unmount -D /mnt/pbkfs-main --wait`. Stop PostgreSQL first: a busy mount may keep the worker running.
- `cleanup`: wipes diff contents and clears lock/binding metadata; refuses to clean an active diff unless `--force` is set.
- `stat`: signals the worker (SIGUSR1/SIGUSR2) and prints the refreshed `.pbkfs/stat`; `--format text|json`, `--counters-reset`.

## Logging & Exit Codes
- Console mode logs to stderr via `tracing`; set `RUST_LOG=debug` to increase verbosity (or use `pbkfs mount --debug`).
- Background mode logs to a file by default (`.pbkfs/pbkfs.log` under the mount root) unless `--log-sink journald` is selected.
- Exit codes: `0` on success; non-zero with `pbkfs error: ...` on stderr for failures.

## References
- Architecture: `ARCHITECTURE.md`
