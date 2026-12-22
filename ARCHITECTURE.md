# pbkfs architecture

pbkfs is a Rust FUSE filesystem that exposes a `pg_probackup` or PostgreSQL 17–19 plain or tar backup chain as a PostgreSQL-ready data directory. The original backup store stays immutable; all modifications are redirected into a writable *diff* directory via a copy-on-write overlay.

## Goals
- Mount `pg_probackup` and `pg_basebackup` (plain or tar) FULL + incremental chains as a readable PostgreSQL data directory.
- Keep the backup store (`pbk_store`) immutable; write all changes into `pbk_diff`.
- Provide deterministic ownership/binding so one `pbk_diff` is used by at most one live mount.
- Support background daemon mode for “mount-and-return” workflows with stable control endpoints.

## Non-goals (for now)
- Cross-platform support beyond Linux FUSE (libfuse3 tooling).
- Acting as a general purpose overlay filesystem (pbkfs is tuned to PostgreSQL + pg_probackup layouts).

## Tech stack
- Language/runtime: Rust 1.100.1 (edition 2021). The pinned toolchain and minimum supported Rust version match.
- CLI: `clap` v4 (derive).
- FUSE: `fuser` v0.20 (multiple receivers sharing one FUSE descriptor).
- Logging/metrics: `tracing` + `tracing-subscriber` (text/json).
- Data formats: `serde` + `serde_json` (binding, pid/stat payloads).
- IDs: `uuid` v4.
- Concurrency/locking: `parking_lot`, `dashmap`, `crossbeam-channel`.
- Compression: `flate2`, `lz4_flex`, `zstd`.
- Optional `s3` feature: `object_store` (AWS), Tokio and `futures-util` for
  object listing and range reads. `sha2` provides SHA-256 checksums.
  The optional local seek index uses `miniz_oxide` block boundaries, `lz4_flex`
  block dictionaries and `iluvatar` Zstandard checkpoints encoded by `bincode`.
- Errors: `thiserror` (library), `anyhow` (boundaries/CLI).

## High-level components
- `src/main.rs`: thin CLI wrapper (prints `pbkfs error: ...` and exits non-zero on failure).
- `src/lib.rs`: library entrypoint (`pbkfs::run`) and shared error types.
- `src/cli/`: clap subcommands and daemon helpers:
  - `mount`: mount/daemonize/handshake + worker lifecycle.
  - `pg-index` (`s3` feature): read one local pg_basebackup layer and write
    its S3 index to stdout. No mount, network access or diff is required.
  - `unmount`: graceful stop via PID file, fallback to system unmount for broken endpoints.
  - `cleanup`: safe/forced diff cleanup.
  - `stat`: signals the worker and prints a refreshed stat snapshot.
  - `pid`, `daemon`: PID record + launcher↔worker handshake primitives.
- `src/backup/`: validates backup metadata and resolves FULL→incremental chains for both source types.
- `src/storage/`: physical object reads for local files and optional S3.
- `src/fs/`: FUSE layer plus overlay/delta logic.
- `src/binding/`: diff directory binding + single-owner semantics (`.pbkfs-binding.json`, `.pbkfs-lock`).
- `src/logging/`: `tracing` configuration (console/file/journald, text/json).

### Request routing

The arrows show calls from the mounted filesystem. The overlay resolves
local changes first. Only reads that still need base data reach the backup
reader. Neither reader writes to the backup.

```mermaid
flowchart TD
    PG[PostgreSQL] --> FUSE[FUSE mount]
    FUSE --> Overlay[Overlay]
    Overlay -->|Local reads and writes| Diff[(pbk_diff)]
    Overlay -->|Base reads| Source[BackupSource]
    Source --> Pro[pg_probackup]
    Source --> Native[pg_basebackup]
    Pro --> Store[(Local pbk_store)]
    Pro -->|Enterprise catalog and WAL| Remote
    Pro -->|Enterprise page streams| Cache[Per-mount range cache]
    Cache --> Remote
    Native -->|Plain files or tar| Local[(Local backup directories)]
    Native -->|Read-only objects| Remote[Optional S3 client]
    Remote -->|LIST and Range GET| Bucket[(S3 prefixes)]
```

`BackupSource` is a borrowed view of the overlay. It selects the format
reader. The native reader handles manifests, archives and incremental block
maps. The [storage interface](src/storage/mod.rs) reads physical bytes;
it does not interpret PostgreSQL pages. Both Enterprise and native sources
implement the [logical PGDATA view](src/backup/logical.rs) and share the
copy-on-write path. Neither reader needs a second FUSE mount.

## Data directories and on-disk metadata
pbkfs operates with three sets of paths:
- Source (read-only): a `pg_probackup` store or ordered local `pg_basebackup` directories or S3 prefixes.
- `pbk_target` (mountpoint): empty directory where the FUSE filesystem is mounted.
- `pbk_diff` (read-write): writable directory that stores all changes and pbkfs metadata.

Key metadata files:

- `pbk_diff/.pbkfs-binding.json`: binds the diff to its backup source and
  mount path. It also records the owner PID and host.
- `pbk_diff/.pbkfs-lock`: lock marker used to prevent concurrent mounts and to recover stale mounts.
- `pbk_diff/.pbkfs-dirty`: created when mounting with `--perf-unsafe`; indicates deferred fsync state.
- `<pbk_target>/.pbkfs/worker.pid`: PID record of the background worker (stored in diff layer and visible through the mounted FS).
- `<pbk_target>/.pbkfs/stat`: worker-produced stat snapshot (stored in diff layer and visible through the mounted FS).
- `<pbk_target>/.pbkfs/pbkfs.log`: default background log file (when `--log-sink file`).

### On-disk format versions

`diff_format_version` in `.pbkfs-binding.json` describes the directory format.
`pbkfs_version` identifies the binary that created the binding. It does not
control compatibility. Each delta file has its own version in its header.

| Object | Accepted versions | When the version changes |
| --- | --- | --- |
| Local pg_probackup binding | 1 (or absent), 2 | Write 2 before FUSE starts. |
| Local pg_basebackup binding | 3, 4 | Write 4 for external targets, otherwise 3. Reuse keeps the version. |
| S3 pg_basebackup binding | 5 | Write 5 on first mount only; no transition to or from local storage. |
| S3 pg_probackup binding | 6 | Enterprise only. No conversion. |
| Optional S3 layer index | 1 | Build locally; publish last at a new prefix. |
| Local S3 tar header cache | 1 | Versioned name. Rebuild, never upgrade. |
| Local S3 validation records | 1 | Direct compressed layers only. Disposable. |
| Local S3 compressed prefixes | 1 | Opt-in, per physical stream. Disposable. |
| Local S3 seek records | 1 | Opt-in, bound to one compressed stream. Rebuild on codec state format changes. |
| Local S3 compressed ranges | 1 | Opt-in, fixed-size slots; never convert a prefix in place. |
| `.patch` | 2, 3 | The first `PATCH_LZ4` write upgrades that file to 3. |
| `.full` | 1 | No change when a patch file upgrades. |

**Mount validation.** A missing version field in an existing binding means
format 1. A missing binding requires an initial mount. Both CLI modes reject
unknown directory versions before creating worker files, recovering locks or
removing a dirty marker, even with `--force`. Version 3 replaces the legacy
store, instance, backup ID and `no_wal_used` fields with `source`: `type` is
`pg_basebackup`, `roots` holds canonical absolute paths from FULL to newest,
and `identity` holds one SHA256 hex string per root in the same order. Check
both arrays on every remount. The required legacy fields are absent so that
pg_probackup-only readers cannot mistake v3 for a legacy binding. There is no
upgrade or downgrade between source types.

### Enterprise S3 catalog and binding v6

After fork the worker lists `backups/<instance>/<id>/` for the target and
follows `parent-backup-id` to FULL. The [catalog](src/fs/overlay/enterprise.rs)
checks `backup.control`, the CRC32C of `backup_content.control`, cluster
geometry and WAL headers before binding. For archive backups it filters the
instance WAL listing to segments covering `[start-lsn, stop-lsn)`. Unrelated
backups and later archived WAL are not part of the identity. There is no
additional index object or preparation pass.

The [binding](src/binding/enterprise.rs) has `source.type = pg_probackup_s3`,
`store` (exact URI), `instance`, `chain` (target first, FULL last) and
`sha256`. Hash the concatenated compact JSON arrays of endpoint, layer ID
(or `wal`), relative key, size and quoted ETag, sorted by key per layer in
chain order, then required archived WAL. This identifies a trusted inventory,
not the contents of unread pages. Protect the source outside PBKFS. Do not
store credentials, cache settings or cache data in the binding.

Validate the source against the published binding before mutating the diff.
Recheck the binding under lock. Publish v6 atomically before starting the
worker or writing overlay data. Ignore unpublished temporary bindings;
reject unbound data, interrupted native operations, incompatible source
schemas and unknown versions. Never convert v6 in place. Earlier readers
must reject it; offline cleanup understands v6 even without S3. Neither
mount nor cleanup accepts `--force` for this source. Patch and full file
formats are unchanged.

Only target paths are visible. Resolve inheritance newest first without
crossing a deletion or truncation. On first access to a relation, validate
its slice of `page_header_map` and retain the block positions. Validate
page headers before copying or decompressing a page. Unresolved pages and
failed reads are errors. WAL and regular files use direct conditional GETs.

The [range cache](src/storage/cache.rs) keys compressed bytes by stream,
offset and length. A hash table indexes entries; ordered sets track demand
and speculative eviction independently. Reserve up to four windows per
configured prefetch slot, capped at half of RAM slots. Both limits include
in-flight requests. Identical concurrent misses join a single fill. No
network I/O holds the cache mutex. Only demand can evict demand data. The
optional CRC32C-checked disk ring stores aligned evictions in an anonymous
file. It cannot be reused across mounts. The RAM budget excludes page maps
and active I/O buffers.

### S3 index publication and reuse

A [mount](README.md#s3-for-pg_basebackup) needs only LIST and GET. The
worker selects direct or indexed reads independently for each layer. It never
publishes objects. Discovery uses PostgreSQL manifests and backup labels.

```mermaid
sequenceDiagram
    participant Worker as Mount worker
    participant S3 as S3 bucket
    participant Diff as Local diff
    Worker->>S3: List layer keys, sizes and ETags
    alt Optional pbkfs-index.json present
        Worker->>S3: Read and validate the v1 index
    else Native tar without index
        Worker->>Diff: Check for bound v1 tar headers
        opt Cache absent
            Worker->>S3: Read tar headers or decode compressed stream
        end
    else Plain without index
        Worker->>Worker: Project object keys and standard directories
    end
    Worker->>S3: Read manifest
    Worker->>Diff: Check for bound validation records
    Worker->>S3: Read missing recovery metadata
    Worker->>Worker: Validate chain, block maps and layer identities
    opt Explicit compressed cache limit
        Worker->>Diff: Restore and budget local caches under the diff lock
    end
    Worker->>Diff: Check and publish binding v5 under lock
    Worker->>Diff: Publish headers, validation records and worker files
    opt Explicit compressed cache limit
        Worker->>Diff: Enable local checkpoints and compressed data reads
    end
    Worker->>S3: Range GET with If-Match on demand
```

Binding v5 stores `source.type = pg_basebackup_s3`, byte-exact ordered URIs
and per-layer fingerprints. No new binding fields or upgrades are required.
The direct fingerprint has its own domain and covers endpoint, URI, ordered
keys, sizes, ETags, native metadata and, for tar, the original headers and
tablespace map. The indexed fingerprint remains unchanged: endpoint, index
ETag and bytes, indexed keys and ETags, and native metadata. Indexed readers
without direct support reject a missing index. A mode change cannot reuse a
diff. Readers predating v5 reject the binding. Cleanup treats URIs as remote.

Direct plain reads reconstruct only object parents and standard PostgreSQL
directories. An empty tablespace with no keys has no discoverable OID; use
an indexed layer or tar to preserve it. File attributes default to mode 0600
and timestamp zero; directory permissions default to 0700.

The optional index describes one layer. It includes object sizes, SHA-256
per physical MiB, file paths, offsets, permissions, modification times and
metadata prefixes for compressed streams. Its checksum covers deterministic
JSON serialization of the layer. It is trusted input, not a signature.
Reject invalid, unsupported or oversized (over 128 MiB) indexes. Never retry
as a direct mount on an index error. Only indexed reads verify chunk hashes.

For direct tar reads, `.pbkfs-tar-v1-<inventory digest>` in the diff stores a
32-byte SHA-256 followed by original 512-byte headers in scan order, including
terminators. The digest in the filename covers endpoint, URI and object
inventory. Only a bound diff can supply headers. Replay verifies the checksum,
reparses headers and checks the resulting chain against the binding before
reuse. Corruption stops the mount; deletion permits a fresh scan. Publish
under the diff lock by syncing a private file and renaming it after writing
the binding. An interrupted write needs no migration: ignore temporary files,
rebuild missing caches. Other cache versions have distinct names and are not
read or overwritten. Cleanup removes caches along with the diff. These files
are not required for correctness or compatibility.

Direct compressed layers and direct plain layers with incremental relations
use `.pbkfs-meta-v1-<inventory digest>`. The first 32 bytes are SHA-256 over
the filename and body. Each record contains a 32-byte SHA-256 key (object key,
logical offset and requested length as little-endian u64s), a little-endian
u32 length and the exact validation bytes. Bound the body to 16 MiB per layer.
Only chain validation and incremental map construction consult these records.
A miss reads the original object. Reject bad checksums or framing. Publish
like header files, then drop these records before FUSE starts. Older plain
diffs have no such file and need no conversion.

For direct plain incremental objects, the manifest-checked length is
`12 + count * (page_size + 4) + padding`, with `0 <= padding < page_size`.
This determines the exact header range before reading the stored count,
including the 12-byte empty map. Read each uncached header in one conditional
GET and run the same checks on cached and fresh bytes, including magic, count,
length, truncation limit, block order and padding. Independent objects share
the transport limit (eight concurrent reads). No cache lock spans a GET.
Finish every map in a layer before processing the next one; a failed read
or invalid map aborts startup before publication. Relation data always goes
through the regular read path.

#### Local seek index and compressed data

Only `--s3-compressed-cache` starts the [seek worker](src/backup/pg_basebackup/seek/queue.rs).
The ordinary tar and recovery validation path is unchanged. For a fresh diff,
feed the worker consecutive 1 MiB chunks starting at zero during the initial
scan. For a bound diff, enable the feed only after validating the existing
binding, restoring any indexes and allocating the budget. The worker has no
storage client. Its restartable decoder and an independent ordinary decoder
consume the same input. Compare decoded bytes before recording complete
256 KiB pages. Include a page straddling a checkpoint in the preceding
interval. Each resumed read verifies the requested page against its saved
SHA-256 before inserting it in the decoded cache.

Allow up to 48 queued input chunks and 16 MiB of staged records per mount.
Keep preflight entirely in RAM. After writing the binding and required worker
files (including PID, mount marker and initial statistics), an overflow writer can queue
up to eight additional chunks and retain up to 64 MiB in anonymous files
within the same disk budget. The limits exclude decoder workspaces and
read-ahead. FUSE never waits for a checkpoint. Discontinuities, queue limits,
excess decoder look-ahead or cancellation can leave only some intervals
covered. Stop feeding on overflow; never fetch missing bytes to fill a gap.
Cancel unfinished indexing at shutdown. Previously committed records remain
usable. On ENOSPC or EDQUOT while indexing, stop indexing, warn and keep
published records. Other worker errors propagate to the reader or shutdown.

The stream identity includes layer inventory and key (for indexed S3 reads,
URI, endpoint, index and object identity). The v1 prefix name incorporates
that identity; seek and range names use SHA-256 of that name. With an explicit
limit, reject unexpected chain files before trimming under the diff lock.
Reserve existing and staged seek records first. Allocate up to three quarters
of the remaining budget to compressed data, sharing it in increasing stream
size order and capping each share at the cost of caching that stream. Leave
room for new records and overflow. Count logical file lengths, including
checksums. Remove files exceeding their new share. These caches use separate
versioned names. Older v5 readers ignore the new files, so only a new reader
can enforce the combined limit. No binding upgrade or change to deltas is
needed. Rebuild missing files on demand; never upgrade them in place.

- `.pbkfs-seek-v1-<digest>`: [append-only records](src/backup/pg_basebackup/seek/index.rs).
  Four little-endian u64 fields (decoded position, compressed position,
  packed snapshot size, page count), SHA-256 of filename, record position,
  fields and body, then a Zstandard-compressed snapshot and one SHA-256 per
  complete decoded page. Aim for 4 MiB intervals for gzip and LZ4 and 16 MiB
  for Zstandard, increasing under pressure. Snapshots contain DEFLATE bit
  state and history, LZ4 frame parameters and history, or serialized
  `iluvatar` 0.7.0 state. Bump the filename version before changing the
  serialization. Limit both the raw and packed snapshot to 32 MiB. Write
  the first record to an anonymous file and publish by
  linking it after sync. Publish subsequent intervals in memory only after
  syncing the corresponding record. Reject truncated or corrupt records.
- `.pbkfs-range-v1-<digest>`: stream with points and room for a full slot at
  activation. SHA-256 of filename, then slots of little-endian u64 compressed
  offset, SHA-256 of filename, slot number, offset and payload, and 1 MiB
  payload capacity. The object size determines the final chunk length.
  Reconstruct slots on remount. Evict by least recent access within a mount.
- `.pbkfs-prefix-v1-<digest>`: otherwise extend a contiguous prefix on demand.
  SHA-256 of filename followed by records of SHA-256 over filename, little-endian
  u64 offset and bytes, and up to 1 MiB of payload. A partial record is valid
  only at the end. Fetch a missing suffix with If-Match.

Verify cached bytes before use and retain the original compressed chunk
checksums when `pbkfs-index.json` exists. On ENOSPC or EDQUOT writing ranges
or prefixes, disable that pool, release its files and warn. Local checksums
detect corruption, not malicious replacement of a trusted diff. After an
interrupted write, remove an invalid cache while unmounted. None of these
files stores PostgreSQL changes.

`src/storage` exposes positional reads and strict exact reads independently
of FUSE. The optional S3 client creates a Tokio runtime **after** fork, pools
HTTP/1 connections per bucket and limits concurrent GETs to eight.
Native backups disable retries. Enterprise allows one retry for transient
failures with the same range and version conditions. Require a quoted LIST
ETag, If-Match, 206, matching ETag, range, object size and body length. Each
indexed or directly compressed native layer retains one physical chunk (up to
1 MiB) independently of the shared decoded cache. Format adapters own metadata,
logical file reconstruction and checksum policy, not the transport.

### Native tar inputs

A PostgreSQL tar layer contains `base.tar`, optionally suffixed with `.gz`,
`.lz4` or `.zst`. The reader indexes header offsets, checksums and lengths,
validates manifest paths before projecting names, and serves bounded reads.
The tar-specific fingerprint includes archive names, sizes, headers and the
tablespace map. The map is consumed before recovery; its absolute locations
are never opened. All member data stays under the recorded root, so tar alone
uses v3 for local inputs. Plain fingerprints and delta formats are unchanged.
Older readers cannot validate tar as plain; cleanup still protects its root.

Compressed tar offsets refer to the decoded stream. The initial scan checks
both tar terminators, exact decoded length and codec termination. Accept
multiple gzip members (streamed WAL), one LZ4 frame or one Zstandard frame.
A chain shares one forward decoder and a FIFO of 256 × 256 KiB buffers keyed
by archive ID and decoded page number. A miss behind the cursor or in another
archive can use a verified S3 seek interval. Otherwise the decoder restarts
at byte zero using positional reads. Only complete
reads or clean EOF enter the cache. The decoded cache and local tar index
live only for the mount. Persistent S3 header caches contain no decoder state.

### External inputs (directory version 4)

Before writing worker data, publish
v4 for a new diff when at least one layer has an external target. In addition
to the v3 fields, require `source.external`, a sorted nonempty list of unique
canonical absolute target paths, including ordinary files. Reject that field
in v3, including an empty or null value. Never change versions on reuse.
Existing v3 diffs require no migration. Older v3 readers reject v4 before
mount or cleanup. Mount and cleanup check the recorded roots and external
paths for overlaps, including shared physical entries. No delta header changes.

`links.rs` scans each physical subtree under the original PostgreSQL name for
manifest checks. The per-layer fingerprint also binds each link name to its
canonical destination. `Source` then projects external data into the virtual
namespace. A tablespace uses `.pbkfs-spaces/<oid>` across all layers, so an
increment and its base resolve to their respective physical targets. FUSE
returns only relative links. The kernel resolves both spellings to one virtual
path, and Overlay uses that path for deltas and whiteouts. No host symlink
is copied into the diff. A regular file may replace a link atomically
(e.g. `ALTER SYSTEM` replaces `postgresql.auto.conf`); the diff shadows the
link on remount. Moving a live link or its parent is not supported.

### Binding and delta updates

Serialize binding publication with an exclusive directory lock.
Sync a unique temporary file in the diff, rename it over the binding, then
sync the directory before publishing the mount marker and starting FUSE.
An interrupted replacement leaves the old or new binding authoritative;
ignore temporary files. A missing binding is not inferred from those files.
Formats 2 through 5 accept both patch versions and both forms of the truncate
marker. Mount checks path identities; PBKFS validates delta headers on open.

**Native relation staging (directory versions 3–5).** Under the affected
relation locks, build the new delta pair and length marker in a private
`pbk_diff/.pbkfs-rename-<uuid>` directory. Renames and whole-file replacements
use a zero-base marker and can temporarily require space for the whole
relation segment. Truncating inside a slot keeps the inherited prefix and
requires space for retained delta slots and the new boundary page only.
Sync the files and staging directory before
replacing the names. Keep the old files for rollback through publication,
including inode retirement on FUSE rename. Sync the affected directories
before removing the staging area. This group of renames is not crash-atomic.
A surviving staging directory blocks native reuse before binding publication;
there is no automatic replay of a partially published pair.

**Per-file upgrade.** New patch files start at v2. Writers share a segment
lock while updating and syncing the v3 header before the first compressed
slot becomes visible. Existing slots stay intact. A v3 file containing only
legacy slots is valid, including after an interrupted upgrade. Removing the
last compressed slot does not downgrade the header. A `PATCH_LZ4` slot under
a v2 header is invalid, even if the directory format is 2.

Older binaries may ignore the directory version. A successful mount alone
does not prove they can read every file. See the
[rollback guidance](README.md#diff-format-compatibility).

## Mount lifecycle (console vs background)
### Console mode (`pbkfs mount --console`)
1. CLI validates arguments and prepares `pbk_target` (must be empty) and `pbk_diff` (must be writable).
2. Binding logic:
   - For pg_probackup, check the store and any supplied instance and backup ID. A fresh diff requires both.
   - For native backups, validate the ordered chain before any worker writes. A remount can reuse the paths or URIs from binding v3, v4 or v5.
3. Resolve the pg_probackup chain if applicable. Publish the binding under the directory lock.
4. Overlay layers are constructed from the chain and mounted via FUSE.
5. The process stays in the foreground until unmounted or interrupted.

### Background mode (default `pbkfs mount`)

1. The launcher reads the binding and identifies the source. It validates
   local sources before `fork()`.
2. The worker starts a new session and redirects stdio to `/dev/null`. For
   S3, it validates the source here so no Tokio runtime crosses the fork.
   It then initializes background logging:
   - file sink by default (under `<pbk_target>/.pbkfs/pbkfs.log` unless `--log-file` is set),
   - or journald with `--log-sink journald`.
3. Launcher↔worker uses a pipe handshake:
   - phase 1: “worker started”,
   - phase 2: “mount ok” / “mount error (message)”.
4. The launcher returns immediately by default; `--wait` / `--timeout <sec>` waits for phase 2.

## Overlay / copy-on-write design
- Reads use an immutable source: pg_probackup layers with per-backup compression or a native logical namespace and block maps.
- Writes go to `pbk_diff` only.
- The overlay exposes a PostgreSQL-shaped directory tree at the mountpoint.

### Native PostgreSQL 17–19 source

`src/backup/pg_basebackup/` is the native reader. With `--backup-root` and a
fresh diff, `discovery.rs` locates parents backwards from one requested layer.
Only an incremental triggers the catalog scan. Catalog keys are the manifest
system identifier, WAL timeline and start LSN. The child supplies the required
parent position via `backup_label`. Local directory traversal and filtered S3
LIST stop considering descendants once a layer manifest is found. A catalog
entry is not proof of ancestry: each selected layer passes normal validation,
including checks against the actual child, before following its own parent.
Missing or multiple matches, repeated paths and invalid metadata abort the
mount. Layer arrays are normalized to FULL-first order before history checks
and binding. Reuse validates the recorded roots and identities without a
repository scan. No new persistent fields or versions are needed.

Before creating worker files, `Chain::load_selected` inventories each plain
or tar directory and checks the manifest v2 checksum, `PG_VERSION`, `backup_label`, `global/pg_control` CRC and geometry,
cluster identity, immediate parent start LSN and non-overlapping WAL ranges.
`PG_VERSION` selects the x86-64 control layout, catalog version, CRC offset,
WAL magic and flag mask in `postgres.rs`. PostgreSQL 19 adds SLRU geometry and
separates the initial and current checksum settings. Both are validated; the
current setting must match across the chain. Mixing major versions is rejected.
All layers must agree on the data page size (1–32 KiB), relation segment
length (1–16,777,216 pages), WAL page size (1–64 KiB) and WAL segment size
(1–1024 MiB). Page sizes and WAL segment sizes must be powers of two. These
are reader limits, not a list of qualified builds. Check TOAST and large
object sizes against the data page size. Use data pages for incremental
header alignment, block maps, S3 index prefixes and byte ranges. For WAL,
derive the number of segments per 4 GiB log ID from the segment size and
verify long page headers against the same geometry.

The last layer must contain the required WAL segments. A segment or page header
copied from an earlier timeline before the start record is allowed. Each layer
has one WAL range. A promotion between layers requires the exact parent TLI and
start LSN, a nondecreasing timeline sequence, and a matching history file in
each layer above TLI 1. The last history must cover every WAL interval. A later point-in-time
recovery can fork at an earlier LSN, so the earliest subsequent switch limits
the WAL that can be inherited from each ancestor. Earlier
histories must match its byte prefix, including the reasons for each switch. The fingerprint
for each such layer also covers the raw history bytes. Single-timeline chains
keep their existing v3 fingerprints. The per-layer binding fingerprint covers the
manifest, version, control file, label and any `postgresql.auto.conf`,
`standby.signal` or `recovery.signal`. It does not hash every data page at mount.

`Source::new` projects only the last layer. It checks the ancestry and block
maps of incremental relations, removes the incremental parent fields from the
label and omits the input manifest. A full replacement resets the ancestry.
`Relation::span` searches sorted changed-block arrays from newest to oldest and
reads contiguous runs. Only the newest truncation limit bounds inheritance.
A structural hole reads as zero; a missing or short required read is an error.

`BackupSource` in `src/fs/overlay/source.rs` supplies namespace, lengths and
base pages to the shared overlay. Local slots, truncate barriers, whiteouts and
open inode identity take precedence. A zero extension still needs persistent
length metadata because it may produce no delta slot. Native WAL uses normal
copy-on-write, never the virtual `--no-wal` path. The pg_probackup-specific
stream, compression and page map handling below is not used for native files.

Mount and cleanup compare physical path identities, including nested bind mounts.
This requires metadata traversal and memory proportional to the number of entries.
It is not a snapshot: the operator must prevent concurrent changes to sources,
mounts and diff contents outside PBKFS. In the Rust API, `MountContext.binding`
identifies the source type; `store` and `chain` are optional and present only for
pg_probackup mounts.

## Read path (how reads work)
pbkfs treats files differently depending on their role in a PostgreSQL data directory.

### File classes
- **PostgreSQL relation datafiles** (heap/index main fork, forks like `_vm/_fsm/_init`, segments like `.1`): served *page-by-page* (8 KiB blocks).
  - Primary detection is via `backup_content.control` of the newest (target) backup; path heuristics are a fallback.
- **WAL files (`pg_wal/*`)**:
  - Normal mode: treated like regular files (copy-up on write, reads may be served from base/diff handles).
  - `--no-wal`: WAL is “virtual” for writes; reads are served without creating a diff copy (see below).
- **All other files** (configs, global control files, etc.): generally served as whole files (with optional block materialization for `read_range`).

### What happens on read()
At the FUSE level, `pbkfs` routes reads to `Overlay::read_range()` for:
- PostgreSQL datafiles (always), to correctly handle sparse holes, logical lengths, and delta storage.
- `pg_wal/*` when `--no-wal` is enabled (to avoid creating persistent WAL in the diff).

Other files may be served through an already-open host file descriptor for performance (diff or base), but may fall back to `Overlay::read_range()` when needed.

### `Overlay::read_range()` in two modes
`Overlay::read_range(rel, offset, size)` chooses one of two strategies:

1) **Non-materializing mode** (used for datafiles, and for `pg_wal/*` under `--no-wal`)  
   - Does *not* create/extend a diff copy just because of reads.
   - For relations with `page_header_map`, `read_mapped_range()` reads up to
     128 adjacent stream records at once. It fills requested blocks
     newest-first, skipping shadowed pages and validating each selected header.
     These reads use the shared index directly, bypassing the per-block source
     cache and its hit/miss counters.
   - For 8 KiB pages with local deltas, the reader snapshots each changed slot
     or FULL page under its block lock. A FULL page shadows all backup layers.
     PATCH and PATCH_LZ4 need the whole original page, even for an unaligned
     request. The reader fetches the base pages in batches without holding
     block locks, applies the captured patches, then returns the requested
     bytes. The relation read lock excludes truncation and removal throughout
     the request.
   - Plain diff copies with possible sparse holes, truncation markers, explicit
     `.pagemap` filters, unmapped streams and deltas with nonstandard block
     sizes use `read_block_data()` for each touched block:
     - If a datafile delta exists in `pbk_diff` (`.patch`/`.full`), it is applied first.
     - Otherwise it locates a base block in the backup layers and reconstructs it.
     - Missing blocks for datafiles are treated as **zero pages** (important for WAL replay extending relations).

2) **Materializing mode** (used for most non-data files)  
   - Materializes only the blocks intersecting the requested range into the diff file as a sparse file (holes stay holes).
   - Each block is “copied up” from the best available source layer into `pbk_diff/data/<rel>`.
   - After materialization, the response is read from the diff file.

### How base blocks are found (layer traversal)
The overlay caches the physical layer paths and the presence of `.pagemap`
filters for each relation, not the mutable contents or length of the diff.
Failed filesystem probes do not publish a partial layer list. The backup must
remain immutable for the lifetime of the mount.

Backup streams and delta readers and writers share a mount-local LRU cache
keyed by physical path. Its limit is one quarter of the soft `RLIMIT_NOFILE`,
rounded down and capped at 8192. A limit below four disables LRU retention.
Eviction does not interrupt positional I/O on pinned descriptors.

PBKFS has exclusive ownership of a mounted diff. Each physical open of a
cached `.patch` or `.full` validates its header and verifies the device and
inode against the path before insertion. Cache hits do not repeat those
checks. External replacement or header corruption can go undetected until
reopen. Slot CRC32C and short-read checks still apply. A read never creates a
missing delta. Readers share the writer bitmap even before the first change.
Truncate, unlink and rename evict affected pairs (both names for rename).
Failed delta I/O evicts the pair and returns the error. Sync uses separate
file descriptors. The on-disk format is unchanged.

Ordinary file writes use the writable diff handle pinned for the request.
A separate one-entry cache retains a read-only `pg_xact` diff handle across
FUSE releases. On a hit the same live inode can keep its kernel page cache;
namespace mutations and writes invalidate the entry. The next open must
revalidate the name and does not request `FOPEN_KEEP_CACHE`. Pending write
barriers and detached inode handling still apply. Directory listings collect
whiteouts once under the namespace lock. Single-source lookups stop at the
newest matching backup; reconstruction still consults the required layers.

For block-level reads, the overlay walks layers from newest → oldest:
- If a layer is **incremental** and has a `.pagemap`, the pagemap acts as an existence filter:
  - if the bit is not set, the block is skipped in that layer.
- Datafile page streams are stored in a pg_probackup format (`BackupPageHeader {block, compressed_size} + page_bytes`):
  - Readers share an immutable block-to-offset index per physical file. The first reader builds it under a per-stream lock; other streams remain independent. Failed builds are not cached.
  - When `backup_content.control` declares a `page_header_map` slice, pbkfs reads only that slice. It validates zlib framing, CRC32C, block order, offsets, and the end-of-stream sentinel. Each requested page must match its on-disk header. The supported layout is the 24-byte little-endian `BackupPageHeader2` record.
  - For a validated map with consecutive block numbers starting at zero, the index stores only 32-bit header positions and the final stream boundary. The block number is the array position; adjacent offsets determine payload length. Sparse maps and legacy streams keep explicit block numbers, payload lengths and 64-bit offsets.
  - Without map metadata, pbkfs indexes the page stream directly. A declared but missing or invalid map is a read error, not a reason to use plain bytes or an older layer.
  - Full-size page records are plain. For compressed records, each reader thread reuses its zlib or Zstandard decoder and resets the stream for each page. Mapped reads decode directly into the batch, including the scratch pages used for partial edges. Every decoded record must fill exactly one block.
- For unmapped FULL files with a page-stream format mismatch, pbkfs falls back to a plain block read.

### Logical length rules

PBKFS reports the **logical size** PostgreSQL expects, not the physical
size of a file in a pg_probackup backup.

- For datafiles, length is derived from backup metadata (`n_blocks`/`full_size`)
  and from diff/delta artifacts. For a backup-backed relation without a truncate
  marker, a page overwrite preserves the cached length. An extension raises it
  to the end of the last written block, even for an empty delta.
- Only a missing truncate marker is cached. Existing markers are read and
  validated on every access. Truncate, unlink and rename invalidate the cached
  state under the relation lock before changing files, on both paths for a
  rename. Do not modify the diff outside PBKFS while it is mounted.
- If both delta files have aligned payloads that fit within the target's `n_blocks`, size queries defer loading and validating the bitmap until the first data read or write. A sparse `.patch` length is an upper bound, not proof of an extension: if slots could extend the relation, the bitmap determines the highest populated slot. Plain diff files, truncation markers and in-memory extensions still contribute as before.
- For PostgreSQL “status” files (`pg_xact`, `pg_multixact`, `pg_subtrans`, `pg_commit_ts`), pbkfs does **not** combine sizes across older backups to avoid extending them beyond what exists in the target backup.

## Write path (how writes work)
### Worker model and ordering
FUSE receivers share a bounded worker queue. The default receiver and worker
counts are the available CPU count capped at four and eight respectively.
For each inode, receivers serialize registration and submission of writes and
syncs. Sequence allocation and registration happen under the same lock. A
barrier waits for earlier registrations, not later ones; concurrent requests
can reach the receivers in either order. Workers release registrations on exit.

Open relation handles follow inode identity, so reads and writes through them
do not repeat the whiteout lookup. Path lookups still check whiteouts.

### Open files and name reuse
Before unlink or replacement by rename, the dispatcher drains outstanding reads,
writes and syncs of the affected inodes. The source inode follows a rename.
The old destination loses its name, but open handles share its contents and
size until the last release. A newly created file gets a distinct inode.

For an open relation, PBKFS pins the old delta descriptors, bitmap and backup
boundary. Late writes use a private sparse file in the diff, unlinked immediately
after creation. Only changed pages consume space. Reads of untouched pages can
still consult the immutable backup. The dispatcher serializes operations on
these unnamed files. No orphan state is needed after a remount.

### Regular files (non-datafiles)
FUSE reports the length of the file selected for reading. An older, longer
copy in a parent backup must not extend the size of an ordinary file.

- For any write intent, pbkfs ensures a writable copy exists under `pbk_diff/data/<rel>` (“copy-up”):
  - directories are created as needed,
  - symlinks are recreated as symlinks,
  - compressed files are decompressed into the diff on first copy-up,
  - certain incremental entries that are stored as whole files are copied as whole files.
- Writes are applied directly to the diff file at the requested offset (`pwrite` semantics), and the file is extended if needed.
- Cache entries are invalidated so future reads/`getattr` see the updated state.

### PostgreSQL datafiles: delta storage (`.patch` + `.full`)
Datafiles are optimized to avoid whole-file copy-up and to keep diffs compact.

PBKFS splits writes at 8 KiB boundaries independently of native `BLCKSZ`.
Only the bytes beyond a confirmed source EOF are zero-padded in a partial
slot. Its dictionary remains the padded original on extension. An unmarked
native relation with a partial source slot uses the greater of source length
and sparse backing file length. New relations use the backing file length.
An aligned native source normally uses a marker for extensions. Older
`Overlay::write` calls could leave a whole file in the diff. Keep reading
its allocated pages below the surviving boundary, including through a
detached handle, and preserve any longer backing file. A legacy empty
whole-file copy masks inherited pages with zeros, without changing the
original logical length. A missing file does not. Sources ending in a
partial slot were never supported by those writers: their sparse backing
file supplies only a length. Never infer EOF from the slot count.
Rewrites keep native FULL slots as FULL, avoiding reliance on hole punching.
Whole-file replacements stage the complete relation and its marker under the
same exclusive lock and rollback protocol as native renames. When reverting
a legacy page would expose a different backing file, a v2 PATCH writes the
original first byte at offset zero and leaves all other base bytes intact.
Native writes take an exclusive per-relation lock, including in-place writes
that can grow the FULL file. The writer saves both delta file lengths and all
existing slots overlapped by the write. If writing slots or publishing EOF
fails, it invalidates the bitmap and restores lengths and changed regions,
leaving untouched holes sparse. It restores FULL before PATCH. Rollback
errors are reported. This does not make a multi-page write or a power loss
atomic.

When a truncate needs a partial boundary page, stage the retained slots
with their original patch header, a zero-padded FULL boundary page and its
FULL_REF. Publish both files and the marker together under the relation lock.
An existing backing inode stays open; resize it last, preserving an empty
legacy mask. If preparation fails, no live slot has changed. If publication
fails before the resize commits, restore the original names in reverse order.
No binding, marker or delta format changes are required.

PBKFS stores a delta per 8 KiB page:
- It computes the “base page” by reading from backup layers only (ignoring any diff copy) to ensure deltas are relative to immutable backup data.
- It applies the write chunk to the base page and computes a delta:
  - **Empty** (no changes): slot is cleared.
  - **Patch** (v2 byte-stream encoding, fits in 512-byte slot budget): written into `<rel>.patch`.
  - **PatchLz4** (v2 overflow, dictionary-compressed payload fits): written into the same slot in a v3 file.
  - **Full** (too big for either encoding): full 8 KiB page written into `<rel>.full`, and `<rel>.patch` stores a “full-ref” slot.

On disk:
- `<rel>.patch`: sparse file with a fixed 512-byte slot per block number (plus a header).
  - Contains `SlotHeader { kind, flags, payload_len }` and optional payload.
- `<rel>.full`: sparse file with a 4096-byte header and 8 KiB pages at fixed offsets.
- The first read or write after remount loads the block bitmap from `.patch` so a write preserves previously stored pages. A per-file lock serializes first access without blocking other files. The loader reads fixed-size slots and full pages in batches of up to 256 KiB. It checks every slot and rejects nonzero full pages without a `FULL_REF`. Failed loads do not publish a bitmap.
- Relations created after the backup have a sparse backing file in the diff. It preserves the filename and zero-filled extensions; reads reconstruct pages from `.patch` and `.full` even when there is no backup layer for the relation.

#### Patch file format (`*.patch`)
The patch file is a sparse, fixed-slot index keyed by PostgreSQL block number (`blkno`, 0-based).

**Header (offset 0, size 512 bytes)**
- `magic` (8 bytes): `PBKPATCH`
- `version` (u16 LE): `2` for legacy slots only, `3` to allow `PATCH_LZ4` alongside all legacy kinds
- `flags` (u16 LE): currently `0`
- `page_size` (u32 LE): `8192` (PBKFS delta page size, independent of native `BLCKSZ`)
- `slot_size` (u32 LE): `512`
- remaining bytes: reserved/zero

**Slot addressing**
- Slot `blkno` starts at offset: `512 + blkno * 512`.
- A missing slot (sparse hole beyond EOF) is treated as `EMPTY`.

**Slot layout (size 512 bytes)**
- `kind` (u8):
  - `0` = `EMPTY` (no override; read falls back to base)
  - `1` = `PATCH` (apply patch payload to base page)
  - `2` = `FULL_REF` (page is stored in the companion `*.full` file)
  - `3` = `PATCH_LZ4` (one dictionary-compressed page)
- `flags` (u8):
  - bit `0x01` (`SLOT_FLAG_V2`) is required for `PATCH` slots (v2 encoding)
  - `0x02` is reserved for `PATCH_LZ4` and required as its exact flag value
- `payload_len` (u16 LE): number of payload bytes (must be `> 0` for `PATCH`, must fit in one slot)
- `_reserved` (4 bytes): zero
- `payload` (0..504 bytes): starts at offset 8 within the slot
- remaining bytes in the slot: zero

**PATCH payload v2 encoding**
The v2 payload encodes byte-level modifications relative to the 8 KiB base page as a stream of `(delta, value)` entries:
- The decoder tracks the last modified byte position `pos` (starts at `-1`).
- Each entry advances by `delta + 1` bytes to the next modified position, then writes `value` there.
- `delta` is variable-length:
  - if `< 255`: stored as a single byte
  - if `== 255`: followed by `u16 LE` delta value (allows sparse jumps)
- The payload is never empty for `PATCH` slots; “no changes” is represented by an `EMPTY` slot.

On x86-64, PBKFS uses the CPU's CRC32C instructions only when runtime detection reports SSE4.2. All other CPUs use the software implementation. Both paths compute the same Castagnoli checksum for page header maps and compressed patches.

**PATCH_LZ4 payload**
If v2 exceeds 504 bytes, PBKFS compresses the entire new page as a raw LZ4 block using the original 8 KiB base page as its external dictionary. The payload is the reconstructed page's CRC32C (u32 LE), followed by 1–500 compressed bytes without a size prefix. Larger results use `FULL_REF`. Both patch types share the same bitmap value. Reads and partial rewrites require an exact 8192-byte decode and matching checksum; a bad slot is an error, never a request for the base page.

See [on-disk format versions](#on-disk-format-versions) for the upgrade order.

For a partial page write, PBKFS applies any existing delta before changing the requested bytes, then computes the new delta against the original base page.

### Truncate and unlink for datafiles

- The `.pbkfs-truncate0` marker records a relation's logical EOF and the
  surviving backup prefix in bytes. A numeric marker (`length`) has no
  surviving prefix. `length:base_end` preserves full backup pages below the
  block-aligned `base_end`. Readers that only support numeric markers cannot
  interpret this form.
- Shrinking clips trailing `.patch` slots and `.full` pages. If EOF falls inside a page, the retained bytes of that page and a zero-filled tail are stored together as a full page. Truncating to zero removes both delta files and leaves an empty backing file for reopen and fsync.
- Extending a truncated relation increases its logical EOF without moving the backup boundary. A missing delta above that boundary reads as zeros. Patches there are relative to a zero page, not the discarded backup page.
- The marker is replaced by rename under the relation lock; normal fsync also syncs its parent directory. A malformed marker is an error in the overlay, not a zero-length relation.
- Unlink removes the diff copy plus `.patch`/`.full` and clears cached bitmaps.
- File and block locks are keyed by path and by (path, block) respectively.
  Rename locks both paths without transferring lock entries between them.
  Each entry survives until the last holder or waiter releases its reference,
  including when an operation returns an error.

### fsync and `--perf-unsafe`
- Normal mode: `fsync` on a datafile syncs any touched `.patch`/`.full`/diff pieces; on regular files it syncs the diff copy (or the base file if untouched).
- `--perf-unsafe`: `fsync` becomes a no-op that only records “dirty paths”. Dirty paths are flushed and `.pbkfs-dirty` is removed on clean unmount.

### WAL writes under `--no-wal`
When `--no-wal` is enabled:
- Writes to `pg_wal/*` are not persisted to `pbk_diff`; pbkfs tracks only logical size/metadata in memory for the duration of the mount.
- This makes the diff directory intentionally **non-resumable** (cannot be safely reused across mounts).

## Durability and performance switches
- `--perf-unsafe`: skips fsync for datafiles for performance; creates `.pbkfs-dirty` in `pbk_diff` and expects a clean unmount to flush/clear state. A subsequent mount refuses to proceed unless `--force` is used to acknowledge potential data loss.
- `--no-wal`: WAL writes (`pg_wal`) become virtual and are not persisted, making the diff directory non-resumable by design (pbkfs refuses to reuse a diff that has ever been mounted with `--no-wal`).

## Ownership, locking, and safety
- Binding enforces single-owner semantics: a diff directory is bound to one backup selection and one mount target, and tracks the owner PID to prevent concurrent mounts.
- On mount reuse, stale lock recovery is supported (if the recorded owner PID is not alive).
- `pbkfs cleanup` removes diff data and clears lock/binding metadata; it rejects cleanup if an active owner is detected unless `--force` is used.
- `pbkfs unmount` tries a graceful shutdown via the recorded worker PID, then falls back to OS unmount (`fusermount -u` / `umount`). It is designed to handle broken FUSE mountpoints that return “Transport endpoint is not connected”.

## Observability and control plane
- Logging is implemented via `tracing`:
  - console mode: stderr,
  - background mode: file (default) or journald; text/json formats.
- `pbkfs stat` signals the worker and prints a refreshed snapshot from `<pbk_target>/.pbkfs/stat`:
  - `SIGUSR1` dumps counters,
  - `SIGUSR2` dumps and resets counters (`--counters-reset`).
  - CLI clients lock the transient stat file before clearing it and signalling the worker. They wait up to two seconds for a complete snapshot from the expected PID. A failed request can leave the file empty. JSON clients never rewrite the worker response; text clients format it under the same lock.

## Tests

- Unit tests cover chain resolution, overlay/delta logic and binding.
- [CLI contracts](tests/contract/cli_contract_tests.rs) check argument
  validation, help text, command examples and feature-specific availability.
- The opt-in Rust suites use real FUSE and disposable PostgreSQL clusters.
  They skip by default. When enabled, missing prerequisites fail the test.
  See [commands and prerequisites](README.md#real-pg_basebackup-tests) and
  [qualification results](specs/013-pg-basebackup/qualification.md).
  - `integration_pg_basebackup_e2e_tests`: plain chains with and without
    promotion, external targets, tar and compression, SQL and WAL recovery,
    remount and crash recovery.
  - `integration_pg_basebackup_s3_e2e_tests`: a private MinIO instance,
    all five layouts, both WAL modes, range reads and source substitution.
  - `integration_real_postgres_e2e_tests` separately covers pg_probackup.
