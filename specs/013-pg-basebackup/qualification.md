# Native backup qualification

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
