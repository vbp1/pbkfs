#!/usr/bin/env bash
# Run as a regular user on Linux with PostgreSQL 17–19 bin and fusermount in PATH.
# PBKFS_BIN=/absolute/path/to/pbkfs bash tests/integration/pg_basebackup_e2e.sh [--major 17|18|19] [--large] [--promote]
set -euo pipefail
exec python3 -I -B -u "$(dirname -- "$0")/pg_basebackup_e2e.py" "$@"
