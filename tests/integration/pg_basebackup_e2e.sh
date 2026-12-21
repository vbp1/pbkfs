#!/usr/bin/env bash
# Run as a regular user on Linux with PostgreSQL 18 bin and fusermount in PATH.
# PBKFS_BIN=/absolute/path/to/pbkfs bash tests/integration/pg_basebackup_e2e.sh [--large]
set -euo pipefail
exec python3 -I -B -u "$(dirname -- "$0")/pg_basebackup_e2e.py" "$@"
