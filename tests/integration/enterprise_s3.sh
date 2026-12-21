#!/usr/bin/env bash
# Run as the PostgreSQL owner on an isolated Enterprise fixture. No S3 writes.
set -euo pipefail
umask 077
: "${PBKFS_E2E_ENTERPRISE:?set to 1 only on an isolated test host}"
: "${PBKFS_BIN:?absolute path}" "${PGPORT:?private test port}"
[[ $PBKFS_E2E_ENTERPRISE == 1 && $EUID != 0 && $PBKFS_BIN == /* && -x $PBKFS_BIN ]]
[[ $# == 5 && $1 == s3://* && $3 =~ ^[A-Z0-9]+$ && $4 == /* && $5 == /* && ! -e $5 ]]
store=$1 instance=$2 id=$3 reference=$4 root=$5
for suffix in point hot join copy agg log; do test -s "$reference.$suffix"; done
here=$(dirname "$(realpath "$0")")
points=$here/enterprise_s3_points.sql
profile=${PBKFS_ENTERPRISE_PROFILE-small}
rows=${PBKFS_E2E_ENTERPRISE_ROWS:-}
if [[ -n $rows ]]; then
    [[ $rows =~ ^[1-9][0-9]*$ && -r $points ]]
    for i in {0..3}; do test -s "$reference.client$i"; done
fi
mkdir "$root"; cd "$root"
export PGHOST=$PWD PGUSER=postgres PGDATABASE=postgres LC_ALL=C TMPDIR=$PWD
mkdir diff mnt cache
pg=false
cleanup() {
    if mountpoint -q mnt; then
        if [[ $pg == true || -f mnt/postmaster.pid ]]; then pg_ctl -D mnt -m fast -w stop; fi
        "$PBKFS_BIN" unmount -D "$PWD/mnt" --wait
    fi
}
trap cleanup EXIT
start() {
    pg_ctl -D "$PWD/mnt" -l "$PWD/$1.log" -o "-p $PGPORT -k $PWD -c archive_mode=off -c listen_addresses=''" -w start
    pg=true
}
stop() {
    pg_ctl -D "$PWD/mnt" -m fast -w stop
    pg=false
    "$PBKFS_BIN" unmount -D "$PWD/mnt" --wait
    if mountpoint -q mnt; then exit 1; fi
}
sql() { psql -XAt -v ON_ERROR_STOP=1 -c "$1"; }
point() { sql 'select id,rev,md5(payload) from fact where id=90000'; }
lsns() {
    awk '/consistent recovery state reached at/{print $NF; c++} /redo done at/{sub(/^.*redo done at /,""); print $1; r++} END{if(c!=1 || r!=1) exit 1}' "$1"
}
case $profile in
    small|noise|raw) opts=(--s3-cache-memory 16MiB --s3-cache-disk 64MiB --s3-cache-dir "$PWD/cache") ;;
    10gb|100gb) opts=() ;;
    ram16) opts=(--s3-cache-memory 16GiB) ;;
    *) echo "unknown Enterprise profile: $profile" >&2; exit 1 ;;
esac
stats() { "$PBKFS_BIN" stat -D "$PWD/mnt" --format json >"$1.json"; }
mark() { printf '%s %s\n' "$1" "$(date +%s%N)" >>timings; }
mark begin
"$PBKFS_BIN" mount --wait --timeout 180 -B "$store" -I "$instance" -i "$id" -d "$PWD/diff" -D "$PWD/mnt" \
    --log-file "$PWD/mount.log" "${opts[@]}"
mark mounted
mountpoint -q mnt
jq -e --arg id "$id" '.diff_format_version==6 and .source.type=="pg_probackup_s3" and .source.chain[0]==$id' diff/.pbkfs-binding.json
[[ ! -e mnt/database_map && $(cat mnt/PG_VERSION) == 16 ]]
start cold
point >./point
mark first
stats first
point >./hot
sql 'select id,label,rev,md5(payload) from fact join dim using(id) order by id' >./join
sql 'copy (select * from small order by id) to stdout' >copy
if [[ -n $rows ]]; then
    pids=()
    for i in {0..3}; do
        psql -XAt -v ON_ERROR_STOP=1 -v client_id="$i" -v rows="$rows" -f "$points" >"client$i" &
        pids+=("$!")
    done
    failed=0
    for pid in "${pids[@]}"; do wait "$pid" || failed=1; done
    [[ $failed == 0 ]]
    for i in {0..3}; do cmp "$reference.client$i" "client$i"; done
fi
stats points
mark scan
sql 'select rev,count(*),sum(id),sum(length(payload)) from fact group by rev order by rev' >agg
mark scanned
stats stats
for suffix in point hot join copy agg; do cmp "$reference.$suffix" "$suffix"; done
lsns cold.log >actual.lsn; lsns "$reference.log" >expected.lsn; cmp expected.lsn actual.lsn
bash "$here/enterprise_s3/measure.sh" "$profile" "$id"
jq -e '.s3.transport | .get_errors==0 and .get>0 and .list>0 and .wal_bytes>0 and .bytes==(.metadata_bytes+.data_bytes+.wal_bytes)' stats.json
jq -e '.s3.cache.counters | .scheduled>0 and .used>0 and .errors==0' stats.json
sql 'update fact set rev=777 where id=90000'
stop
[[ -z $(ls -A cache) ]]
cp diff/.pbkfs-binding.json saved.json
if "$PBKFS_BIN" mount --wait -D "$PWD/mnt" -d "$PWD/diff" --force >force.log 2>&1; then exit 1; fi
grep -q -- '--force' force.log
cmp saved.json diff/.pbkfs-binding.json
mkdir changed
jq '.source.sha256=("0" * 64)' saved.json >changed/.pbkfs-binding.json
cp changed/.pbkfs-binding.json changed.json
if "$PBKFS_BIN" mount --wait -D "$PWD/mnt" -d "$PWD/changed" >changed.log 2>&1; then exit 1; fi
grep -q 'pg_probackup_s3 identity changed' changed.log
cmp changed.json changed/.pbkfs-binding.json
[[ $(find changed -mindepth 1 | wc -l) -eq 1 ]]
"$PBKFS_BIN" mount --wait -D "$PWD/mnt" -d "$PWD/diff" --log-file "$PWD/reuse.log"
start reuse
point | grep '^90000|777|'
stop
"$PBKFS_BIN" cleanup -d "$PWD/diff"
[[ ! -e diff/.pbkfs-binding.json ]]
printf 'PASS %s SQL, WAL, stats, reuse, cleanup\n' "$id"
