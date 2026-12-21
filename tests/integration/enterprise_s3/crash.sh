#!/usr/bin/env bash
# Exercise crash recovery only in the synthetic, already verified DELTA fixture.
set -euo pipefail
cd "$1"
ref=$2
export PGHOST=$PWD
bin=$PBKFS_BIN
m=$PWD/mnt
[[ $PBKFS_E2E_ENTERPRISE == 1 && -s $ref.agg && ! -e diff/.pbkfs-binding.json ]]
start() { pg_ctl -D "$m" -l "$PWD/$1.log" -o "-p $PGPORT -k $PWD -c archive_mode=off -c listen_addresses=''" -w start; }
sql() { psql -XAt -v ON_ERROR_STOP=1 -c "$1"; }
id=$(jq -er '.[0].backups[0].id' ../chain.json)
"$bin" mount --console -B s3://pbs3/repo -I lab -i "$id" -D "$m" -d "$PWD/diff" \
    --log-file "$PWD/crash.log" --s3-cache-memory 16MiB --s3-cache-disk 64MiB --s3-cache-dir "$PWD/cache" >console.log 2>&1 &
pid=$!
finish() {
    if [[ -n $pid && /proc/$pid/exe -ef $bin ]]; then
        if [[ -f mnt/postmaster.pid ]]; then pg_ctl -D "$m" -m immediate -w stop; fi
        kill -TERM "$pid"
        wait "$pid"
    fi
}
trap finish EXIT
for _ in {1..300}; do
    if mountpoint -q mnt && [[ -f mnt/PG_VERSION ]]; then break; fi
    kill -0 "$pid"
    sleep .1
done
mountpoint -q mnt
start original
sql 'select rev,count(*),sum(id),sum(length(payload)) from fact group by rev order by rev' >crash.agg
cmp crash.agg "$ref.agg"
"$bin" stat -D "$m" --format json | jq -e '.s3.cache.disk_writes>0 and .s3.transport.get_errors==0'
sql 'checkpoint'
sql 'update fact set rev=789 where id=90000'
query='select id,rev,md5(payload) from fact where id=90000'
sql "$query" >committed
grep -q '^90000|789|' committed
pg_ctl -D "$m" -m immediate -w stop
[[ /proc/$pid/exe -ef $bin && $(jq -er .owner_pid diff/.pbkfs-binding.json) == "$pid" ]]
kill -KILL "$pid"
rc=0
wait "$pid" || rc=$?
pid=''
[[ $rc == 137 ]]
if grep -Fq " $m " /proc/self/mountinfo; then fusermount3 -u "$m"; fi
[[ -e diff/.pbkfs-lock && -z $(ls -A cache) ]]
"$bin" mount --wait -D "$m" -d "$PWD/diff" --log-file "$PWD/recover.log"
start recovered
sql "$query" >after
cmp committed after
grep -F 'automatic recovery in progress' recovered.log
grep -F 'redo done at' recovered.log
[[ $(sql 'select pg_is_in_recovery()') == f ]]
pg_ctl -D "$m" -m fast -w stop
"$bin" unmount -D "$m" --wait
"$bin" cleanup -d "$PWD/diff"
echo 'PASS immediate PostgreSQL stop, SIGKILL of PBKFS, remount and redo'
