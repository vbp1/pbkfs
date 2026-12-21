#!/usr/bin/env bash
# Called after comparing the scanner's results with the reference restore.
set -euo pipefail
profile=$1 id=$2
awk '{ t[$1]=$2 } END {
    if (!(t["begin"] > 0 && t["begin"] < t["mounted"] && t["mounted"] < t["first"] &&
          t["first"] < t["scan"] && t["scan"] < t["scanned"])) exit 1
    printf "TIMING mount_ms=%.2f first_sql_ms=%.2f scan_ms=%.2f\n",
        (t["mounted"]-t["begin"])/1e6,(t["first"]-t["begin"])/1e6,(t["scanned"]-t["scan"])/1e6
}' timings
jq -esc --arg profile "$profile" --arg id "$id" '
    map(.s3) | .[0].transport as $first | .[1].transport as $before | .[2].transport as $end |
    select(length==3 and all(.[]; .transport.get_errors==0 and .cache.counters.errors==0)) |
    {profile:$profile, id:$id, first_get:$first.get, first_bytes:$first.bytes,
     scan_get:($end.get-$before.get), scan_bytes:($end.bytes-$before.bytes), cache:.[2].cache}' \
    first.json points.json stats.json
case $profile in
    small|noise|raw) jq -e '.s3.cache | .slots==16 and .disk_slots==64 and .disk_writes>0' stats.json ;;
    10gb|100gb) jq -e '.s3.cache | .slots==256 and .window_bytes==1048576 and .disk_slots==0' stats.json ;;
    ram16)
        jq -e '.s3.cache | .slots==16384 and .window_bytes==1048576 and .occupied>=.slots-.reserved and .occupied+.pending<=.slots' stats.json
        # Independent streams can fill the speculative reserve without promoting it.
        rel=$(psql -XAt -v ON_ERROR_STOP=1 -c "select pg_relation_filepath('fact')")
        [[ $rel =~ ^base/[0-9]+/[0-9]+$ ]]
        for i in {1..12}; do
            dd if="mnt/$rel.$i" bs=1M count=2 status=none >/dev/null
            sleep .1
            "$PBKFS_BIN" stat -D "$PWD/mnt" --format json >reserve.json
            if jq -e '.s3.cache | .occupied==16384 and .pending==0' reserve.json >/dev/null; then break; fi
        done
        jq -e '.s3.transport.get_errors==0 and (.s3.cache | .occupied==16384 and .pending==0 and .counters.errors==0)' reserve.json
        pid=$(jq -er '.owner_pid' diff/.pbkfs-binding.json)
        [[ $pid =~ ^[0-9]+$ && /proc/$pid/exe -ef $PBKFS_BIN ]]
        grep -E '^Vm(HWM|RSS):' "/proc/$pid/status"
        ;;
    *) exit 1 ;;
esac
