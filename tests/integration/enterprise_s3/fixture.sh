#!/usr/bin/env bash
# Called in the suite's private work directory, with writer credentials only.
set -euo pipefail
exe=$1 profile=$2 rows=$3 here=$4
[[ ${PBKFS_E2E_ENTERPRISE:-} == 1 && $EUID != 0 && $PWD == "$TMPDIR" && $PWD == */pbe.???????? ]]
[[ ! -e src && ! -e restored && ! -L restored && ! -L src ]]
pb() { "$exe" "$1" --s3=minio -B /repo --instance=lab "${@:2}"; }
sql() { psql -XAt -v ON_ERROR_STOP=1 "$@"; }
backup() {
    local opts=(--compress-algorithm=lz4 --compress-level=1)
    if [[ $profile == raw ]]; then opts=(--compress-algorithm=none); fi
    if [[ $1 != PAGE ]]; then opts+=(--stream); fi
    # Backup IDs are based on whole seconds.
    if [[ $1 != FULL ]]; then sleep 1; fi
    pb backup -b "$1" "${opts[@]}" -j 4 --archive-timeout=60
}
insert() {
    local payload
    case $profile in
        noise|raw) payload='gen_random_bytes(640)' ;;
        small) payload='repeat(md5(i::text),20)' ;;
        *) payload="repeat((select string_agg(md5(i::text||':'||n),'') from generate_series(0,9) n),2)" ;;
    esac
    sql -c "insert into fact select i,$1,$payload from generate_series($2,$3) i"
}
"$exe" init --s3=minio -B /repo
initdb -D src -k --no-locale -E UTF8 -U postgres
pb add-instance -D "$PWD/src"
pb set-config -p "$PGPORT"
cat >>src/postgresql.conf <<CONF
listen_addresses = ''
unix_socket_directories = '$PWD'
port = $PGPORT
shared_buffers = '64MB'
max_connections = 25
archive_mode = on
archive_command = '$exe archive-push --s3=minio -B /repo --instance=lab --wal-file-path=%p --wal-file-name=%f'
autovacuum = off
log_line_prefix = '%m [%p] '
CONF
pg_ctl -D src -l source.log -w start
sql -c 'select pg_switch_wal()'
for i in {1..30}; do
    if [[ $(sql -c 'select archived_count>0 from pg_stat_archiver') == t ]]; then break; fi
    sleep 1
done
[[ $(sql -c 'select archived_count>0 and failed_count=0 from pg_stat_archiver') == t ]]
if [[ $profile == noise || $profile == raw ]]; then
    sql -c 'create extension pgcrypto'
    kind=bytea
else
    kind=text
fi
sql -c "create table fact(id int primary key, rev int, payload $kind) with (fillfactor=75)"
insert 0 1 "$rows"
sql <<'SQL'
create table dim(id int primary key references fact, label text);
insert into dim values (100,'page'),(10000,'both'),(20000,'delta'),(90000,'full');
create table small(id int primary key);
insert into small select generate_series(1,1000);
vacuum analyze;
SQL
backup FULL
sql <<'SQL'
update fact set rev=1 where id in (100,10000);
delete from fact where id between 120000 and 120009;
truncate small;
insert into small select generate_series(11,17);
SQL
insert 1 "$((rows+1))" "$((rows+1000))"
backup PAGE
sql -c 'update fact set rev=2 where id in (10000,20000); insert into small values (21)'
insert 2 "$((rows+1001))" "$((rows+2000))"
backup DELTA
sql -c "select 'database_bytes',pg_database_size(current_database())"
[[ $(sql -c 'select failed_count from pg_stat_archiver') == 0 ]]
pg_ctl -D src -m fast -w stop
pb show --format=json >chain.json
codec=lz4
if [[ $profile == raw ]]; then codec=none; fi
jq -e --arg codec "$codec" '.[0].backups |
    map(."backup-mode") == ["DELTA","PAGE","FULL"] and
    map(.wal) == ["STREAM","ARCHIVE","STREAM"] and
    all(.[]; .status=="OK" and ."compress-alg"==$codec and (.id|test("^[A-Z0-9]+$")))' chain.json
export PGPORT=52902
for layer in FULL PAGE DELTA; do
    if ((rows > 300000)) && [[ $layer != DELTA ]]; then continue; fi
    id=$(jq -er --arg layer "$layer" '.[0].backups[] | select(."backup-mode"==$layer) | .id' chain.json)
    opts=()
    if [[ $layer == PAGE ]]; then opts+=(--recovery-target=immediate --recovery-target-action=promote); fi
    pb validate -i "$id" -j 4
    mkdir restored
    pb restore -i "$id" -j 4 -D "$PWD/restored" "${opts[@]}"
    pg_ctl -D restored -l "$layer.log" -o "-p $PGPORT -k $PWD -c archive_mode=off -c listen_addresses=''" -w start
    sql -c 'select id,rev,md5(payload) from fact where id=90000' >"$layer.point"
    sql -c 'select id,rev,md5(payload) from fact where id=90000' >"$layer.hot"
    sql -c 'select id,label,rev,md5(payload) from fact join dim using(id) order by id' >"$layer.join"
    sql -c 'copy (select * from small order by id) to stdout' >"$layer.copy"
    sql -c 'select rev,count(*),sum(id),sum(length(payload)) from fact group by rev order by rev' >"$layer.agg"
    for i in {0..3}; do
        sql -v client_id="$i" -v rows="$rows" -f "$here/../enterprise_s3_points.sql" >"$layer.client$i"
        [[ $(wc -l <"$layer.client$i") == 64 ]]
    done
    pg_ctl -D restored -m fast -w stop
    rm -rf -- "$PWD/restored"
done
