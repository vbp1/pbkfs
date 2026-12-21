#!/usr/bin/env bash
# Entry point: the Cargo harness provides an allowlisted environment.
set -euo pipefail
umask 077
fail() { echo "Enterprise S3: $*" >&2; exit 1; }
[[ ${PBKFS_E2E_ENTERPRISE:-} == 1 && $EUID != 0 && -r /dev/fuse && -w /dev/fuse ]] ||
    fail 'requires an unprivileged user with read/write access to /dev/fuse'
profile=${PBKFS_ENTERPRISE_PROFILE-small}
case $profile in
    small|noise|raw) rows=300000; space=5 ;;
    10gb) rows=9600000; space=60 ;;
    100gb|ram16) rows=96000000; space=600 ;;
    *) fail "unknown profile $profile; use small, noise, raw, 10gb, 100gb or ram16" ;;
esac
if [[ $profile == ram16 ]]; then
    awk '/MemAvailable:/{ok=$2>32*1024*1024}END{exit !ok}' /proc/meminfo || fail 'need 32 GiB available RAM'
fi
export LC_ALL=C
if [[ -v POSTGRES_BIN_DIR ]]; then
    [[ $POSTGRES_BIN_DIR == /* && -x $POSTGRES_BIN_DIR/postgres ]] || fail 'invalid POSTGRES_BIN_DIR'
    PATH=$POSTGRES_BIN_DIR:$PATH
fi
for tool in jq openssl python3 initdb postgres pg_ctl psql fusermount3 mountpoint realpath; do
    command -v "$tool" >/dev/null || fail "missing $tool"
done
here=$(dirname "$(realpath "$0")")
bin=${PBKFS_BIN:?}
minio=$(command -v "${PBKFS_MINIO_BIN-minio}") || fail 'missing minio'
mc=$(command -v "${PBKFS_MC_BIN-mc}") || fail 'missing mc'
pb=$(command -v "${PG_PROBACKUP_BIN-pg_probackup}") || fail 'missing pg_probackup'
for exe in "$minio" "$mc" "$pb" "$bin"; do
    [[ $exe == /* && -x $exe && -f $exe ]] || fail "expected absolute executable: $exe"
done
[[ $($mc --version) == 'mc version RELEASE.'* ]] || fail 'expected MinIO Client (mc)'
[[ $pb =~ ^/[a-zA-Z0-9_./-]+$ ]] || fail 'unsafe pg_probackup path for archive_command'
[[ $($pb --version) == 'pg_probackup 2.8.5 enterprise '* && $(postgres --version) == *' 16.'* ]] ||
    fail 'requires pg_probackup Enterprise 2.8.5 and Postgres Pro Enterprise 16'
base=$(realpath -e "${TMPDIR-/tmp}")
[[ -w $base && $base =~ ^/[a-zA-Z0-9_./-]+$ && ${#base} -le 50 ]] || fail 'use a short writable TMPDIR without spaces'
available=$(df -B1 --output=avail "$base" | tail -1)
((available >= space * 1000000000)) || fail "need $space GB free under $base"
port=$(python3 - <<'PY'
import socket
with socket.socket() as s:
    s.bind(('127.0.0.1', 0))
    print(s.getsockname()[1])
PY
)
root=$(mktemp -d "$base/pbe.XXXXXXXX")
server=''
cleanup() {
    local rc=$? busy=0 dir
    trap - EXIT INT TERM
    set +e
    cd "$root" || exit 1
    for dir in src restored */mnt; do
        [[ -d $dir ]] || continue
        if [[ -f $dir/postmaster.pid ]]; then
            pg_ctl -D "$dir" -m immediate -w stop || busy=1
        fi
        if mountpoint -q "$dir"; then
            "$bin" unmount --wait -D "$root/$dir" || busy=1
        fi
    done
    if [[ -n $server ]]; then
        if kill -0 "$server" 2>/dev/null; then kill "$server" || rc=1; else rc=1; fi
        wait "$server" || rc=1
    fi
    if ((rc || busy)); then
        for f in source.log FULL.log PAGE.log DELTA.log */cold.log */mount.log */console.log */recovered.log; do
            if [[ -f $f ]]; then tail -n 8 "$f" >&2; fi
        done
    fi
    # Never traverse a live or disconnected FUSE mount during recursive cleanup.
    if ((busy)) || ! awk -v p="$root/" 'index($5,p)==1{exit 1}' /proc/self/mountinfo; then
        fail "busy test directory; inspect $root"
    fi
    cd / || exit 1
    rm -rf --one-file-system -- "$root" || rc=1
    exit "$rc"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
cd "$root"
export HOME=$root TMPDIR=$root PGHOST=$root PGUSER=postgres PGDATABASE=postgres PGPORT=52901
endpoint=http://127.0.0.1:$port
user=$(openssl rand -hex 8)
password=$(openssl rand -hex 24)
MINIO_ROOT_USER=$user MINIO_ROOT_PASSWORD=$password MINIO_BROWSER=off \
    "$minio" server --address "127.0.0.1:$port" "$root/data" >minio.log 2>&1 &
server=$!
admin() {
    MC_CONFIG_DIR=$root/mc MC_HOST_lab="http://$user:$password@127.0.0.1:$port" "$mc" "$@"
}
for _ in {1..100}; do
    kill -0 "$server" || fail 'MinIO exited during startup'
    if admin admin info lab >/dev/null 2>&1; then break; fi
    sleep .2
done
kill -0 "$server"
admin admin info lab >/dev/null
admin mb lab/pbs3
account() {
    local actions='"s3:ListBucket","s3:GetObject"'
    if [[ $1 == writer ]]; then
        actions+=',"s3:GetBucketPolicy","s3:GetBucketLocation","s3:GetBucketVersioning","s3:PutObject","s3:AbortMultipartUpload","s3:DeleteObject"'
    fi
    printf '{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":[%s],"Resource":["arn:aws:s3:::pbs3","arn:aws:s3:::pbs3/*"]}]}' "$actions" >policy
    admin admin accesskey create --json --policy policy lab/ | jq -ec 'select(.accessKey and .secretKey)'
}
inventory() {
    admin ls --recursive --json lab/pbs3 | jq -ec 'if .status=="success" and .key and .etag then [.key,.size,.etag] else error("invalid inventory") end' | sort
}
writer=$(account writer)
reader=$(account reader)
export PG_PROBACKUP_S3_HOST=127.0.0.1 PG_PROBACKUP_S3_PORT=$port PG_PROBACKUP_S3_REGION=us-east-1
export PG_PROBACKUP_S3_BUCKET_NAME=pbs3 PG_PROBACKUP_S3_HTTPS=OFF
export PG_PROBACKUP_S3_ACCESS_KEY PG_PROBACKUP_S3_SECRET_ACCESS_KEY
PG_PROBACKUP_S3_ACCESS_KEY=$(jq -er .accessKey <<<"$writer")
PG_PROBACKUP_S3_SECRET_ACCESS_KEY=$(jq -er .secretKey <<<"$writer")
echo "Enterprise S3 profile=$profile rows=$rows"
bash "$here/fixture.sh" "$pb" "$profile" "$rows" "$here"
unset PG_PROBACKUP_S3_ACCESS_KEY PG_PROBACKUP_S3_SECRET_ACCESS_KEY writer
inventory >before
export AWS_REGION=us-east-1 AWS_ENDPOINT_URL_S3=$endpoint AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY
AWS_ACCESS_KEY_ID=$(jq -er .accessKey <<<"$reader")
AWS_SECRET_ACCESS_KEY=$(jq -er .secretKey <<<"$reader")
export PGPORT=52904 PBKFS_E2E_ENTERPRISE_ROWS=$rows PBKFS_ENTERPRISE_PROFILE=$profile
for layer in FULL PAGE DELTA; do
    if ((rows > 300000)) && [[ $layer != DELTA ]]; then continue; fi
    id=$(jq -er --arg layer "$layer" '.[0].backups[] | select(."backup-mode"==$layer) | .id' chain.json)
    echo "Checking $layer $id"
    bash "$here/../enterprise_s3.sh" s3://pbs3/repo lab "$id" "$root/$layer" "$root/run-$layer"
done
if ((rows == 300000)); then
    bash "$here/crash.sh" "$root/run-DELTA" "$root/DELTA"
fi
inventory >after
cmp before after
echo "PASS unchanged inventory: $(wc -l <after) objects"
