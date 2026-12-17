#!/usr/bin/env bash
# Throughput of barman-cloud-backup (static musl build from the Dockerfile)
# against the compose MinIO, on a dedicated PostgreSQL 17 container with a
# generated pgbench database. Compares the binaries of two git revisions,
# e.g. before/after an allocator change:
#
#   make compat-up it-image
#   tests/bench/backup_bench.sh <rev-a> <rev-b>     # default: HEAD~1 HEAD
#
# Env: SCALE (pgbench scale, default 200 = ~3 GiB), RUNS (default 2),
# COMPRESSIONS (default "zstd gzip none"), JOBS (default 4),
# PLATFORM (default: the docker host's). Nothing large is written to the repo:
# binaries go to a temp dir, the cluster lives in a container that is removed
# at the end (KEEP_PG=1 keeps it to skip data generation next time), and the
# uploaded backups are deleted from MinIO.
set -euo pipefail

REPO=$(cd "$(dirname "$0")/../.." && pwd)
REV_A=${1:-HEAD~1}
REV_B=${2:-HEAD}
SCALE=${SCALE:-200}
RUNS=${RUNS:-2}
COMPRESSIONS=${COMPRESSIONS:-"zstd gzip none"}
JOBS=${JOBS:-4}
PG=barman-rs-bench-pg
NET=compat_default
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"; [[ "${KEEP_PG:-0}" == 1 ]] || docker rm -f "$PG" >/dev/null 2>&1 || true' EXIT

log() { printf '[bench] %s\n' "$*" >&2; }

build() { # rev -> $TMP/<rev>/barman-cloud
  local rev=$1 dir="$TMP/$1"
  mkdir -p "$dir/src"
  git -C "$REPO" archive "$rev" | tar -x -C "$dir/src"
  log "building $rev ($(git -C "$REPO" rev-parse --short "$rev"))"
  docker buildx build ${PLATFORM:+--platform "$PLATFORM"} --target rustbin -o "type=local,dest=$dir/out" "$dir/src" >&2
  cp "$dir/out/venv/bin/barman-cloud" "$dir/barman-cloud"
}

start_pg() {
  if ! docker inspect "$PG" >/dev/null 2>&1; then
    docker run -d --name "$PG" --network "$NET" -e POSTGRES_PASSWORD=postgres \
      -e AWS_ACCESS_KEY_ID=minioadmin -e AWS_SECRET_ACCESS_KEY=minioadmin -e AWS_DEFAULT_REGION=us-east-1 \
      barman-rs-it-pg postgres -c wal_level=replica -c archive_mode=on -c archive_command=/bin/true >/dev/null
  fi
  until docker exec "$PG" pg_isready -U postgres >/dev/null 2>&1; do sleep 1; done
  if [[ "$(docker exec -u postgres "$PG" psql -Atc "SELECT 1 FROM pg_database WHERE datname='bench'")" != 1 ]]; then
    log "generating pgbench scale $SCALE"
    docker exec -u postgres "$PG" createdb bench
    docker exec -u postgres "$PG" pgbench -q -i -s "$SCALE" bench >&2
    docker exec -u postgres "$PG" psql -qc CHECKPOINT
  fi
}

# Runs one backup; prints "<milliseconds> <peak RSS KiB>".
run_one() { # bin compression prefix
  local bin=$1 comp=$2 prefix=$3 flag=()
  [[ $comp == none ]] || flag=("--$comp")
  docker exec -u postgres "$PG" sh -c '
    start=$(date +%s%N)
    "$0" "$@" & pid=$!; hwm=0
    while kill -0 $pid 2>/dev/null; do
      h=$(awk "/VmHWM/ {print \$2}" /proc/$pid/status 2>/dev/null || true); [ -n "$h" ] && hwm=$h; sleep 0.2
    done
    wait $pid; rc=$?; end=$(date +%s%N)
    [ $rc -eq 0 ] || { echo "backup failed: $rc" >&2; exit $rc; }
    echo "$(( (end - start) / 1000000 )) $hwm"' \
    "$bin" ${flag[@]+"${flag[@]}"} -J "$JOBS" -h /var/run/postgresql --endpoint-url http://minio:9000 "s3://test/$prefix" pg
}

cleanup_prefix() {
  docker exec compat-minio-1 mc rm --recursive --force "bench/test/$1" >/dev/null 2>&1 || true
}

build "$REV_A"
build "$REV_B"
start_pg
docker exec compat-minio-1 mc alias set bench http://127.0.0.1:9000 minioadmin minioadmin >/dev/null
docker exec "$PG" mkdir -p /opt/barman-rs/bench/a /opt/barman-rs/bench/b
docker cp "$TMP/$REV_A/barman-cloud" "$PG:/opt/barman-rs/bench/a/barman-cloud"
docker cp "$TMP/$REV_B/barman-cloud" "$PG:/opt/barman-rs/bench/b/barman-cloud"
docker exec "$PG" sh -c 'chmod 755 /opt/barman-rs/bench/*/barman-cloud; for d in a b; do ln -sf barman-cloud /opt/barman-rs/bench/$d/barman-cloud-backup; done'
size=$(docker exec -u postgres "$PG" psql -Atc "SELECT sum(pg_database_size(oid)) FROM pg_database")
log "cluster size: $((size >> 20)) MiB, jobs $JOBS, runs $RUNS"

printf '%-6s %-10s %-5s %10s %10s %14s\n' comp rev run seconds MiB/s peak_rss_MiB
for comp in $COMPRESSIONS; do
  for run in $(seq 1 "$RUNS"); do
    for side in a b; do
      rev=$REV_A; [[ $side == b ]] && rev=$REV_B
      prefix="bench-$side-$comp-$run-$$"
      read -r ms hwm < <(run_one "/opt/barman-rs/bench/$side/barman-cloud-backup" "$comp" "$prefix")
      cleanup_prefix "$prefix"
      awk -v c="$comp" -v r="$rev" -v n="$run" -v ms="$ms" -v sz="$size" -v h="$hwm" \
        'BEGIN { printf "%-6s %-10s %-5s %10.1f %10.1f %14.1f\n", c, r, n, ms / 1000, sz / 1048576 / (ms / 1000), h / 1024 }'
    done
  done
done
