#!/usr/bin/env bash
# End-to-end test of the Rust barman-cloud sidecar image on a throwaway kind
# cluster: CNPG 1.30.2 + plugin-barman-cloud v0.16.0 (SIDECAR_IMAGE = our image)
# + MinIO. Checks scheduled and on-demand plugin backups, WAL archiving,
# bootstrap.recovery with PITR, and the retention policy run.
#
# Exit 0 only if every check passes. The kind cluster is always deleted at the
# end (set KEEP_CLUSTER=1 to keep it for debugging). Nothing is pushed to a
# registry: the image is loaded with `kind load docker-image`.
#
# All kind/kubectl calls use a dedicated kubeconfig under .tools/; the user's
# default kubeconfig is never read or written.
#
# Env: IMAGE (skip the build and use this local image), KEEP_CLUSTER=1,
#      SKIP_OTHER_ARCH=1 (do not build/check the non-host arch),
#      IMAGE_CHECKS_ONLY=1 (stop after the image checks, no cluster).
set -euo pipefail

REPO=$(cd "$(dirname "$0")/../.." && pwd)
E2E="$REPO/tests/e2e"
TOOLS="$REPO/.tools"
CLUSTER_NAME=barman-rs-e2e
NS=e2e

KIND_VERSION=v0.33.0
CERT_MANAGER_VERSION=v1.22.0
CNPG_VERSION=1.30.2
PLUGIN_VERSION=v0.16.0

export KUBECONFIG="$TOOLS/kind-kubeconfig"
mkdir -p "$TOOLS"

log() { printf '\n=== %s  %s\n' "$(date -u +%H:%M:%S)" "$*"; }
fail() { printf '\nFAIL: %s\n' "$*" >&2; exit 1; }
k() { kubectl --kubeconfig "$KUBECONFIG" "$@"; }
psql_src() { k -n "$NS" exec pg-src-1 -c postgres -- psql -X -v ON_ERROR_STOP=1 -U postgres -d app -tAc "$1"; }
psql_restore() { k -n "$NS" exec pg-restore-1 -c postgres -- psql -X -v ON_ERROR_STOP=1 -U postgres -d app -tAc "$1"; }

# --- kind binary -------------------------------------------------------------
os=$(uname -s | tr '[:upper:]' '[:lower:]')
case "$(uname -m)" in x86_64|amd64) arch=amd64 ;; arm64|aarch64) arch=arm64 ;; *) fail "unsupported arch $(uname -m)" ;; esac
KIND="$TOOLS/kind-$KIND_VERSION"
if [[ ! -x "$KIND" ]]; then
  log "downloading kind $KIND_VERSION"
  base="https://github.com/kubernetes-sigs/kind/releases/download/$KIND_VERSION/kind-$os-$arch"
  curl -fsSL -o "$KIND.tmp" "$base"
  want=$(curl -fsSL "$base.sha256sum" | awk '{print $1}')
  got=$(shasum -a 256 "$KIND.tmp" | awk '{print $1}')
  [[ "$want" == "$got" ]] || fail "kind checksum mismatch"
  chmod +x "$KIND.tmp" && mv "$KIND.tmp" "$KIND"
fi
kind() { "$KIND" "$@"; }

# --- image ---------------------------------------------------------------------
other_arch=$([[ $arch == amd64 ]] && echo arm64 || echo amd64)
built_other=""
if [[ -z "${IMAGE:-}" ]]; then
  sha=$(git -C "$REPO" rev-parse --short=12 HEAD)
  [[ -z "$(git -C "$REPO" status --porcelain -- Dockerfile .dockerignore Cargo.toml Cargo.lock crates)" ]] || sha="$sha-dirty"
  IMAGE="barman-cloud-rs-sidecar:$sha"
  log "building $IMAGE (linux/$arch)"
  docker buildx build --platform "linux/$arch" --provenance=false --sbom=false --load -t "$IMAGE" "$REPO"
  if [[ "${SKIP_OTHER_ARCH:-}" != 1 ]]; then
    built_other="$IMAGE-$other_arch"
    log "building $built_other (linux/$other_arch, checked under emulation, not loaded into kind)"
    docker buildx build --platform "linux/$other_arch" --provenance=false --sbom=false --load -t "$built_other" "$REPO"
  fi
fi

# Image-only checks (no cluster): layout, --help, and TLS against a real HTTPS S3.
image_checks() { # image platform
  local img=$1 plat=$2 cid entries want out bucket
  log "image checks: $img ($plat, $(docker image inspect "$img" --format '{{.Size}}') bytes)"
  docker run --rm --platform "$plat" --entrypoint barman-cloud-backup "$img" --help >/dev/null \
    || fail "$plat: barman-cloud-backup --help failed"

  # distroless has no shell or ls, so inspect the filesystem through `docker export`.
  cid=$(docker create --platform "$plat" "$img")
  entries=$(docker export "$cid" | tar -tvf - | awk '{for (i = 1; i <= NF; i++) if ($i ~ /^venv\/bin\/./) {
    line = $i; for (j = i + 1; j <= NF; j++) line = line " " $j; print line; next } }' | sort)
  docker rm "$cid" >/dev/null
  want=$(printf '%s\n' "venv/bin/barman-cloud" \
    $(for c in backup backup-delete backup-list backup-show check-wal-archive restore wal-archive wal-restore; do
        echo "venv/bin/barman-cloud-$c|->|barman-cloud"; done) | tr '|' ' ' | sort)
  if [[ "$entries" != "$want" ]]; then
    printf 'got:\n%s\nwant:\n%s\n' "$entries" "$want"
    fail "$plat: /venv/bin does not contain exactly barman-cloud and its 8 links"
  fi
  docker run --rm --platform "$plat" --entrypoint /venv/bin/python3 "$img" -c 1 >/dev/null 2>&1 \
    && fail "$plat: /venv/bin/python3 exists"
  out=$(docker run --rm --platform "$plat" --entrypoint barman-cloud "$img" --version)
  [[ "$out" == "barman-cloud (rust) "* ]] || fail "$plat: unexpected barman-cloud --version: $out"

  # Real public HTTPS endpoint, fake credentials, nonexistent bucket, read-only call:
  # the server must answer (auth/bucket error), proving TLS + CA verification work.
  bucket="barman-rs-nonexistent-$(od -An -N6 -tx1 /dev/urandom | tr -d ' \n')"
  out=$(docker run --rm --platform "$plat" --entrypoint barman-cloud-backup-list \
    -e AWS_ACCESS_KEY_ID=AKIAFAKEFAKEFAKEFAKE -e AWS_SECRET_ACCESS_KEY=fake -e AWS_DEFAULT_REGION=us-east-1 \
    "$img" --endpoint-url https://s3.amazonaws.com "s3://$bucket/x" srv 2>&1) && fail "$plat: list with fake credentials succeeded"
  echo "  https://s3.amazonaws.com -> $out"
  grep -qiE 'tls|certificate|dns|dispatch failure|connect' <<<"$out" && fail "$plat: TLS/network failure talking to S3"
  grep -qE 'InvalidAccessKeyId|AccessDenied|NoSuchBucket|SignatureDoesNotMatch' <<<"$out" \
    || fail "$plat: no S3 server error in the response"
  # Negative control: a self-signed certificate must be rejected.
  out=$(docker run --rm --platform "$plat" --entrypoint barman-cloud-backup-list \
    -e AWS_ACCESS_KEY_ID=fake -e AWS_SECRET_ACCESS_KEY=fake -e AWS_DEFAULT_REGION=us-east-1 \
    "$img" --endpoint-url https://self-signed.badssl.com "s3://$bucket/x" srv 2>&1) && fail "$plat: self-signed endpoint accepted"
  echo "  https://self-signed.badssl.com -> $out"
  grep -qi 'certificate' <<<"$out" || fail "$plat: self-signed certificate was not rejected by verification"
}
image_checks "$IMAGE" "linux/$arch"
if [[ -n "$built_other" ]]; then
  image_checks "$built_other" "linux/$other_arch"
  docker image rm "$built_other" >/dev/null
fi
[[ "${IMAGE_CHECKS_ONLY:-}" == 1 ]] && { log "IMAGE_CHECKS_ONLY=1: done"; exit 0; }

# --- cluster -------------------------------------------------------------------
cleanup() {
  rc=$?
  if [[ $rc -ne 0 ]]; then
    log "collecting diagnostics (exit $rc)"
    k -n "$NS" get cluster,backup,scheduledbackup,objectstore,pods 2>/dev/null || true
    k -n "$NS" logs pg-src-1 -c plugin-barman-cloud --tail=80 2>/dev/null || true
    k -n cnpg-system logs deploy/barman-cloud --tail=40 2>/dev/null || true
  fi
  if [[ "${KEEP_CLUSTER:-}" == 1 ]]; then
    log "KEEP_CLUSTER=1: leaving kind cluster $CLUSTER_NAME (KUBECONFIG=$KUBECONFIG)"
  else
    log "deleting kind cluster $CLUSTER_NAME"
    kind delete cluster --name "$CLUSTER_NAME" --kubeconfig "$KUBECONFIG" || true
    rm -f "$KUBECONFIG"
  fi
  exit $rc
}
trap cleanup EXIT

# Never reuse a leftover cluster (KEEP_CLUSTER=1 or a killed run): its namespaces,
# backups and bucket contents would leak into this run.
if kind get clusters 2>/dev/null | grep -qx "$CLUSTER_NAME"; then
  log "deleting leftover kind cluster $CLUSTER_NAME"
  kind delete cluster --name "$CLUSTER_NAME" --kubeconfig "$KUBECONFIG"
fi
log "creating kind cluster $CLUSTER_NAME"
kind create cluster --name "$CLUSTER_NAME" --kubeconfig "$KUBECONFIG" --wait 120s
kind load docker-image "$IMAGE" --name "$CLUSTER_NAME"

log "cert-manager $CERT_MANAGER_VERSION"
k apply -f "https://github.com/cert-manager/cert-manager/releases/download/$CERT_MANAGER_VERSION/cert-manager.yaml" >/dev/null
k -n cert-manager rollout status deploy --timeout=300s

log "CloudNativePG $CNPG_VERSION"
k apply --server-side -f "https://raw.githubusercontent.com/cloudnative-pg/cloudnative-pg/release-${CNPG_VERSION%.*}/releases/cnpg-$CNPG_VERSION.yaml" >/dev/null
k -n cnpg-system rollout status deploy/cnpg-controller-manager --timeout=300s

log "plugin-barman-cloud $PLUGIN_VERSION, SIDECAR_IMAGE=$IMAGE"
k apply -f "https://github.com/cloudnative-pg/plugin-barman-cloud/releases/download/$PLUGIN_VERSION/manifest.yaml" >/dev/null
secret=$(k -n cnpg-system get deploy barman-cloud \
  -o jsonpath='{.spec.template.spec.containers[0].env[?(@.name=="SIDECAR_IMAGE")].valueFrom.secretKeyRef.name}')
[[ -n "$secret" ]] || fail "SIDECAR_IMAGE secret not found in plugin deployment"
k -n cnpg-system patch secret "$secret" --type merge -p "{\"stringData\":{\"SIDECAR_IMAGE\":\"$IMAGE\"}}" >/dev/null
k -n cnpg-system rollout restart deploy/barman-cloud >/dev/null
k -n cnpg-system rollout status deploy/barman-cloud --timeout=300s

log "MinIO"
k apply -f "$E2E/manifests/minio.yaml" >/dev/null
k -n minio rollout status deploy/minio --timeout=300s
k create namespace "$NS" --dry-run=client -o yaml | k apply -f - >/dev/null
k apply -f "$E2E/manifests/objectstore.yaml" >/dev/null

minio_ls() {
  k -n minio exec deploy/minio -- env MC_CONFIG_DIR=/tmp/mc sh -c \
    'mc alias set l http://localhost:9000 minioadmin minioadmin >/dev/null && mc ls -r l/backups/e2e/'
}

# --- source cluster --------------------------------------------------------------
log "Cluster pg-src (PG 17, plugin WAL archiver)"
k apply -f "$E2E/manifests/cluster.yaml" >/dev/null
k -n "$NS" wait cluster/pg-src --for=condition=Ready --timeout=600s

log "sidecar runs the Rust barman-cloud"
images=$(k -n "$NS" get pod pg-src-1 -o jsonpath='{range .spec.initContainers[*]}{.name}={.image}{"\n"}{end}{range .spec.containers[*]}{.name}={.image}{"\n"}{end}')
echo "$images"
grep -qx "plugin-barman-cloud=$IMAGE" <<<"$images" || fail "plugin-barman-cloud sidecar does not use $IMAGE"
ver=$(k -n "$NS" exec pg-src-1 -c plugin-barman-cloud -- barman-cloud --version)
echo "$ver"
[[ "$ver" == "barman-cloud (rust) "* ]] || fail "sidecar barman-cloud is not the Rust binary"
if k -n "$NS" exec pg-src-1 -c plugin-barman-cloud -- /venv/bin/python3 -c 1 >/dev/null 2>&1; then
  fail "sidecar still contains Python"
fi

log "loading pgbench data"
k -n "$NS" exec pg-src-1 -c postgres -- pgbench -i -s 5 -q -U postgres app
psql_src "CREATE TABLE marker (id serial PRIMARY KEY, phase text NOT NULL, at timestamptz DEFAULT clock_timestamp())"
psql_src "INSERT INTO marker (phase) SELECT 'base' FROM generate_series(1, 100)"
accounts=$(psql_src "SELECT count(*) FROM pgbench_accounts")
[[ "$accounts" == 500000 ]] || fail "unexpected pgbench_accounts count $accounts"

k -n "$NS" wait cluster/pg-src --for=condition=ContinuousArchiving --timeout=300s

wait_backup() { # name
  local name=$1 phase="" i
  for i in $(seq 1 180); do
    phase=$(k -n "$NS" get backup "$name" -o jsonpath='{.status.phase}' 2>/dev/null || true)
    case "$phase" in
      completed) return 0 ;;
      failed) k -n "$NS" get backup "$name" -o yaml; fail "backup $name failed" ;;
    esac
    sleep 5
  done
  fail "backup $name did not complete (phase=$phase)"
}

log "scheduled backup (immediate)"
k apply -f "$E2E/manifests/scheduledbackup.yaml" >/dev/null
sched=""
for _ in $(seq 1 60); do
  sched=$(k -n "$NS" get backup -l cnpg.io/scheduled-backup=pg-src-daily -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || true)
  [[ -n "$sched" ]] && break
  sleep 2
done
[[ -n "$sched" ]] || fail "ScheduledBackup did not create a Backup"
wait_backup "$sched"
k -n "$NS" patch scheduledbackup pg-src-daily --type merge -p '{"spec":{"suspend":true}}' >/dev/null

psql_src "INSERT INTO marker (phase) SELECT 'between' FROM generate_series(1, 50)"

log "on-demand backup"
k apply -f "$E2E/manifests/backup.yaml" >/dev/null
wait_backup pg-src-ondemand
k -n "$NS" get backup -o custom-columns=NAME:.metadata.name,PHASE:.status.phase,ID:.status.backupId,BEGIN:.status.beginWal,END:.status.endWal
backup_id=$(k -n "$NS" get backup pg-src-ondemand -o jsonpath='{.status.backupId}')
[[ -n "$backup_id" ]] || fail "on-demand backup has no backupId"

log "objects are zstd-compressed"
objects=$(minio_ls)
echo "$objects" | tail -20
grep -q "base/$backup_id/data.tar.zst" <<<"$objects" || fail "base backup $backup_id has no data.tar.zst"
grep -q "base/$backup_id/backup.info" <<<"$objects" || fail "base backup $backup_id has no backup.info"
grep -qE 'wals/[0-9A-F]{16}/[0-9A-F]{24}\.zst' <<<"$objects" || fail "no zstd WAL in the archive"

log "PITR data: rows before and after the target time"
psql_src "INSERT INTO marker (phase) SELECT 'before' FROM generate_series(1, 1000)"
psql_src "UPDATE pgbench_accounts SET abalance = abalance + 7 WHERE aid <= 1000"
sleep 1.5
# Whole-second target strictly after every 'before' commit and before every 'after' one.
target=$(psql_src "SELECT to_char(date_trunc('second', now()) AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"')")
expected_marker=$(psql_src "SELECT count(*) FROM marker")
expected_sum=$(psql_src "SELECT sum(abalance) FROM pgbench_accounts")
sleep 2
psql_src "INSERT INTO marker (phase) SELECT 'after' FROM generate_series(1, 777)"
psql_src "UPDATE pgbench_accounts SET abalance = abalance + 1000 WHERE aid <= 5000"
echo "target=$target expected marker=$expected_marker abalance sum=$expected_sum"
[[ "$expected_marker" == 1150 ]] || fail "unexpected pre-target marker count $expected_marker"

wal=$(psql_src "SELECT pg_walfile_name(pg_switch_wal())")
echo "switched WAL $wal"
archived=""
for _ in $(seq 1 60); do
  archived=$(psql_src "SELECT coalesce(last_archived_wal, '') FROM pg_stat_archiver")
  [[ -n "$archived" && ! "$archived" < "$wal" ]] && break
  sleep 2
done
[[ -n "$archived" && ! "$archived" < "$wal" ]] || fail "WAL $wal not archived (last archived: $archived)"
failed=$(psql_src "SELECT failed_count FROM pg_stat_archiver")
echo "last archived $archived, failed_count $failed"
[[ "$failed" == 0 ]] || fail "archiver reported $failed failures"

log "Cluster pg-restore: bootstrap.recovery to $target"
sed "s/__TARGET_TIME__/$target/" "$E2E/manifests/cluster-restore.yaml" | k apply -f - >/dev/null
# The full-recovery Job pod is removed once the cluster is up, so look at it while waiting.
recovery_images="" recovery_logs="" ready=""
for _ in $(seq 1 300); do
  rpod=$(k -n "$NS" get pod -l cnpg.io/cluster=pg-restore -o name 2>/dev/null | grep full-recovery | head -1 || true)
  if [[ -n "$rpod" ]]; then
    imgs=$(k -n "$NS" get "$rpod" -o jsonpath='{range .spec.initContainers[*]}{.name}={.image}{"\n"}{end}' 2>/dev/null || true)
    [[ -n "$imgs" ]] && recovery_images=$imgs
    l=$(k -n "$NS" logs "$rpod" -c plugin-barman-cloud 2>/dev/null || true)
    [[ -n "$l" ]] && recovery_logs=$l
  fi
  ready=$(k -n "$NS" get cluster pg-restore -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}' 2>/dev/null || true)
  [[ "$ready" == True ]] && break
  sleep 3
done
[[ "$ready" == True ]] || fail "pg-restore did not become Ready"
echo "$recovery_images"
grep -qx "plugin-barman-cloud=$IMAGE" <<<"$recovery_images" || fail "full-recovery job did not run $IMAGE"
grep -q 'barman-cloud-restore' <<<"$recovery_logs" || fail "full-recovery sidecar log has no barman-cloud-restore call"
grep -q 'Restored WAL file' <<<"$recovery_logs" || fail "full-recovery sidecar restored no WAL"
grep 'barman-cloud-restore' <<<"$recovery_logs" | cut -c1-200 | tail -2
echo "WAL files restored: $(grep -c 'Restored WAL file' <<<"$recovery_logs")"
if grep -E 'Can.t restore backup|Error invoking' <<<"$recovery_logs"; then fail "restore errors in full-recovery sidecar"; fi
got_marker=$(psql_restore "SELECT count(*) FROM marker")
got_after=$(psql_restore "SELECT count(*) FROM marker WHERE phase = 'after'")
got_sum=$(psql_restore "SELECT sum(abalance) FROM pgbench_accounts")
got_accounts=$(psql_restore "SELECT count(*) FROM pgbench_accounts")
echo "restored marker=$got_marker (after=$got_after) abalance sum=$got_sum accounts=$got_accounts"
[[ "$got_marker" == "$expected_marker" ]] || fail "restored marker count $got_marker != $expected_marker"
[[ "$got_after" == 0 ]] || fail "restore went past the target time"
[[ "$got_sum" == "$expected_sum" ]] || fail "restored abalance sum $got_sum != $expected_sum"
[[ "$got_accounts" == 500000 ]] || fail "restored pgbench_accounts count $got_accounts"

log "retention policy 1d (barman-cloud-backup-delete)"
fp=""
for _ in $(seq 1 40); do
  fp=$(k -n "$NS" get objectstore store -o jsonpath='{.status.serverRecoveryWindow.pg-src.firstRecoverabilityPoint}' 2>/dev/null || true)
  logs=$(k -n "$NS" logs pg-src-1 -c plugin-barman-cloud)
  [[ -n "$fp" ]] && grep -q 'Applying backup retention policy' <<<"$logs" && break
  sleep 5
done
grep 'Applying backup retention policy' <<<"$logs" | tail -2
[[ -n "$fp" ]] || fail "ObjectStore has no firstRecoverabilityPoint (retention cycle never completed)"
grep -q 'Applying backup retention policy' <<<"$logs" || fail "retention policy never ran"
if grep -E 'Error invoking barman-cloud|while enforcing retention policies|Retention policy enforcement failed' <<<"$logs"; then
  fail "retention policy run failed"
fi
echo "firstRecoverabilityPoint=$fp"
n_backups=$(k -n "$NS" get backup -o name | wc -l | tr -d ' ')
[[ "$n_backups" == 2 ]] || fail "expected both backups to survive a 1d window, have $n_backups"
# Only upstream's optimistic-lock conflict on the ObjectStore status is tolerated.
if grep '"level":"error"' <<<"$logs" | grep -v 'Error while updating the recovery window in the ObjectStore status stanza'; then
  fail "sidecar logged errors"
fi

log "PASS"
