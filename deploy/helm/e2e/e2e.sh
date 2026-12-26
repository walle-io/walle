#!/usr/bin/env bash
# End-to-end test of the chart on kind: single mode with the migration hook Job on install, an
# in-place upgrade to distributed mode (the hook again), a reader failover and a config roll, then a
# fresh install in single-container mode (sqlite-values.yaml: the system DB in SQLite on a
# PersistentVolumeClaim) with a kill -9 and a Recreate restart, each proven by a row inserted at
# the source arriving at the webhook receiver. Exits 0 only when every assertion passed.
#
# Needs kind, kubectl, helm, jq, docker and timeout on PATH, and the image WALLE_IMAGE (default walle:dev, from
# `just docker`) in the local Docker. The cluster gets its own kubeconfig (the user's is never
# touched) and is deleted on exit unless WALLE_E2E_KEEP=1. On failure it prints the cluster's
# objects, events and logs.
set -euo pipefail
cd "$(dirname "$0")"

WALLE_IMAGE="${WALLE_IMAGE:-walle:dev}"
CLUSTER="${WALLE_E2E_CLUSTER:-walle-e2e}"
# From the release notes of kind v0.27.0, the kind version CI installs (docker.yml); move both
# together. Node images of kind v0.32.0 and newer need that kind or newer for `kind load`.
NODE_IMAGE="kindest/node:v1.33.0@sha256:02f73d6ae3f11ad5d543f16736a2cb2a63a300ad60e81dac22099b0b04784a4e"
CHART=../walle

repo="${WALLE_IMAGE%:*}"
tag="${WALLE_IMAGE##*:}"
[ "$repo" != "$WALLE_IMAGE" ] || { echo "e2e: WALLE_IMAGE must be repository:tag" >&2; exit 2; }
image_args=(--set "image.repository=$repo" --set "image.tag=$tag")

work=$(mktemp -d)
export KUBECONFIG="$work/kubeconfig"

started=$SECONDS
phase_started=$SECONDS
timings=()
log() { echo "e2e [$((SECONDS - started))s]: $*"; }
fail() { echo "e2e: FAIL: $*" >&2; exit 1; }
phase_done() {
  timings+=("$(printf '%-12s %4ss%s' "$1" "$((SECONDS - phase_started))" "${2:+  ($2)}")")
  log "phase $1 passed in $((SECONDS - phase_started))s"
  phase_started=$SECONDS
}

diagnostics() {
  echo "===== e2e diagnostics =====" >&2
  kubectl get all,jobs,events -o wide >&2 || true
  for pod in $(kubectl get pods -l app.kubernetes.io/instance=walle -o name 2>/dev/null); do
    echo "===== logs $pod =====" >&2
    kubectl logs "$pod" --all-containers --tail=200 >&2 || true
    kubectl logs "$pod" --all-containers --previous --tail=50 >&2 2>/dev/null || true
  done
  echo "===== logs webhook-receiver =====" >&2
  kubectl logs deploy/webhook-receiver --tail=200 >&2 || true
  echo "===== logs postgres =====" >&2
  kubectl logs deploy/postgres --tail=100 >&2 || true
}
cleanup() {
  local status=$?
  [ "$status" = 0 ] || diagnostics
  if [ "${WALLE_E2E_KEEP:-}" = 1 ]; then
    echo "e2e: kept cluster $CLUSTER; KUBECONFIG=$KUBECONFIG" >&2
  else
    kind delete cluster --name "$CLUSTER" --kubeconfig "$KUBECONFIG" >/dev/null 2>&1 || true
    rm -rf "$work"
  fi
  exit "$status"
}
trap cleanup EXIT

# Runs psql on the fixture's Postgres.
psql_app() { kubectl exec deploy/postgres -- psql -U postgres -d app -v ON_ERROR_STOP=1 -tA "$@"; }
insert_order() { psql_app -c "insert into public.orders values ($1, 'new', 9.5)" >/dev/null; log "inserted order $1"; }
# Waits up to $2 seconds for the receiver to log the insert of order $1 (its row image).
wait_for_order() {
  local id=$1 deadline=$((SECONDS + $2))
  # A here-string, not a pipe: grep -q exiting early would fail the pipeline under pipefail.
  until grep -qF "\"after\":{\"id\":{\"t\":\"int\",\"v\":$id}" \
    <<<"$(kubectl logs deploy/webhook-receiver 2>/dev/null || true)"; do
    [ "$SECONDS" -lt "$deadline" ] || fail "the webhook never received order $id within $2s"
    sleep 1
  done
  log "the webhook received order $id"
}
# `walle cluster status --json` from the API pod (the image has no shell: exec the binary).
cluster_status() { timeout 15 kubectl exec deploy/walle-api -- walle cluster status --json; }
# The unexpired reader lease of source main as "<holder instance id> <epoch> <holder pod>", or nothing.
reader_lease() {
  cluster_status 2>/dev/null | jq -r '.leases[]
    | select(.name == "reader:main" and .holder != null and .holder_hostname != null and .expires_in_secs > 0)
    | "\(.holder) \(.epoch) \(.holder_hostname)"' || true
}
# Waits up to $1 seconds for a reader lease whose holder instance is not $2 (empty: any), and prints
# it as reader_lease does. Assign its output (lease=$(...)) so a timeout fails the script.
wait_for_lease() {
  local deadline=$((SECONDS + $1)) not=${2:-} lease
  while :; do
    lease=$(reader_lease)
    if [ -n "$lease" ] && [ "${lease%% *}" != "$not" ]; then echo "$lease"; return; fi
    [ "$SECONDS" -lt "$deadline" ] || fail "no reader lease holder (other than instance '${not}') within $1s"
    sleep 1
  done
}
# The deployment.kubernetes.io/revision of each distributed Deployment, one per line.
revisions() {
  for d in walle-reader walle-worker walle-api; do
    echo "$d $(kubectl get deploy "$d" -o jsonpath='{.metadata.annotations.deployment\.kubernetes\.io/revision}')"
  done
}

# 1. Cluster and fixtures.
log "creating kind cluster $CLUSTER"
kind create cluster --name "$CLUSTER" --image "$NODE_IMAGE" --kubeconfig "$KUBECONFIG" --wait 120s
kind load docker-image "$WALLE_IMAGE" --name "$CLUSTER"
kubectl create configmap postgres-init --from-file=../../compose/init/01-source.sql
kubectl create configmap webhook-receiver --from-file=../../compose/receiver.py
kubectl apply -f fixtures.yaml
kubectl rollout status deploy/postgres --timeout=180s
kubectl rollout status deploy/webhook-receiver --timeout=180s
phase_done cluster

# The number of Completed events of the migration hook Job so far. The Job is deleted when it
# succeeds (hook-succeeded) but its events outlive it (an hour), and every hook run is a new Job
# object with its own UID, so each run leaves its own Event: the count is 1 after the install, 2
# after the upgrade, which tells the two runs apart without reading timestamps.
migrate_completed() {
  kubectl get events -o name \
    --field-selector involvedObject.kind=Job,involvedObject.name=walle-migrate,reason=Completed | wc -l | tr -d ' '
}

# 2. Single mode, with the chart-created Secret and migrations applied by the pre-install hook Job
# (migrations.strategy hook in single-values.yaml: the pre-install path, with the Secret and
# ConfigMap copies the Job reads before the release's own exist).
helm install walle "$CHART" -f single-values.yaml "${image_args[@]}" --wait --timeout 5m
# Readiness does not mean the reader streams: wait for its replication slot to be active on the
# source, or a row inserted before the slot exists is never read.
deadline=$((SECONDS + 60))
while n=$(timeout 15 kubectl exec deploy/postgres -- psql -U postgres -tA \
    -c "select count(*) from pg_replication_slots where active" 2>/dev/null || true)
  [ "${n:-0}" -lt 1 ]; do
  [ "$SECONDS" -lt "$deadline" ] || fail "no active replication slot 60s after the single install"
  sleep 1
done
completed=$(migrate_completed)
[ "$completed" -eq 1 ] || fail "expected one Completed event of Job walle-migrate after the install, found $completed"
log "the pre-install migration hook Job completed"
insert_order 1
wait_for_order 1 60
phase_done single

# 3. In place to distributed: the hook Job runs `walle migrate --require-stopped` while the single
# pod still runs, which passes because no migration is pending (same image). The distributed pods
# exit on the mode guard until the single process is gone, then converge.
helm upgrade walle "$CHART" -f distributed-values.yaml "${image_args[@]}" --wait --timeout 6m
helm history walle --max 1 | tail -1 | grep -qw deployed || fail "revision 2 is not deployed: $(helm history walle)"
# The upgrade's hook run is a second Job of the same name: its Completed event comes on top of the
# install's (see migrate_completed).
completed=$(migrate_completed)
[ "$completed" -eq 2 ] || fail "expected two Completed events of Job walle-migrate after the upgrade (install and upgrade), found $completed"
log "the pre-upgrade migration hook Job completed"
lease=$(wait_for_lease 60)
read -r _ _ holder <<<"$lease"
log "reader lease held by $holder"
insert_order 2
wait_for_order 2 60
phase_done distributed

# 4. Failover: SIGKILL the reader leader's walle process from the kind node, so it cannot release
# its lease; the standby takes it once it expires (lease_ttl 6s). The pod is then deleted, so its
# restarted container cannot win the lease back. Row 3 is inserted right after the kill.
lease=$(wait_for_lease 30)
read -r old_id old_epoch holder <<<"$lease"
node="$CLUSTER-control-plane"
sandbox=$(docker exec "$node" crictl pods -q --name "^$holder\$" --namespace default --state ready)
container=$(docker exec "$node" crictl ps -q --name '^walle$' --pod "$sandbox")
pid=$(docker exec "$node" crictl inspect --output go-template --template '{{.info.pid}}' "$container")
[ -n "$pid" ] || fail "no walle process found for $holder"
log "SIGKILL to the reader leader $holder (pid $pid on the node)"
docker exec "$node" kill -9 "$pid" || fail "could not kill pid $pid of $holder"
killed=$SECONDS
kubectl delete pod "$holder" --wait=false >/dev/null || fail "could not delete pod $holder"
insert_order 3
lease=$(wait_for_lease 60 "$old_id")
read -r _ new_epoch new_holder <<<"$lease"
log "reader lease taken over by $new_holder after $((SECONDS - killed))s (lease_ttl 6s; epoch $old_epoch to $new_epoch)"
[ "$new_holder" != "$holder" ] || fail "the killed pod $holder holds the lease again"
[ "$new_epoch" -gt "$old_epoch" ] || fail "the lease epoch did not grow ($old_epoch, then $new_epoch)"
wait_for_order 3 90
takeover="$((SECONDS - killed))s to delivery"
phase_done failover "$takeover"

# 5. Config roll: a config change changes checksum/config, so every Deployment rolls.
before=$(revisions)
helm upgrade walle "$CHART" --reuse-values --set config.log.retention.interval=2s --wait --timeout 6m
after=$(revisions)
while read -r d rev; do
  new=$(awk -v d="$d" '$1 == d { print $2 }' <<<"$after")
  [ "$new" -gt "$rev" ] || fail "$d did not roll (revision $rev, then $new)"
  log "$d rolled (revision $rev to $new)"
done <<<"$before"
insert_order 4
wait_for_order 4 90
phase_done config-roll

# 6. Single-container mode, a fresh install: the Postgres-backed release is removed and the source's
# replication slots with it (the new system DB knows none of them), then sqlite-values.yaml keeps the
# system DB in a SQLite file on the chart's ReadWriteOnce PVC, migrated by walle run under its lock.
helm uninstall walle --wait --timeout 3m
# The uninstall can return while pods still terminate, and a standby reader that has not stopped yet
# takes over the lease of the one that has: its slot turns active again after the check below. So
# wait for every pod of the release to be gone first.
kubectl wait --for=delete pod -l app.kubernetes.io/instance=walle --timeout=90s
deadline=$((SECONDS + 60))
until n=$(timeout 15 kubectl exec deploy/postgres -- psql -U postgres -tA \
    -c "select count(*) from pg_replication_slots where active" 2>/dev/null) && [ "$n" = 0 ]; do
  [ "$SECONDS" -lt "$deadline" ] || fail "replication slots still active 60s after the uninstall"
  sleep 1
done
kubectl exec deploy/postgres -- psql -U postgres -tA -v ON_ERROR_STOP=1 \
  -c "select pg_drop_replication_slot(slot_name) from pg_replication_slots" >/dev/null
helm install walle "$CHART" -f sqlite-values.yaml "${image_args[@]}" --wait --timeout 5m
[ "$(kubectl get pvc walle-sqlite -o jsonpath='{.status.phase}')" = Bound ] \
  || fail "the PVC walle-sqlite is not Bound: $(kubectl get pvc walle-sqlite -o wide)"
[ "$(kubectl get deploy walle -o jsonpath='{.spec.replicas} {.spec.strategy.type}')" = "1 Recreate" ] \
  || fail "the single Deployment is not one replica with Recreate"
deadline=$((SECONDS + 60))
while n=$(timeout 15 kubectl exec deploy/postgres -- psql -U postgres -tA \
    -c "select count(*) from pg_replication_slots where active" 2>/dev/null || true)
  [ "${n:-0}" -lt 1 ]; do
  [ "$SECONDS" -lt "$deadline" ] || fail "no active replication slot 60s after the sqlite install"
  sleep 1
done
insert_order 5
wait_for_order 5 60
status=$(timeout 15 kubectl exec deploy/walle -- walle log status) || fail "walle log status failed: $status"
log "walle log status on the SQLite system DB: ok"
# kill -9 of the walle process: the container restarts in the same pod, on the same volume, and
# takes the data-file lock again (the kernel released it with the process).
pod=$(kubectl get pods -l app.kubernetes.io/instance=walle,app.kubernetes.io/component=single -o jsonpath='{.items[0].metadata.name}')
node="$CLUSTER-control-plane"
sandbox=$(docker exec "$node" crictl pods -q --name "^$pod\$" --namespace default --state ready)
container=$(docker exec "$node" crictl ps -q --name '^walle$' --pod "$sandbox")
pid=$(docker exec "$node" crictl inspect --output go-template --template '{{.info.pid}}' "$container")
[ -n "$pid" ] || fail "no walle process found for $pod"
log "SIGKILL to walle in $pod (pid $pid on the node)"
docker exec "$node" kill -9 "$pid" || fail "could not kill pid $pid of $pod"
insert_order 6
# The pod's status reports the restart a moment after the container is running again.
deadline=$((SECONDS + 60))
until restarts=$(kubectl get pod "$pod" -o jsonpath='{.status.containerStatuses[0].restartCount}') \
  && [ "${restarts:-0}" -ge 1 ]; do
  [ "$SECONDS" -lt "$deadline" ] || fail "the walle container of $pod did not restart within 60s of the kill (restartCount ${restarts:-none})"
  sleep 1
done
log "the walle container restarted ($restarts)"
wait_for_order 6 120
# A rollout replaces the pod with Recreate: the old pod is gone before the new one mounts the volume.
kubectl rollout restart deploy/walle >/dev/null
kubectl rollout status deploy/walle --timeout=180s
insert_order 7
wait_for_order 7 90
phase_done sqlite

echo "e2e: every assertion passed"
printf '  %s\n' "${timings[@]}"
printf '  %-12s %4ss\n' total "$((SECONDS - started))"
