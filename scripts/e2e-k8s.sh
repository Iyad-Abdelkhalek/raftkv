#!/usr/bin/env bash
# End-to-end test against a raftkv StatefulSet in the current kube context:
# write data, delete the leader pod, check that a new leader is elected and
# no acknowledged write is lost, then check the old pod rejoins.
#
#   scripts/e2e-k8s.sh <fullname>     e.g. scripts/e2e-k8s.sh kv-raftkv
set -euo pipefail

NAME=${1:?usage: e2e-k8s.sh <statefulset name>}
REPLICAS=$(kubectl get statefulset "$NAME" -o jsonpath='{.spec.replicas}')
POD0="$NAME-0"

# raftkvctl runs inside a pod, where the peer DNS names resolve.
peers=$(kubectl get pod "$POD0" -o jsonpath='{.spec.containers[0].env[?(@.name=="RAFTKV_PEERS")].value}')
ctl() { kubectl exec "$1" -- /usr/local/bin/raftkvctl -peers "$peers" -timeout 30s "${@:2}"; }

leader() { ctl "$POD0" status | awk '$3=="leader"{print $1; exit}'; }

echo "== status"
ctl "$POD0" status

echo "== writing 50 keys"
for i in $(seq 1 50); do ctl "$POD0" put "key-$i" "value-$i" >/dev/null; done

id=$(leader)
[[ -n "$id" ]] || { echo "no leader"; exit 1; }
victim="$NAME-$((id - 1))"
echo "== leader is node $id ($victim); deleting the pod"
old_uid=$(kubectl get pod "$victim" -o jsonpath='{.metadata.uid}')
kubectl delete pod "$victim" --wait=false

survivor="$NAME-$(( id % REPLICAS ))"
echo "== reading every key through $survivor while $victim restarts"
for i in $(seq 1 50); do
  got=$(ctl "$survivor" get "key-$i")
  [[ "$got" == "value-$i" ]] || { echo "key-$i: got '$got', want 'value-$i'"; exit 1; }
done
ctl "$survivor" put after-failover ok >/dev/null

echo "== waiting for $victim to come back and catch up"
# Until the StatefulSet recreates it, "pod/$victim" may still be the old,
# terminating pod, so wait for a new UID before waiting for readiness.
for _ in $(seq 1 60); do
  uid=$(kubectl get pod "$victim" -o jsonpath='{.metadata.uid}' 2>/dev/null || true)
  [[ -n "$uid" && "$uid" != "$old_uid" ]] && break
  sleep 2
done
[[ -n "$uid" && "$uid" != "$old_uid" ]] || { echo "$victim was not recreated"; exit 1; }
kubectl wait --for=condition=Ready "pod/$victim" --timeout=120s
sleep 3
ctl "$victim" status
[[ "$(ctl "$victim" get after-failover)" == "ok" ]]

echo "== benchmark"
ctl "$POD0" bench -clients 16 -duration 10s
echo "PASS"
