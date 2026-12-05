#!/usr/bin/env bash
# Scale a cluster the Helm chart runs on kind, 3 -> 5 -> 3 -> 4, and check the members follow each time.
# Needs a kind cluster, helm and kubectl, and the image clusterio-kind:ci loaded into kind.
set -euo pipefail
NAME=demo-clusterio

status() { kubectl exec "$NAME-$1" -- cat /tmp/status.json 2>/dev/null || echo '{}'; }

dump() {  # every pod's status and logs, to see why a step failed
  kubectl get pods -o wide
  for i in 0 1 2 3 4; do
    echo "--- pod $i status: $(status "$i")"
    kubectl logs "$NAME-$i" --tail 40 2>/dev/null || true
    kubectl logs "$NAME-$i" --previous --tail 20 2>/dev/null || true
  done
}

members_are() {  # the leader's members, as pod ordinals: wait until they are $1, e.g. "0 1 2"
  local want="$1" got=""
  for _ in $(seq 1 90); do
    for i in 0 1 2 3 4; do
      got=$(status "$i" | python3 -c 'import json,sys; s=json.load(sys.stdin); print(" ".join(m.rsplit("-",1)[1] for m in s.get("members",[])) if s.get("role")=="leader" else "")')
      if [ "$got" = "$want" ]; then echo "members: $want"; return 0; fi
    done
    sleep 2
  done
  echo "members never became $want"; dump
  return 1
}

applied_on() {  # pod $1 has the data: it applied what pod 0 wrote
  for _ in $(seq 1 60); do
    if [ "$(status "$1" | python3 -c 'import json,sys; print(json.load(sys.stdin).get("applied",0))')" -gt 1 ]; then return 0; fi
    sleep 2
  done
  echo "pod $1 never applied the log"; dump; return 1
}

helm install demo charts/clusterio --set image.repository=clusterio-kind --set image.tag=ci \
  --set image.pullPolicy=Never --set app=app:main --wait --timeout 5m
members_are "0 1 2"

kubectl scale statefulset "$NAME" --replicas=5
kubectl rollout status statefulset "$NAME" --timeout=5m
members_are "0 1 2 3 4"
applied_on 4

kubectl scale statefulset "$NAME" --replicas=3
members_are "0 1 2"
for _ in $(seq 1 90); do kubectl get pods -o name | grep -qE "/$NAME-[34]\$" || break; sleep 2; done
kubectl logs "$NAME-0" | tail -5

kubectl scale statefulset "$NAME" --replicas=4  # pod 3 comes back to its old volume: it joins anew
kubectl rollout status statefulset "$NAME" --timeout=5m
members_are "0 1 2 3"
applied_on 3
echo "scaling followed: 3 -> 5 -> 3 -> 4"
