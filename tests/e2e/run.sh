#!/usr/bin/env bash
# End-to-end test in kind: a plan that succeeds, then one whose health check fails and must halt.
# kind nodes can't really reboot, so plans use preset none + reboot Never.
set -euo pipefail
cd "$(dirname "$0")/../.."
CLUSTER=${CLUSTER:-osupdate-e2e}
NS=osupdate

kind get clusters | grep -qx "$CLUSTER" || kind create cluster --name "$CLUSTER" --config tests/e2e/kind.yaml
kubectl config use-context "kind-$CLUSTER"
docker build -t osupdate:e2e .
kind load docker-image osupdate:e2e --name "$CLUSTER"
kubectl create namespace $NS --dry-run=client -o yaml | kubectl apply -f -
kubectl label namespace $NS pod-security.kubernetes.io/enforce=privileged --overwrite
helm upgrade --install osupdate charts/os-update-operator -n $NS \
  --set image.repository=osupdate --set image.tag=e2e --set tickSeconds=5 --wait

plan() {  # name, health command, check command
  cat <<YAML | kubectl apply -f -
apiVersion: osupdate.fnemeth.net/v1alpha1
kind: UpdatePlan
metadata: {name: $1}
spec:
  nodeSelector:
    matchExpressions: [{key: node-role.kubernetes.io/control-plane, operator: DoesNotExist}]
  schedule: "* * * * *"
  window: 1h
  update: {preset: none, commands: ["touch /tmp/osupdate-$1"], check: "${3:-exit 0}"}
  reboot: Never
  health: {timeout: 2m, command: "$2"}
YAML
}

dump() { kubectl get updateplans -o yaml; kubectl -n $NS get jobs,pods; kubectl -n $NS logs deploy/osupdate --tail=100; }
trap 'echo "--- FAILED, state:"; dump' ERR

# A nodeName-pinned pod bypasses the cordon and is recreated on the draining node; it must not block the drain.
pinned=$(kubectl get nodes -l '!node-role.kubernetes.io/control-plane' -o jsonpath='{.items[0].metadata.name}')
kubectl create deployment pinned --image=registry.k8s.io/pause:3.10 --dry-run=client -o json \
  | jq --arg n "$pinned" '.spec.template.spec.nodeName = $n' | kubectl apply -f -
kubectl rollout status deployment/pinned --timeout=2m

echo "--- happy path"
plan ok "true"
kubectl wait updateplan/ok --for=jsonpath='{.status.phase}'=Completed --timeout=5m
for n in $(kubectl get nodes -l '!node-role.kubernetes.io/control-plane' -o name | cut -d/ -f2); do
  docker exec "$n" test -f /tmp/osupdate-ok
  [ "$(kubectl get node "$n" -o jsonpath='{.spec.unschedulable}')" != "true" ]
done
kubectl delete updateplan ok

echo "--- up-to-date nodes are skipped without cordoning"
plan current "true" "exit 1"
kubectl wait updateplan/current --for=jsonpath='{.status.phase}'=Completed --timeout=5m
[ "$(kubectl get updateplan current -o jsonpath='{.status.nodes.*.state}' | tr ' ' '\n' | grep -vc UpToDate)" -eq 0 ]
for n in $(kubectl get nodes -l '!node-role.kubernetes.io/control-plane' -o name | cut -d/ -f2); do
  ! docker exec "$n" test -f /tmp/osupdate-current
done
kubectl delete updateplan current

echo "--- failing health check halts after one node"
plan bad "false"
kubectl wait updateplan/bad --for=jsonpath='{.status.phase}'=Halted --timeout=5m
[ "$(kubectl get nodes -o jsonpath='{.items[*].spec.unschedulable}' | tr ' ' '\n' | grep -c true)" -eq 1 ]
[ "$(kubectl get updateplan bad -o jsonpath='{.status.nodes.*.state}' | tr ' ' '\n' | grep -c Failed)" -eq 1 ]
echo "--- e2e passed"
