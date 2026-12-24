#!/usr/bin/env bash
# Creates the kind cluster (if it does not exist), builds the RaftKV image, loads it into the
# cluster, applies deploy/k8s and waits until all three pods are ready.
#
#   deploy/kind/up.sh            # from the repository root
#   KIND=/path/to/kind deploy/kind/up.sh
#   SNAPSHOT_THRESHOLD=50 deploy/kind/up.sh   # snapshots every 50 entries, as KubernetesIT needs
#
# Remove everything with: kind delete cluster --name raftkv
set -euo pipefail

KIND="${KIND:-kind}"
CLUSTER=raftkv
IMAGE=raftkv:local
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
CONTEXT="kind-$CLUSTER"

clusters="$("$KIND" get clusters)"
if grep -qx "$CLUSTER" <<<"$clusters"; then
  echo "kind cluster '$CLUSTER' exists"
else
  "$KIND" create cluster --config "$ROOT/deploy/kind/kind-config.yaml" --wait 120s
fi

docker build -t "$IMAGE" "$ROOT"
"$KIND" load docker-image "$IMAGE" --name "$CLUSTER"

kubectl --context "$CONTEXT" apply -k "$ROOT/deploy/k8s"
# The manifests keep the default (10 000); the test suite wants a snapshot in every round.
if [ -n "${SNAPSHOT_THRESHOLD:-}" ]; then
  kubectl --context "$CONTEXT" -n raftkv set env statefulset/raftkv RAFTKV_SNAPSHOT_THRESHOLD="$SNAPSHOT_THRESHOLD"
fi
# A new image under the same tag is not picked up by itself: restart the pods if they already run.
if [ "${RESTART:-0}" = "1" ]; then
  kubectl --context "$CONTEXT" -n raftkv rollout restart statefulset/raftkv
fi
kubectl --context "$CONTEXT" -n raftkv rollout status statefulset/raftkv --timeout=300s
kubectl --context "$CONTEXT" -n raftkv get pods -o wide
