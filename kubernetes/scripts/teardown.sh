#!/usr/bin/env bash
# Removes the experiment from the cluster and stops the ids-eval minikube profile (keeps the image cached).
# Add "--delete" to delete the profile completely and free its disk space.
set -uo pipefail
MK=${MK_PROFILE:-ids-eval}
kubectl --context "$MK" delete ns tenant-a tenant-b tenant-c tenant-d ids-loadgen --ignore-not-found
minikube -p "$MK" stop
if [ "${1:-}" = "--delete" ]; then
  minikube -p "$MK" delete
else
  echo "Stopped. To free all disk space used by this test: scripts/teardown.sh --delete"
fi
