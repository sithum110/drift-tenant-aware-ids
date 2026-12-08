#!/usr/bin/env bash
# Runs experiments A, B1 and B2 on a local minikube cluster (separate profile "ids-eval", so any existing
# minikube cluster is not touched) and copies the results to results/k8s_<data>_<profile>_<time>/.
#
# Usage: scripts/run_k8s.sh [quick|full] [synthetic|real] [experiments]
#   quick synthetic  -> pipeline test, about 10-15 minutes after the first image build
#   full real        -> numbers for the paper (needs data/real_bundle.npz exported from Colab)
set -euo pipefail
cd "$(dirname "$0")/.."
PROFILE=${1:-quick}
DATA=${2:-synthetic}
EXPS=${3:-drift,ramp,noisy}
MK=${MK_PROFILE:-ids-eval}
KC="kubectl --context $MK"
say() { printf '\n==> %s\n' "$*"; }
need() { command -v "$1" >/dev/null 2>&1 || { echo "MISSING: $1 -> $2"; exit 2; }; }

say "1/6 Checking tools and resources"
need docker "install Docker Desktop (https://www.docker.com/products/docker-desktop/) and start it"
need minikube "brew install minikube"
need kubectl "brew install kubectl"
docker info >/dev/null 2>&1 || { echo "Docker is not running: open Docker Desktop and wait until it is running"; exit 2; }
FREE_GB=$(df -Pk "$HOME" | awk 'NR==2 {printf "%d", $4/1024/1024}')
DOCKER_CPUS=$(docker info --format '{{.NCPU}}')
DOCKER_MEM_MB=$(( $(docker info --format '{{.MemTotal}}') / 1024 / 1024 ))
echo "free disk ${FREE_GB} GB | Docker Desktop: ${DOCKER_CPUS} CPUs, ${DOCKER_MEM_MB} MB memory"
MIN_FREE_GB=${MIN_FREE_GB:-15}   # 15 GB is for a first run; less is enough once the cluster and image exist
[ "$FREE_GB" -ge "$MIN_FREE_GB" ] || { echo "Need at least ${MIN_FREE_GB} GB free disk (have ${FREE_GB} GB)"; exit 2; }
CPUS=$(( DOCKER_CPUS < 4 ? DOCKER_CPUS : 4 ))
MEM=$(( DOCKER_MEM_MB - 1024 )); [ "$MEM" -gt 6144 ] && MEM=6144
[ "$MEM" -ge 3500 ] || { echo "Docker Desktop has only ${DOCKER_MEM_MB} MB: give it at least 5 GB in Settings > Resources"; exit 2; }
if [ "$DATA" = real ] && [ ! -f data/real_bundle.npz ]; then
  echo "data/real_bundle.npz not found: export it from Colab first (colab/export_k8s_bundle_cell.py)"; exit 2
fi

say "2/6 Starting minikube profile '$MK' (${CPUS} CPUs, ${MEM} MB)"
if minikube -p "$MK" status --format '{{.Host}}' 2>/dev/null | grep -q Running; then
  echo "already running"
else
  minikube start -p "$MK" --driver=docker --cpus="$CPUS" --memory="${MEM}mb" --disk-size=15g
fi
minikube -p "$MK" addons enable metrics-server >/dev/null 2>&1 || true

say "3/6 Building image inside minikube (DATA=$DATA; the first build takes several minutes)"
eval "$(minikube -p "$MK" docker-env)"
docker build --build-arg DATA="$DATA" -t ids-tenant:eval .
eval "$(minikube -p "$MK" docker-env --unset)"

say "4/6 Deploying four tenants (one namespace and one IDS pod each)"
$KC apply -f k8s/tenants.yaml
for t in a b c d; do   # pick up a rebuilt image; one tenant at a time so start-up memory peaks do not overlap
  $KC -n tenant-$t rollout status deploy/ids --timeout=300s
  $KC -n tenant-$t rollout restart deploy/ids >/dev/null
  $KC -n tenant-$t rollout status deploy/ids --timeout=300s
done

say "5/6 Running experiments ($EXPS, profile $PROFILE)"
$KC delete pod loadgen -n ids-loadgen --ignore-not-found --wait=true >/dev/null 2>&1 || true
sed -e "s/__PROFILE__/$PROFILE/" -e "s/__EXPERIMENTS__/$EXPS/" k8s/loadgen.yaml.tpl | $KC apply -f -
START=$(date +%s); LIMIT=$(( ${TIMEOUT_MIN:-150} * 60 )); LAST=""
while true; do
  LOGS=$($KC -n ids-loadgen logs loadgen 2>/dev/null || true)
  echo "$LOGS" | grep -q LOADGEN_FINISHED && break
  PHASE=$($KC -n ids-loadgen get pod loadgen -o jsonpath='{.status.phase}' 2>/dev/null || echo Unknown)
  if [ "$PHASE" = Failed ]; then echo "Load generator failed. Last log lines:"; echo "$LOGS" | tail -60; exit 1; fi
  if [ $(( $(date +%s) - START )) -gt "$LIMIT" ]; then echo "Timed out. Last log lines:"; echo "$LOGS" | tail -30; exit 1; fi
  NOW=$(echo "$LOGS" | grep -v '^ *$' | tail -1 || true)   # grep exits 1 while the pod has no log lines yet
  [ "$NOW" != "$LAST" ] && [ -n "$NOW" ] && echo "  $NOW"
  LAST=$NOW
  sleep 10
done

say "6/6 Copying results"
OUT=results/k8s_${DATA}_${PROFILE}_$(date +%Y%m%d_%H%M%S)
mkdir -p results
$KC cp ids-loadgen/loadgen:/results "$OUT" >/dev/null
if [ -d "$OUT/results" ]; then mv "$OUT/results"/* "$OUT"/ && rmdir "$OUT/results"; fi   # kubectl versions differ
[ -f "$OUT/summary.md" ] || { echo "Copy failed: $OUT/summary.md not found"; exit 1; }
$KC -n ids-loadgen logs loadgen > "$OUT/loadgen.log" 2>&1 || true
{
  echo "minikube profile: $MK | $(minikube version --short 2>/dev/null) | Kubernetes $($KC version -o json 2>/dev/null | grep -m1 gitVersion | tr -d ' ",' | cut -d: -f2)"
  echo "node allocatable: $($KC get node -o jsonpath='{.items[0].status.allocatable.cpu} CPU, {.items[0].status.allocatable.memory}')"
  echo; echo "pods (RESTARTS > 0 or OOMKilled means a pod crashed during the run):"
  $KC get pods -A -l app=ids -o custom-columns='NAMESPACE:.metadata.namespace,POD:.metadata.name,RESTARTS:.status.containerStatuses[0].restartCount,LAST_TERMINATION:.status.containerStatuses[0].lastState.terminated.reason'
  echo; echo "kubectl top (metrics-server, may be empty if it is not ready yet):"
  $KC top pods -A 2>/dev/null | grep -E 'NAMESPACE|tenant-|loadgen' || true
} > "$OUT/cluster_info.txt"
{ echo; echo "## Cluster"; echo; echo '```'; cat "$OUT/cluster_info.txt"; echo '```'; } >> "$OUT/summary.md"
cat "$OUT/summary.md"
echo; echo "Results folder: $OUT"
echo "Stop the cluster afterwards with: scripts/teardown.sh"
