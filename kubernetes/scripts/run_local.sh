#!/usr/bin/env bash
# Runs the same experiments WITHOUT Kubernetes: four tenant services as local processes on ports 8001-8004.
# Useful to check the code before building the image. No CPU/memory isolation, so B1/B2 numbers are not
# deployment results.  Usage: scripts/run_local.sh [quick|full] [experiments]
set -euo pipefail
cd "$(dirname "$0")/.."
PROFILE=${1:-quick}
EXPS=${2:-drift,ramp,noisy}
PY=${PYTHON:-python3}
export PYTHONMALLOC=malloc            # same allocator setting as the container image

mkdir -p data models results
[ -f data/bundle.npz ] || $PY -m ids.make_synthetic_bundle --out data/bundle.npz
[ -f models/rf_static.joblib ] || $PY -m ids.train_base --bundle data/bundle.npz --out models

pids=()
cleanup() { for p in "${pids[@]}"; do kill "$p" 2>/dev/null || true; done; }
trap cleanup EXIT
for i in 1 2 3 4; do
  t=$(echo "a b c d" | cut -d' ' -f$i)
  MODEL_DIR=models TENANT=tenant-$t $PY -m uvicorn ids.server:app --host 127.0.0.1 --port 800$i \
    --log-level warning > "local_tenant_$t.log" 2>&1 &
  pids+=($!)
done
OUT=results/local_$(date +%Y%m%d_%H%M%S)
$PY -m ids.loadgen --bundle data/bundle.npz --models models --out "$OUT" --profile "$PROFILE" \
  --experiments "$EXPS" --targets http://127.0.0.1:8001,http://127.0.0.1:8002,http://127.0.0.1:8003,http://127.0.0.1:8004
echo "Results: $OUT/summary.md"
