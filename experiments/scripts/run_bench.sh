#!/usr/bin/env bash
# Run the benchmark matrix: every workload x seed, PARALLEL runs at a time.
#   experiments/scripts/run_bench.sh                       # all workloads, seeds 1 2 3
#   SEEDS="1" WORKLOADS="w_paper d3_sudden" PARALLEL=2 experiments/scripts/run_bench.sh
# Requires `make up` and `make ml-setup`. Each run takes about 14 minutes
# (32 rounds of 25 s plus startup). Results: experiments/runs/bench/<run-id>/.
set -euo pipefail
cd "$(dirname "$0")/../.."
SEEDS=${SEEDS:-"1 2 3"}
WORKLOADS=${WORKLOADS:-"w_paper w_paper_int d1_stable d2_gradual d3_sudden d4_irregular d5_unseen"}
PARALLEL=${PARALLEL:-3}
BENCH=${BENCH:-experiments/configs/bench.yaml}
OUT=${OUT:-experiments/runs/bench}
LOGS=${LOGS:-experiments/runs/bench-logs}
mkdir -p "$OUT" "$LOGS" bin
go build -o bin/ikafka ./cmd/ikafka
jobs=()
for w in $WORKLOADS; do for s in $SEEDS; do jobs+=("$w $s"); done; done
printf '%s\n' "${jobs[@]}" | xargs -P "$PARALLEL" -L 1 bash -c '
  w=$0; s=$1
  echo "start $w seed $s $(date -u +%T)"
  if bin/ikafka -bench "'"$BENCH"'" -workload "experiments/workloads/$w.yaml" -seed "$s" \
       -out "'"$OUT"'" -cleanup > "'"$LOGS"'/$w-s$s.log" 2>&1; then
    echo "done  $w seed $s $(date -u +%T)"
  else
    echo "FAIL  $w seed $s (see '"$LOGS"'/$w-s$s.log)"
  fi'
