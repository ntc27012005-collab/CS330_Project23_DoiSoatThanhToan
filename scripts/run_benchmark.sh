#!/usr/bin/env bash
# Chay day du muc L va benchmark S/M/L (moi muc 3 lan) nhu bao cao.
# Canh bao: sinh 5 trieu giao dich va benchmark can nhieu phut + dia trong.
set -euo pipefail
cd "$(dirname "$0")/.."
PY="${PYTHON:-python3}"
export PYSPARK_PYTHON="$PY"
for spec in "S 500000" "M 2500000" "L 5000000"; do
  set -- $spec
  "$PY" generator/generate_data.py --n "$2" --seed 42 \
    --output "data/raw-$1" --batch-size 100000
done
"$PY" src/reconcile.py --raw data/raw-L --output data/serving-L \
  --as-of 2026-12-02T00:00:00Z \
  --ground-truth data/raw-L/ground_truth/expected_issue.csv
"$PY" src/benchmark.py --sizes S=data/raw-S,M=data/raw-M,L=data/raw-L \
  --serving-l data/serving-L --output results/benchmark-rerun.csv --repeats 3
echo "Benchmark xong: results/benchmark-rerun.csv (khong ghi de so lieu trong bao cao)."
