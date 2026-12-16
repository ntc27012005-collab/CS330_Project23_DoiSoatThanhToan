#!/usr/bin/env bash
# Chạy toàn bộ pipeline Project 23: sinh dữ liệu -> đối soát Spark -> test.
# Dùng: bash scripts/run_all.sh [N]   (mặc định N=1000000)
set -euo pipefail
cd "$(dirname "$0")/.."
N="${1:-1000000}"
PY="${PYTHON:-python3}"
export PYSPARK_PYTHON="$PY"

echo "== 1/3 Sinh dữ liệu mô phỏng N=$N (seed 42) =="
"$PY" generator/generate_data.py --n "$N" --seed 42 \
  --output data/raw --batch-size 100000

echo "== 2/3 Đối soát bằng Spark (F01-F04) + đối chứng ground truth =="
"$PY" src/reconcile.py --raw data/raw --output data/serving \
  --as-of 2026-12-02T00:00:00Z \
  --ground-truth data/raw/ground_truth/expected_issue.csv

echo "== 3/3 Kiểm thử tự động =="
"$PY" -m pytest tests/ -q

echo "Xong. KPI: data/serving/kpi.json"
echo "Dashboard: streamlit run dashboard/app.py -- --data data/serving/dashboard_data"
