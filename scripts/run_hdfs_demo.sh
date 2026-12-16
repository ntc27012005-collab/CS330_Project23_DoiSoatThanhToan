#!/usr/bin/env bash
# Demo HDFS that bang Docker Compose: 1 NameNode + 2 DataNode + Spark standalone.
# Nap du lieu mau len HDFS, chay doi soat doc/ghi hdfs://namenode:9000
# ben trong mang compose (DNS namenode/datanode phan giai duoc).
set -euo pipefail
cd "$(dirname "$0")/.."
docker compose up -d namenode datanode1 datanode2 spark-master spark-worker1 spark-worker2
echo "Cho NameNode san sang..."
for i in $(seq 1 30); do
  docker compose exec -T namenode hdfs dfsadmin -safemode get 2>/dev/null | grep -q OFF && break
  sleep 5
done
docker compose exec -T namenode hdfs dfsadmin -report | head -20
docker compose exec -T namenode hdfs dfs -mkdir -p /cs330/raw-sample
docker compose cp data/sample/raw/ledger namenode:/tmp/ledger
docker compose cp data/sample/raw/switch namenode:/tmp/switch
docker compose cp data/sample/raw/ground_truth namenode:/tmp/ground_truth
docker compose exec -T namenode hdfs dfs -put -f /tmp/ledger /tmp/switch /tmp/ground_truth /cs330/raw-sample/
docker compose exec -T spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 /app/src/reconcile.py \
  --raw hdfs://namenode:9000/cs330/raw-sample \
  --output hdfs://namenode:9000/cs330/serving-sample \
  --as-of 2026-12-02T00:00:00Z \
  --ground-truth hdfs://namenode:9000/cs330/raw-sample/ground_truth/expected_issue.csv
docker compose exec -T namenode hdfs dfs -ls /cs330/serving-sample
docker compose exec -T namenode hdfs dfs -cat /cs330/serving-sample/kpi.json | head -30
