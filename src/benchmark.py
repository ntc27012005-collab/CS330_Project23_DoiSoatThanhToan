#!/usr/bin/env python3
"""Benchmark S/M/L + so sánh tối ưu phân vùng Parquet.

Cùng một truy vấn đối soát (full outer join + group by issue_type) chạy
tối thiểu 3 lần ở mỗi mức S/M/L, lấy median; tách thời gian khởi tạo Spark.
Tối ưu: cùng dữ liệu serving, truy vấn 1 ngày + 1 kênh trên Parquet
không phân vùng (trước) và Parquet phân vùng theo recon_date (sau),
kết quả phải giống hệt nhau.
"""
from __future__ import annotations

import argparse
import csv
import json
import os
import platform
import statistics
import time

from pyspark.sql import functions as F

from reconcile import build_spark, reconcile, release


def dir_stats(path: str) -> tuple[int, int]:
    total, files = 0, 0
    for root, _dirs, names in os.walk(path):
        for name in names:
            total += os.path.getsize(os.path.join(root, name)); files += 1
    return total, files


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--sizes", required=True,
                    help="S=path_raw,M=path_raw,L=path_raw")
    ap.add_argument("--serving-l", required=True, help="Serving của mức L (đã phân vùng)")
    ap.add_argument("--output", required=True, help="benchmark.csv đầu ra")
    ap.add_argument("--repeats", type=int, default=3)
    ap.add_argument("--master", default="local[4]")
    args = ap.parse_args()

    sizes = dict(kv.split("=", 1) for kv in args.sizes.split(","))
    t0 = time.time()
    spark = build_spark(app="cs330-project23-benchmark", master=args.master)
    spark.sparkContext.setLogLevel("WARN")
    # Khởi tạo JVM/Spark tách riêng, không tính vào runtime truy vấn.
    spark.range(1000).count()
    startup = time.time() - t0
    machine = f"{platform.machine()} cpu={os.cpu_count()} python={platform.python_version()}"

    rows = []
    for label in ["S", "M", "L"]:
        raw = sizes[label]
        with open(os.path.join(raw, "manifest.json"), encoding="utf-8") as f:
            manifest = json.load(f)
        n = manifest["n_transactions"]
        raw_bytes, raw_files = dir_stats(raw)
        for rep in range(1, args.repeats + 1):
            spark.catalog.clearCache()
            start = time.time()
            out = reconcile(spark, os.path.join(raw, "ledger"),
                            os.path.join(raw, "switch"),
                            as_of="2026-12-02T00:00:00Z",
                            collect_counts=False)
            agg = (out["result"].groupBy("issue_type").count()
                   .agg(F.sum("count").alias("total"),
                        F.sum(F.when(F.col("issue_type") != "MATCH",
                                     F.col("count")).otherwise(0)).alias("exceptions"))
                   .first())
            elapsed = time.time() - start
            release(out)  # giải phóng cả DataFrame trung gian đã persist
            spark.catalog.clearCache()
            assert agg["total"] == n, (label, agg["total"], n)
            rows.append({"config": f"reconcile_{label}", "size_label": label,
                         "n_transactions": n, "repeat": rep,
                         "runtime_s": round(elapsed, 3),
                         "records_per_s": round(n / elapsed),
                         "raw_bytes": raw_bytes, "raw_files": raw_files,
                         "shuffle_partitions": 32, "master": args.master,
                         "exceptions": int(agg["exceptions"]),
                         "spark_startup_s": round(startup, 2), "machine": machine})
            print(rows[-1], flush=True)

    # Tối ưu: partition pruning theo recon_date trên cùng dữ liệu serving L.
    partitioned = os.path.join(args.serving_l, "reconciliation")
    unpartitioned = os.path.join(args.serving_l, "reconciliation_unpartitioned")
    if not os.path.isdir(unpartitioned):
        (spark.read.parquet(partitioned).write.mode("overwrite")
         .parquet(unpartitioned))
    query_date, query_channel = "2026-11-15", "MOBILE_BANKING"
    results = {}
    for label, path in [("before_unpartitioned", unpartitioned),
                        ("after_partitioned_by_date", partitioned)]:
        for rep in range(1, args.repeats + 1):
            spark.catalog.clearCache()
            start = time.time()
            row = (spark.read.parquet(path)
                   .filter((F.col("recon_date") == query_date) &
                           (F.col("channel") == query_channel))
                   .agg(F.count("*").alias("total"),
                        F.sum(F.when(F.col("issue_type") != "MATCH", 1)
                              .otherwise(0)).alias("exceptions"),
                        F.sum("amount_diff_vnd").alias("diff"))
                   .first())
            elapsed = time.time() - start
            results[label] = (row["total"], row["exceptions"], row["diff"])
            size_bytes, files = dir_stats(path)
            rows.append({"config": label, "size_label": "L",
                         "n_transactions": int(row["total"]), "repeat": rep,
                         "runtime_s": round(elapsed, 3),
                         "records_per_s": round(row["total"] / elapsed),
                         "raw_bytes": size_bytes, "raw_files": files,
                         "shuffle_partitions": 32, "master": args.master,
                         "exceptions": int(row["exceptions"]),
                         "spark_startup_s": round(startup, 2), "machine": machine})
            print(rows[-1], flush=True)
    assert results["before_unpartitioned"] == results["after_partitioned_by_date"], results

    # Median mỗi cấu hình ghi kèm file tóm tắt.
    summary = {}
    for cfg in sorted({r["config"] for r in rows}):
        times = [r["runtime_s"] for r in rows if r["config"] == cfg]
        summary[cfg] = {"median_runtime_s": statistics.median(times),
                        "runs_s": times}
    os.makedirs(os.path.dirname(os.path.abspath(args.output)), exist_ok=True)
    with open(args.output, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        w.writeheader(); w.writerows(rows)
    with open(args.output.replace(".csv", "_summary.json"), "w", encoding="utf-8") as f:
        json.dump({"spark_startup_s": round(startup, 2), "machine": machine,
                   "query": f"recon_date={query_date} AND channel={query_channel}",
                   "optimization_result_equal": True, "summary": summary},
                  f, ensure_ascii=False, indent=2)
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
