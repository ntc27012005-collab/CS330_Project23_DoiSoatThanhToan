#!/usr/bin/env python3
"""Giám sát ngoại lệ gần thời gian thực bằng Spark Structured Streaming.

Nguồn: thư mục file JSON (switch) được phát lại theo lô; có event-time,
watermark 30 phút, checkpoint để chạy lại không nhân đôi số liệu ở sink.
Tổng hợp cửa sổ 5 phút theo kênh/trạng thái -> Parquet append.
Chế độ --available-now dùng cho kiểm thử/demo một lượt; bỏ cờ này để chạy liên tục.
"""
from __future__ import annotations

import argparse
import os

from pyspark.sql import functions as F

from reconcile import SWITCH_SCHEMA, build_spark


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--input", required=True, help="Thư mục inbox chứa file JSON switch")
    ap.add_argument("--output", required=True, help="Thư mục Parquet kết quả stream")
    ap.add_argument("--checkpoint", required=True)
    ap.add_argument("--master", default="local[4]")
    ap.add_argument("--available-now", action="store_true",
                    help="Xử lý hết file hiện có rồi dừng (kiểm thử/demo)")
    args = ap.parse_args()

    spark = build_spark(app="cs330-project23-stream", master=args.master)
    spark.sparkContext.setLogLevel("WARN")
    stream = (spark.readStream.schema(SWITCH_SCHEMA)
              .option("maxFilesPerTrigger", 1)
              .json(args.input))
    valid = stream.filter(F.col("txn_id").isNotNull() &
                          (F.col("amount_vnd") > 0) &
                          F.col("status").isin("SUCCESS", "FAILED"))
    windowed = (valid.withWatermark("event_time", "30 minutes")
                .groupBy(F.window(F.col("event_time"), "5 minutes"),
                         F.col("channel"), F.col("status"))
                .agg(F.count("*").alias("txn_count"),
                     F.sum("amount_vnd").alias("amount_vnd"),
                     F.max("ingest_time").alias("last_ingest_time"))
                .select(F.col("window.start").alias("window_start"),
                        F.col("window.end").alias("window_end"),
                        "channel", "status", "txn_count", "amount_vnd",
                        "last_ingest_time"))
    writer = (windowed.writeStream.format("parquet")
              .option("path", args.output)
              .option("checkpointLocation", args.checkpoint)
              .outputMode("append"))
    if args.available_now:
        writer = writer.trigger(availableNow=True)
    else:
        writer = writer.trigger(processingTime="10 seconds")
    query = writer.start()
    query.awaitTermination()
    if os.path.isdir(args.output):
        out = spark.read.parquet(args.output)
        print(f"Stream rows={out.count()} total_txn="
              f"{out.agg(F.sum('txn_count')).first()[0]}")
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
