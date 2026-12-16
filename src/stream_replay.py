#!/usr/bin/env python3
"""Đối soát gần thời gian thực hai nguồn bằng Spark Structured Streaming.

Khác bản tổng hợp cửa sổ trước đây, luồng này thực hiện nghiệp vụ đối soát:
  - Nhận cả ledger (CSV) và switch (JSON) dạng file stream phát lại.
  - Watermark 30 phút trên event_time; checkpoint chống xử lý lại file cũ.
  - Mỗi micro-batch (foreachBatch) ghi sự kiện hợp lệ vào kho trạng thái,
    tính lại đối soát cho toàn bộ txn_id đã thấy bằng cùng hàm classify()
    của batch: MATCH / MISSING_* / AMOUNT_MISMATCH / STATUS_MISMATCH /
    DUPLICATE_CONFLICT.
  - Giao dịch mới có một phía là PENDING; khi phía còn lại tới muộn trong
    các micro-batch sau, snapshot được cập nhật thành MATCH/lệch tương ứng.
    Quá 30 phút theo đồng hồ stream (max ingest_time đã thấy) mà vẫn thiếu
    thì chuyển CONFIRMED.
  - Hai chính sách dữ liệu muộn tách bạch:
    (a) Truy vấn cửa sổ stateful 5 phút (window_counts) dùng watermark
        30 phút thật của Structured Streaming: bản tin có event_time cũ hơn
        watermark hiện tại bị loại khỏi cửa sổ đã đóng (append mode).
    (b) Đối soát hai nguồn không loại bản tin muộn, vì loại bỏ sẽ tạo thiếu
        giả; bản tin vẫn vào kho trạng thái, được đếm riêng
        late_beyond_watermark trong log/metrics để kiểm soát.

Giới hạn quy mô demo: kho trạng thái là Parquet append và snapshot tính lại
toàn bộ mỗi micro-batch. Sản xuất nên thay bằng Delta/Iceberg MERGE hoặc
state store của Structured Streaming để chỉ cập nhật txn_id bị ảnh hưởng.
"""
from __future__ import annotations

import argparse
import csv
import os
import time

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from reconcile import (LEDGER_SCHEMA, SWITCH_SCHEMA, build_spark, classify,
                       dedup_identical, join_path, per_txn,
                       split_valid_quarantine)

NORMALIZED = ["txn_id", "source", "event_time", "ingest_time", "amount_vnd",
              "channel", "unit_id", "status"]


def normalize_ledger(df: DataFrame) -> DataFrame:
    return df.select("txn_id", F.lit("ledger").alias("source"),
                     F.col("posting_time").alias("event_time"), "ingest_time",
                     "amount_vnd", "channel", "unit_id", "status")


def normalize_switch(df: DataFrame) -> DataFrame:
    return df.select("txn_id", F.lit("switch").alias("source"), "event_time",
                     "ingest_time", "amount_vnd", "channel",
                     F.lit(None).cast("string").alias("unit_id"), "status")


def reconcile_state(spark: SparkSession, state_path: str) -> DataFrame:
    """Đối soát toàn bộ sự kiện trong kho trạng thái bằng logic batch F02/F03."""
    events = spark.read.parquet(state_path)
    ledger = dedup_identical(events.filter(F.col("source") == "ledger")
                             .withColumnRenamed("event_time", "posting_time")
                             .drop("source"))
    switch = dedup_identical(events.filter(F.col("source") == "switch")
                             .drop("source", "unit_id"))
    # Đồng hồ stream = ingest mới nhất đã thấy; quyết định PENDING/CONFIRMED.
    as_of = events.agg(F.max("ingest_time")).first()[0]
    as_of_str = as_of.strftime("%Y-%m-%d %H:%M:%S") if as_of else "1970-01-01 00:00:00"
    return classify(per_txn(ledger, "ledger", "posting_time", True),
                    per_txn(switch, "switch", "event_time", False),
                    as_of=as_of_str)


def make_batch_handler(spark: SparkSession, state_path: str, output: str,
                       metrics_path: str = ""):
    def handle(batch_df: DataFrame, batch_id: int) -> None:
        started = time.time()
        if batch_df.rdd.isEmpty():
            print(f"[stream] batch={batch_id} empty", flush=True)
            return
        # Kiểm tra hợp lệ từng nguồn như F01, kể cả NULL status/channel.
        ledger_raw = (batch_df.filter(F.col("source") == "ledger")
                      .withColumnRenamed("event_time", "posting_time"))
        switch_raw = batch_df.filter(F.col("source") == "switch").drop("unit_id")
        ledger_valid, ledger_q = split_valid_quarantine(
            ledger_raw, "posting_time", True, "ledger")
        switch_valid, switch_q = split_valid_quarantine(
            switch_raw, "event_time", False, "switch")
        valid = (normalize_ledger(ledger_valid.drop("source"))
                 .unionByName(normalize_switch(switch_valid.drop("source")))
                 .persist())
        # Một lượt agg duy nhất cho rows/late/quarantine thay vì nhiều count.
        stats = valid.agg(
            F.count("*").alias("valid_rows"),
            F.sum(F.when(F.unix_timestamp("ingest_time")
                         - F.unix_timestamp("event_time") > 30 * 60, 1)
                  .otherwise(0)).alias("late"),
            F.sum(F.when(F.col("source") == "ledger", 1).otherwise(0))
            .alias("ledger_valid"),
            F.sum(F.when(F.col("source") == "switch", 1).otherwise(0))
            .alias("switch_valid")).first()
        rows_in = batch_df.count()
        late = int(stats["late"] or 0)
        valid.write.mode("append").parquet(state_path)
        valid.unpersist()
        snapshot = reconcile_state(spark, state_path).persist()
        snapshot.write.mode("overwrite").parquet(
            join_path(output, "reconciliation_snapshot"))
        (snapshot.coalesce(1).write.mode("overwrite").option("header", True)
         .csv(join_path(output, "dashboard_data", "stream_reconciliation")))
        # Một lượt groupBy duy nhất cho by_issue + pending + tổng snapshot.
        agg_rows = (snapshot.groupBy("issue_type")
                    .agg(F.count("*").alias("count"),
                         F.sum(F.when(F.col("recon_state") == "PENDING", 1)
                               .otherwise(0)).alias("pending"))
                    .collect())
        counts = {r["issue_type"]: r["count"] for r in agg_rows}
        pending = int(sum(r["pending"] or 0 for r in agg_rows))
        snapshot_rows = int(sum(counts.values()))
        snapshot.unpersist()
        processing_ms = round((time.time() - started) * 1000, 1)
        print(f"[stream] batch={batch_id} rows_in={rows_in} "
              f"late_beyond_watermark={late} pending={pending} "
              f"processing_ms={processing_ms} by_issue={counts}", flush=True)
        if metrics_path:
            new_file = not os.path.exists(metrics_path)
            os.makedirs(os.path.dirname(os.path.abspath(metrics_path)),
                        exist_ok=True)
            with open(metrics_path, "a", newline="", encoding="utf-8") as f:
                writer = csv.writer(f)
                if new_file:
                    writer.writerow(["batch_id", "rows_in", "processing_ms",
                                     "pending", "late_beyond_watermark",
                                     "snapshot_rows"])
                writer.writerow([batch_id, rows_in, processing_ms,
                                 pending, late, snapshot_rows])
    return handle


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--ledger-input", required=True,
                    help="Thư mục inbox CSV ledger (local hoặc hdfs://)")
    ap.add_argument("--switch-input", required=True,
                    help="Thư mục inbox JSON switch (local hoặc hdfs://)")
    ap.add_argument("--output", required=True,
                    help="Thư mục snapshot đối soát stream")
    ap.add_argument("--checkpoint", required=True)
    ap.add_argument("--state", default="",
                    help="Kho trạng thái sự kiện (mặc định <output>/state)")
    ap.add_argument("--master", default="local[4]")
    ap.add_argument("--metrics-output", default="",
                    help="CSV metrics từng micro-batch (benchmark streaming)")
    ap.add_argument("--trigger-seconds", type=int, default=10,
                    help="Chu kỳ micro-batch khi chạy thường trực")
    ap.add_argument("--available-now", action="store_true",
                    help="Xử lý hết file hiện có rồi dừng (kiểm thử/demo)")
    args = ap.parse_args()
    state_path = args.state or join_path(args.output, "state")

    # Micro-batch nhỏ: shuffle partitions thấp tránh overhead 32 partition
    # của batch mức L; tăng theo lưu lượng thật khi triển khai.
    spark = build_spark(app="cs330-project23-stream-reconcile",
                        master=args.master, shuffle_partitions=4)
    spark.sparkContext.setLogLevel("WARN")
    ledger_stream = (spark.readStream.schema(LEDGER_SCHEMA)
                     .option("header", True).option("maxFilesPerTrigger", 1)
                     .csv(args.ledger_input))
    switch_stream = (spark.readStream.schema(SWITCH_SCHEMA)
                     .option("maxFilesPerTrigger", 1)
                     .json(args.switch_input))
    combined = (normalize_ledger(ledger_stream)
                .unionByName(normalize_switch(switch_stream))
                .withWatermark("event_time", "30 minutes"))
    # Truy vấn 1: cửa sổ stateful 5 phút với watermark thật. Append mode chỉ
    # phát cửa sổ khi watermark vượt cuối cửa sổ; bản tin tới sau đó với
    # event_time thuộc cửa sổ đã đóng bị Structured Streaming loại bỏ.
    window_counts = (combined
                     .groupBy(F.window("event_time", "5 minutes"),
                              F.col("source"), F.col("channel"),
                              F.col("status"))
                     .agg(F.count("*").alias("txn_count"),
                          F.sum("amount_vnd").alias("amount_vnd")))
    window_writer = (window_counts.writeStream.outputMode("append")
                     .format("parquet")
                     .option("path", join_path(args.output, "window_counts"))
                     .option("checkpointLocation",
                             args.checkpoint.rstrip("/") + "-window"))
    window_writer = (window_writer.trigger(availableNow=True)
                     if args.available_now
                     else window_writer.trigger(
                     processingTime=f"{args.trigger_seconds} seconds"))
    window_query = window_writer.start()

    # Truy vấn 2: đối soát hai nguồn qua kho trạng thái (không loại bản tin
    # muộn, xem docstring hai chính sách).
    writer = (combined.writeStream
              .foreachBatch(make_batch_handler(spark, state_path, args.output,
                                               args.metrics_output))
              .option("checkpointLocation", args.checkpoint)
              .outputMode("append"))
    writer = (writer.trigger(availableNow=True) if args.available_now
              else writer.trigger(
                  processingTime=f"{args.trigger_seconds} seconds"))
    query = writer.start()
    query.awaitTermination()
    window_query.awaitTermination()
    try:
        windows = spark.read.parquet(join_path(args.output, "window_counts"))
        (windows.select(F.col("window.start").alias("window_start"),
                        F.col("window.end").alias("window_end"),
                        "source", "channel", "status", "txn_count",
                        "amount_vnd")
         .coalesce(1).write.mode("overwrite").option("header", True)
         .csv(join_path(args.output, "dashboard_data", "window_counts")))
        total_window = windows.agg(F.sum("txn_count")).first()[0]
        print(f"Window counts rows={windows.count()} "
              f"txn_in_closed_windows={total_window}")
    except Exception as exc:
        print(f"Window counts rows=0 ({exc.__class__.__name__})")
    snapshot_path = join_path(args.output, "reconciliation_snapshot")
    try:
        out = spark.read.parquet(snapshot_path)
        by_issue = {r["issue_type"]: r["count"] for r in
                    out.groupBy("issue_type").count().collect()}
        print(f"Stream reconciliation rows={out.count()} by_issue={by_issue}")
    except Exception as exc:  # chưa có file nào được phát
        print(f"Stream reconciliation rows=0 ({exc.__class__.__name__})")
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
