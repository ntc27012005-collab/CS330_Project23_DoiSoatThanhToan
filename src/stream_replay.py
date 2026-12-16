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
  - Bản tin muộn hơn watermark không bị mất âm thầm: sự kiện vẫn vào kho
    trạng thái qua foreachBatch (file stream không tự loại theo watermark
    ở chế độ này), nhưng được đếm riêng là late_beyond_watermark trong log
    micro-batch để kiểm soát.

Giới hạn quy mô demo: kho trạng thái là Parquet append và snapshot tính lại
toàn bộ mỗi micro-batch. Sản xuất nên thay bằng Delta/Iceberg MERGE hoặc
state store của Structured Streaming để chỉ cập nhật txn_id bị ảnh hưởng.
"""
from __future__ import annotations

import argparse
import os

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


def make_batch_handler(spark: SparkSession, state_path: str, output: str):
    def handle(batch_df: DataFrame, batch_id: int) -> None:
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
                 .unionByName(normalize_switch(switch_valid.drop("source"))))
        # Đếm bản tin muộn hơn watermark 30 phút so với ingest của chính nó
        # (event_time cũ hơn ingest_time quá 30 phút) để kiểm soát, không loại.
        late = valid.filter(
            F.unix_timestamp("ingest_time") - F.unix_timestamp("event_time")
            > 30 * 60).count()
        valid.write.mode("append").parquet(state_path)
        snapshot = reconcile_state(spark, state_path)
        snapshot.write.mode("overwrite").parquet(
            join_path(output, "reconciliation_snapshot"))
        (snapshot.coalesce(1).write.mode("overwrite").option("header", True)
         .csv(join_path(output, "dashboard_data", "stream_reconciliation")))
        counts = {r["issue_type"]: r["count"] for r in
                  snapshot.groupBy("issue_type").count().collect()}
        pending = snapshot.filter(F.col("recon_state") == "PENDING").count()
        print(f"[stream] batch={batch_id} quarantine_ledger={ledger_q.count()} "
              f"quarantine_switch={switch_q.count()} "
              f"late_beyond_watermark={late} pending={pending} "
              f"by_issue={counts}", flush=True)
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
    ap.add_argument("--available-now", action="store_true",
                    help="Xử lý hết file hiện có rồi dừng (kiểm thử/demo)")
    args = ap.parse_args()
    state_path = args.state or join_path(args.output, "state")

    spark = build_spark(app="cs330-project23-stream-reconcile",
                        master=args.master)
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
    writer = (combined.writeStream
              .foreachBatch(make_batch_handler(spark, state_path, args.output))
              .option("checkpointLocation", args.checkpoint)
              .outputMode("append"))
    writer = (writer.trigger(availableNow=True) if args.available_now
              else writer.trigger(processingTime="10 seconds"))
    query = writer.start()
    query.awaitTermination()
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
