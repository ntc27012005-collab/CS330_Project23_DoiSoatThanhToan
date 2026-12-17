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

Kho trạng thái và snapshot phân vùng theo bucket hash(txn_id): mỗi
micro-batch chỉ đọc/ghi các bucket bị ảnh hưởng, số liệu tổng hợp giữ trong
bộ nhớ và lưu stream_state.json để khôi phục clock/pending/counts sau khi
khởi động lại. Đồng hồ mặc định realtime (tiến theo thời gian thật);
--clock-mode simulated mới tiến nhanh theo --clock-step-minutes cho demo/test.
"""
from __future__ import annotations

import argparse
import csv
import datetime as dt
import json
import os
import threading
import time

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from reconcile import (LEDGER_SCHEMA, SWITCH_SCHEMA, build_spark, classify,
                       dedup_identical, join_path, per_txn,
                       split_valid_quarantine)

NORMALIZED = ["txn_id", "source", "event_time", "ingest_time", "amount_vnd",
              "channel", "unit_id", "status"]
BUCKETS = 16


def bucket_col():
    return F.pmod(F.hash(F.col("txn_id")), BUCKETS).alias("bucket")


def normalize_ledger(df: DataFrame) -> DataFrame:
    return df.select("txn_id", F.lit("ledger").alias("source"),
                     F.col("posting_time").alias("event_time"), "ingest_time",
                     "amount_vnd", "channel", "unit_id", "status")


def normalize_switch(df: DataFrame) -> DataFrame:
    return df.select("txn_id", F.lit("switch").alias("source"), "event_time",
                     "ingest_time", "amount_vnd", "channel",
                     F.lit(None).cast("string").alias("unit_id"), "status")


def reconcile_ids(spark: SparkSession, state_path: str,
                  ids: DataFrame, as_of: dt.datetime) -> DataFrame:
    """Đối soát tăng dần: chỉ các txn_id bị ảnh hưởng trong micro-batch
    (giao dịch mới tới hoặc PENDING hết hạn chờ), không tính lại toàn bộ."""
    buckets = [r["bucket"] for r in ids.select("bucket").distinct().collect()]
    events = (spark.read.parquet(state_path)
              .filter(F.col("bucket").isin(buckets))
              .join(F.broadcast(ids.select("txn_id")), on="txn_id",
                    how="inner"))
    ledger = dedup_identical(events.filter(F.col("source") == "ledger")
                             .withColumnRenamed("event_time", "posting_time")
                             .drop("source"))
    switch = dedup_identical(events.filter(F.col("source") == "switch")
                             .drop("source", "unit_id"))
    return (classify(per_txn(ledger, "ledger", "posting_time", True),
                     per_txn(switch, "switch", "event_time", False),
                     as_of=as_of.strftime("%Y-%m-%d %H:%M:%S"))
            .withColumn("bucket", bucket_col()))


def make_batch_handler(spark: SparkSession, state_path: str, output: str,
                       metrics_path: str = "",
                       clock_step_minutes: float = 10.0,
                       clock_mode: str = "realtime"):
    # Đồng hồ stream bền qua các micro-batch: max ingest đã thấy; khi không
    # có dữ liệu mới, mỗi micro-batch rỗng tiến đồng hồ thêm clock_step để
    # PENDING quá 30 phút chuyển CONFIRMED thay vì treo mãi.
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    state = {"clock": None, "max_event": None, "pending": 0, "counts": {},
             "last_tick_wall": time.time()}
    # Khôi phục clock/pending/counts sau khởi động lại (đường dẫn local).
    state_file = os.path.join(output, "stream_state.json")
    if "://" not in output and os.path.exists(state_file):
        try:
            saved = json.load(open(state_file, encoding="utf-8"))
            state["clock"] = (dt.datetime.fromisoformat(saved["clock"])
                              if saved.get("clock") else None)
            state["max_event"] = (dt.datetime.fromisoformat(saved["max_event"])
                                  if saved.get("max_event") else None)
            state["pending"] = int(saved.get("pending", 0))
            state["counts"] = {k: int(v) for k, v in
                               saved.get("counts", {}).items()}
            print(f"[stream] khoi phuc trang thai clock={state['clock']} "
                  f"pending={state['pending']} counts={state['counts']}",
                  flush=True)
        except Exception as exc:
            print(f"[stream] khong doc duoc stream_state.json: {exc}",
                  flush=True)
    lock = threading.RLock()

    def save_state() -> None:
        if "://" in output:
            return
        os.makedirs(output, exist_ok=True)
        with open(state_file, "w", encoding="utf-8") as f:
            json.dump({"clock": state["clock"].isoformat()
                       if state["clock"] else None,
                       "max_event": state["max_event"].isoformat()
                       if state["max_event"] else None,
                       "pending": state["pending"],
                       "counts": state["counts"]}, f)

    def write_snapshot(updated: DataFrame) -> None:
        # Chỉ ghi đè các bucket bị ảnh hưởng (dynamic partition overwrite).
        (updated.write.mode("overwrite").partitionBy("bucket")
         .parquet(join_path(output, "reconciliation_snapshot")))
        (updated.write.mode("overwrite").partitionBy("bucket")
         .option("header", True)
         .csv(join_path(output, "dashboard_data", "stream_reconciliation")))

    def refresh(affected_ids: DataFrame, batch_id: int, rows_in: int,
                late: int, dropped: int, started: float) -> None:
        # Luồng đồng hồ và micro-batch không ghi snapshot đồng thời.
        with lock:
            _refresh_locked(affected_ids, batch_id, rows_in, late, dropped,
                            started)

    def _refresh_locked(affected_ids, batch_id, rows_in, late, dropped,
                        started) -> None:
        snapshot_path = join_path(output, "reconciliation_snapshot")
        updated = reconcile_ids(spark, state_path, affected_ids,
                                state["clock"]).persist()
        # Trừ đóng góp cũ của các txn bị ảnh hưởng, cộng đóng góp mới:
        # không tổng hợp lại toàn bộ snapshot.
        buckets = [r["bucket"] for r in
                   affected_ids.select("bucket").distinct().collect()]
        try:
            old_rows = (spark.read.parquet(snapshot_path)
                        .filter(F.col("bucket").isin(buckets))
                        .join(F.broadcast(affected_ids.select("txn_id")),
                              on="txn_id", how="inner")
                        .groupBy("issue_type")
                        .agg(F.count("*").alias("count"),
                             F.sum(F.when(F.col("recon_state") == "PENDING",
                                          1).otherwise(0)).alias("pending"))
                        .collect())
        except Exception:
            old_rows = []
        new_rows = (updated.groupBy("issue_type")
                    .agg(F.count("*").alias("count"),
                         F.sum(F.when(F.col("recon_state") == "PENDING", 1)
                               .otherwise(0)).alias("pending"))
                    .collect())
        counts = dict(state["counts"])
        pending = state["pending"]
        for r in old_rows:
            counts[r["issue_type"]] = counts.get(r["issue_type"], 0) - r["count"]
            pending -= int(r["pending"] or 0)
        for r in new_rows:
            counts[r["issue_type"]] = counts.get(r["issue_type"], 0) + r["count"]
            pending += int(r["pending"] or 0)
        counts = {k: v for k, v in counts.items() if v > 0}
        # Dynamic partition overwrite thay toàn bộ bucket, nên phải ghi lại
        # cả các txn không bị ảnh hưởng trong cùng bucket.
        try:
            kept = (spark.read.parquet(snapshot_path)
                    .filter(F.col("bucket").isin(buckets))
                    .join(F.broadcast(affected_ids.select("txn_id")),
                          on="txn_id", how="left_anti"))
            bucket_snapshot = kept.unionByName(updated).persist()
            bucket_snapshot.count()  # vật chất hóa trước khi ghi đè bucket
        except Exception:
            bucket_snapshot = updated
        write_snapshot(bucket_snapshot)
        bucket_snapshot.unpersist()
        updated.unpersist()
        state["counts"] = counts
        state["pending"] = pending
        save_state()
        snapshot_rows = int(sum(counts.values()))
        affected = affected_ids.count()
        processing_ms = round((time.time() - started) * 1000, 1)
        print(f"[stream] batch={batch_id} rows_in={rows_in} "
              f"affected_txn={affected} clock={state['clock']} "
              f"late_beyond_watermark={late} dropped_window={dropped} "
              f"pending={pending} processing_ms={processing_ms} "
              f"by_issue={counts}", flush=True)
        if metrics_path:
            new_file = not os.path.exists(metrics_path)
            os.makedirs(os.path.dirname(os.path.abspath(metrics_path)),
                        exist_ok=True)
            with open(metrics_path, "a", newline="", encoding="utf-8") as f:
                writer = csv.writer(f)
                if new_file:
                    writer.writerow(["batch_id", "timestamp_epoch", "rows_in",
                                     "affected_txn", "processing_ms",
                                     "pending", "late_beyond_watermark",
                                     "dropped_window", "snapshot_rows"])
                writer.writerow([batch_id, round(time.time(), 3), rows_in,
                                 affected, processing_ms, pending, late,
                                 dropped, snapshot_rows])

    def advance_clock(batch_id: int = -1) -> None:
        with lock:
            _advance_clock_locked(batch_id)

    def _advance_clock_locked(batch_id: int = -1) -> None:
        """Tiến đồng hồ stream và chuyển PENDING hết hạn thành CONFIRMED.

        File stream không phát micro-batch rỗng khi không có file mới, nên
        main chạy một luồng nền gọi hàm này mỗi trigger_seconds."""
        now_wall = time.time()
        if clock_mode == "simulated":
            step = dt.timedelta(minutes=clock_step_minutes)
        else:  # realtime: tiến đúng thời gian thật đã trôi qua
            step = dt.timedelta(seconds=now_wall - state["last_tick_wall"])
        state["last_tick_wall"] = now_wall
        if state["clock"] is None or state["pending"] == 0:
            return
        started = time.time()
        state["clock"] += step
        try:
            existing = spark.read.parquet(
                join_path(output, "reconciliation_snapshot"))
        except Exception:
            return
        expired = (existing.filter(
            (F.col("recon_state") == "PENDING")
            & (F.unix_timestamp(F.lit(state["clock"].strftime(
                "%Y-%m-%d %H:%M:%S")))
               - F.unix_timestamp("first_seen_ingest") >= 30 * 60))
            .select("txn_id", "bucket").distinct().persist())
        if expired.rdd.isEmpty():
            print(f"[stream] clock_tick batch={batch_id} clock="
                  f"{state['clock']} pending_chua_het_han", flush=True)
            expired.unpersist()
            return
        refresh(expired, batch_id, 0, 0, 0, started)
        expired.unpersist()

    def handle(batch_df: DataFrame, batch_id: int) -> None:
        started = time.time()
        if batch_df.rdd.isEmpty():
            advance_clock(batch_id)
            return
        ledger_raw = (batch_df.filter(F.col("source") == "ledger")
                      .withColumnRenamed("event_time", "posting_time"))
        switch_raw = batch_df.filter(F.col("source") == "switch").drop("unit_id")
        ledger_valid, _ = split_valid_quarantine(
            ledger_raw, "posting_time", True, "ledger")
        switch_valid, _ = split_valid_quarantine(
            switch_raw, "event_time", False, "switch")
        valid = (normalize_ledger(ledger_valid.drop("source"))
                 .unionByName(normalize_switch(switch_valid.drop("source")))
                 .withColumn("bucket", bucket_col()).persist())
        # Watermark trước batch = max event_time đã thấy - 30 phút; bản tin
        # event_time cũ hơn watermark bị truy vấn cửa sổ loại (dropped).
        prev_watermark = (state["max_event"] - dt.timedelta(minutes=30)
                          if state["max_event"] else None)
        dropped_expr = (F.sum(F.when(F.col("event_time")
                                     < F.lit(prev_watermark), 1)
                              .otherwise(0))
                        if prev_watermark is not None else F.lit(0))
        stats = valid.agg(
            F.count("*").alias("valid_rows"),
            F.sum(F.when(F.unix_timestamp("ingest_time")
                         - F.unix_timestamp("event_time") > 30 * 60, 1)
                  .otherwise(0)).alias("late"),
            dropped_expr.alias("dropped"),
            F.max("ingest_time").alias("max_ingest"),
            F.max("event_time").alias("max_event")).first()
        rows_in = batch_df.count()
        late = int(stats["late"] or 0)
        dropped = int(stats["dropped"] or 0)
        if stats["max_ingest"] and (state["clock"] is None
                                    or stats["max_ingest"] > state["clock"]):
            state["clock"] = stats["max_ingest"]
        if stats["max_event"] and (state["max_event"] is None
                                   or stats["max_event"] > state["max_event"]):
            state["max_event"] = stats["max_event"]
        affected = valid.select("txn_id", "bucket").distinct().persist()
        valid.write.mode("append").partitionBy("bucket").parquet(state_path)
        valid.unpersist()
        # PENDING hết hạn theo đồng hồ mới cũng được tính lại trong batch này.
        try:
            existing = spark.read.parquet(
                join_path(output, "reconciliation_snapshot"))
            expired = (existing.filter(
                (F.col("recon_state") == "PENDING")
                & (F.unix_timestamp(F.lit(state["clock"].strftime(
                    "%Y-%m-%d %H:%M:%S")))
                   - F.unix_timestamp("first_seen_ingest") >= 30 * 60))
                .select("txn_id", "bucket"))
            affected = affected.union(expired).distinct().persist()
        except Exception:
            pass
        refresh(affected, batch_id, rows_in, late, dropped, started)
        affected.unpersist()
    handle.advance_clock = advance_clock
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
    ap.add_argument("--clock-mode", choices=["realtime", "simulated"],
                    default="realtime",
                    help="realtime: đồng hồ tiến theo thời gian thật; "
                         "simulated: tiến nhanh cho demo/kiểm thử")
    ap.add_argument("--clock-step-minutes", type=float, default=10.0,
                    help="Bước tiến đồng hồ mỗi chu kỳ khi clock-mode=simulated")
    ap.add_argument("--max-files-per-trigger", type=int, default=5,
                    help="Số file tối đa mỗi nguồn trong một micro-batch")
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
                     .option("header", True).option("maxFilesPerTrigger",
                                              args.max_files_per_trigger)
                     .csv(args.ledger_input))
    switch_stream = (spark.readStream.schema(SWITCH_SCHEMA)
                     .option("maxFilesPerTrigger", args.max_files_per_trigger)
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
    handler = make_batch_handler(spark, state_path, args.output,
                                 args.metrics_output,
                                 args.clock_step_minutes, args.clock_mode)
    if not args.available_now:
        def _clock_loop() -> None:
            while True:
                time.sleep(args.trigger_seconds)
                try:
                    handler.advance_clock()
                except Exception as exc:
                    print(f"[stream] clock_tick loi: {exc}", flush=True)
        threading.Thread(target=_clock_loop, daemon=True).start()
    writer = (combined.writeStream
              .foreachBatch(handler)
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
