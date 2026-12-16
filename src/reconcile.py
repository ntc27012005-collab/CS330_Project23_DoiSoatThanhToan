#!/usr/bin/env python3
"""Pipeline đối soát Project 23 bằng PySpark (DataFrame + Spark SQL).

Luồng: Raw (CSV ledger + JSON switch trên HDFS hdfs:// hoặc thư mục local)
  -> kiểm tra schema/miền giá trị, cách ly bản ghi hỏng (quarantine)   [F01]
  -> khử trùng bản sao giống hệt, giữ xung đột riêng                  [F01]
  -> full outer join theo txn_id, phân loại 6 nhóm, ưu tiên
     xung đột -> thiếu -> lệch tiền -> lệch trạng thái               [F02]
  -> phân biệt thiếu tạm thời (<30 phút) và thiếu đã xác nhận         [F03]
  -> tổng hợp theo ngày/kênh/đơn vị, drill-down ngoại lệ              [F04]
  -> ghi bảng Clean/Serving Parquet phân vùng theo ngày, đọc lại kiểm chứng.
Dashboard Streamlit đọc các CSV tổng hợp xuất kèm (F05).
"""
from __future__ import annotations

import argparse
import json
import os
import time

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType, TimestampType
from pyspark.sql.window import Window

CHANNELS = ["MOBILE_BANKING", "INTERNET_BANKING", "ATM", "QR_PAY"]
STATUSES = ["SUCCESS", "FAILED"]

LEDGER_SCHEMA = StructType([
    StructField("txn_id", StringType()), StructField("posting_time", TimestampType()),
    StructField("ingest_time", TimestampType()), StructField("amount_vnd", LongType()),
    StructField("channel", StringType()), StructField("unit_id", StringType()),
    StructField("status", StringType()),
])
SWITCH_SCHEMA = StructType([
    StructField("txn_id", StringType()), StructField("event_time", TimestampType()),
    StructField("ingest_time", TimestampType()), StructField("amount_vnd", LongType()),
    StructField("channel", StringType()), StructField("status", StringType()),
])


def build_spark(app: str = "cs330-project23", master: str = "local[4]",
                shuffle_partitions: int = 32) -> SparkSession:
    builder = (SparkSession.builder.appName(app).master(master)
               .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.driver.memory", "3g")
               .config("spark.sql.adaptive.enabled", "true")
               # Tránh callback Py4J của foreachBatch bị reset trên máy
               # ưu tiên IPv6; vô hại trên Windows/Linux thông thường.
               .config("spark.driver.extraJavaOptions",
                       "-Djava.net.preferIPv4Stack=true")
               .config("spark.executor.extraJavaOptions",
                       "-Djava.net.preferIPv4Stack=true"))
    # Máy có /tmp nhỏ: đặt SPARK_LOCAL_DIR tới đĩa rộng để shuffle không tràn.
    local_dir = os.environ.get("SPARK_LOCAL_DIR")
    if local_dir:
        builder = builder.config("spark.local.dir", local_dir)
    # HDFS thật: HDFS_NAMENODE=hdfs://namenode:9000 (compose) hoặc
    # hdfs://localhost:9000 (pseudo-distributed). Đường dẫn hdfs:// tường minh
    # trong --raw/--output cũng hoạt động không cần biến này.
    namenode = os.environ.get("HDFS_NAMENODE")
    if namenode:
        builder = builder.config("spark.hadoop.fs.defaultFS", namenode)
    return builder.getOrCreate()


def join_path(base: str, *parts: str) -> str:
    """Nối đường dẫn giữ nguyên scheme hdfs:// (os.path.join làm hỏng //)."""
    out = base.rstrip("/")
    for part in parts:
        out = out + "/" + part.strip("/")
    return out


def is_hdfs(path: str) -> bool:
    return path.startswith("hdfs://")


def _invalid_reason(df: DataFrame, time_col: str, has_unit: bool) -> DataFrame:
    reason = (
        F.when(F.col("txn_id").isNull() | (F.trim(F.col("txn_id")) == ""), "MISSING_TXN_ID")
        .when(F.col("amount_vnd").isNull() | (F.col("amount_vnd") <= 0), "INVALID_AMOUNT")
        # NULL phải kiểm tra tường minh: ~isin cho NULL (không phải TRUE)
        # trong Spark SQL nên bản ghi thiếu status/channel sẽ lọt quarantine.
        .when(F.col("status").isNull() | ~F.col("status").isin(STATUSES),
              "INVALID_STATUS")
        .when(F.col("channel").isNull() | ~F.col("channel").isin(CHANNELS),
              "INVALID_CHANNEL")
        .when(F.col(time_col).isNull() | F.col("ingest_time").isNull(), "INVALID_TIMESTAMP")
    )
    if has_unit:
        reason = reason.when(F.col("unit_id").isNull() |
                             ~F.col("unit_id").rlike(r"^UNIT_[0-9]{2}$"), "INVALID_UNIT")
    return df.withColumn("quarantine_reason", reason)


def split_valid_quarantine(df: DataFrame, time_col: str, has_unit: bool,
                           source: str) -> tuple[DataFrame, DataFrame]:
    checked = _invalid_reason(df, time_col, has_unit).withColumn("source", F.lit(source))
    valid = checked.filter(F.col("quarantine_reason").isNull()).drop("quarantine_reason")
    quarantine = checked.filter(F.col("quarantine_reason").isNotNull())
    return valid, quarantine


def dedup_identical(df: DataFrame) -> DataFrame:
    """Bỏ bản sao giống hệt mọi cột; bản sao xung đột vẫn được giữ để phân loại."""
    return df.dropDuplicates()


def per_txn(df: DataFrame, prefix: str, time_col: str, has_unit: bool) -> DataFrame:
    """Gom mỗi nguồn về 1 dòng/txn_id kèm dấu hiệu xung đột và dòng chuẩn (canonical).

    Dòng chuẩn = dòng ingest sớm nhất (tie-break amount, status) dùng cho tổng tiền,
    tránh đếm đôi khi có bản sao xung đột.
    """
    w = Window.partitionBy("txn_id").orderBy(F.col("ingest_time"), F.col("amount_vnd"),
                                             F.col("status"))
    ranked = df.withColumn("_rn", F.row_number().over(w))
    agg_exprs = [
        F.count("*").alias(f"{prefix}_row_count"),
        F.countDistinct("amount_vnd", "status", "channel").alias(f"{prefix}_variant_count"),
        F.min("ingest_time").alias(f"{prefix}_first_ingest"),
        F.min(time_col).alias(f"{prefix}_time"),
        F.max(F.when(F.col("_rn") == 1, F.col("amount_vnd"))).alias(f"{prefix}_amount"),
        F.max(F.when(F.col("_rn") == 1, F.col("status"))).alias(f"{prefix}_status"),
        F.max(F.when(F.col("_rn") == 1, F.col("channel"))).alias(f"{prefix}_channel"),
    ]
    if has_unit:
        agg_exprs.append(F.max(F.when(F.col("_rn") == 1, F.col("unit_id")))
                         .alias("unit_id"))
    return ranked.groupBy("txn_id").agg(*agg_exprs)


def classify(ledger_txn: DataFrame, switch_txn: DataFrame,
             as_of: str, pending_minutes: int = 30) -> DataFrame:
    """Full outer join + phân loại. Ưu tiên: xung đột -> thiếu -> tiền -> trạng thái."""
    j = ledger_txn.join(switch_txn, on="txn_id", how="full_outer")
    conflict = (F.coalesce(F.col("ledger_variant_count"), F.lit(0)) > 1) | \
               (F.coalesce(F.col("switch_variant_count"), F.lit(0)) > 1)
    issue = (
        F.when(conflict, "DUPLICATE_CONFLICT")
        .when(F.col("ledger_row_count").isNull(), "MISSING_LEDGER")
        .when(F.col("switch_row_count").isNull(), "MISSING_SWITCH")
        .when(F.col("ledger_amount") != F.col("switch_amount"), "AMOUNT_MISMATCH")
        .when(F.col("ledger_status") != F.col("switch_status"), "STATUS_MISMATCH")
        .otherwise("MATCH")
    )
    first_seen = F.coalesce(F.least(F.col("ledger_first_ingest"),
                                    F.col("switch_first_ingest")),
                            F.col("ledger_first_ingest"), F.col("switch_first_ingest"))
    is_missing = issue.isin("MISSING_LEDGER", "MISSING_SWITCH")
    pending = is_missing & (F.unix_timestamp(F.lit(as_of)) -
                            F.unix_timestamp(first_seen) < pending_minutes * 60)
    return (j.withColumn("issue_type", issue)
            .withColumn("recon_state",
                        F.when(pending, "PENDING").otherwise("CONFIRMED"))
            .withColumn("first_seen_ingest", first_seen)
            .withColumn("channel", F.coalesce(F.col("ledger_channel"),
                                              F.col("switch_channel")))
            .withColumn("unit_id", F.coalesce(F.col("unit_id"), F.lit("UNKNOWN")))
            .withColumn("channel_mismatch",
                        F.col("ledger_channel").isNotNull() &
                        F.col("switch_channel").isNotNull() &
                        (F.col("ledger_channel") != F.col("switch_channel")))
            .withColumn("amount_diff_vnd",
                        F.coalesce(F.col("ledger_amount"), F.lit(0)) -
                        F.coalesce(F.col("switch_amount"), F.lit(0)))
            .withColumn("recon_time", F.coalesce(F.col("ledger_time"),
                                                 F.col("switch_time")))
            .withColumn("recon_date", F.to_date(F.coalesce(F.col("ledger_time"),
                                                           F.col("switch_time"))))
            .withColumn("review_status",
                        F.when(F.col("issue_type") == "MATCH", "AUTO_OK")
                        .otherwise("NEW")))


def duplicate_conflict_detail(df: DataFrame, source: str,
                              time_col: str) -> DataFrame:
    """Toàn bộ bản ghi thuộc txn_id xung đột ở một nguồn (không chỉ đại diện).

    Chuyên viên cần thấy mọi phiên bản tiền/trạng thái/kênh để xác minh,
    nên bảng này bảo toàn từng dòng gốc đã khử trùng giống hệt.
    """
    variants = (df.groupBy("txn_id")
                .agg(F.countDistinct("amount_vnd", "status", "channel")
                     .alias("variant_count"), F.count("*").alias("row_count"))
                .filter(F.col("variant_count") > 1))
    unit = F.col("unit_id") if "unit_id" in df.columns else F.lit(None).cast("string")
    return (df.join(variants, on="txn_id", how="inner")
            .select(F.col("txn_id"), F.lit(source).alias("source"),
                    F.col(time_col).alias("event_time"), F.col("ingest_time"),
                    F.col("amount_vnd"), F.col("channel"),
                    unit.alias("unit_id"), F.col("status"),
                    F.col("variant_count"), F.col("row_count"))
            .orderBy("txn_id", "ingest_time", "amount_vnd"))


def release(out: dict) -> None:
    """Giải phóng mọi DataFrame đã persist (benchmark không bị cache cũ ảnh hưởng)."""
    for df in out.get("_persisted", []):
        try:
            df.unpersist()
        except Exception:
            pass


def reconcile(spark: SparkSession, ledger_path: str, switch_path: str,
              as_of: str, collect_counts: bool = True) -> dict:
    """Chạy toàn bộ F01-F04, trả về dict các DataFrame + số đếm kiểm chứng."""
    ledger_raw = (spark.read.schema(LEDGER_SCHEMA).option("header", True)
                  .csv(ledger_path))
    switch_raw = spark.read.schema(SWITCH_SCHEMA).json(switch_path)

    ledger_valid, ledger_q = split_valid_quarantine(ledger_raw, "posting_time", True, "ledger")
    switch_valid, switch_q = split_valid_quarantine(switch_raw, "event_time", False, "switch")

    ledger_valid = ledger_valid.persist()
    switch_valid = switch_valid.persist()
    ledger_dedup = dedup_identical(ledger_valid.drop("source")).persist()
    switch_dedup = dedup_identical(switch_valid.drop("source")).persist()

    result = classify(per_txn(ledger_dedup, "ledger", "posting_time", True),
                      per_txn(switch_dedup, "switch", "event_time", False),
                      as_of=as_of).persist()
    counts: dict = {}
    if collect_counts:
        # Một lượt quét mỗi nguồn cho input/quarantine/valid thay vì 3 count riêng.
        def source_counts(valid, quarantine, dedup, prefix):
            q = quarantine.count()
            after = dedup.count()
            return {f"{prefix}_quarantine": q, f"{prefix}_after_dedup": after}
        counts.update(source_counts(ledger_valid, ledger_q, ledger_dedup, "ledger"))
        counts.update(source_counts(switch_valid, switch_q, switch_dedup, "switch"))
        # valid = after_dedup + bản sao giống hệt đã bỏ; input = valid + quarantine.
        # Bản sao giống hệt đếm bằng hiệu valid - after_dedup nên cần valid thật:
        counts["ledger_valid"] = ledger_valid.count()
        counts["switch_valid"] = switch_valid.count()
        counts["ledger_input"] = counts["ledger_valid"] + counts["ledger_quarantine"]
        counts["switch_input"] = counts["switch_valid"] + counts["switch_quarantine"]
        counts["ledger_identical_duplicates_removed"] = \
            counts["ledger_valid"] - counts["ledger_after_dedup"]
        counts["switch_identical_duplicates_removed"] = \
            counts["switch_valid"] - counts["switch_after_dedup"]
    conflicts = (duplicate_conflict_detail(ledger_dedup, "ledger", "posting_time")
                 .unionByName(duplicate_conflict_detail(switch_dedup, "switch",
                                                       "event_time")))
    if collect_counts:
        counts["duplicate_conflict_detail_rows"] = conflicts.count()
        counts["duplicate_conflict_txn"] = \
            conflicts.select("txn_id").distinct().count()
    return {"result": result, "ledger_quarantine": ledger_q,
            "switch_quarantine": switch_q, "duplicate_conflicts": conflicts,
            "counts": counts,
            "_persisted": [ledger_valid, switch_valid, ledger_dedup,
                           switch_dedup, result]}


def summaries(result: DataFrame) -> dict[str, DataFrame]:
    by_issue = (result.groupBy("issue_type", "recon_state")
                .agg(F.count("*").alias("txn_count"),
                     F.sum("amount_diff_vnd").alias("amount_diff_vnd"))
                .orderBy(F.desc("txn_count")))
    by_day_channel_unit = (
        result.groupBy("recon_date", "channel", "unit_id")
        .agg(F.count("*").alias("txn_count"),
             F.sum(F.when(F.col("issue_type") == "MATCH", 1).otherwise(0)).alias("match_count"),
             F.sum(F.when(F.col("issue_type") != "MATCH", 1).otherwise(0)).alias("exception_count"),
             F.sum(F.when(F.col("ledger_status") == "SUCCESS",
                          F.col("ledger_amount")).otherwise(0)).alias("ledger_success_vnd"),
             F.sum(F.when(F.col("switch_status") == "SUCCESS",
                          F.col("switch_amount")).otherwise(0)).alias("switch_success_vnd"))
        .withColumn("success_diff_vnd",
                    F.col("ledger_success_vnd") - F.col("switch_success_vnd"))
        .orderBy("recon_date", "channel", "unit_id"))
    by_channel = (result.groupBy("channel")
                  .agg(F.count("*").alias("txn_count"),
                       F.sum(F.when(F.col("issue_type") != "MATCH", 1)
                             .otherwise(0)).alias("exception_count"))
                  .withColumn("exception_rate",
                              F.col("exception_count") / F.col("txn_count"))
                  .orderBy(F.desc("exception_rate")))
    exceptions = result.filter(F.col("issue_type") != "MATCH")
    return {"by_issue": by_issue, "by_day_channel_unit": by_day_channel_unit,
            "by_channel": by_channel, "exceptions": exceptions}


def ground_truth_eval(spark: SparkSession, result: DataFrame,
                      gt_path: str) -> tuple[DataFrame, dict]:
    gt = spark.read.option("header", True).csv(gt_path)
    joined = result.join(gt, on="txn_id", how="inner")
    confusion = (joined.groupBy("expected_issue", "issue_type").count()
                .orderBy("expected_issue", "issue_type"))
    total = joined.count()
    correct = joined.filter(F.col("expected_issue") == F.col("issue_type")).count()
    per_class = {}
    rows = confusion.collect()
    for cls in sorted({r["expected_issue"] for r in rows}):
        tp = sum(r["count"] for r in rows
                 if r["expected_issue"] == cls and r["issue_type"] == cls)
        fn = sum(r["count"] for r in rows
                 if r["expected_issue"] == cls and r["issue_type"] != cls)
        fp = sum(r["count"] for r in rows
                 if r["expected_issue"] != cls and r["issue_type"] == cls)
        per_class[cls] = {
            "support": tp + fn, "tp": tp, "fp": fp, "fn": fn,
            "precision": tp / (tp + fp) if tp + fp else 0.0,
            "recall": tp / (tp + fn) if tp + fn else 0.0,
        }
    return confusion, {"compared": total, "correct": correct,
                       "accuracy": correct / total if total else 0.0,
                       "per_class": per_class}


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--raw", required=True, help="Raw local hoặc hdfs://... (chứa ledger/ và switch/)")
    ap.add_argument("--output", required=True, help="Serving local hoặc hdfs://...")
    ap.add_argument("--as-of", default="2026-12-02T00:00:00Z",
                    help="Mốc đối soát; thiếu <30 phút trước mốc này = PENDING")
    ap.add_argument("--master", default="local[4]")
    ap.add_argument("--ground-truth", default="", help="expected_issue.csv để đối chứng")
    args = ap.parse_args()

    spark = build_spark(master=args.master)
    spark.sparkContext.setLogLevel("WARN")
    t0 = time.time()
    out = reconcile(spark, join_path(args.raw, "ledger"),
                    join_path(args.raw, "switch"), as_of=args.as_of)
    result, counts = out["result"], out["counts"]
    sums = summaries(result)

    # Ghi Clean/Serving: Parquet phân vùng theo ngày đối soát (partition pruning).
    # repartition theo ngày trước khi ghi để tránh hàng nghìn file nhỏ
    # (mỗi partition shuffle x mỗi ngày một file) làm chậm truy vấn lọc ngày.
    (result.repartition("recon_date").write.mode("overwrite")
     .partitionBy("recon_date")
     .parquet(join_path(args.output, "reconciliation")))
    (sums["exceptions"].write.mode("overwrite").partitionBy("issue_type")
     .parquet(join_path(args.output, "exceptions")))
    for name in ("by_issue", "by_day_channel_unit", "by_channel"):
        (sums[name].coalesce(1).write.mode("overwrite").option("header", True)
         .csv(join_path(args.output, "dashboard_data", name)))
    (out["ledger_quarantine"].write.mode("overwrite")
     .parquet(join_path(args.output, "quarantine", "ledger")))
    (out["switch_quarantine"].write.mode("overwrite")
     .parquet(join_path(args.output, "quarantine", "switch")))
    (sums["exceptions"].orderBy(F.desc(F.abs(F.col("amount_diff_vnd")))).limit(5000)
     .coalesce(1).write.mode("overwrite").option("header", True)
     .csv(join_path(args.output, "dashboard_data", "exceptions_sample")))
    # Bảo toàn toàn bộ bản ghi xung đột để chuyên viên kiểm tra từng phiên bản.
    (out["duplicate_conflicts"].write.mode("overwrite").partitionBy("source")
     .parquet(join_path(args.output, "duplicate_conflicts")))
    (out["duplicate_conflicts"].coalesce(1).write.mode("overwrite")
     .option("header", True)
     .csv(join_path(args.output, "dashboard_data", "duplicate_conflicts")))
    # Toàn bộ ngoại lệ cho dashboard lọc đồng bộ (không chỉ mẫu 5.000).
    (sums["exceptions"].coalesce(1).write.mode("overwrite").option("header", True)
     .csv(join_path(args.output, "dashboard_data", "exceptions_all")))

    # Đọc lại từ kho đã ghi để chứng minh serving dùng được (yêu cầu chung).
    readback = spark.read.parquet(join_path(args.output, "reconciliation"))
    kpi_rows = (readback.groupBy("issue_type").count().collect())
    total = readback.count()
    match = next((r["count"] for r in kpi_rows if r["issue_type"] == "MATCH"), 0)
    amounts = readback.agg(
        F.sum(F.when(F.col("ledger_status") == "SUCCESS",
                     F.col("ledger_amount")).otherwise(0)).alias("ledger_success_vnd"),
        F.sum(F.when(F.col("switch_status") == "SUCCESS",
                     F.col("switch_amount")).otherwise(0)).alias("switch_success_vnd"),
        F.sum(F.when(F.col("recon_state") == "PENDING", 1).otherwise(0)).alias("pending"),
    ).first()
    kpi = {**counts, "reconciled_total": total, "match_count": match,
           "exception_count": total - match,
           "match_rate": match / total if total else 0,
           "by_issue": {r["issue_type"]: r["count"] for r in kpi_rows},
           "ledger_success_vnd": int(amounts["ledger_success_vnd"] or 0),
           "switch_success_vnd": int(amounts["switch_success_vnd"] or 0),
           "pending_count": int(amounts["pending"] or 0),
           "as_of": args.as_of, "master": args.master,
           "runtime_seconds": round(time.time() - t0, 2)}
    kpi["success_diff_vnd"] = kpi["ledger_success_vnd"] - kpi["switch_success_vnd"]

    if args.ground_truth:
        confusion, ev = ground_truth_eval(spark, readback, args.ground_truth)
        (confusion.coalesce(1).write.mode("overwrite").option("header", True)
         .csv(join_path(args.output, "dashboard_data", "confusion")))
        kpi["ground_truth"] = ev

    kpi_text = json.dumps(kpi, ensure_ascii=False, indent=2)
    if is_hdfs(args.output):
        # Ghi kpi.json lên HDFS qua Hadoop FileSystem API của Spark JVM.
        jvm = spark._jvm
        conf = spark._jsc.hadoopConfiguration()
        fs = jvm.org.apache.hadoop.fs.FileSystem.get(
            jvm.java.net.URI.create(args.output), conf)
        stream = fs.create(jvm.org.apache.hadoop.fs.Path(
            join_path(args.output, "kpi.json")), True)
        stream.write(bytearray(kpi_text.encode("utf-8")))
        stream.close()
    else:
        os.makedirs(args.output, exist_ok=True)
        with open(join_path(args.output, "kpi.json"), "w", encoding="utf-8") as f:
            f.write(kpi_text)
    print(json.dumps(kpi, ensure_ascii=False, indent=2))
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
