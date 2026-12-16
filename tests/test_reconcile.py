"""Kiểm thử tự động bằng dữ liệu nhỏ có đáp án tay.

Bao phủ: 6 nhóm phân loại, ưu tiên xung đột, khử trùng giống hệt,
cách ly bản ghi hỏng, thiếu tạm thời PENDING (<30 phút) và generator.
"""
import json
import os
import subprocess
import sys

import pytest
from pyspark.sql import SparkSession

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from reconcile import classify, dedup_identical, per_txn, split_valid_quarantine  # noqa: E402

LEDGER_COLS = ["txn_id", "posting_time", "ingest_time", "amount_vnd",
               "channel", "unit_id", "status"]
SWITCH_COLS = ["txn_id", "event_time", "ingest_time", "amount_vnd",
               "channel", "status"]
T = "2026-11-01 10:00:00"


@pytest.fixture(scope="session")
def spark():
    s = (SparkSession.builder.master("local[2]").appName("test-project23")
         .config("spark.sql.shuffle.partitions", "4")
         .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    yield s
    s.stop()


def _sql_df(spark, rows, cols, time_cols):
    """Dựng DataFrame bằng Spark SQL VALUES (không cần Python worker/UDF)."""
    if not rows:
        select = ", ".join(
            f"CAST(NULL AS {'TIMESTAMP' if c in time_cols else 'BIGINT' if c == 'amount_vnd' else 'STRING'}) AS {c}"
            for c in cols)
        return spark.sql(f"SELECT {select} WHERE 1=0")
    values = []
    for r in rows:
        cells = []
        for c, v in zip(cols, r):
            if c in time_cols:
                cells.append(f"TIMESTAMP '{v}'")
            elif isinstance(v, int):
                cells.append(f"CAST({v} AS BIGINT)")
            else:
                cells.append(f"'{v}'")
        values.append("SELECT " + ", ".join(
            f"{cell} AS {c}" for cell, c in zip(cells, cols)))
    return spark.sql(" UNION ALL ".join(values))


def ledger_df(spark, rows):
    return _sql_df(spark, rows, LEDGER_COLS, {"posting_time", "ingest_time"})


def switch_df(spark, rows):
    return _sql_df(spark, rows, SWITCH_COLS, {"event_time", "ingest_time"})


def run_classify(spark, ledger_rows, switch_rows, as_of="2026-11-02 00:00:00"):
    led = ledger_df(spark, ledger_rows)
    swi = switch_df(spark, switch_rows)
    led_valid, led_q = split_valid_quarantine(led, "posting_time", True, "ledger")
    swi_valid, swi_q = split_valid_quarantine(swi, "event_time", False, "switch")
    result = classify(
        per_txn(dedup_identical(led_valid.drop("source")), "ledger", "posting_time", True),
        per_txn(dedup_identical(swi_valid.drop("source")), "switch", "event_time", False),
        as_of=as_of)
    got = {r["txn_id"]: (r["issue_type"], r["recon_state"])
           for r in result.collect()}
    return got, led_q.count(), swi_q.count()


def L(txn, amount=100000, status="SUCCESS", ingest=T, channel="ATM"):
    return (txn, T, ingest, amount, channel, "UNIT_01", status)


def S(txn, amount=100000, status="SUCCESS", ingest=T, channel="ATM"):
    return (txn, T, ingest, amount, channel, status)


def test_six_classes_hand_answer(spark):
    ledger = [L("A"), L("B"), L("D"), L("E"), L("F"), L("F", amount=120000)]
    switch = [S("A"), S("C"), S("D", amount=90000), S("E", status="FAILED"), S("F")]
    got, lq, sq = run_classify(spark, ledger, switch)
    assert got == {
        "A": ("MATCH", "CONFIRMED"),
        "B": ("MISSING_SWITCH", "CONFIRMED"),
        "C": ("MISSING_LEDGER", "CONFIRMED"),
        "D": ("AMOUNT_MISMATCH", "CONFIRMED"),
        "E": ("STATUS_MISMATCH", "CONFIRMED"),
        "F": ("DUPLICATE_CONFLICT", "CONFIRMED"),
    }
    assert lq == 0 and sq == 0


def test_identical_duplicate_removed_not_conflict(spark):
    got, _, _ = run_classify(spark, [L("A"), L("A")], [S("A"), S("A")])
    assert got["A"] == ("MATCH", "CONFIRMED")


def test_conflict_priority_over_amount_and_status(spark):
    # Vừa xung đột trùng, vừa lệch tiền/trạng thái -> vẫn DUPLICATE_CONFLICT.
    got, _, _ = run_classify(
        spark, [L("A"), L("A", amount=200000, status="FAILED")],
        [S("A", amount=50000, status="FAILED")])
    assert got["A"][0] == "DUPLICATE_CONFLICT"


def test_quarantine_invalid_rows(spark):
    ledger = [L("A"), L("BAD1", amount=-1), L("BAD2", status="UNKNOWN"),
              L("BAD3", channel="CASH")]
    switch = [S("A"), S("BAD4", amount=0)]
    got, lq, sq = run_classify(spark, ledger, switch)
    assert got == {"A": ("MATCH", "CONFIRMED")}
    assert lq == 3 and sq == 1


def test_pending_missing_within_30_minutes(spark):
    # Chỉ có ledger lúc 10:00, đối soát lúc 10:10 -> thiếu tạm thời.
    got, _, _ = run_classify(spark, [L("A")], [], as_of="2026-11-01 10:10:00")
    assert got["A"] == ("MISSING_SWITCH", "PENDING")
    # Đối soát lúc 10:31 -> thiếu đã xác nhận.
    got, _, _ = run_classify(spark, [L("A")], [], as_of="2026-11-01 10:31:00")
    assert got["A"] == ("MISSING_SWITCH", "CONFIRMED")


def test_generator_counts_and_disjoint_issues(tmp_path):
    root = os.path.join(os.path.dirname(__file__), "..")
    out = tmp_path / "raw"
    subprocess.run([sys.executable,
                    os.path.join(root, "generator", "generate_data.py"),
                    "--n", "20000", "--seed", "7", "--output", str(out),
                    "--batch-size", "20000"],
                   check=True, capture_output=True, text=True)
    manifest = json.loads((out / "manifest.json").read_text(encoding="utf-8"))
    counts = manifest["issue_counts_ground_truth"]
    assert sum(counts.values()) == 20000
    assert manifest["rows"]["ground_truth"] == 20000
    # Tỷ lệ lỗi xấp xỉ cấu hình (dung sai rộng cho mẫu 20k).
    assert 20 <= counts["MISSING_LEDGER"] <= 120
    assert 50 <= counts["DUPLICATE_CONFLICT"] <= 160
    # Số dòng mỗi nguồn khớp công thức từ ground truth + bản ghi hỏng.
    bad = round(20000 * 0.001)
    assert manifest["rows"]["ledger"] == (
        20000 - counts["MISSING_LEDGER"] + counts["DUPLICATE_CONFLICT"]
        + sum(1 for j in range(bad) if j % 3 != 1))
    assert manifest["rows"]["switch"] == (
        20000 - counts["MISSING_SWITCH"]
        + sum(1 for j in range(bad) if j % 3 == 1))
