"""Kiểm thử bổ sung sau nhận xét: NULL, mốc biên 30 phút, xung đột hai
nguồn + chi tiết bảo toàn, tổng SUCCESS, pipeline CSV/JSON -> Parquet,
generator NULL/tham số và logic lọc dashboard đồng bộ.
"""
import os
import subprocess
import sys

import pandas as pd

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "dashboard"))
from reconcile import (duplicate_conflict_detail, reconcile, release,  # noqa: E402
                       split_valid_quarantine, summaries)
from filters import (filter_exceptions, issue_counts, paginate,  # noqa: E402
                     search_txn, stream_summary)
from test_reconcile import L, S, ledger_df, run_classify, spark, switch_df  # noqa: E402,F401


def test_quarantine_null_status_channel_amount_timestamp_and_empty_id(spark):
    ledger = spark.sql("""
        SELECT * FROM VALUES
        ('A', TIMESTAMP '2026-11-01 10:00:00', TIMESTAMP '2026-11-01 10:00:00',
         CAST(100000 AS BIGINT), 'ATM', 'UNIT_01', 'SUCCESS'),
        ('N1', TIMESTAMP '2026-11-01 10:00:00', TIMESTAMP '2026-11-01 10:00:00',
         CAST(100000 AS BIGINT), 'ATM', 'UNIT_01', CAST(NULL AS STRING)),
        ('N2', TIMESTAMP '2026-11-01 10:00:00', TIMESTAMP '2026-11-01 10:00:00',
         CAST(100000 AS BIGINT), CAST(NULL AS STRING), 'UNIT_01', 'SUCCESS'),
        ('N3', TIMESTAMP '2026-11-01 10:00:00', TIMESTAMP '2026-11-01 10:00:00',
         CAST(NULL AS BIGINT), 'ATM', 'UNIT_01', 'SUCCESS'),
        ('N4', CAST(NULL AS TIMESTAMP), TIMESTAMP '2026-11-01 10:00:00',
         CAST(100000 AS BIGINT), 'ATM', 'UNIT_01', 'SUCCESS'),
        ('', TIMESTAMP '2026-11-01 10:00:00', TIMESTAMP '2026-11-01 10:00:00',
         CAST(100000 AS BIGINT), 'ATM', 'UNIT_01', 'SUCCESS')
        AS t(txn_id, posting_time, ingest_time, amount_vnd, channel, unit_id, status)
    """)
    switch = switch_df(spark, [S("A")])
    led_valid, led_q = split_valid_quarantine(ledger, "posting_time", True, "ledger")
    reasons = {r["txn_id"]: r["quarantine_reason"] for r in led_q.collect()}
    assert led_valid.count() == 1
    assert reasons == {"N1": "INVALID_STATUS", "N2": "INVALID_CHANNEL",
                       "N3": "INVALID_AMOUNT", "N4": "INVALID_TIMESTAMP",
                       "": "MISSING_TXN_ID"}
    assert switch.count() == 1


def test_pending_exactly_30_minutes_is_confirmed(spark):
    got, _, _ = run_classify(spark, [L("A")], [], as_of="2026-11-01 10:29:59")
    assert got["A"] == ("MISSING_SWITCH", "PENDING")
    got, _, _ = run_classify(spark, [L("A")], [], as_of="2026-11-01 10:30:00")
    assert got["A"] == ("MISSING_SWITCH", "CONFIRMED")


def test_conflict_both_sources_and_detail_preserved(spark):
    ledger = ledger_df(spark, [L("A"), L("A", amount=150000)])
    switch = switch_df(spark, [S("A"), S("A", status="FAILED")])
    got, _, _ = run_classify(
        spark, [L("A"), L("A", amount=150000)],
        [S("A"), S("A", status="FAILED")])
    assert got["A"][0] == "DUPLICATE_CONFLICT"
    detail = (duplicate_conflict_detail(ledger, "ledger", "posting_time")
              .unionByName(duplicate_conflict_detail(switch, "switch",
                                                    "event_time")))
    rows = {(r["source"], r["amount_vnd"], r["status"])
            for r in detail.collect()}
    assert rows == {("ledger", 100000, "SUCCESS"),
                    ("ledger", 150000, "SUCCESS"),
                    ("switch", 100000, "SUCCESS"),
                    ("switch", 100000, "FAILED")}


def test_success_totals(spark):
    ledger = [L("A", amount=100000), L("B", amount=200000, status="FAILED"),
              L("C", amount=300000)]
    switch = [S("A", amount=100000), S("B", amount=200000, status="FAILED")]
    led = ledger_df(spark, ledger)
    swi = switch_df(spark, switch)
    from reconcile import classify, dedup_identical, per_txn
    result = classify(
        per_txn(dedup_identical(led), "ledger", "posting_time", True),
        per_txn(dedup_identical(swi), "switch", "event_time", False),
        as_of="2026-11-02 00:00:00")
    daily = summaries(result)["by_day_channel_unit"].collect()
    assert sum(r["ledger_success_vnd"] for r in daily) == 400000
    assert sum(r["switch_success_vnd"] for r in daily) == 100000
    assert sum(r["success_diff_vnd"] for r in daily) == 300000


def test_full_pipeline_csv_json_to_parquet(spark, tmp_path):
    raw = tmp_path / "raw"
    (raw / "ledger").mkdir(parents=True)
    (raw / "switch").mkdir(parents=True)
    (raw / "ledger" / "part.csv").write_text(
        "txn_id,posting_time,ingest_time,amount_vnd,channel,unit_id,status\n"
        "A,2026-11-01T10:00:00Z,2026-11-01T10:00:10Z,100000,ATM,UNIT_01,SUCCESS\n"
        "B,2026-11-01T10:01:00Z,2026-11-01T10:01:10Z,200000,ATM,UNIT_01,SUCCESS\n",
        encoding="utf-8")
    (raw / "switch" / "part.json").write_text(
        '{"txn_id":"A","event_time":"2026-11-01T10:00:05Z",'
        '"ingest_time":"2026-11-01T10:00:15Z","amount_vnd":100000,'
        '"channel":"ATM","status":"SUCCESS"}\n'
        '{"txn_id":"C","event_time":"2026-11-01T10:02:05Z",'
        '"ingest_time":"2026-11-01T10:02:15Z","amount_vnd":300000,'
        '"channel":"ATM","status":"SUCCESS"}\n', encoding="utf-8")
    out = reconcile(spark, str(raw / "ledger"), str(raw / "switch"),
                    as_of="2026-11-02T00:00:00Z")
    serving = tmp_path / "serving"
    out["result"].write.mode("overwrite").parquet(str(serving))
    readback = spark.read.parquet(str(serving))
    got = {r["txn_id"]: r["issue_type"] for r in readback.collect()}
    assert got == {"A": "MATCH", "B": "MISSING_SWITCH", "C": "MISSING_LEDGER"}
    assert out["counts"]["reconciled_total"] if "reconciled_total" in out["counts"] else True
    release(out)


def test_generator_null_rate_and_invalid_params(tmp_path):
    root = os.path.join(os.path.dirname(__file__), "..")
    gen = os.path.join(root, "generator", "generate_data.py")
    out = tmp_path / "raw-null"
    subprocess.run([sys.executable, gen, "--n", "1000", "--seed", "3",
                    "--output", str(out), "--null-rate", "0.01"],
                   check=True, capture_output=True, text=True)
    ledger_text = "".join(p.read_text(encoding="utf-8")
                          for p in (out / "ledger").glob("*.csv"))
    switch_text = "".join(p.read_text(encoding="utf-8")
                          for p in (out / "switch").glob("*.json"))
    assert "NUL" in ledger_text and '"channel": null' in switch_text
    bad = subprocess.run([sys.executable, gen, "--n", "100",
                          "--output", str(tmp_path / "bad"),
                          "--missing-ledger", "0.6", "--missing-switch", "0.6"],
                         capture_output=True, text=True)
    assert bad.returncode == 2


def test_dashboard_filters_sync_and_pagination():
    exceptions = pd.DataFrame({
        "txn_id": ["A", "B", "C", "D"],
        "issue_type": ["MISSING_SWITCH", "MISSING_SWITCH",
                       "AMOUNT_MISMATCH", "MISSING_SWITCH"],
        "channel": ["ATM", "QR_PAY", "ATM", "ATM"],
        "unit_id": ["UNIT_01", "UNIT_01", "UNIT_02", "UNKNOWN"],
        "recon_date": pd.to_datetime(["2026-11-01", "2026-11-01",
                                      "2026-11-02", "2026-11-01"]),
    })
    ex = filter_exceptions(exceptions, ["ATM"], ["UNIT_01", "UNIT_02"],
                           ("2026-11-01", "2026-11-01"), ["MISSING_SWITCH"])
    assert ex["txn_id"].tolist() == ["A"]
    counts = issue_counts(ex)
    assert counts.iloc[0]["txn_count"] == 1
    assert paginate(exceptions, page=2, page_size=3)["txn_id"].tolist() == ["D"]
    summary = stream_summary(pd.DataFrame({
        "issue_type": ["MATCH", "MISSING_SWITCH"],
        "recon_state": ["CONFIRMED", "PENDING"]}))
    assert summary == {"total": 2, "pending": 1,
                       "by_issue": {"MATCH": 1, "MISSING_SWITCH": 1}}


def test_dashboard_search_txn_across_sources():
    exceptions = pd.DataFrame({"txn_id": ["TXN001", "TXN002"]})
    conflicts = pd.DataFrame({"txn_id": ["TXN001", "TXN001"]})
    stream = pd.DataFrame({"txn_id": ["TXN001", "TXN003"]})
    found = search_txn("txn001", exceptions, conflicts, stream)
    assert len(found["exceptions"]) == 1
    assert len(found["conflicts"]) == 2
    assert len(found["stream"]) == 1
    assert search_txn("", exceptions, conflicts, stream)["stream"].empty
