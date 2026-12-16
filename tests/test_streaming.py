"""Kiểm thử tích hợp streaming hai nguồn theo hai giai đoạn file tới.

Giai đoạn 1 chỉ có ledger -> MISSING_SWITCH/PENDING.
Giai đoạn 2 switch tới muộn (cùng checkpoint) -> cập nhật MATCH và
AMOUNT_MISMATCH, không xử lý lại file ledger cũ.
"""
import glob
import os
import subprocess
import sys

import pandas as pd


def _run_stream(root, ledger_in, switch_in, out, checkpoint):
    subprocess.run(
        [sys.executable, os.path.join(root, "src", "stream_replay.py"),
         "--ledger-input", str(ledger_in), "--switch-input", str(switch_in),
         "--output", str(out), "--checkpoint", str(checkpoint),
         "--available-now"],
        check=True, capture_output=True, text=True, timeout=600)


def _snapshot(out):
    files = glob.glob(os.path.join(
        str(out), "dashboard_data", "stream_reconciliation", "*.csv"))
    assert files, "stream chưa xuất snapshot"
    df = pd.concat([pd.read_csv(f) for f in files], ignore_index=True)
    return {r.txn_id: (r.issue_type, r.recon_state) for r in df.itertuples()}


def test_streaming_pending_then_late_switch_updates(tmp_path):
    root = os.path.join(os.path.dirname(__file__), "..")
    ledger_in, switch_in = tmp_path / "ledger-in", tmp_path / "switch-in"
    ledger_in.mkdir(); switch_in.mkdir()
    out, checkpoint = tmp_path / "out", tmp_path / "checkpoint"
    (ledger_in / "part-00000.csv").write_text(
        "txn_id,posting_time,ingest_time,amount_vnd,channel,unit_id,status\n"
        "TXN1,2026-11-01T10:00:00Z,2026-11-01T10:00:10Z,100000,ATM,UNIT_01,SUCCESS\n"
        "TXN2,2026-11-01T10:01:00Z,2026-11-01T10:01:10Z,200000,ATM,UNIT_01,SUCCESS\n",
        encoding="utf-8")
    _run_stream(root, ledger_in, switch_in, out, checkpoint)
    assert _snapshot(out) == {
        "TXN1": ("MISSING_SWITCH", "PENDING"),
        "TXN2": ("MISSING_SWITCH", "PENDING"),
    }
    (switch_in / "part-00000.json").write_text(
        '{"txn_id":"TXN1","event_time":"2026-11-01T10:00:05Z",'
        '"ingest_time":"2026-11-01T10:20:00Z","amount_vnd":100000,'
        '"channel":"ATM","status":"SUCCESS"}\n'
        '{"txn_id":"TXN2","event_time":"2026-11-01T10:01:05Z",'
        '"ingest_time":"2026-11-01T10:21:00Z","amount_vnd":250000,'
        '"channel":"ATM","status":"SUCCESS"}\n', encoding="utf-8")
    _run_stream(root, ledger_in, switch_in, out, checkpoint)
    assert _snapshot(out) == {
        "TXN1": ("MATCH", "CONFIRMED"),
        "TXN2": ("AMOUNT_MISMATCH", "CONFIRMED"),
    }
